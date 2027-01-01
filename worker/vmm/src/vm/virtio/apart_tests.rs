use std::sync::atomic::{AtomicBool, AtomicU16, Ordering::SeqCst};
use std::sync::{Condvar, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use super::*;

const SIZE: u16 = 8;
const TABLE: u64 = 0x1000;
const READY_AT: u64 = 0x2000;
const USED_AT: u64 = 0x3000;
const FRAMES: u64 = 0x10000;
const LONG: u32 = 64;
/// Where there is room for frames longer than that.
const LARGER: u64 = 0x10_0000;
const SOON: Duration = Duration::from_secs(20);

fn memory() -> GuestMemoryMmap {
    let ranges = [
        (GuestAddress(0), 0x20000),
        (GuestAddress(LARGER), 0x10_0000),
        // As a machine has it above the hole for its devices.
        (GuestAddress(1 << 32), 0x4000),
    ];
    GuestMemoryMmap::from_ranges(&ranges).expect("memory")
}

fn read<T: vm_memory::ByteValued>(memory: &GuestMemoryMmap, at: u64) -> T {
    memory.read_obj(GuestAddress(at)).expect("read")
}

fn write<T: vm_memory::ByteValued>(memory: &GuestMemoryMmap, value: T, at: u64) {
    memory.write_obj(value, GuestAddress(at)).expect("written");
}

fn queue_of(size: u16, next: u16, tells_when: bool) -> Queue {
    let mut queue = Queue::new(size).expect("a size");
    queue.set_desc_table_address(Some(TABLE as u32), Some(0));
    queue.set_avail_ring_address(Some(READY_AT as u32), Some(0));
    queue.set_used_ring_address(Some(USED_AT as u32), Some(0));
    queue.set_event_idx(tells_when);
    queue.set_next_avail(next);
    queue.set_next_used(next);
    queue.set_ready(true);
    queue
}

/// The machine's driver, as Linux has it.
struct Driver {
    memory: GuestMemoryMmap,
    /// How many frames it made ready, and how many it had back.
    made: Wrapping<u16>,
    back: Wrapping<u16>,
    free: Vec<u16>,
    size: u16,
    tells_when: bool,
}

impl Driver {
    fn new(memory: &GuestMemoryMmap, size: u16, at: u16, tells_when: bool) -> Self {
        for ring in [READY_AT, USED_AT] {
            write(memory, at, ring + 2);
        }
        Self {
            memory: memory.clone(),
            made: Wrapping(at),
            back: Wrapping(at),
            free: (0..size).collect(),
            size,
            tells_when,
        }
    }

    /// Makes a frame that holds `number` ready. Whether it kicks the device,
    /// none if no place is free.
    fn sends(&mut self, number: u64) -> Option<bool> {
        let head = *self.free.last()?;
        let frame = FRAMES + u64::from(head) * 0x100;
        write(&self.memory, number, frame);
        self.sends_from(frame, LONG)
    }

    /// The same with the `long` bytes at `frame`, whatever they are.
    fn sends_from(&mut self, frame: u64, long: u32) -> Option<bool> {
        let head = self.free.pop()?;
        let descriptor = TABLE + 16 * u64::from(head);
        write(&self.memory, frame, descriptor);
        write(&self.memory, long, descriptor + 8);
        let entry = READY_AT + 4 + 2 * u64::from(self.made.0 % self.size);
        self.memory
            .store(head, GuestAddress(entry), Ordering::Relaxed)
            .expect("stored");
        let before = self.made;
        self.made += 1;
        self.memory
            .store(self.made.0, GuestAddress(READY_AT + 2), Ordering::Release)
            .expect("stored");
        fence(SeqCst);
        if !self.tells_when {
            return Some(read::<u16>(&self.memory, USED_AT) & NO_KICK == 0);
        }
        let event = USED_AT + 4 + 8 * u64::from(self.size);
        let event: u16 = self
            .memory
            .load(GuestAddress(event), Ordering::Relaxed)
            .expect("read");
        Some(self.made - Wrapping(event) - Wrapping(1) < self.made - before)
    }

    /// The places of the frames that were sent since the last look.
    fn takes_back(&mut self) -> Vec<u16> {
        let index = GuestAddress(USED_AT + 2);
        let index: u16 = self.memory.load(index, Ordering::Acquire).expect("read");
        let mut back = Vec::new();
        while self.back.0 != index {
            let entry = USED_AT + 4 + 8 * u64::from(self.back.0 % self.size);
            back.push(u16::try_from(read::<u32>(&self.memory, entry)).expect("a place"));
            self.back += 1;
        }
        self.free.extend(&back);
        back
    }

    /// Has the device tell it of the next frame that was sent. Whether there is
    /// one already.
    fn wants_word(&mut self) -> bool {
        let event = GuestAddress(READY_AT + 4 + 2 * u64::from(self.size));
        self.memory
            .store(self.back.0, event, Ordering::Relaxed)
            .expect("stored");
        fence(SeqCst);
        let index = GuestAddress(USED_AT + 2);
        let index: u16 = self.memory.load(index, Ordering::Relaxed).expect("read");
        index != self.back.0
    }
}

/// The host's vhost, which knows only what it is shown.
struct Vhost {
    memory: GuestMemoryMmap,
    queue: Queue,
}

impl Vhost {
    fn of(own: &Own) -> Self {
        let mut queue = Queue::new(PLACES).expect("a size");
        queue.set_desc_table_address(Some(own.table() as u32), Some(0));
        queue.set_avail_ring_address(Some(own.ready() as u32), Some(0));
        queue.set_used_ring_address(Some(own.used() as u32), Some(0));
        queue.set_ready(true);
        let memory = GuestMemoryMmap::clone(own.memory());
        assert!(queue.is_valid(&memory));
        Self { memory, queue }
    }

    /// Sends one frame: all that it held.
    fn sends_bytes(&mut self) -> Option<Vec<u8>> {
        let mut chain = self.queue.pop_descriptor_chain(&self.memory)?;
        let head = chain.head_index();
        let frame = chain.next().expect("a part");
        assert!(chain.next().is_none(), "one piece each");
        let mut bytes = vec![0; frame.len() as usize];
        let read = self.memory.read_slice(&mut bytes, frame.addr());
        read.expect("read");
        self.queue.add_used(&self.memory, head, 0).expect("used");
        Some(bytes)
    }

    /// The same with one of [`LONG`] bytes: the number it began with.
    fn sends(&mut self) -> Option<u64> {
        let bytes = self.sends_bytes()?;
        assert_eq!(bytes.len(), LONG as usize);
        bytes.first_chunk().map(|bytes| u64::from_le_bytes(*bytes))
    }

    fn all(&mut self) -> Vec<u64> {
        std::iter::from_fn(|| self.sends()).collect()
    }
}

fn apart(memory: &GuestMemoryMmap, at: u16, tells_when: bool) -> (Driver, Apart, Vhost) {
    apart_of(memory, SIZE, at, tells_when)
}

fn apart_of(
    memory: &GuestMemoryMmap,
    size: u16,
    at: u16,
    tells_when: bool,
) -> (Driver, Apart, Vhost) {
    let driver = Driver::new(memory, size, at, tells_when);
    let own = Own::new().expect("a ring");
    let apart = Apart::new(queue_of(size, at, tells_when), memory.clone(), own).expect("apart");
    let vhost = Vhost::of(apart.own());
    (driver, apart, vhost)
}

#[test]
fn vhost_sees_a_frame_once_it_may_leave_and_the_machine_has_it_back_once_it_did() {
    let memory = memory();
    for at in [0, u16::MAX - 1] {
        let (mut driver, mut apart, mut vhost) = apart(&memory, at, true);
        assert!(!driver.wants_word(), "nothing was sent");
        assert_eq!(apart.came().expect("read"), None);
        assert_eq!(driver.sends(1), Some(true), "it was asked to kick");
        assert_eq!(driver.sends(2), Some(false), "and once is enough");
        let first = apart.came().expect("read").expect("two frames");
        assert_eq!(first, 2);
        assert_eq!(driver.sends(3), Some(false), "it is looked at again");
        let second = apart.came().expect("read").expect("one more");
        assert_eq!(apart.came().expect("read"), None);
        assert_eq!(driver.sends(4), Some(true));
        assert_eq!(vhost.all(), [0; 0], "nothing may leave yet");
        assert!(!apart.returns().expect("read"));

        assert!(apart.passes(first).expect("given"));
        assert_eq!(vhost.all(), [1, 2]);
        assert_eq!(driver.takes_back(), [0; 0], "it has none back yet");
        assert!(apart.returns().expect("given back"), "it wants to know");
        assert_eq!(driver.takes_back(), [7, 6]);
        assert!(!apart.returns().expect("read"));

        apart.passes(second).expect("given");
        assert_eq!(vhost.all(), [3]);
        assert!(!apart.returns().expect("given back"), "it did not ask");
        assert!(driver.wants_word(), "it is there already");
        assert_eq!(driver.takes_back(), [5]);
    }
}

#[test]
fn a_word_that_comes_late_or_twice_gives_nothing_again() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, u16::MAX, false);
    let mut seen = Vec::new();
    for number in 0..3 {
        driver.sends(number);
        seen.extend(apart.came().expect("read"));
    }
    assert_eq!(seen, [1, 2, 3]);
    apart.passes(seen[1]).expect("given");
    assert_eq!(vhost.all(), [0, 1]);
    for late in [seen[0], seen[1]] {
        assert!(!apart.passes(late).expect("nothing"));
    }
    assert_eq!(vhost.all(), [0; 0]);
    apart.passes(seen[2]).expect("given");
    assert_eq!(vhost.all(), [2]);
}

#[test]
fn vhost_is_kicked_unless_it_says_that_it_looks_itself() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 0, false);
    vhost
        .queue
        .disable_notification(&vhost.memory)
        .expect("said");
    driver.sends(1);
    let upto = apart.came().expect("read").expect("a frame");
    assert!(!apart.passes(upto).expect("given"));
    assert_eq!(vhost.all(), [1]);
    assert!(
        !vhost
            .queue
            .enable_notification(&vhost.memory)
            .expect("said")
    );
    driver.sends(2);
    let upto = apart.came().expect("read").expect("a frame");
    assert!(apart.passes(upto).expect("given"));
}

/// A pause, or the end of the machine's standby: what may not leave yet is
/// neither lost nor sent.
#[test]
fn what_waits_as_vhost_stops_is_there_for_whoever_goes_on() {
    let memory = memory();
    let (mut driver, mut before, mut vhost) = apart(&memory, u16::MAX - 1, true);
    for number in 0..5 {
        driver.sends(number);
    }
    before.came().expect("read").expect("five frames");
    before.passes(3).expect("given");
    assert_eq!((vhost.sends(), vhost.sends()), (Some(0), Some(1)));
    let (position, own) = before.ends(vhost.queue.next_avail()).expect("ended");
    let settled = Position {
        next_avail: 0,
        next_used: 0,
    };
    assert_eq!(position, settled, "one was given to vhost and not taken");
    assert_eq!(driver.takes_back(), [7, 6]);

    let queue = queue_of(SIZE, position.next_avail, true);
    let mut after = Apart::new(queue, memory.clone(), own).expect("apart");
    let mut vhost = Vhost::of(after.own());
    assert_eq!(vhost.all(), [0; 0], "the ring begins empty");
    assert_eq!(after.came().expect("read"), Some(3));
    after.passes(3).expect("given");
    assert_eq!(vhost.all(), [2, 3, 4]);
    after.returns().expect("given back");
    assert_eq!(driver.takes_back(), [5, 4, 3]);
}

#[test]
fn a_ring_that_says_more_than_it_holds_is_left_alone() {
    let memory = memory();
    let (_driver, mut apart, mut vhost) = apart(&memory, 0, true);
    memory
        .write_obj(SIZE + 1, GuestAddress(READY_AT + 2))
        .expect("written");
    assert_eq!(apart.came().expect("read"), None);
    memory
        .write_obj(1_u16, GuestAddress(READY_AT + 2))
        .expect("written");
    assert_eq!(apart.came().expect("read"), None, "until it is set up anew");
    assert_eq!(vhost.all(), [0; 0]);
}

/// A ring whose index goes back and forth would have one more wait each time,
/// without an end.
#[test]
fn a_ring_whose_index_goes_back_is_left_alone() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 7, true);
    for number in 0..3 {
        driver.sends(number);
    }
    let upto = apart.came().expect("read").expect("three frames");
    write(&memory, 8_u16, READY_AT + 2);
    assert_eq!(apart.came().expect("read"), None);
    write(&memory, 10_u16, READY_AT + 2);
    assert_eq!(apart.came().expect("read"), None, "until it is set up anew");
    apart.passes(upto).expect("given");
    assert_eq!(vhost.all(), [0, 1, 2], "what came before that leaves");
}

#[test]
fn a_frame_that_begins_outside_its_table_ends_the_queue() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 0, true);
    driver.sends(1);
    write(&memory, SIZE, READY_AT + 4 + 2);
    write(&memory, 2_u16, READY_AT + 2);
    let upto = apart.came().expect("read").expect("the one before it");
    assert_eq!(apart.came().expect("read"), None);
    apart.passes(upto).expect("given");
    assert_eq!(vhost.all(), [1]);
    apart.returns().expect("given back");
    assert_eq!(apart.position().next_avail, 1);
}

/// A machine that sends a file sends the file's own pages, and may write to
/// them while the frame waits.
#[test]
fn what_leaves_is_what_the_machine_handed_over() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 0, true);
    driver.sends(1);
    let upto = apart.came().expect("read").expect("a frame");
    for place in 0..u64::from(SIZE) {
        write(&memory, 2_u64, FRAMES + place * 0x100);
    }
    apart.passes(upto).expect("given");
    assert_eq!(vhost.all(), [1]);
}

/// What a queue elsewhere would go on from with `many` frames given back.
fn at(many: u16) -> Position {
    Position {
        next_avail: many,
        next_used: many,
    }
}

#[test]
fn a_large_frame_is_given_back_at_once_and_a_small_one_once_it_was_sent() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 0, true);
    let large = u32::try_from(LARGE + 1).expect("short");
    driver.sends(1);
    let first = apart.came().expect("read").expect("a small one");
    apart.returns().expect("read");
    assert_eq!(apart.position(), at(0));
    assert!(!apart.owes());
    driver.sends_from(LARGER, large);
    assert!(!driver.wants_word());
    let second = apart.came().expect("read").expect("a large one");
    assert!(apart.returns().expect("given back"), "it wants to know");
    assert_eq!(driver.takes_back(), [7, 6], "with what came before it");
    driver.sends(2);
    let third = apart.came().expect("read").expect("a small one");
    assert!(!apart.returns().expect("read"));
    assert_eq!(apart.position(), at(2), "only the last one is sent again");
    assert!(apart.owes());

    apart.passes(first).expect("given");
    assert_eq!(vhost.all(), [1]);
    assert!(apart.owes(), "the large one is nowhere but here");
    apart.passes(second).expect("given");
    assert_eq!(vhost.sends_bytes().map(|bytes| bytes.len()), Some(2049));
    assert!(!apart.owes());
    assert!(!apart.returns().expect("read"), "it has both");
    apart.passes(third).expect("given");
    assert_eq!(vhost.all(), [2]);
    apart.returns().expect("given back");
    assert_eq!(driver.takes_back(), [6]);
    assert_eq!(apart.position(), at(3));
}

#[test]
fn small_frames_are_given_back_too_once_many_bytes_of_them_wait() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart_of(&memory, 64, 0, false);
    let long = u32::try_from(LARGE).expect("short");
    let mut upto = 0;
    for (sends, back) in [(32, 0), (1, 33), (32, 33), (1, 66)] {
        for _ in 0..sends {
            driver.sends_from(LARGER, long).expect("a free place");
        }
        upto = apart.came().expect("read").expect("frames");
        apart.returns().expect("read");
        assert_eq!(apart.position(), at(back));
        driver.takes_back();
    }
    apart.passes(upto).expect("given");
    while vhost.sends_bytes().is_some() {}
    driver.sends(1);
    apart.came().expect("read").expect("one more");
    apart.returns().expect("read");
    assert_eq!(apart.position(), at(66), "it waits as the first one did");
}

#[test]
fn a_queue_that_ends_goes_on_at_what_was_neither_sent_nor_given_back() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 0, true);
    driver.sends(1);
    driver.sends_from(LARGER, 60_000);
    driver.sends(2);
    driver.sends(3);
    let upto = apart.came().expect("read").expect("four frames");
    apart.returns().expect("given back");
    apart.passes(upto).expect("given");
    assert_eq!(vhost.sends(), Some(1));
    let next = vhost.queue.next_avail();
    let (position, _) = apart.ends(next).expect("ended");
    assert_eq!(position, at(2), "the large one is lost, as on a network");
}

/// The queue may stop between two looks: what was taken up since the last one is
/// in the machine's ring still, whatever it is.
#[test]
fn a_frame_that_is_not_given_back_yet_as_the_queue_ends_is_sent_by_the_next_one() {
    for large in [false, true] {
        let memory = memory();
        let (mut driver, mut apart, mut vhost) = apart(&memory, 0, true);
        driver.sends(1);
        let first = apart.came().expect("read").expect("a frame");
        apart.returns().expect("read");
        driver.sends(2);
        for _ in 0..2 {
            driver.sends_from(LARGER, if large { 60_000 } else { LONG });
        }
        apart.came().expect("read").expect("three frames");
        apart.passes(first).expect("given");
        assert_eq!(vhost.all(), [1]);
        assert!(!apart.owes());
        let (position, _) = apart.ends(vhost.queue.next_avail()).expect("ended");
        assert_eq!(position, at(1), "none of the three was sent");
        assert_eq!(driver.takes_back().len(), 1);
    }
}

/// A machine that makes such frames for as long as its outlet is shut has
/// nobody asked about them.
#[test]
fn nobody_is_asked_about_a_frame_that_does_not_leave() {
    let memory = memory();
    let (mut driver, mut apart, _) = apart(&memory, 0, true);
    for _ in 0..1000 {
        driver.sends_from(LARGER, 0).expect("it has all back");
        let upto = apart.came().expect("read").expect("it came");
        assert!(!apart.asks(upto));
        apart.returns().expect("given back");
        assert_eq!(driver.takes_back().len(), 1);
    }
    driver.sends(1);
    let upto = apart.came().expect("read").expect("a frame");
    assert!(apart.asks(upto));
    driver.sends_from(LARGER, 0);
    let upto = apart.came().expect("read").expect("it came");
    assert!(!apart.asks(upto), "once for each");
}

/// Frames that no driver makes: the machine has each back, and none is sent.
#[test]
fn a_frame_that_no_network_carries_is_given_back_and_not_sent() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 0, true);
    let long = |long: u64| u32::try_from(long).expect("short");
    driver.sends(1);
    driver.sends_from(LARGER, long(SHORTEST - 1));
    driver.sends_from(LARGER, 0);
    driver.sends_from(LARGER, long(LONGEST + 1));
    driver.sends_from(LARGER, u32::MAX);
    // Of no memory at all, and with its end past it.
    driver.sends_from(0x40_0000, LONG);
    driver.sends_from(LARGER + 0x10_0000 - 32, LONG);
    driver.sends(2);
    let upto = apart.came().expect("read").expect("frames");
    assert_eq!(upto, 2, "only two of them leave");
    apart.returns().expect("read");
    assert_eq!(apart.position(), at(0), "in their turn");
    apart.passes(upto).expect("given");
    assert_eq!(vhost.sends(), Some(1));
    apart.returns().expect("given back");
    assert_eq!(apart.position(), at(7));
    assert_eq!(vhost.all(), [2]);
    apart.returns().expect("given back");
    assert_eq!(driver.takes_back().len(), usize::from(SIZE));

    // None of them alone holds anything up.
    driver.sends_from(LARGER, 0);
    apart.came().expect("read").expect("it came");
    assert!(apart.returns().is_ok());
    assert_eq!(driver.takes_back().len(), 1);
    driver.sends_from(LARGER, long(LONGEST));
    let upto = apart.came().expect("read").expect("the longest");
    apart.passes(upto).expect("given");
    assert_eq!(vhost.sends_bytes().map(|bytes| bytes.len()), Some(65_792));
}

/// More than there is room for, in frames of every length and of several parts:
/// each leaves whole and in order, whatever the machine does with its pages
/// once it has them back.
#[test]
fn what_finds_no_room_waits_in_the_machines_ring() {
    let memory = memory();
    let (mut driver, mut apart, mut vhost) = apart(&memory, 3, false);
    let mut seed = 1_u32;
    let mut drawn = |below: u32| {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (seed >> 8) % below
    };
    let (mut made, mut left) = (VecDeque::new(), VecDeque::new());
    let (mut sent, mut was_full) = (0_u64, 0);
    for round in 0..20_000_u32 {
        // Each place of the ring has pages of its own. A frame is given back
        // before vhost reads it, so the next one in its place is written over
        // it.
        while made.len() < 4_000
            && let Some(head) = driver.free.last().copied()
        {
            let long = match drawn(4) {
                0 => 26 + drawn(200),
                1 => 26 + drawn(20_000),
                _ => 50_000 + drawn(15_000),
            };
            let bytes: Vec<u8> = (0..long).map(|at| (at ^ drawn(256)) as u8).collect();
            let frame = LARGER + u64::from(head) * 0x1_0100;
            memory
                .write_slice(&bytes, GuestAddress(frame))
                .expect("room");
            made.push_back(bytes);
            driver.sends_from(frame, long);
        }
        apart.returns().expect("given back");
        match apart.came().expect("read") {
            Some(upto) => left.push_back(upto),
            None => was_full += 1,
        }
        driver.takes_back();
        if (round / 64) % 2 == 1
            && let Some(upto) = left.pop_front()
        {
            apart.passes(upto).expect("given");
        }
        while let Some(bytes) = vhost.sends_bytes() {
            let first = made.pop_front().expect("one that was made");
            assert!(bytes == first, "frame {sent} is another");
            sent += 1;
        }
    }
    assert!(sent > 5_000, "only {sent} were sent");
    assert!(was_full > 1_000, "there was always room: {was_full}");
}

/// An event that is there until it is taken, as an eventfd is.
#[derive(Default)]
struct Event(Mutex<bool>, Condvar);

impl Event {
    fn is(&self) {
        *self.0.lock().expect("not poisoned") = true;
        self.1.notify_all();
    }

    /// Waits for it and takes it. Whether it came.
    fn waits(&self) -> bool {
        let there = self.0.lock().expect("not poisoned");
        let waited = self.1.wait_timeout_while(there, SOON, |there| !*there);
        let (mut there, _) = waited.expect("not poisoned");
        std::mem::take(&mut there)
    }
}

/// The machine, the vmm, the word that frames may leave and vhost each on a
/// thread of its own, and each woken only as the real one is. Were one wake-up
/// missed all would stand still. Each frame is sent once, in order, and none
/// before its word.
fn many_frames(tells_when: bool) {
    const MANY: u64 = 200_000;
    let memory = memory();
    let (mut driver, apart, mut vhost) = apart(&memory, u16::MAX - 100, tells_when);
    let apart = Mutex::new(apart);
    let (kicked, freed, wakes, sent) = <(Event, Event, Event, Event)>::default();
    // Up to where the word is out.
    let may = AtomicU16::new(0);
    let is_over = AtomicBool::new(false);
    let over = || is_over.load(SeqCst);
    let (asks, asked) = mpsc::channel::<u16>();
    thread::scope(|scope| {
        let (may, wakes, apart) = (&may, &wakes, &apart);
        let (kicked, freed, over) = (&kicked, &freed, &over);
        scope.spawn(move || {
            loop {
                loop {
                    let mut apart = apart.lock().expect("not poisoned");
                    if apart.returns().expect("given back") {
                        freed.is();
                    }
                    let Some(upto) = apart.came().expect("read") else {
                        break;
                    };
                    asks.send(upto).expect("asked");
                }
                // One event for both, as one poll waits for either.
                if !kicked.waits() {
                    assert!(over(), "the vmm was not woken");
                }
                if over() {
                    return;
                }
            }
        });
        scope.spawn(move || {
            let mut late = None;
            for (count, upto) in asked.iter().enumerate() {
                may.store(upto, SeqCst);
                if count % 7 == 0 {
                    thread::yield_now();
                }
                let mut apart = apart.lock().expect("not poisoned");
                if apart.passes(upto).expect("given") {
                    wakes.is();
                }
                if let Some(late) = late.replace(upto) {
                    assert!(!apart.passes(late).expect("nothing"));
                }
            }
        });
        scope.spawn(|| {
            let mut next = 0;
            while next < MANY {
                let notification = vhost.queue.disable_notification(&vhost.memory);
                notification.expect("said");
                let mut any = false;
                while let Some(number) = vhost.sends() {
                    assert_eq!(number, next);
                    next += 1;
                    any = true;
                    let ahead = Wrapping(may.load(SeqCst)) - Wrapping(vhost.queue.next_avail());
                    assert!(ahead.0 <= SIZE, "it was sent before its word");
                }
                if any {
                    sent.is();
                    kicked.is();
                }
                let more = vhost.queue.enable_notification(&vhost.memory);
                if !more.expect("said") && next < MANY {
                    assert!(wakes.waits(), "vhost was not woken at {next}");
                }
            }
        });
        let mut back = 0;
        let mut next = 0;
        while back < MANY {
            while next < MANY
                && let Some(kicks) = driver.sends(next)
            {
                next += 1;
                if kicks {
                    kicked.is();
                }
            }
            let came = driver.takes_back().len() as u64;
            back += came;
            if came == 0 && !driver.wants_word() {
                assert!(freed.waits(), "the machine was not woken at {back}");
            }
        }
        assert_eq!(driver.free.len(), usize::from(SIZE));
        is_over.store(true, SeqCst);
        kicked.is();
    });
}

#[test]
fn many_frames_leave_once_each_with_a_driver_that_says_when_to_tell_it() {
    many_frames(true);
}

#[test]
fn many_frames_leave_once_each_with_a_driver_that_does_not() {
    many_frames(false);
}
