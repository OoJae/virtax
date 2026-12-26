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
const SOON: Duration = Duration::from_secs(20);

fn memory() -> GuestMemoryMmap {
    let ranges = [
        (GuestAddress(0), 0x20000),
        // As a machine has it above the hole for its devices.
        (GuestAddress(1 << 32), 0x4000),
    ];
    GuestMemoryMmap::from_ranges(&ranges).expect("memory")
}

fn read<T: vm_memory::ByteValued>(memory: &GuestMemoryMmap, at: u64) -> T {
    memory.read_obj(GuestAddress(at)).expect("read")
}

fn queue_at(next: u16, tells_when: bool) -> Queue {
    let mut queue = Queue::new(SIZE).expect("a size");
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
    tells_when: bool,
}

impl Driver {
    fn new(memory: &GuestMemoryMmap, at: u16, tells_when: bool) -> Self {
        for place in 0..SIZE {
            let descriptor = GuestAddress(TABLE + 16 * u64::from(place));
            let frame = FRAMES + u64::from(place) * 0x100;
            memory.write_obj(frame, descriptor).expect("written");
            let long = descriptor.unchecked_add(8);
            memory.write_obj(LONG, long).expect("written");
            memory
                .write_obj(0_u32, descriptor.unchecked_add(12))
                .expect("written");
        }
        for ring in [READY_AT, USED_AT] {
            memory.write_obj(at, GuestAddress(ring + 2)).expect("set");
        }
        Self {
            memory: memory.clone(),
            made: Wrapping(at),
            back: Wrapping(at),
            free: (0..SIZE).collect(),
            tells_when,
        }
    }

    /// Makes a frame that holds `number` ready. Whether it kicks the device,
    /// none if no place is free.
    fn sends(&mut self, number: u64) -> Option<bool> {
        let head = self.free.pop()?;
        let frame = GuestAddress(FRAMES + u64::from(head) * 0x100);
        self.memory.write_obj(number, frame).expect("written");
        let entry = READY_AT + 4 + 2 * u64::from(self.made.0 % SIZE);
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
        let event = USED_AT + 4 + 8 * u64::from(SIZE);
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
            let entry = USED_AT + 4 + 8 * u64::from(self.back.0 % SIZE);
            back.push(u16::try_from(read::<u32>(&self.memory, entry)).expect("a place"));
            self.back += 1;
        }
        self.free.extend(&back);
        back
    }

    /// Has the device tell it of the next frame that was sent. Whether there is
    /// one already.
    fn wants_word(&mut self) -> bool {
        let event = GuestAddress(READY_AT + 4 + 2 * u64::from(SIZE));
        self.memory
            .store(self.back.0, event, Ordering::Relaxed)
            .expect("stored");
        fence(SeqCst);
        let index = GuestAddress(USED_AT + 2);
        let index: u16 = self.memory.load(index, Ordering::Relaxed).expect("read");
        index != self.back.0
    }
}

/// The host's vhost, which knows only the rings it is given.
struct Vhost {
    memory: GuestMemoryMmap,
    queue: Queue,
}

impl Vhost {
    fn of(own: &Own, base: u16) -> Self {
        let mut queue = Queue::new(own.most).expect("a size");
        queue.set_size(SIZE);
        let halves = |at: u64| (Some(at as u32), Some((at >> 32) as u32));
        let (low, high) = halves(TABLE);
        queue.set_desc_table_address(low, high);
        let (low, high) = halves(own.ready());
        queue.set_avail_ring_address(low, high);
        let (low, high) = halves(own.used());
        queue.set_used_ring_address(low, high);
        queue.set_next_avail(base);
        let memory = GuestMemoryMmap::clone(own.memory());
        let used = queue.used_idx(&memory, Ordering::Acquire).expect("read");
        queue.set_next_used(used.0);
        queue.set_ready(true);
        assert!(queue.is_valid(&memory));
        Self { memory, queue }
    }

    /// Sends one frame: what it held.
    fn sends(&mut self) -> Option<u64> {
        let mut chain = self.queue.pop_descriptor_chain(&self.memory)?;
        let head = chain.head_index();
        let frame = chain.next().expect("a part");
        assert_eq!(frame.len(), LONG);
        let number = self.memory.read_obj(frame.addr()).expect("read");
        self.queue.add_used(&self.memory, head, 0).expect("used");
        Some(number)
    }

    fn all(&mut self) -> Vec<u64> {
        std::iter::from_fn(|| self.sends()).collect()
    }
}

fn apart(memory: &GuestMemoryMmap, at: u16, tells_when: bool) -> (Driver, Apart, Vhost) {
    let driver = Driver::new(memory, at, tells_when);
    let own = Own::new(memory, 256).expect("rings");
    let apart = Apart::new(queue_at(at, tells_when), memory.clone(), own).expect("apart");
    let vhost = Vhost::of(apart.own(), at);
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
        assert_eq!(first, at.wrapping_add(2));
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
    assert_eq!(seen, [0, 1, 2]);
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
    before.passes(1).expect("given");
    assert_eq!((vhost.sends(), vhost.sends()), (Some(0), Some(1)));
    let (position, own) = before.ends(vhost.queue.next_avail()).expect("ended");
    let settled = Position {
        next_avail: 0,
        next_used: 0,
    };
    assert_eq!(position, settled, "one was given to vhost and not taken");
    assert_eq!(driver.takes_back(), [7, 6]);

    let queue = queue_at(position.next_avail, true);
    let mut after = Apart::new(queue, memory.clone(), own).expect("apart");
    let mut vhost = Vhost::of(after.own(), position.next_avail);
    assert_eq!(vhost.all(), [0; 0], "the rings begin empty");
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
    let may = AtomicU16::new(u16::MAX - 100);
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
