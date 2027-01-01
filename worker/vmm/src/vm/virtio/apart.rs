//! A transmit queue whose frames the host's vhost sends once it may.
//!
//! vhost sends whatever the ring it is given says is available. So that a
//! frame waits for a yes of the machine's standby, vhost is given a ring of the
//! vmm's own ([`Own`]) in place of the machine's. Each frame is copied into the
//! memory behind that ring as it is taken up, and vhost is told of it once it
//! may leave.
//!
//! It is copied because the machine may write to its pages while the frame
//! waits: one that sends a file sends the file's own pages. What vhost read
//! from there later on could be newer than anything the standby has. So what
//! leaves is what the machine handed over, and vhost never sees its memory.
//!
//! With a copy here the machine can have a frame back before it has left, as
//! from a network card that took it in. A sender that waits for that before it
//! hands over more is not kept to what fits between two yeses then. Should the
//! machine go on at its standby before such a frame left, the frame is lost, as
//! one on a network may be, and the sender sends it again. A small frame is
//! given back only once it was sent: it is most of an answer, and a queue
//! elsewhere sends it again at once ([`Apart::position`]).
//!
//! The machine sees one device as any other, and vhost a driver as any other.

use std::collections::VecDeque;
use std::num::Wrapping;
use std::sync::Arc;
use std::sync::atomic::{Ordering, fence};

use virtio_queue::desc::split::Descriptor;
use virtio_queue::{Error, Queue, QueueT};
use vm_memory::{Address, Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap, VolatileSlice};

use super::{Position, ring};

/// How many frames there are room for here.
pub const PLACES: u16 = 1024;
/// How many bytes of them.
const ROOM: u64 = 2 << 20;
/// The longest frame a driver makes: 64 KiB with what is before it, and the
/// header of this device. One that is longer is not sent.
const LONGEST: u64 = (64 << 10) + 256;
/// The shortest one: that header, and the addresses and the kind of a frame.
const SHORTEST: u64 = 12 + 14;
/// A frame longer than this is one of many. It is given back to the machine as
/// it is taken up, with all that came before it.
const LARGE: u64 = 2 << 10;
/// So are the frames that wait once they are longer together than this.
const WAITS_AT_MOST: u64 = 64 << 10;
/// How much is taken up at once, with the queue held meanwhile.
const AT_ONCE: u64 = 256 << 10;

/// Where each part is in the memory vhost is shown.
const TABLE: GuestAddress = GuestAddress(0x1000);
const READY: GuestAddress = GuestAddress(0x5000);
const USED: GuestAddress = GuestAddress(0x6000);
const FRAMES: GuestAddress = GuestAddress(0x9000);
const END: u64 = FRAMES.0 + ROOM;
/// Both rings begin with two bytes of flags and two of the index.
const INDEX: u64 = 2;
const ENTRIES: u64 = 4;
const _: () = {
    let places = PLACES as u64;
    assert!(TABLE.0 + 16 * places <= READY.0);
    // Each with room for the event index after its entries, which nobody here
    // uses.
    assert!(READY.0 + ENTRIES + 2 * places + 2 <= USED.0);
    assert!(USED.0 + ENTRIES + 8 * places + 2 <= FRAMES.0);
};
/// What a device sets in its used ring while it needs no kick.
const NO_KICK: u16 = 1;

/// The ring vhost is given, and room for the frames in it.
pub struct Own {
    /// All of the memory that vhost is shown.
    memory: Arc<GuestMemoryMmap>,
}

impl Own {
    pub fn new() -> anyhow::Result<Self> {
        let long = usize::try_from(END - TABLE.0)?;
        let memory = GuestMemoryMmap::from_ranges(&[(TABLE, long)])?;
        // The frame in each place is always that of one descriptor.
        for place in 0..PLACES {
            let at = READY.unchecked_add(ENTRIES + 2 * u64::from(place));
            memory.write_obj(place.to_le(), at)?;
        }
        Ok(Self {
            memory: Arc::new(memory),
        })
    }

    pub fn memory(&self) -> &Arc<GuestMemoryMmap> {
        &self.memory
    }

    pub fn table(&self) -> u64 {
        TABLE.0
    }

    pub fn used(&self) -> u64 {
        USED.0
    }

    pub fn ready(&self) -> u64 {
        READY.0
    }

    /// Both rings empty, with 0 as the next entry of each.
    fn empties(&self) -> Result<(), Error> {
        for ring in [USED, READY] {
            // No flags. In the ready ring that asks for word of all that was
            // sent: the machine's own ring says whether it wants to know.
            self.write(0, ring, Ordering::Relaxed)?;
            self.write(0, ring.unchecked_add(INDEX), Ordering::Release)?;
        }
        Ok(())
    }

    fn write(&self, value: u16, at: GuestAddress, order: Ordering) -> Result<(), Error> {
        let stored = self.memory.store(value.to_le(), at, order);
        stored.map_err(Error::GuestMemory)
    }

    fn read(&self, at: GuestAddress, order: Ordering) -> Result<u16, Error> {
        let read = self.memory.load::<u16>(at, order);
        read.map(u16::from_le).map_err(Error::GuestMemory)
    }

    /// The bytes from `at` of the room for frames on.
    fn room(&self, at: u64, long: usize) -> Option<VolatileSlice<'_>> {
        let at = FRAMES.unchecked_add(at);
        self.memory.get_slice(at, long).ok()
    }
}

/// A frame that was taken up, until vhost has sent it and the machine has it
/// back.
#[derive(Clone, Copy)]
struct Frame {
    /// The descriptor of the machine it began with.
    head: u16,
    long: u64,
    /// Where its bytes end, of all that there was ever room made for.
    end: u64,
    /// It has a place in the ring vhost is given. One that no network could
    /// carry has none.
    leaves: bool,
}

/// A transmit queue of the machine and the ring vhost is given for it.
pub struct Apart {
    /// The machine's. Its next available entry is the one after the last frame
    /// taken up here, whether or not that has left.
    queue: Queue,
    memory: GuestMemoryMmap,
    own: Own,
    /// Taken up, and not both sent and given back. Those that were given back
    /// come first, and so do those that were sent.
    frames: VecDeque<Frame>,
    /// How many of them the machine has back already.
    early: usize,
    /// How many of them it may have back.
    due: usize,
    /// How long the others are together.
    waits: u64,
    /// Up to where room was made, and up to where it is free again.
    filled: u64,
    freed: u64,
    /// In the ring vhost is given: up to where frames are, up to where vhost
    /// was told of them, and up to where it sent them.
    put: Wrapping<u16>,
    passed: Wrapping<u16>,
    sent: Wrapping<u16>,
    /// Up to where somebody was asked whether they may leave.
    asked: Wrapping<u16>,
    /// In the machine's ring: up to where it was given its frames back.
    returned: Wrapping<u16>,
    /// The parts of the frame that is taken up.
    parts: Vec<(GuestAddress, usize)>,
}

impl Apart {
    /// `queue` of the machine with `memory` goes on from where it is, and vhost
    /// begins with the first place of `own`.
    pub fn new(queue: Queue, memory: GuestMemoryMmap, own: Own) -> Result<Self, Error> {
        own.empties()?;
        Ok(Self {
            returned: Wrapping(queue.next_avail()),
            queue,
            memory,
            own,
            frames: VecDeque::new(),
            early: 0,
            due: 0,
            waits: 0,
            filled: 0,
            freed: 0,
            put: Wrapping(0),
            passed: Wrapping(0),
            sent: Wrapping(0),
            asked: Wrapping(0),
            parts: Vec::new(),
        })
    }

    pub fn own(&self) -> &Own {
        &self.own
    }

    /// Takes up frames that the machine made ready: up to where there are some
    /// for [`Apart::passes`] then. None once there are no more, and from then on
    /// the machine kicks for the next one and not before; or once there is no
    /// room, until vhost has sent some of them.
    pub fn came(&mut self) -> Result<Option<u16>, Error> {
        loop {
            if !self.queue.ready() {
                return Ok(None);
            }
            let ready = self.queue.avail_idx(&self.memory, Ordering::Acquire)?;
            let size = Wrapping(self.queue.size());
            let taken = Wrapping(self.queue.next_avail());
            // A ring whose index goes back says more as well: nearly a whole
            // round of it.
            if ready - Wrapping(self.queue.next_used()) > size || ready - taken > size {
                ring::wrong(
                    &mut self.queue,
                    "its ring says more frames wait than it holds",
                );
                return Ok(None);
            }
            if ready != taken {
                return Ok(self.takes()?.then_some(self.put.0));
            }
            if !self.queue.enable_notification(&self.memory)? {
                return Ok(None);
            }
        }
    }

    /// Whether nobody was asked yet if the frames up to `upto` may leave, as
    /// [`Apart::came`] said: what asks does so once for each. What no network
    /// carries comes as well, and a machine can make that without end.
    pub fn asks(&mut self, upto: u16) -> bool {
        std::mem::replace(&mut self.asked, Wrapping(upto)) != Wrapping(upto)
    }

    /// Takes up what is ready, as far as there is room and not too much of it at
    /// once. Whether that was any.
    fn takes(&mut self) -> Result<bool, Error> {
        let (mut any, mut long) = (false, 0);
        while long < AT_ONCE && self.frames.len() < usize::from(PLACES) {
            let Some(chain) = self.queue.pop_descriptor_chain(&self.memory) else {
                break;
            };
            let head = chain.head_index();
            if head >= self.queue.size() {
                ring::wrong(&mut self.queue, "a frame begins outside its table");
                break;
            }
            self.parts.clear();
            let mut bytes = 0;
            for part in chain.readable() {
                bytes += u64::from(part.len());
                if bytes > LONGEST {
                    break;
                }
                self.parts.push((part.addr(), part.len() as usize));
            }
            let mut frame = Frame {
                head,
                long: 0,
                end: self.filled,
                leaves: false,
            };
            if (SHORTEST..=LONGEST).contains(&bytes) {
                let Some(at) = self.room_for(bytes) else {
                    // It is looked at again once vhost has sent some.
                    let taken = Wrapping(self.queue.next_avail()) - Wrapping(1);
                    self.queue.set_next_avail(taken.0);
                    break;
                };
                if self.copies_to(at % ROOM) {
                    frame.long = bytes;
                    frame.end = at + bytes;
                    frame.leaves = true;
                    self.filled = frame.end;
                    self.puts(at % ROOM, bytes)?;
                }
            }
            self.frames.push_back(frame);
            self.waits += frame.long;
            if frame.long > LARGE || self.waits > WAITS_AT_MOST {
                self.due = self.frames.len();
                self.waits = 0;
            }
            long += frame.long;
            any = true;
        }
        Ok(any)
    }

    /// Where a frame that is so long goes, of all that there was ever room made
    /// for: in one piece, and not over what vhost has not sent yet.
    fn room_for(&self, long: u64) -> Option<u64> {
        let left = ROOM - self.filled % ROOM;
        let at = match left < long {
            true => self.filled + left,
            false => self.filled,
        };
        (at + long - self.freed <= ROOM).then_some(at)
    }

    /// Copies the parts of a frame from the machine's memory to the room for
    /// frames from `at` on. Whether the machine has such memory.
    fn copies_to(&self, mut at: u64) -> bool {
        for (from, long) in &self.parts {
            for part in self.memory.get_slices(*from, *long) {
                let Ok(part) = part else {
                    return false;
                };
                let Some(room) = self.own.room(at, part.len()) else {
                    return false;
                };
                part.copy_to_volatile_slice(room);
                at += part.len() as u64;
            }
        }
        true
    }

    /// Describes a frame in its place, which vhost is not told of yet.
    fn puts(&mut self, at: u64, long: u64) -> Result<(), Error> {
        let place = TABLE.unchecked_add(16 * u64::from(self.put.0 % PLACES));
        let at = FRAMES.unchecked_add(at);
        let long = u32::try_from(long).map_err(|_| Error::InvalidChain)?;
        let descriptor = Descriptor::new(at.0, long, 0, 0);
        let put = self.own.memory.write_obj(descriptor, place);
        put.map_err(Error::GuestMemory)?;
        self.put += 1;
        Ok(())
    }

    /// The frames up to `upto` may leave: tells vhost of them. Whether vhost is
    /// to be kicked. What it was told of already it is not told again, so it
    /// does no harm when two threads come here in the wrong order.
    pub fn passes(&mut self, upto: u16) -> Result<bool, Error> {
        let more = Wrapping(upto) - self.passed;
        if more.0 == 0 || more > self.put - self.passed {
            return Ok(false);
        }
        self.passed = Wrapping(upto);
        // Only now are they there for vhost, which may be looking already.
        let index = READY.unchecked_add(INDEX);
        self.own.write(upto, index, Ordering::Release)?;
        // vhost says that it needs a kick and then looks once more, so either
        // it sees them or this sees what it said.
        fence(Ordering::SeqCst);
        let says = self.own.read(USED, Ordering::Relaxed)?;
        Ok(says & NO_KICK == 0)
    }

    /// Up to where vhost has sent the frames. It sends and says so in order.
    fn until(&self) -> Result<Wrapping<u16>, Error> {
        let sent = USED.unchecked_add(INDEX);
        self.own.read(sent, Ordering::Acquire).map(Wrapping)
    }

    /// Gives the machine back what vhost has sent, and what it may have back
    /// before that. Whether the machine wants to be told.
    pub fn returns(&mut self) -> Result<bool, Error> {
        let sent = self.until()?;
        self.returns_until(sent)
    }

    fn returns_until(&mut self, sent: Wrapping<u16>) -> Result<bool, Error> {
        let before = self.returned;
        while let Some(frame) = self.frames.front().copied() {
            if frame.leaves {
                if self.sent == sent {
                    break;
                }
                self.sent += 1;
            }
            if self.early == 0 {
                self.gives_back(frame)?;
            }
            self.early -= 1;
            self.due = self.due.saturating_sub(1);
            self.freed = frame.end;
            self.frames.pop_front();
        }
        if self.frames.is_empty() {
            // A queue that is mostly empty uses the first pages alone.
            (self.filled, self.freed) = (0, 0);
        }
        while self.early < self.due
            && let Some(frame) = self.frames.get(self.early).copied()
        {
            self.gives_back(frame)?;
        }
        if self.returned == before {
            return Ok(false);
        }
        self.queue.needs_notification(&self.memory)
    }

    fn gives_back(&mut self, frame: Frame) -> Result<(), Error> {
        self.queue.add_used(&self.memory, frame.head, 0)?;
        self.returned += 1;
        if self.early == self.due {
            self.waits -= frame.long;
        }
        self.early += 1;
        Ok(())
    }

    /// Whether vhost has yet to send some that the machine has back: nobody
    /// would send those again.
    pub fn owes(&self) -> bool {
        let sent = self.until().unwrap_or(self.sent);
        let early = self.frames.iter().take(self.early);
        let owed = early.filter(|frame| frame.leaves).count();
        owed > usize::from((sent - self.sent).0)
    }

    /// Where a queue elsewhere would go on from now: at the first frame that the
    /// machine was not given back. vhost may have sent some of those already;
    /// they would be sent twice then, as a network may do with any frame.
    pub fn position(&self) -> Position {
        Position {
            next_avail: self.returned.0,
            next_used: self.queue.next_used(),
        }
    }

    /// vhost has stopped, and `next` is the first place it did not take: where
    /// the machine's queue goes on from, and the ring for the next one. What was
    /// not given back waits in the machine's ring from now on.
    pub fn ends(mut self, next: u16) -> Result<(Position, Own), Error> {
        // What the machine only may have back stays there too: vhost took none
        // of it, and nobody else would send it.
        self.due = self.early;
        self.waits = self
            .frames
            .iter()
            .skip(self.early)
            .map(|its| its.long)
            .sum();
        self.returns_until(Wrapping(next))?;
        Ok((self.position(), self.own))
    }
}

#[cfg(test)]
#[path = "apart_tests.rs"]
mod tests;
