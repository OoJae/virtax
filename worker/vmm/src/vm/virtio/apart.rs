//! A transmit queue whose frames the host's vhost sends once it may.
//!
//! vhost sends whatever the ring it is given says is available. So that a
//! frame waits for a yes of the machine's standby, vhost is given rings of the
//! vmm's own ([`Own`]) in place of the machine's, and the vmm copies an entry
//! into them once its frame may leave. An entry is two bytes: the descriptors
//! and the frames stay where the machine put them, and vhost reads them there.
//! What vhost has sent goes back into the machine's own ring the same way.
//!
//! The machine sees one device as any other, and vhost a driver as any other.

use std::num::Wrapping;
use std::sync::Arc;
use std::sync::atomic::{Ordering, fence};

use virtio_queue::{Error, Queue, QueueT};
use vm_memory::{
    Address, Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion,
    GuestRegionMmap, MmapRegion,
};

use super::{Position, ring};

const PAGE: u64 = 4096;
/// Both rings begin with two bytes of flags and two of the index.
const INDEX: u64 = 2;
const ENTRIES: u64 = 4;
/// An entry of the available ring: the first descriptor of a frame.
const READY: u64 = 2;
/// One of the used ring: that descriptor again, and how much was written.
const USED: u64 = 8;
/// What a device sets in its used ring while it needs no kick.
const NO_KICK: u16 = 1;

/// The rings vhost is given.
pub struct Own {
    /// The machine's memory with a region for these rings behind it, so that
    /// their addresses are looked up as those of a driver's rings are. vhost is
    /// told of the machine's memory alone: a descriptor of the machine that
    /// names an address here names nothing.
    memory: Arc<GuestMemoryMmap>,
    used: GuestAddress,
    ready: GuestAddress,
    most: u16,
}

impl Own {
    /// Rings for a queue of the machine with `memory` of at most `most` places.
    pub fn new(memory: &GuestMemoryMmap, most: u16) -> anyhow::Result<Self> {
        let places = u64::from(most);
        // Each with room for the event index after its entries, which nobody
        // here uses.
        let used_long = ENTRIES + USED * places + 2;
        let ready_at = used_long.next_multiple_of(READY);
        let long = (ready_at + ENTRIES + READY * places + 2).next_multiple_of(PAGE);
        let last = memory.iter().map(|region| region.last_addr().0).max();
        let start = last
            .unwrap_or_default()
            .checked_next_multiple_of(PAGE)
            .and_then(|start| start.checked_add(PAGE))
            .map(GuestAddress);
        let region = MmapRegion::new(usize::try_from(long)?)?;
        let region = start.and_then(|start| GuestRegionMmap::new(region, start));
        let (Some(start), Some(region)) = (start, region) else {
            anyhow::bail!("no address is left behind the machine's memory");
        };
        Ok(Self {
            memory: Arc::new(memory.insert_region(Arc::new(region))?),
            used: start,
            ready: start.unchecked_add(ready_at),
            most,
        })
    }

    /// The machine's memory and these rings, to look addresses up in.
    pub fn memory(&self) -> &Arc<GuestMemoryMmap> {
        &self.memory
    }

    pub fn used(&self) -> u64 {
        self.used.0
    }

    pub fn ready(&self) -> u64 {
        self.ready.0
    }

    fn at(ring: GuestAddress, entry: u64, index: Wrapping<u16>, size: u16) -> GuestAddress {
        ring.unchecked_add(ENTRIES + entry * u64::from(index.0 % size))
    }

    /// Both rings empty, with `index` as the next entry of each.
    fn empties(&self, index: u16) -> Result<(), Error> {
        for ring in [self.used, self.ready] {
            // No flags. In the ready ring that asks for word of all that was
            // sent: the machine's own ring says whether it wants to know.
            self.write(0, ring, Ordering::Relaxed)?;
            self.write(index, ring.unchecked_add(INDEX), Ordering::Release)?;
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
}

/// A transmit queue of the machine and the rings vhost is given for it.
pub struct Apart {
    /// The machine's. Its next available entry is the one after the last frame
    /// seen here, whether or not that has left.
    queue: Queue,
    memory: GuestMemoryMmap,
    own: Own,
    /// Up to where vhost was given the frames.
    passed: Wrapping<u16>,
    /// Up to where the machine was given back what vhost has sent.
    returned: Wrapping<u16>,
}

impl Apart {
    /// `queue` of the machine with `memory` goes on from where it is, and
    /// vhost with `own` from the same place.
    pub fn new(queue: Queue, memory: GuestMemoryMmap, own: Own) -> anyhow::Result<Self> {
        anyhow::ensure!(
            queue.size() <= own.most,
            "a queue has more places than its rings here"
        );
        let next = queue.next_avail();
        own.empties(next)?;
        Ok(Self {
            queue,
            memory,
            own,
            passed: Wrapping(next),
            returned: Wrapping(next),
        })
    }

    pub fn own(&self) -> &Own {
        &self.own
    }

    /// Up to where there are frames, if there are any that were not seen here
    /// before. None once there are none: from then on the machine kicks for the
    /// next one, and not before.
    pub fn came(&mut self) -> Result<Option<u16>, Error> {
        loop {
            if !self.queue.ready() {
                return Ok(None);
            }
            let ready = self.queue.avail_idx(&self.memory, Ordering::Acquire)?;
            if ready - Wrapping(self.queue.next_used()) > Wrapping(self.queue.size()) {
                ring::wrong(
                    &mut self.queue,
                    "its ring says more frames wait than it holds",
                );
                return Ok(None);
            }
            if ready.0 != self.queue.next_avail() {
                self.queue.set_next_avail(ready.0);
                return Ok(Some(ready.0));
            }
            if !self.queue.enable_notification(&self.memory)? {
                return Ok(None);
            }
        }
    }

    /// The frames up to `upto` may leave: gives them to vhost. Whether vhost is
    /// to be kicked. What was given already is not given again, so it does no
    /// harm when two threads come here in the wrong order.
    pub fn passes(&mut self, upto: u16) -> Result<bool, Error> {
        let size = self.queue.size();
        let more = Wrapping(upto) - self.passed;
        if more.0 == 0 || more.0 > size {
            return Ok(false);
        }
        let ready = GuestAddress(self.queue.avail_ring());
        while self.passed.0 != upto {
            let from = Own::at(ready, READY, self.passed, size);
            let head = self.memory.load::<u16>(from, Ordering::Relaxed);
            let head = head.map(u16::from_le).map_err(Error::GuestMemory)?;
            let to = Own::at(self.own.ready, READY, self.passed, size);
            self.own.write(head, to, Ordering::Relaxed)?;
            self.passed += 1;
        }
        // Only now are they there for vhost, which may be looking already.
        let index = self.own.ready.unchecked_add(INDEX);
        self.own.write(upto, index, Ordering::Release)?;
        // vhost says that it needs a kick and then looks once more, so either
        // it sees them or this sees what it said.
        fence(Ordering::SeqCst);
        let says = self.own.read(self.own.used, Ordering::Relaxed)?;
        Ok(says & NO_KICK == 0)
    }

    /// Gives the machine back what vhost has sent. Whether the machine wants to
    /// be told.
    pub fn returns(&mut self) -> Result<bool, Error> {
        let size = self.queue.size();
        let sent = self.own.used.unchecked_add(INDEX);
        let sent = Wrapping(self.own.read(sent, Ordering::Acquire)?);
        if sent == self.returned {
            return Ok(false);
        }
        while self.returned != sent {
            let at = Own::at(self.own.used, USED, self.returned, size);
            let [head, long] = self.own.memory.read_obj(at).map_err(Error::GuestMemory)?;
            let head = u16::try_from(u32::from_le(head));
            let head = head.map_err(|_| Error::InvalidDescriptorIndex)?;
            self.queue
                .add_used(&self.memory, head, u32::from_le(long))?;
            self.returned += 1;
        }
        self.queue.needs_notification(&self.memory)
    }

    /// Where a queue elsewhere would go on from now: at the first frame that the
    /// machine was not given back. vhost may have sent some of those already;
    /// they would be sent twice then, as a network may do with any frame, and
    /// none is lost.
    pub fn position(&self) -> Position {
        Position {
            next_avail: self.returned.0,
            next_used: self.queue.next_used(),
        }
    }

    /// vhost has stopped, and `next` is the first frame it did not take: where
    /// the machine's queue goes on from, and the rings for the next one. What
    /// waits here waits in the machine's ring from now on.
    pub fn ends(mut self, next: u16) -> Result<(Position, Own), Error> {
        self.returns()?;
        let position = Position {
            next_avail: next,
            next_used: self.queue.next_used(),
        };
        Ok((position, self.own))
    }
}

#[cfg(test)]
#[path = "apart_tests.rs"]
mod tests;
