//! The guest of a bench machine, as its vmm and its driver would be: it
//! writes its disk through the vhost-user socket of whichever storage server
//! serves it, keeps what it wrote and what it was told is safe, and reads it
//! back. Adapted from the storage server's own carry test.

use std::collections::BTreeMap;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;

use vhost::vhost_user::message::VhostUserProtocolFeatures;
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use vm_memory::mmap::MmapRegion;
use vm_memory::{Bytes as _, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap};
use vmm_sys_util::eventfd::EventFd;

use super::super::hibernation::PATIENCE;
use super::*;

const MEMORY: usize = 1 << 20;
/// Room in the ring for every request at once: three descriptors each.
const SIZE: u16 = 64;
/// How many writes the guest keeps in flight.
const DEPTH: u16 = 16;
const TABLE: u64 = 0x0;
const AVAILABLE: u64 = 0x1000;
const USED: u64 = 0x2000;
const BUFFERS: u64 = 0x10000;
const NEXT: u16 = 1;
const WRITE: u16 = 2;
const VERSION_1: u64 = 1 << 32;
const OUT: u32 = 1;
const IN: u32 = 0;
const FLUSH: u32 = 4;

fn memfd() -> File {
    // SAFETY: memfd_create takes a nul-terminated name and flags and returns a new descriptor.
    let fd = unsafe { libc::memfd_create(c"virtax-bench-guest".as_ptr(), 0) };
    assert!(fd >= 0);
    // SAFETY: the descriptor was just created and nothing else owns it.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(MEMORY as u64).expect("the memory is sized");
    file
}

/// The guest: its memory, which every session maps, its ring as a driver
/// keeps it, and what it wrote.
pub(super) struct Guest {
    file: File,
    memory: GuestMemoryMmap,
    user: u64,
    available: u16,
    used: u16,
    /// The requests in flight, by their chain's head: the write, or none for
    /// a read or a flush.
    in_flight: BTreeMap<u16, Option<u64>>,
    free: Vec<u16>,
    /// How many writes it handed over, and the last of each slot.
    pub(super) next_write: u64,
    last: Writes,
    /// The last write of each slot when a flush was last answered.
    pub(super) flushed: Writes,
    /// How many writes are answered.
    pub(super) answered: u64,
    /// The requests answered as failed: the write (none for a read or a
    /// flush) and the status.
    pub(super) failed: Vec<(Option<u64>, u8)>,
}

/// A session of the guest's disk with one storage server.
pub(super) struct Session {
    frontend: Frontend,
    kick: EventFd,
    call: EventFd,
    lasts: Lasts,
    within: Within,
}

impl Session {
    /// Whether the power of the host it is on was cut, or its vmm was killed.
    pub(super) fn is_over(&self) -> bool {
        self.lasts.is_over() || self.within.is_killed()
    }

    pub(super) fn within(&self) -> &Within {
        &self.within
    }
}

impl Guest {
    pub(super) fn new() -> Self {
        let file = memfd();
        let region = MmapRegion::from_file(
            FileOffset::new(file.try_clone().expect("a copy"), 0),
            MEMORY,
        )
        .expect("mapped");
        let user = region.as_ptr() as u64;
        let memory = GuestMemoryMmap::from_regions(vec![
            GuestRegionMmap::new(region, GuestAddress(0)).expect("a region"),
        ])
        .expect("the memory");
        Self {
            file,
            memory,
            user,
            available: 0,
            used: 0,
            in_flight: BTreeMap::new(),
            free: (0..DEPTH).map(|slot| slot * 3).collect(),
            next_write: 0,
            last: Writes::new(),
            flushed: Writes::new(),
            answered: 0,
            failed: Vec::new(),
        }
    }

    /// The guest of a machine started again from its disk alone, with nothing
    /// of its memory: it knows what was `flushed` before, and its first write
    /// is `next_write`.
    pub(super) fn started_again(flushed: Writes, next_write: u64) -> Self {
        Self {
            last: flushed.clone(),
            flushed,
            next_write,
            ..Self::new()
        }
    }

    /// Opens a session with the storage server whose vhost-user socket is
    /// `socket`, nothing in flight: its ring goes on from where the last
    /// session left it. None when the power there was cut meanwhile, or its vmm
    /// was killed.
    pub(super) fn connect(
        &mut self,
        socket: &Path,
        lasts: Lasts,
        within: Within,
    ) -> Option<Session> {
        assert!(
            self.in_flight.is_empty(),
            "nothing in flight across sessions"
        );
        let opened = self.open(socket);
        if lasts.is_over() || within.is_killed() {
            return None;
        }
        let (frontend, kick, call) =
            opened.unwrap_or_else(|error| panic!("no session at {}: {error}", socket.display()));
        Some(Session {
            frontend,
            kick,
            call,
            lasts,
            within,
        })
    }

    fn open(
        &mut self,
        socket: &Path,
    ) -> Result<(Frontend, EventFd, EventFd), Box<dyn std::error::Error>> {
        let mut frontend = Frontend::from_stream(UnixStream::connect(socket)?, 1);
        frontend.set_owner()?;
        let protocol = vhost::vhost_user::VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();
        frontend.get_features()?;
        frontend.set_features(VERSION_1 | protocol)?;
        frontend.get_protocol_features()?;
        frontend.set_protocol_features(
            VhostUserProtocolFeatures::CONFIG
                | VhostUserProtocolFeatures::MQ
                | VhostUserProtocolFeatures::INFLIGHT_SHMFD,
        )?;
        let (given, inflight) =
            frontend.get_inflight_fd(&vhost::vhost_user::message::VhostUserInflight {
                mmap_size: 0,
                mmap_offset: 0,
                num_queues: 1,
                queue_size: SIZE,
            })?;
        frontend.set_inflight_fd(&given, inflight.as_raw_fd())?;
        frontend.set_mem_table(&[VhostUserMemoryRegionInfo {
            guest_phys_addr: 0,
            memory_size: MEMORY as u64,
            userspace_addr: self.user,
            mmap_offset: 0,
            mmap_handle: self.file.as_raw_fd(),
        }])?;
        let call = EventFd::new(libc::EFD_NONBLOCK)?;
        let kick = EventFd::new(0)?;
        self.starts_queue(&mut frontend, &kick, &call)?;
        Ok((frontend, kick, call))
    }

    /// Has the storage server take requests from the ring, from where it is.
    fn starts_queue(
        &self,
        frontend: &mut Frontend,
        kick: &EventFd,
        call: &EventFd,
    ) -> Result<(), Box<dyn std::error::Error>> {
        frontend.set_vring_num(0, SIZE)?;
        frontend.set_vring_addr(
            0,
            &VringConfigData {
                queue_max_size: SIZE,
                queue_size: SIZE,
                flags: 0,
                desc_table_addr: self.user + TABLE,
                used_ring_addr: self.user + USED,
                avail_ring_addr: self.user + AVAILABLE,
                log_addr: None,
            },
        )?;
        frontend.set_vring_base(0, self.available)?;
        frontend.set_vring_call(0, call)?;
        frontend.set_vring_kick(0, kick)?;
        frontend.set_vring_enable(0, true)?;
        Ok(())
    }

    /// Has every request answered and the queue stop, as a vmm does for a cut:
    /// whether it did, or the session was over first.
    pub(super) fn stands_still(&mut self, session: &Session) -> bool {
        self.drain(session);
        let base = session.frontend.get_vring_base(0);
        let is_over = session.is_over();
        assert!(base.is_ok() || is_over, "the base: {base:?}");
        !is_over
    }

    /// Goes on in the same session after that.
    pub(super) fn goes_on(&mut self, session: &mut Session) {
        let Session {
            frontend,
            kick,
            call,
            ..
        } = session;
        let started = self
            .starts_queue(frontend, kick, call)
            .map_err(|error| error.to_string());
        assert!(
            started.is_ok() || session.is_over(),
            "the queue starts again: {started:?}"
        );
    }

    /// What its driver knows, with nothing in flight.
    pub(super) fn driver(&self) -> living::Driver {
        assert!(self.in_flight.is_empty(), "every request is answered");
        living::Driver {
            last: self.last.clone(),
            flushed: self.flushed.clone(),
            next_write: self.next_write,
        }
    }

    /// The machine goes on from where `driver` was. Its writes from then on have
    /// other numbers than those it made since, which nobody is to find.
    pub(super) fn goes_on_from(&mut self, driver: &living::Driver) {
        let ahead = self.next_write.saturating_sub(driver.next_write);
        *self = Self {
            last: driver.last.clone(),
            flushed: driver.flushed.clone(),
            next_write: driver.next_write + (ahead / SLOTS + 1) * SLOTS,
            answered: self.answered,
            ..Self::new()
        };
    }

    /// Ends `session` as a vmm stops its device for a save: every request in
    /// flight answered first. Whether it did: a vmm killed meanwhile does not.
    pub(super) fn disconnect(&mut self, session: Session) -> bool {
        self.drain(&session);
        let base = session.frontend.get_vring_base(0);
        let is_over = session.is_over();
        assert!(base.is_ok() || is_over, "the base: {base:?}");
        !is_over
    }

    /// The guest is gone with its memory and what was in flight, and its
    /// machine starts again from its disk. What it wrote is known to whoever
    /// watched it.
    pub(super) fn starts_again(&mut self) {
        *self = Self {
            last: std::mem::take(&mut self.last),
            flushed: std::mem::take(&mut self.flushed),
            next_write: self.next_write,
            answered: self.answered,
            ..Self::new()
        };
    }

    /// Reads every slot ever written, in the first session after such a start: the
    /// slots that hold something older than their last flushed write, or
    /// nothing that was ever written to them. What each holds is its last
    /// write from now on. None when the power is cut meanwhile.
    pub(super) fn take_stock(&mut self, session: &Session) -> Option<Vec<Lost>> {
        let mut lost = Vec::new();
        for slot in self.last.clone().into_keys() {
            let block = self.read(session, slot)?;
            let held = held_in(&block, slot).filter(|held| *held < self.next_write);
            let flushed = self.flushed.get(&slot).copied();
            if held < flushed || (held.is_none() && block != [0; 4096]) {
                lost.push((slot, flushed, held));
            }
            match held {
                Some(held) => self.last.insert(slot, held),
                None => self.last.remove(&slot),
            };
        }
        Some(lost)
    }

    fn descriptor(&self, index: u16, at: u64, len: u32, flags: u16, next: u16) {
        let base = TABLE + u64::from(index) * 16;
        let memory = &self.memory;
        memory.write_obj(at, GuestAddress(base)).expect("written");
        memory
            .write_obj(len, GuestAddress(base + 8))
            .expect("written");
        memory
            .write_obj(flags, GuestAddress(base + 12))
            .expect("written");
        memory
            .write_obj(next, GuestAddress(base + 14))
            .expect("written");
    }

    /// Writes the header of a request in chain `head` into the memory, and
    /// where it is.
    fn header(&self, head: u16, kind: u32, sector: u64) -> u64 {
        let header = BUFFERS + u64::from(head / 3) * 0x2000;
        let memory = &self.memory;
        memory
            .write_obj(kind, GuestAddress(header))
            .expect("written");
        memory
            .write_obj(0u32, GuestAddress(header + 4))
            .expect("written");
        memory
            .write_obj(sector, GuestAddress(header + 8))
            .expect("written");
        memory
            .write_obj(0xffu8, GuestAddress(header + 16))
            .expect("written");
        header
    }

    fn offer(&mut self, head: u16, what: Option<u64>) {
        self.memory
            .write_obj(
                head,
                GuestAddress(AVAILABLE + 4 + u64::from(self.available % SIZE) * 2),
            )
            .expect("written");
        self.available = self.available.wrapping_add(1);
        self.memory
            .write_obj(self.available, GuestAddress(AVAILABLE + 2))
            .expect("written");
        self.in_flight.insert(head, what);
    }

    /// Hands writes over until `DEPTH` are in flight or `until` writes in
    /// all are handed over, and kicks.
    pub(super) fn write_on(&mut self, session: &Session, until: u64) {
        self.reap();
        let mut any = false;
        while self.next_write < until
            && let Some(head) = self.free.pop()
        {
            let write = self.next_write;
            self.next_write += 1;
            let slot = write % SLOTS;
            self.last.insert(slot, write);
            let header = self.header(head, OUT, slot * 8);
            self.memory
                .write_slice(&block_of(write), GuestAddress(header + 0x1000))
                .expect("written");
            self.descriptor(head, header, 16, NEXT, head + 1);
            self.descriptor(head + 1, header + 0x1000, 4096, NEXT, head + 2);
            self.descriptor(head + 2, header + 16, 1, WRITE, 0);
            self.offer(head, Some(write));
            any = true;
        }
        if any {
            session.kick.write(1).expect("kicked");
        }
    }

    /// Waits until every request in flight is answered, or the power is cut, or
    /// the vmm is killed.
    pub(super) fn drain(&mut self, session: &Session) {
        let asked = std::time::Instant::now();
        session.kick.write(1).expect("kicked");
        while !self.in_flight.is_empty() && !session.is_over() {
            assert!(
                asked.elapsed() < PATIENCE,
                "the guest's requests are answered: {} in flight",
                self.in_flight.len()
            );
            std::thread::sleep(Duration::from_micros(200));
            self.reap();
        }
    }

    /// Flushes the disk once every write handed over is answered, as a program
    /// does that has something to keep.
    pub(super) fn flush(&mut self, session: &Session) {
        self.drain(session);
        let Some(head) = self.free.pop() else {
            return;
        };
        let header = self.header(head, FLUSH, 0);
        self.descriptor(head, header, 16, NEXT, head + 2);
        self.descriptor(head + 2, header + 16, 1, WRITE, 0);
        self.offer(head, None);
        self.drain(session);
        if self.in_flight.is_empty() && self.failed.is_empty() {
            self.flushed.clone_from(&self.last);
        }
    }

    /// What slot `slot` holds; none when the power is cut first.
    fn read(&mut self, session: &Session, slot: u64) -> Option<[u8; 4096]> {
        let head = self.free.pop()?;
        let header = self.header(head, IN, slot * 8);
        self.descriptor(head, header, 16, NEXT, head + 1);
        self.descriptor(head + 1, header + 0x1000, 4096, NEXT | WRITE, head + 2);
        self.descriptor(head + 2, header + 16, 1, WRITE, 0);
        self.offer(head, None);
        self.drain(session);
        let mut block = [0u8; 4096];
        self.memory
            .read_slice(&mut block, GuestAddress(header + 0x1000))
            .expect("read");
        self.in_flight.is_empty().then_some(block)
    }

    /// Reads back every slot written, nothing else in flight: the slots
    /// that do not hold their last write, each with the write it holds. None
    /// when the power is cut meanwhile.
    pub(super) fn read_back(&mut self, session: &Session) -> Option<Vec<(u64, u64, u64)>> {
        self.drain(session);
        let mut wrong = Vec::new();
        for (slot, write) in self.last.clone() {
            let block = self.read(session, slot)?;
            if block != block_of(write) {
                let holds = u64::from_le_bytes(block[..8].try_into().expect("eight bytes"));
                wrong.push((slot, write, holds));
            }
        }
        Some(wrong)
    }

    /// Reads what the used ring has answered since it last looked.
    fn reap(&mut self) {
        let used: u16 = self.memory.read_obj(GuestAddress(USED + 2)).expect("read");
        while self.used != used {
            let entry = USED + 4 + u64::from(self.used % SIZE) * 8;
            let head: u32 = self.memory.read_obj(GuestAddress(entry)).expect("read");
            let head = u16::try_from(head).expect("a head");
            let what = self
                .in_flight
                .remove(&head)
                .unwrap_or_else(|| panic!("an answer for head {head}, which is not in flight"));
            let header = BUFFERS + u64::from(head / 3) * 0x2000;
            let status: u8 = self
                .memory
                .read_obj(GuestAddress(header + 16))
                .expect("read");
            if status != 0 {
                self.failed.push((what, status));
            } else if what.is_some() {
                self.answered += 1;
            }
            self.free.push(head);
            self.used = self.used.wrapping_add(1);
        }
    }
}
