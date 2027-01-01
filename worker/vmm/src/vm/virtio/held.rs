//! Sends the frames of one transmit queue, each once the machine's outlet
//! lets it go ([`Outlet`]), through a vhost of its own that is given only what
//! may leave ([`Apart`]).
//!
//! One thread waits for the machine's frames and for what vhost has sent. A
//! frame that may leave is given to vhost by whoever hears that it may, so it
//! waits for no thread to wake but that one and vhost's own.

use std::fs::File;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use vhost::net::VhostNet;
use vhost::{VhostBackend, VringConfigData};
use virtio_queue::{Error, Queue};
use vm_memory::GuestMemoryMmap;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::apart::{Apart, Own, PLACES};
use super::net::{Device, made};
use super::ring::{Ending, Stop};
use super::{Active, Interrupt, Position, RING_EVENT_IDX};
use crate::outlet::Outlet;
use crate::vm::bus::lock;

/// vhost numbers a net's queues: the one it receives into, and this one.
const TRANSMIT: usize = 1;
/// How long a queue that stops waits for vhost to send what the machine has
/// back already, and how often it looks.
const SENDS_WITHIN: Duration = Duration::from_millis(20);
const LOOKS_EVERY: Duration = Duration::from_micros(200);

/// A vhost that has nothing to send, and the rings it is given.
pub struct Spare {
    vhost: Device,
    own: Own,
}

pub struct Held {
    vhost: Device,
    interrupt: Interrupt,
    outlet: Arc<Outlet>,
    shared: Arc<Shared>,
    stop: Stop,
    thread: JoinHandle<()>,
}

struct Shared {
    /// None once the queue is stopped: a word that frames may leave comes too
    /// late then.
    apart: Mutex<Option<Apart>>,
    /// The machine is cut: its rings are neither read nor written until it goes
    /// on. Looked at and changed with `apart` locked. What may leave is given
    /// to vhost all the same, whose ring is not the machine's.
    is_cut: AtomicBool,
    /// vhost's kick.
    kick: EventFd,
    /// Set by vhost for each batch it has sent.
    sent: EventFd,
}

impl Shared {
    /// The frames up to `upto` may leave.
    fn passes(&self, upto: u16) {
        let Some(apart) = &mut *lock(&self.apart) else {
            return;
        };
        match apart.passes(upto) {
            Ok(true) => drop(self.kick.write(1)),
            Ok(false) => {}
            Err(error) => tracing::error!(%error, "a net's frames cannot be given to vhost"),
        }
    }

    /// Has each frame that is there wait for its leave, and gives back what was
    /// sent meanwhile, unless `is_over` comes first: a machine that runs may
    /// send without end. Whether there is still a queue.
    fn serves(
        self: &Arc<Self>,
        outlet: &Arc<Outlet>,
        interrupt: &Interrupt,
        is_over: impl Fn() -> bool,
    ) -> Result<bool, Error> {
        while !is_over() {
            let (tells, came, is_new) = {
                let mut apart = lock(&self.apart);
                let Some(apart) = &mut *apart else {
                    return Ok(false);
                };
                if self.is_cut.load(Ordering::Relaxed) {
                    return Ok(true);
                }
                let (tells, came) = (apart.returns()?, apart.came()?);
                (tells, came, came.is_some_and(|upto| apart.asks(upto)))
            };
            if tells {
                interrupt.trigger();
            }
            let Some(upto) = came else {
                return Ok(true);
            };
            if is_new {
                let shared = Arc::clone(self);
                outlet.comes(move || shared.passes(upto));
            }
        }
        Ok(true)
    }
}

impl Held {
    /// Goes on with `active` from where its queue is, on queue `tap` of a tap,
    /// with `spare` or with a vhost made anew. `features` are those the
    /// machine's driver took, as far as vhost has them.
    pub fn start(
        active: &Active,
        memory: &Arc<GuestMemoryMmap>,
        features: u64,
        tap: &File,
        spare: Option<Spare>,
        outlet: &Arc<Outlet>,
    ) -> anyhow::Result<Self> {
        let Spare { vhost, own } = match spare {
            Some(spare) => spare,
            None => {
                let own = Own::new()?;
                let vhost = made(own.memory())?;
                Spare { vhost, own }
            }
        };
        let queue = Queue::try_from(active.queue.state())?;
        let apart = Apart::new(queue, GuestMemoryMmap::clone(memory), own)?;
        let shared = Arc::new(Shared {
            kick: EventFd::new(EFD_NONBLOCK)?,
            sent: EventFd::new(EFD_NONBLOCK)?,
            apart: Mutex::default(),
            is_cut: AtomicBool::new(false),
        });
        // Without the event index vhost tells of each batch it has sent, and
        // says in its own ring alone whether it wants a kick. Those of the
        // machine's ring are for this side to say.
        vhost.set_features(features & !RING_EVENT_IDX)?;
        super::net::shows(&vhost, apart.own().memory())?;
        vhost.set_vring_num(TRANSMIT, PLACES)?;
        vhost.set_vring_addr(
            TRANSMIT,
            &VringConfigData {
                queue_max_size: PLACES,
                queue_size: PLACES,
                flags: 0,
                desc_table_addr: apart.own().table(),
                used_ring_addr: apart.own().used(),
                avail_ring_addr: apart.own().ready(),
                log_addr: None,
            },
        )?;
        vhost.set_vring_base(TRANSMIT, 0)?;
        vhost.set_vring_call(TRANSMIT, &shared.sent)?;
        vhost.set_vring_kick(TRANSMIT, &shared.kick)?;
        *lock(&shared.apart) = Some(apart);
        let stop = Stop::new()?;
        let serves = Serves {
            shared: Arc::clone(&shared),
            outlet: Arc::clone(outlet),
            machine: active.kick.try_clone()?,
            interrupt: active.interrupt.clone(),
            stop: stop.clone(),
        };
        let thread = std::thread::Builder::new()
            .name("virtax-net-sends".into())
            .spawn(move || serves.run())?;
        let held = Self {
            vhost,
            interrupt: active.interrupt.clone(),
            outlet: Arc::clone(outlet),
            shared,
            stop,
            thread,
        };
        if let Err(error) = held.vhost.set_backend(TRANSMIT, Some(tap)) {
            held.reset(&mut Ending::default());
            return Err(error.into());
        }
        // For what may have left before vhost was there to see it.
        held.shared.kick.write(1)?;
        Ok(held)
    }

    /// Has the machine's rings stand as they are until [`Held::goes_on`]: where
    /// a queue elsewhere would go on from. What waits for its leave keeps its
    /// place, and what may leave meanwhile does.
    ///
    /// The machine stands still. What it sent last is taken up first, as the
    /// thread may not have come to it: it leaves with this cut then, and not
    /// with the next one.
    pub fn cut(&self) -> anyhow::Result<Position> {
        self.shared
            .serves(&self.outlet, &self.interrupt, || false)?;
        let (tells, position) = {
            let mut apart = lock(&self.shared.apart);
            let apart = apart
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("a net's queue was stopped before"))?;
            self.shared.is_cut.store(true, Ordering::Relaxed);
            (apart.returns()?, apart.position())
        };
        if tells {
            self.interrupt.trigger();
        }
        Ok(position)
    }

    pub fn goes_on(&self) -> anyhow::Result<()> {
        {
            let _apart = lock(&self.shared.apart);
            self.shared.is_cut.store(false, Ordering::Relaxed);
        }
        // The thread passed over what came to it meanwhile.
        self.shared.sent.write(1)?;
        Ok(())
    }

    /// Stops, with every frame that vhost took given back to the machine as
    /// sent: where the queue goes on from, and what is spare then. A frame that
    /// waits for its leave stays in the machine's ring. One that the machine has
    /// back already is in no ring, so vhost is given a little time to send it.
    pub fn stop(self) -> anyhow::Result<(Position, Spare)> {
        self.stop.set();
        let joined = self.thread.join();
        joined.map_err(|_| anyhow::anyhow!("the thread that sends a net's frames panicked"))?;
        let since = Instant::now();
        while since.elapsed() < SENDS_WITHIN
            && lock(&self.shared.apart).as_ref().is_some_and(Apart::owes)
        {
            std::thread::sleep(LOOKS_EVERY);
        }
        // From here on none is given to vhost, whoever says that it may leave.
        let apart = lock(&self.shared.apart).take();
        self.vhost.set_backend(TRANSMIT, None)?;
        let next = u16::try_from(self.vhost.get_vring_base(TRANSMIT)?)?;
        let apart = apart.ok_or_else(|| anyhow::anyhow!("a net's queue was stopped before"))?;
        let (position, own) = apart.ends(next)?;
        self.interrupt.trigger();
        let vhost = self.vhost;
        Ok((position, Spare { vhost, own }))
    }

    /// Stops at once and lets go of the machine's rings: its driver has reset
    /// the device. The thread is left to end.
    pub fn reset(self, ending: &mut Ending) {
        self.stop.set();
        // vhost first: its rings must be there for as long as it uses them.
        let _ = self.vhost.set_backend(TRANSMIT, None);
        let apart = lock(&self.shared.apart).take();
        ending.join(self.thread);
        let vhost = self.vhost;
        ending.then(move || drop((vhost, apart)));
    }
}

/// What the thread has.
struct Serves {
    shared: Arc<Shared>,
    outlet: Arc<Outlet>,
    /// The machine's kick.
    machine: EventFd,
    interrupt: Interrupt,
    stop: Stop,
}

impl Serves {
    fn run(self) {
        // What the machine was owed by whoever served the queue before.
        self.interrupt.trigger();
        while !self.stop.is_set() {
            let served = self
                .shared
                .serves(&self.outlet, &self.interrupt, || self.stop.is_set());
            match served {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    tracing::error!(%error, "a net's transmit queue cannot be followed; it sends nothing more until the device is set up again");
                    return;
                }
            }
            if !self.waits() {
                return;
            }
        }
    }

    /// Waits for the machine's kick, for vhost, or for the stop. Whether to go
    /// on.
    fn waits(&self) -> bool {
        let polled = |fd: RawFd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let mut polled = [
            polled(self.stop.fd()),
            polled(self.machine.as_raw_fd()),
            polled(self.shared.sent.as_raw_fd()),
        ];
        // SAFETY: polled is a valid array of three pollfd that outlives the call.
        let ready = unsafe { libc::poll(polled.as_mut_ptr(), 3, -1) };
        if ready < 0 {
            return std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted;
        }
        for event in [&self.machine, &self.shared.sent] {
            let _ = event.read();
        }
        true
    }
}
