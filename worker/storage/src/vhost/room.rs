use std::collections::VecDeque;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

/// How much of a live layer's log may wait to be pushed to the pool before its
/// disk's writes wait.
pub const BUDGET: u64 = 2 << 30;
/// How much of a disk whose flushes wait may be on its way to the pool: a
/// write that would make it more waits. So a flush waits for no more than
/// this, which a pool that takes 3 GB/s has in 5 ms.
pub const ON_THE_WAY: u64 = 16 << 20;
/// The most a single write is counted as where it is asked whether it has room
/// on the way: a larger one goes over [`ON_THE_WAY`], once this much is free.
/// The cleaner of the disk's log fills half of the way and one step of its
/// copying (`COPIED_AHEAD`), so what it leaves is always enough.
const COUNTED_MOST: u64 = 7 << 20;
const LOOK: Duration = Duration::from_millis(100);
const LEAST_RESERVE: u64 = 20 << 30;

/// What the file system the local layers are on has free, of how much.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Free {
    pub free: u64,
    pub total: u64,
}

pub trait Room: Send + Sync + 'static {
    fn free(&self) -> std::io::Result<Free>;
}

/// The room on the file system at a path.
pub struct FileSystem(pub PathBuf);

impl Room for FileSystem {
    fn free(&self) -> std::io::Result<Free> {
        let path = CString::new(self.0.as_os_str().as_bytes()).map_err(std::io::Error::other)?;
        // SAFETY: an all-zero statvfs is a valid value for the kernel to fill in.
        let mut seen: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: path is nul-terminated and seen outlives the call.
        if unsafe { libc::statvfs(path.as_ptr(), &raw mut seen) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let unit = seen.f_frsize;
        // 32 bits wide on macOS.
        #[allow(clippy::useless_conversion)]
        let (available, blocks) = (u64::from(seen.f_bavail), u64::from(seen.f_blocks));
        Ok(Free {
            free: available.saturating_mul(unit),
            total: blocks.saturating_mul(unit),
        })
    }
}

/// What the local file system keeps free for the worker's own state: 20 GiB or
/// 2% of it, whichever is more.
pub fn reserve(total: u64) -> u64 {
    #[cfg(feature = "testing")]
    {
        let set = RESERVE_FOR_TESTS.load(std::sync::atomic::Ordering::Relaxed);
        if set > 0 {
            return set;
        }
    }
    LEAST_RESERVE.max(total / 50)
}

/// The reserve a test sets in place of the usual, for a test whose local
/// store is on a file system smaller than the usual reserve; 0 for none.
#[cfg(feature = "testing")]
static RESERVE_FOR_TESTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Sets the reserve every storage server of this process keeps, for tests.
#[cfg(feature = "testing")]
pub fn reserve_for_tests(bytes: u64) {
    RESERVE_FOR_TESTS.store(bytes, std::sync::atomic::Ordering::Relaxed);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Short {
    Layer { unpushed: u64, budget: u64 },
    Local { free: u64, reserve: u64 },
}

impl std::fmt::Display for Short {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Layer { unpushed, budget } => write!(
                f,
                "its live layer has {} MiB not yet in the pool, past its {} MiB",
                unpushed >> 20,
                budget >> 20
            ),
            Self::Local { free, reserve } => write!(
                f,
                "the worker's disk has {} MiB free, under the {} MiB it keeps",
                free >> 20,
                reserve >> 20
            ),
        }
    }
}

/// A request of a disk that changes it: it may wait for room.
pub trait Waiting: Send {
    fn flush(&self) -> bool;
    /// How much the disk's log grows by it.
    fn bytes(&self) -> u64 {
        0
    }
    /// Carries the request out and answers it, then calls `done`.
    fn go(self: Box<Self>, done: Box<dyn FnOnce() + Send>);
    /// Lets the request go without answering it or touching the machine's memory.
    fn drop_unanswered(self: Box<Self>);
}

/// Why the watcher is woken before its next look.
#[derive(Debug, Default, Clone, Copy)]
struct Woken {
    /// To look at the room.
    look: bool,
    /// A disk whose flushes wait had some of its log pushed.
    pushed: bool,
}

#[derive(Default)]
struct Signal {
    woken: Mutex<Woken>,
    wake: Condvar,
}

impl Signal {
    fn notify(&self) {
        locked(&self.woken).look = true;
        self.wake.notify_all();
    }

    fn pushed(&self) {
        locked(&self.woken).pushed = true;
        self.wake.notify_all();
    }

    /// Waits to be woken, `at_most` that long: whether to look at the room,
    /// not only at what a push lets go on.
    fn wait(&self, at_most: Duration) -> bool {
        let woken = locked(&self.woken);
        let (mut woken, late) = self
            .wake
            .wait_timeout_while(woken, at_most, |woken| !woken.look && !woken.pushed)
            .unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *woken).look || late.timed_out()
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Default)]
struct Holding {
    short: Option<Short>,
    held: VecDeque<Box<dyn Waiting>>,
    /// Since when the first of them is the first.
    since: Option<Instant>,
    going: usize,
    /// How much the log of a disk whose flushes wait grows by what it was sent
    /// and has not written yet.
    sent: u64,
    /// Whether it was said that the writes wait.
    said: bool,
    forced: bool,
    /// The session ended: the machine's memory is no longer mapped, so
    /// nothing held or held from now on is carried out.
    abandoned: bool,
}

/// One disk's writes: they go on while there is room, and wait in order, one
/// behind the other, while there is not.
pub struct Gate {
    name: String,
    unpushed: Box<dyn Fn() -> u64 + Send + Sync>,
    /// How much of a disk whose flushes wait is on its way to the pool; none
    /// for any other disk, whose writes wait only for room.
    on_the_way: Box<dyn Fn() -> Option<u64> + Send + Sync>,
    holding: Mutex<Holding>,
}

/// A request a disk whose flushes wait is sent at once, counted among what is
/// on the way until it is written.
struct Sent {
    gate: Arc<Gate>,
    bytes: u64,
    request: Box<dyn Waiting>,
}

impl Waiting for Sent {
    fn flush(&self) -> bool {
        self.request.flush()
    }

    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn go(self: Box<Self>, done: Box<dyn FnOnce() + Send>) {
        let Self {
            gate,
            bytes,
            request,
        } = *self;
        request.go(Box::new(move || {
            done();
            gate.written(bytes);
        }));
    }

    fn drop_unanswered(self: Box<Self>) {
        self.gate.written(self.bytes);
        self.request.drop_unanswered();
    }
}

/// Whether a write by which the log grows by `bytes` has room on the way to
/// the pool, where `on_the_way` is there already.
fn has_room(on_the_way: u64, bytes: u64) -> bool {
    on_the_way.saturating_add(bytes.min(COUNTED_MOST)) <= ON_THE_WAY
}

impl Gate {
    /// How much of a disk whose flushes wait is on its way to the pool: what
    /// the pool lacks, and what was sent and is not written yet; none for any
    /// other disk. Asked with `holding` held: a push that ends after it finds
    /// held what waits for it.
    fn on_its_way(&self, holding: &Holding) -> Option<u64> {
        (self.on_the_way)().map(|bytes| bytes.saturating_add(holding.sent))
    }

    /// What was sent at once is written, and the log grew by `bytes`: counted
    /// there from now on.
    fn written(self: &Arc<Self>, bytes: u64) {
        let any_wait = {
            let mut holding = locked(&self.holding);
            holding.sent -= bytes;
            !holding.held.is_empty()
        };
        if any_wait {
            self.release();
        }
    }

    /// Takes a request that changes the disk: gives it back to be carried out
    /// at once, or keeps it while the disk's writes wait.
    pub fn admit(self: &Arc<Self>, request: Box<dyn Waiting>) -> Option<Box<dyn Waiting>> {
        let mut holding = locked(&self.holding);
        if holding.abandoned {
            drop(holding);
            request.drop_unanswered();
            return None;
        }
        if holding.short.is_none() && holding.held.is_empty() {
            let Some(on_the_way) = self.on_its_way(&holding) else {
                return Some(request);
            };
            let bytes = request.bytes();
            if has_room(on_the_way, bytes) {
                holding.sent += bytes;
                return Some(Box::new(Sent {
                    gate: Arc::clone(self),
                    bytes,
                    request,
                }));
            }
        }
        // Not said where they wait for a push alone: under load they do so many
        // times a second.
        if let Some(short) = holding.short
            && !std::mem::replace(&mut holding.said, true)
        {
            tracing::info!(volume = %self.name, why = %short, "the disk's writes wait for room");
        }
        holding.since.get_or_insert_with(Instant::now);
        holding.held.push_back(request);
        None
    }

    /// Since when the disk's next write has waited for the pool: for nothing
    /// else, or for room on the way to it too. A pool that takes nothing may
    /// fill this worker's own disk, with what other disks write meanwhile.
    fn waits_for_the_pool_since(&self) -> Option<Instant> {
        let holding = locked(&self.holding);
        let front = holding.held.front().filter(|front| !front.flush())?;
        let is_full = || {
            let on_its_way = self.on_its_way(&holding);
            on_its_way.is_some_and(|on_the_way| !has_room(on_the_way, front.bytes()))
        };
        holding
            .since
            .filter(|_| holding.short.is_none() || is_full())
    }

    /// Sends what waits on as room allows; a flush goes only once everything
    /// sent before it is done.
    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let mut holding = locked(&self.holding);
                if holding.short.is_some() && !holding.forced {
                    return;
                }
                let Some(front) = holding.held.front() else {
                    if holding.forced && holding.going == 0 {
                        holding.forced = false;
                    }
                    return;
                };
                let bytes = front.bytes();
                if !holding.forced
                    && self
                        .on_its_way(&holding)
                        .is_some_and(|on_the_way| !has_room(on_the_way, bytes))
                {
                    return;
                }
                if front.flush() && holding.going > 0 {
                    return;
                }
                holding.going += 1;
                holding.sent += bytes;
                let next = holding.held.pop_front();
                holding.since = (!holding.held.is_empty()).then(Instant::now);
                if holding.held.is_empty() && std::mem::take(&mut holding.said) {
                    tracing::info!(volume = %self.name, "the disk's writes go on");
                }
                next.map(|next| (next, bytes))
            };
            if let Some((request, bytes)) = next {
                let gate = Arc::downgrade(self);
                request.go(Box::new(move || {
                    if let Some(gate) = gate.upgrade() {
                        {
                            let mut holding = locked(&gate.holding);
                            holding.going -= 1;
                            holding.sent -= bytes;
                        }
                        gate.release();
                    }
                }));
            }
        }
    }

    /// Sends everything that waits on, room or not: the machine's vmm stops the
    /// disk's queues and expects every request it handed over to be answered.
    pub fn force(self: &Arc<Self>) {
        {
            let mut holding = locked(&self.holding);
            if holding.abandoned {
                drop(holding);
                self.abandon();
                return;
            }
            if holding.held.is_empty() {
                return;
            }
            tracing::info!(volume = %self.name, held = holding.held.len(), "the vmm stops the disk's queues; what waits is written now");
            holding.forced = true;
        }
        self.release();
    }

    /// Lets go of everything that waits, unanswered, and of anything held
    /// from now on: the vmm is gone and the machine's memory is no longer
    /// mapped, so what a request would write is not the machine's. A force
    /// after it sends nothing.
    pub fn abandon(&self) {
        let held: Vec<Box<dyn Waiting>> = {
            let mut holding = locked(&self.holding);
            holding.abandoned = true;
            holding.since = None;
            holding.held.drain(..).collect()
        };
        if !held.is_empty() {
            tracing::info!(volume = %self.name, dropped = held.len(), "the vmm is gone; what waited is dropped unanswered");
        }
        for request in held {
            request.drop_unanswered();
        }
    }

    fn look(self: &Arc<Self>, local: Option<Short>, budget: u64) {
        let short = local.or_else(|| {
            let unpushed = (self.unpushed)();
            (unpushed > budget).then_some(Short::Layer { unpushed, budget })
        });
        locked(&self.holding).short = short;
        self.release();
    }
}

/// Looks at the room every 100 ms and lets each disk's writes go on when there
/// is room for them.
pub struct Watcher {
    room: Arc<dyn Room>,
    budget: u64,
    gates: Mutex<Vec<Weak<Gate>>>,
    signal: Arc<Signal>,
    seen: Mutex<Option<Seen>>,
    last_free: Mutex<Option<Free>>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WatcherStats {
    pub writes_waiting: u64,
    pub volumes_waiting: u64,
    pub local_total: Option<u64>,
    pub local_free: Option<u64>,
}

type Seen = Box<dyn Fn(Free, u64) + Send + Sync>;

impl Watcher {
    pub fn start(room: Arc<dyn Room>, budget: u64) -> std::io::Result<Arc<Self>> {
        let watcher = Arc::new(Self {
            room,
            budget,
            gates: Mutex::new(Vec::new()),
            signal: Arc::new(Signal::default()),
            seen: Mutex::new(None),
            last_free: Mutex::new(None),
        });
        let watching = Arc::downgrade(&watcher);
        let signal = watcher.signal.clone();
        std::thread::Builder::new()
            .name("virtax-blk-room".into())
            .spawn(move || {
                let mut looked = Instant::now();
                let mut look = true;
                while let Some(watcher) = watching.upgrade() {
                    // Pushes one behind the other do not keep it from its look.
                    if look || looked.elapsed() >= LOOK {
                        looked = Instant::now();
                        watcher.look();
                    } else {
                        watcher.let_go_on();
                    }
                    drop(watcher);
                    look = signal.wait(LOOK.saturating_sub(looked.elapsed()));
                }
            })?;
        Ok(watcher)
    }

    /// Some of the log of a disk whose flushes wait is in the pool, or its
    /// flushes wait no longer: its writes that waited for that go on, on the
    /// watcher's thread and not on the push's.
    pub fn pushed(&self) {
        self.signal.pushed();
    }

    /// Sends what waits and has room on the way now, without a look at the
    /// room on this worker's disk.
    fn let_go_on(&self) {
        let gates: Vec<Arc<Gate>> = locked(&self.gates)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for gate in gates {
            gate.release();
        }
    }

    pub fn gate(
        &self,
        name: String,
        unpushed: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Arc<Gate> {
        self.gate_of(name, unpushed, || None)
    }

    /// A gate for a disk that may have its flushes wait: `on_the_way` is how
    /// much of it is on its way to the pool, none while they do not wait.
    pub fn gate_of(
        &self,
        name: String,
        unpushed: impl Fn() -> u64 + Send + Sync + 'static,
        on_the_way: impl Fn() -> Option<u64> + Send + Sync + 'static,
    ) -> Arc<Gate> {
        let gate = Arc::new(Gate {
            name,
            unpushed: Box::new(unpushed),
            on_the_way: Box::new(on_the_way),
            holding: Mutex::new(Holding::default()),
        });
        locked(&self.gates).push(Arc::downgrade(&gate));
        self.signal.notify();
        gate
    }

    /// Has `seen` told what the disk has free and the reserve, every time the
    /// watcher looks.
    pub fn tell_room(&self, seen: impl Fn(Free, u64) + Send + Sync + 'static) {
        *locked(&self.seen) = Some(Box::new(seen));
    }

    /// How long the write that waits longest for the pool alone does, of every
    /// disk here: none while none waits. A machine may write without an end
    /// before it asks for a flush, and then no flush says that the pool is gone.
    pub fn longest_wait(&self) -> Option<Duration> {
        let gates: Vec<Arc<Gate>> = locked(&self.gates)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        let since = gates
            .iter()
            .filter_map(|gate| gate.waits_for_the_pool_since())
            .min();
        since.map(|since| since.elapsed())
    }

    pub fn stats(&self) -> WatcherStats {
        let last = *locked(&self.last_free);
        let gates: Vec<Arc<Gate>> = locked(&self.gates)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        let mut writes_waiting = 0u64;
        let mut volumes_waiting = 0u64;
        for gate in gates {
            let holding = locked(&gate.holding);
            let held = holding.held.len() as u64;
            writes_waiting = writes_waiting.saturating_add(held);
            if holding.short.is_some() || held > 0 {
                volumes_waiting += 1;
            }
        }
        WatcherStats {
            writes_waiting,
            volumes_waiting,
            local_total: last.map(|f| f.total),
            local_free: last.map(|f| f.free),
        }
    }

    fn look(&self) {
        let local = match self.room.free() {
            Ok(free) => {
                *locked(&self.last_free) = Some(free);
                let reserve = reserve(free.total);
                if let Some(seen) = locked(&self.seen).as_ref() {
                    seen(free, reserve);
                }
                (free.free < reserve).then_some(Short::Local {
                    free: free.free,
                    reserve,
                })
            }
            Err(error) => {
                tracing::warn!(%error, "cannot see the room on the worker's disk");
                None
            }
        };
        let gates: Vec<Arc<Gate>> = {
            let mut gates = locked(&self.gates);
            gates.retain(|gate| gate.strong_count() > 0);
            gates.iter().filter_map(Weak::upgrade).collect()
        };
        for gate in gates {
            gate.look(local, self.budget);
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.signal.notify();
    }
}

#[cfg(test)]
#[path = "room_tests.rs"]
mod tests;
