//! What a flush waits for where a disk's flushes wait for the pool: how far a
//! layer's log goes, how far the pool has it, whether the layer is marked as
//! one nothing of which is synced here, and the flushes in between.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::DiskError;
use super::cluster::VolumeName;

/// Called once, with how a flush ended: on whatever thread ends it, so it does
/// little and takes no lock of a layer.
pub type Flushed = Box<dyn FnOnce(Result<(), DiskError>) + Send>;

/// How a wait for the pool ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// The pool has what was waited for.
    InPool,
    /// The disk's flushes wait no longer: nothing was looked at.
    SwitchedOff,
    /// A layer waited for is given up here, or nothing pushes it any more.
    GivenUp,
}

/// What is done once a flush or an order has ended, and how it did.
type OnceEnded = Box<dyn FnOnce(Ended) + Send>;

/// A flush of a disk, or an order about its flushes, that waits for some of
/// the disk's layers.
pub struct Waiting {
    volume: VolumeName,
    since: Instant,
    /// The layers waited for, and one for the disk while it still asks them.
    left: AtomicUsize,
    ended: Mutex<Option<OnceEnded>>,
}

impl Waiting {
    pub fn new(volume: VolumeName, ended: impl FnOnce(Ended) + Send + 'static) -> Arc<Self> {
        Arc::new(Self {
            volume,
            since: Instant::now(),
            left: AtomicUsize::new(1),
            ended: Mutex::new(Some(Box::new(ended))),
        })
    }

    /// One of what it waits for is there.
    pub fn reached(&self) {
        if self.left.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.end(Ended::InPool);
        }
    }

    /// Ends it, unless it has ended: called with no lock held.
    pub fn end(&self, how: Ended) {
        let ended = locked(&self.ended).take();
        if let Some(ended) = ended {
            ended(how);
        }
    }

    /// Lets go of it without a word of how it ended.
    fn let_go(&self) {
        let ended = locked(&self.ended).take();
        drop(ended);
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether anything pushes the layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Push {
    GoesOn,
    /// The engine stops: the next one pushes on.
    Stopped,
    /// The layer is given up here, or its push ended for good.
    GivenUp,
}

/// Whether the layer's directory holds the mark that nothing of it is synced
/// here (see `LayerStore::mark_unsynced`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    None,
    /// Not there, and never to be: the layer is from before the kernel last
    /// started. The pool may have more of its log than was read back here, so
    /// nothing in it is safe before it is whole there; and marked, it would
    /// never be read back from here again.
    Never,
    /// To be written once the pool has the log up to `once_at`: until then a
    /// flush answered before it was wanted may count on the files here. Not
    /// tried before `not_before`, after a try that failed.
    Wanted {
        once_at: u64,
        not_before: Option<Instant>,
    },
    There,
}

/// How long after a mark could not be written it is tried again: less than a
/// quiet push waits between two looks, so that each of them tries.
const MARKED_AGAIN_AFTER: Duration = Duration::from_millis(900);

struct Waits {
    push: Push,
    whole: bool,
    mark: Mark,
    /// How many disks whose flushes wait have the layer in their chain: a
    /// frozen layer may be in several.
    awaited_by: usize,
    /// Each until the pool has the log up to a position.
    waiting: Vec<(u64, Arc<Waiting>)>,
}

impl Waits {
    /// Not marked, the log here would be read after a power cut, and what the
    /// pool has more of it would be lost.
    fn is_reached(&self, to: u64, in_pool: u64) -> bool {
        self.whole || (self.mark == Mark::There && to <= in_pool)
    }

    fn take_reached(&mut self, in_pool: u64) -> Vec<Arc<Waiting>> {
        let waiting = std::mem::take(&mut self.waiting);
        let (reached, waiting) = waiting
            .into_iter()
            .partition(|(to, _)| self.is_reached(*to, in_pool));
        self.waiting = waiting;
        taken(reached)
    }
}

fn taken(waits: Vec<(u64, Arc<Waiting>)>) -> Vec<Arc<Waiting>> {
    waits.into_iter().map(|(_, waiting)| waiting).collect()
}

/// Where one layer's log ends and how far the pool has it, each said the
/// moment it is so, and what waits for the second to come to the first.
pub struct Flushes {
    /// The log's end after the newest batch with a guest's write in it: said
    /// before the write is answered.
    written_to: AtomicU64,
    /// The log's end after the newest batch, the cleaner's too.
    ends_at: AtomicU64,
    /// How far the pool has the log and has answered a flush of it.
    in_pool: AtomicU64,
    /// Set for good once nothing of the layer is on its way any more.
    is_given_up: AtomicBool,
    waits: Mutex<Waits>,
}

impl Flushes {
    /// Those of a layer whose log goes to `end` and is in the pool to
    /// `pushed`, or all of it where it is `whole`, and which was found with
    /// this `mark`.
    pub fn new(end: u64, pushed: u64, whole: bool, mark: Mark) -> Self {
        Self {
            written_to: AtomicU64::new(end),
            ends_at: AtomicU64::new(end),
            in_pool: AtomicU64::new(match whole {
                true => end,
                false => pushed,
            }),
            is_given_up: AtomicBool::new(false),
            waits: Mutex::new(Waits {
                push: Push::GoesOn,
                whole,
                mark,
                awaited_by: 0,
                waiting: Vec::new(),
            }),
        }
    }

    /// The log ends at `end` now, after a batch with or without a write of
    /// the guest: called with the log held, before any write is answered.
    pub fn appended(&self, end: u64, guest: bool) {
        self.ends_at.store(end, Ordering::SeqCst);
        if guest {
            self.written_to.store(end, Ordering::SeqCst);
        }
    }

    /// The pool has the log up to `to`, flushed. Never called with the log
    /// held: it ends what waited for no more.
    pub fn pushed_to(&self, to: u64) {
        let reached = {
            let mut waits = locked(&self.waits);
            let before = self.in_pool.fetch_max(to, Ordering::SeqCst);
            waits.take_reached(before.max(to))
        };
        all_reached(reached);
    }

    /// The layer is whole in the pool: nothing of it is waited for any more,
    /// now or later. Never called with the log held.
    pub fn whole(&self) {
        let reached = {
            let mut waits = locked(&self.waits);
            waits.whole = true;
            taken(std::mem::take(&mut waits.waiting))
        };
        self.in_pool
            .fetch_max(self.ends_at.load(Ordering::SeqCst), Ordering::SeqCst);
        all_reached(reached);
    }

    /// Has `waiting` wait until the pool has every write of the guest answered
    /// before this call and the layer is marked, or whole where it is never
    /// marked: not at all when that is so. With `up_to` the pool has the log as
    /// far as that too, whatever is in it.
    pub fn wait(&self, waiting: &Arc<Waiting>, up_to: Option<u64>) {
        let written_to = self.written_to.load(Ordering::SeqCst);
        let written_to = written_to.max(up_to.unwrap_or(0));
        let is_given_up = {
            let mut waits = locked(&self.waits);
            let is_given_up = waits.push == Push::GivenUp;
            if !is_given_up && waits.is_reached(written_to, self.in_pool.load(Ordering::SeqCst)) {
                return;
            }
            if waits.push == Push::GoesOn {
                waiting.left.fetch_add(1, Ordering::AcqRel);
                waits.waiting.push((written_to, Arc::clone(waiting)));
                return;
            }
            is_given_up
        };
        match is_given_up {
            true => waiting.end(Ended::GivenUp),
            // As one that waited when the engine stopped.
            false => waiting.let_go(),
        }
    }

    /// Since when the one that waits longest does.
    pub fn waits_since(&self) -> Option<Instant> {
        let waits = locked(&self.waits);
        waits.waiting.iter().map(|(_, waiting)| waiting.since).min()
    }

    /// How much of the log the pool lacks: none of a layer given up, whose
    /// writes fail and so wait for nothing.
    pub fn on_the_way(&self) -> u64 {
        if self.is_given_up.load(Ordering::SeqCst) {
            return 0;
        }
        let ends_at = self.ends_at.load(Ordering::SeqCst);
        ends_at.saturating_sub(self.in_pool.load(Ordering::SeqCst))
    }

    /// The flushes of one more disk with this layer in its chain wait for the
    /// pool, from before this call: the layer is to be marked once the pool has
    /// everything written by now, as a flush answered before counts on it.
    pub fn begin_to_be_awaited(&self) {
        let mut waits = locked(&self.waits);
        waits.awaited_by += 1;
        if !matches!(waits.mark, Mark::There | Mark::Never) {
            waits.mark = Mark::Wanted {
                once_at: self.written_to.load(Ordering::SeqCst),
                not_before: None,
            };
        }
    }

    /// The flushes of `volume`'s disk, which has this layer in its chain, wait
    /// for the pool no longer: answers those that waited, for the caller to
    /// end. A mark that is there stays, as what was not synced meanwhile is
    /// still not.
    pub fn end_to_be_awaited(&self, volume: &VolumeName) -> Vec<Arc<Waiting>> {
        let mut waits = locked(&self.waits);
        waits.awaited_by = waits.awaited_by.saturating_sub(1);
        if waits.awaited_by == 0 && matches!(waits.mark, Mark::Wanted { .. }) {
            waits.mark = Mark::None;
        }
        let waiting = std::mem::take(&mut waits.waiting);
        let (of_volume, others) = waiting
            .into_iter()
            .partition(|(_, waiting)| waiting.volume == *volume);
        waits.waiting = others;
        taken(of_volume)
    }

    /// Whether the flushes of any disk wait for this layer.
    pub fn is_awaited(&self) -> bool {
        locked(&self.waits).awaited_by > 0
    }

    /// Whether the mark is to be written now.
    pub fn mark_is_due(&self) -> bool {
        let waits = locked(&self.waits);
        match waits.mark {
            Mark::None | Mark::Never | Mark::There => false,
            Mark::Wanted {
                once_at,
                not_before,
            } => {
                !waits.whole
                    && waits.push != Push::GivenUp
                    && once_at <= self.in_pool.load(Ordering::SeqCst)
                    && not_before.is_none_or(|time| time <= Instant::now())
            }
        }
    }

    /// The mark is on this worker's disk: ends what waited for it alone. Never
    /// called with the log held.
    pub fn marked(&self) {
        let reached = {
            let mut waits = locked(&self.waits);
            waits.mark = Mark::There;
            waits.take_reached(self.in_pool.load(Ordering::SeqCst))
        };
        all_reached(reached);
    }

    /// The mark could not be written: it is due again in a while.
    pub fn not_marked(&self) {
        let mut waits = locked(&self.waits);
        if let Mark::Wanted { not_before, .. } = &mut waits.mark {
            *not_before = Some(Instant::now() + MARKED_AGAIN_AFTER);
        }
    }

    /// Lets go of `waiting`, which has ended, wherever it still waits here.
    pub fn forget(&self, waiting: &Arc<Waiting>) {
        locked(&self.waits)
            .waiting
            .retain(|(_, waits)| !Arc::ptr_eq(waits, waiting));
    }

    /// The layer is given up here and nothing more of it is pushed: what
    /// waits, and what comes to wait, fails.
    pub fn give_up(&self) {
        self.is_given_up.store(true, Ordering::SeqCst);
        let waiting = self.push_ends(Push::GivenUp);
        for waiting in waiting {
            waiting.end(Ended::GivenUp);
        }
    }

    /// The last that pushed the layer has returned. Of a whole layer nothing
    /// is left to wait for. Where the engine stops, what waits is let go of
    /// unanswered, never failed: the machine's next server takes it again.
    /// Else nothing pushes the layer any more, and what waits fails.
    pub fn push_ended(&self, engine_stops: bool) {
        if locked(&self.waits).whole {
            return;
        }
        if !engine_stops {
            return self.give_up();
        }
        for waiting in self.push_ends(Push::Stopped) {
            waiting.let_go();
        }
    }

    fn push_ends(&self, how: Push) -> Vec<Arc<Waiting>> {
        let mut waits = locked(&self.waits);
        if waits.push != Push::GivenUp {
            waits.push = how;
        }
        taken(std::mem::take(&mut waits.waiting))
    }
}

fn all_reached(reached: Vec<Arc<Waiting>>) {
    for waiting in reached {
        waiting.reached();
    }
}

#[cfg(test)]
#[path = "flush_tests.rs"]
mod tests;
