use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::EngineError;
use super::cluster::PoolName;
use super::cluster::{
    AnyLayer, Asking, Cluster, LayerName, PoolFull, Segment, Told, Use, VolumeName,
};
use super::format::SegmentKind;
use super::pieces::Pieces;
use super::place::{Found, PoolPlace, Pools};
use super::pool::LetGo;
use super::store::ChunkWriter;

/// How long a drop waits for its layers' give-backs kept for a put still on
/// its way to be handed back before it tells the volume dropped.
pub const KEPT_WAITS_MOST: Duration = Duration::from_secs(30);
/// How long the cluster's word holds that the pool has no free segment. What waits
/// for one is asked for again every 5 s at the latest, so a word from longer ago
/// says nothing of what waits now.
const FULL_FOR: Duration = Duration::from_secs(10);

/// A place of a pool: its pool, and where.
type Place = (PoolName, u64);

/// Which of a layer's segments a place was: its kind, and its ordinal.
type Which = (SegmentKind, u32);

/// A segment given back while a write of it was on its way, kept to be let
/// go of in its pool and told given back once it has landed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Kept {
    layer: AnyLayer,
    segment: (PoolName, u64),
    /// The place's life in its pool when it was given back: a give-back of
    /// it lets go of nothing of a life after.
    life: u64,
    /// Which of the layer's segments it was, where the give-back said: the
    /// same layer finding the place again as another of its segments finds
    /// it in another life.
    was: Option<Which>,
}

/// Why a wait for kept give-backs ended with some still kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeptWait {
    Stopped,
    Late,
}

/// One that writes a disk layer to the pool, until it is dropped.
pub(super) struct Writing {
    shared: Arc<Shared>,
    layer: LayerName,
}

impl Drop for Writing {
    fn drop(&mut self) {
        let mut writing = self
            .shared
            .writing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = writing.get_mut(&self.layer) {
            *count -= 1;
            if *count == 0 {
                writing.remove(&self.layer);
            }
        }
    }
}

pub struct Shared {
    pub layers_root: PathBuf,
    pub memory_root: PathBuf,
    pub pools: Pools,
    /// Segments given back while a write of them was on its way: given back
    /// once their pool has let go of them.
    /// Segments given back while a write of them was on their way: whose,
    /// which, and the life of the place they were given back in.
    given_back_later: Mutex<Vec<Kept>>,
    /// The layers whole in the pool that the cluster is to be told so of once
    /// more, each with every place it is made of where those are known.
    owed_wholes: Mutex<BTreeMap<LayerName, Option<Vec<Place>>>>,
    /// How long a drop waits for its layers' kept give-backs (see
    /// `Engine::kept_handed_back`), in milliseconds.
    pub kept_waits_most_ms: AtomicU64,
    pub cluster: Arc<dyn Cluster>,
    /// Where flushes wait for the standby of their machine.
    pub gates: Arc<super::Gates>,
    pub segment: u64,
    pub chunk: u64,
    pub writer: Mutex<super::store::Keeping>,
    pub pieces: Pieces,
    stopped: AtomicBool,
    /// A thread was still working as a stop waited no longer.
    left_running: AtomicBool,
    threads: Mutex<Vec<JoinHandle<()>>>,
    whole: Mutex<std::collections::BTreeSet<super::cluster::LayerName>>,
    droppable: Droppable,
    /// Whether no live layer is cleaned, for a test that builds a log over
    /// its bound.
    pub cleaning_held: AtomicBool,
    /// Set by a test: the worker's room is not looked at, so no live layer
    /// learns from a look that the pool is short.
    pub looks_held: AtomicBool,
    /// Set by a test: no live layer gives back segments of its log.
    pub give_back_held: AtomicBool,
    /// The identity of the local store, once the server has it: an engine
    /// made without one refuses nothing for its store.
    pub identity: std::sync::OnceLock<Arc<crate::identity::Identity>>,
    /// When the cluster last said that the pool has no free segment, unless it
    /// gave one since.
    full: Mutex<Option<Instant>>,
    /// How many write to the pool for each disk layer.
    writing: Mutex<std::collections::BTreeMap<LayerName, usize>>,
    /// The disk layers recovered from this worker, each with its volume:
    /// nothing of them is told or given back.
    lost: Mutex<std::collections::BTreeMap<LayerName, VolumeName>>,
    /// Called after each push of a layer whose disk's flushes wait, and when
    /// a disk's flushes wait no longer: writes may wait for either.
    pub pushed: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// What runs between an order's first look at the store's marks and its
    /// second, for a test that has a KnownStore come between them.
    #[cfg(feature = "testing")]
    pub between_store_reads: Mutex<Option<StoreReadsHook>>,
}

#[cfg(feature = "testing")]
pub type StoreReadsHook = Arc<dyn Fn(&crate::identity::Identity) + Send + Sync>;

/// Counts the moments a local copy may have become droppable (something
/// pushed, made whole, let go, or a fetched chunk kept), for the room keeper
/// to wait on: made by the chunk writer, which starts before `Shared`.
pub type Droppable = Arc<(Mutex<u64>, std::sync::Condvar)>;

/// Says on `droppable` that a local copy may have become droppable.
pub fn said_droppable(droppable: &Droppable) {
    let (count, changed) = &**droppable;
    *count
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
    changed.notify_all();
}

impl Shared {
    pub fn new(
        layers_root: PathBuf,
        memory_root: PathBuf,
        pools: Pools,
        cluster: Arc<dyn Cluster>,
        chunk: u64,
        writer: ChunkWriter,
        pieces: Pieces,
    ) -> Self {
        Self {
            layers_root,
            memory_root,
            segment: pools.segment,
            pools,
            cluster,
            gates: Arc::new(super::Gates::new(true)),
            chunk,
            writer: Mutex::new(writer.chunks),
            pieces,
            stopped: AtomicBool::new(false),
            left_running: AtomicBool::new(false),
            threads: Mutex::new(Vec::new()),
            whole: Mutex::new(std::collections::BTreeSet::new()),
            cleaning_held: AtomicBool::new(false),
            looks_held: AtomicBool::new(false),
            give_back_held: AtomicBool::new(false),
            droppable: writer.droppable,
            identity: std::sync::OnceLock::new(),
            pushed: std::sync::OnceLock::new(),
            given_back_later: Mutex::new(Vec::new()),
            owed_wholes: Mutex::new(BTreeMap::new()),
            kept_waits_most_ms: AtomicU64::new(KEPT_WAITS_MOST.as_millis() as u64),
            full: Mutex::default(),
            writing: Mutex::default(),
            lost: Mutex::default(),
            #[cfg(feature = "testing")]
            between_store_reads: Mutex::new(None),
        }
    }

    /// Runs the test's hook, if any, between an order's two looks at the
    /// store's marks.
    pub fn between_store_reads(&self, identity: &crate::identity::Identity) {
        #[cfg(feature = "testing")]
        {
            let hook = self
                .between_store_reads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(hook) = hook {
                hook(identity);
            }
        }
        #[cfg(not(feature = "testing"))]
        let _ = identity;
    }

    /// Counts the caller as writing disk layer `layer` to the pool until the
    /// answer is dropped: held from before its first write, or grant, until
    /// its last write is answered.
    pub(super) fn begin_writing(self: &Arc<Self>, layer: &LayerName) -> Writing {
        *self
            .writing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(layer.clone())
            .or_default() += 1;
        Writing {
            shared: Arc::clone(self),
            layer: layer.clone(),
        }
    }

    /// Whether a write of disk layer `layer` may be on its way to the pool.
    pub(super) fn is_writing(&self, layer: &LayerName) -> bool {
        self.writing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(layer)
    }

    /// Takes `layers`, of `volume`, as recovered from this worker.
    pub(super) fn lose(&self, volume: &VolumeName, layers: impl IntoIterator<Item = LayerName>) {
        self.lost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(layers.into_iter().map(|layer| (layer, volume.clone())));
    }

    /// The volume disk layer `layer` was lost with, if it was.
    pub(super) fn lost_with(&self, layer: &LayerName) -> Option<VolumeName> {
        self.lost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(layer)
            .cloned()
    }

    fn is_lost(&self, layer: &AnyLayer) -> bool {
        match layer {
            AnyLayer::Disk(layer) => self.lost_with(layer).is_some(),
            AnyLayer::Memory(_) | AnyLayer::State(_) => false,
        }
    }

    /// Says that writes that waited for their room on the way to the pool may
    /// go on.
    pub fn say_pushed(&self) {
        if let Some(pushed) = self.pushed.get() {
            pushed();
        }
    }

    pub fn writer(&self) -> Result<super::store::Keeping, EngineError> {
        self.writer
            .lock()
            .map(|writer| writer.clone())
            .map_err(|_| EngineError::Stopped)
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Starts `work` on a thread of its own: whether it started.
    pub fn spawn(&self, name: String, work: impl FnOnce() + Send + 'static) -> bool {
        match thread::Builder::new().name(name).spawn(work) {
            Ok(handle) => {
                if let Ok(mut threads) = self.threads.lock() {
                    threads.retain(|thread| !thread.is_finished());
                    threads.push(handle);
                }
                true
            }
            Err(error) => {
                tracing::error!(%error, "an engine thread did not start");
                false
            }
        }
    }

    pub fn halt(&self) {
        self.stopped.store(true, Ordering::Release);
        let _held = self
            .droppable
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.droppable.1.notify_all();
    }

    /// Waits for the engine's threads to end, each for what is left of
    /// `within`: a thread still working after that, one held in a pool
    /// write that never answers, is left to end with the program, and named.
    /// What it had not pushed is on this worker's disk. Whether every thread
    /// ended: none is left writing to the pool.
    #[must_use = "a thread left running may still write to the pool"]
    pub fn join(&self, within: Duration) -> bool {
        let threads = self
            .threads
            .lock()
            .map(|mut threads| std::mem::take(&mut *threads))
            .unwrap_or_default();
        let until = std::time::Instant::now() + within;
        // An engine let go of on one of its own threads (the last to hold it
        // was that thread) does not wait for that thread: it ends as it
        // returns.
        let current = thread::current().id();
        let mut left = Vec::new();
        for thread in threads {
            if thread.thread().id() == current {
                continue;
            }
            while !thread.is_finished() && std::time::Instant::now() < until {
                thread::sleep(Duration::from_millis(10));
            }
            if !thread.is_finished() {
                left.push(thread.thread().name().unwrap_or("unnamed").to_owned());
                continue;
            }
            if thread.join().is_err() {
                tracing::error!("an engine thread panicked");
            }
        }
        if !left.is_empty() {
            self.left_running.store(true, Ordering::Release);
            tracing::warn!(
                threads = ?left,
                ?within,
                "the engine stops with threads still working, held in the pool's answers: they end with the program; what they had not pushed is on this worker's disk and is pushed when the layer is opened again"
            );
        }
        left.is_empty()
    }

    /// Whether the engine has stopped and no thread of it was left working.
    pub fn has_ended(&self) -> bool {
        self.is_stopped() && !self.left_running.load(Ordering::Acquire)
    }

    pub fn tell(&self, told: Told) {
        // The places of a layer recovered from this worker are what the
        // worker that has it now reads: before the pool is asked to let go
        // of any.
        let lost = match &told {
            Told::GivenBack { layer, .. } | Told::Whole { layer, .. } => self.is_lost(layer),
            Told::Pushed { layer, .. } => self.lost_with(layer).is_some(),
            _ => false,
        };
        if lost {
            tracing::debug!(?told, "of a layer recovered from this worker: not told");
            return;
        }
        if let Told::Whole {
            layer: AnyLayer::Disk(layer),
            ..
        } = &told
        {
            if let Ok(mut whole) = self.whole.lock() {
                whole.insert(layer.clone());
            }
            // Told whole, a closed layer's directory may be let go of.
            self.may_drop();
        }
        if let Told::Dropped(volume) = &told
            && let Some(identity) = self.identity.get()
            && let Err(error) = identity.dropped(volume)
        {
            tracing::error!(%volume, %error, "the store's identity cannot be written: the volume stays refused here until it is dropped again");
        }
        // A stopped engine tells the cluster nothing: nor does it let go of
        // a segment in its pool, which the cluster still lists.
        if self.is_stopped() {
            return;
        }
        let _ = self.give_back_later();
        let told = match told {
            Told::GivenBack { layer, segments } => {
                let segments = segments
                    .into_iter()
                    .map(|segment| (segment, None))
                    .collect();
                match self.let_go_of(&layer, segments) {
                    Some(segments) => Told::GivenBack { layer, segments },
                    None => return,
                }
            }
            told => told,
        };
        self.cluster.tell(told);
    }

    #[cfg(feature = "testing")]
    pub fn kept_back(&self) -> usize {
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Whether any segment given back is kept for a put still on its way.
    pub(super) fn keeps_any(&self) -> bool {
        !self
            .given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    /// Whether a segment of any of `layers`, given back, is kept for a put
    /// still on its way (see [`Self::keep_for_later`]).
    pub(super) fn keeps_any_of(&self, layers: &[AnyLayer]) -> bool {
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|kept| layers.contains(&kept.layer))
    }

    /// Owes the cluster that `layer`, made of `of`, is whole, until
    /// [`Self::tell_owed_whole`]: whether that was owed already.
    pub(super) fn owes_whole(&self, layer: &LayerName, of: Option<Vec<Place>>) -> bool {
        self.owed_wholes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(layer.clone(), of)
            .is_some()
    }

    /// Tells once more that `layer` is whole, if that is owed. Who finds it
    /// owed no more finds it told.
    pub(super) fn tell_owed_whole(&self, layer: &LayerName) {
        let mut owed = self
            .owed_wholes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(of) = owed.get(layer).cloned() {
            self.tell(Told::Whole {
                layer: AnyLayer::Disk(layer.clone()),
                of,
            });
            owed.remove(layer);
        }
    }

    /// Whether a place `layer` gave back is kept because a write may still land
    /// there, its connection lost with it on the way. One kept for a put on its
    /// way to a bucket is not meant: that put lands in no other life of the
    /// place.
    pub(super) fn keeps_astray_of(&self, layer: &AnyLayer) -> bool {
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|kept| kept.layer == *layer && self.pools.may_land_late(&kept.segment))
    }

    /// Tells the cluster `layer`'s log segments given back, each with its
    /// ordinal (see [`Self::give_back_as`]).
    pub(super) fn give_back_log(&self, layer: &AnyLayer, segments: Vec<((PoolName, u64), u32)>) {
        let segments = segments
            .into_iter()
            .map(|(segment, ordinal)| (segment, (SegmentKind::Log, ordinal)))
            .collect();
        self.give_back_as(layer, segments);
    }

    /// Tells the cluster `segments` of `layer` given back, each with which of
    /// the layer's it was: as [`Told::GivenBack`] is told, and one kept for a
    /// write on its way remembers which it was (see [`Kept::was`]).
    pub(super) fn give_back_as(&self, layer: &AnyLayer, segments: Vec<(Place, Which)>) {
        if self.is_stopped() || self.is_lost(layer) {
            return;
        }
        let _ = self.give_back_later();
        let segments = segments
            .into_iter()
            .map(|(segment, which)| (segment, Some(which)))
            .collect();
        if let Some(segments) = self.let_go_of(layer, segments) {
            self.cluster.tell(Told::GivenBack {
                layer: layer.clone(),
                segments,
            });
        }
    }

    /// Lets each pool of `segments`, given back by `layer`, go of it: those
    /// that can be told given back now, or None; one a write of which is on
    /// its way is kept, in the life it is given back in. The lives are read
    /// before the pools are asked, while the record still holds each for
    /// `layer`, told nothing: so the life kept is the one given back in, by
    /// construction.
    fn let_go_of(
        &self,
        layer: &AnyLayer,
        segments: Vec<(Place, Option<Which>)>,
    ) -> Option<Vec<(PoolName, u64)>> {
        let lives: Vec<u64> = segments
            .iter()
            .map(|(segment, _)| self.pools.life(segment))
            .collect();
        let places: Vec<(PoolName, u64)> = segments
            .iter()
            .map(|(segment, _)| segment.clone())
            .collect();
        let kept = self.pools.give_back(&places);
        let mut told = Vec::new();
        let mut keep = Vec::new();
        for ((segment, was), life) in segments.into_iter().zip(lives) {
            match kept.contains(&segment) {
                true => keep.push(Kept {
                    layer: layer.clone(),
                    segment,
                    life,
                    was,
                }),
                false => told.push(segment),
            }
        }
        if !keep.is_empty() {
            let kept: Vec<&(PoolName, u64)> = keep.iter().map(|kept| &kept.segment).collect();
            tracing::info!(%layer, segments = ?kept, "segments given back with a write still on its way are kept, and given back once it has landed");
            self.given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend(keep);
        }
        (!told.is_empty()).then_some(told)
    }

    /// The place `layer` gave back as its segment `which`, while a write of
    /// that segment may still land there: it is the layer's to use for the
    /// same segment again, and kept no more. Were another place taken for it,
    /// a server that starts in between would find both, and not know which of
    /// them is the layer's. What may land there is what is written there anew:
    /// a header names nothing but the layer and which segment it is.
    pub(super) fn kept_as(&self, layer: &AnyLayer, which: Which) -> Option<Segment> {
        let mut kept = self
            .given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let at = kept.iter().position(|kept| {
            kept.layer == *layer
                && kept.was == Some(which)
                && self.pools.may_land_late(&kept.segment)
        })?;
        let (on, at) = kept.remove(at).segment;
        Some(Segment {
            on,
            at,
            usage: Use::Held {
                by: self.pools.node.clone(),
                layer: layer.clone(),
            },
        })
    }

    /// Gives back what was kept for a write still on its way, now let go of:
    /// whether anything was. What is kept stays in the list while it is
    /// tried, so that a wait for a layer's kept give-backs (a drop's, a
    /// let-go's, a freeze's) never finds it gone while it is still on its
    /// way; each is taken off only once let go of, by the one caller that
    /// takes it off, who alone tells it given back. The pools are asked with
    /// the list let go of: they answer writes waiting on what they let go
    /// of, which may tell the cluster.
    pub(super) fn give_back_later(&self) -> bool {
        let waiting: Vec<Kept> = {
            let mut kept = self
                .given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            kept.retain(|kept| !self.is_lost(&kept.layer));
            kept.clone()
        };
        if waiting.is_empty() {
            return false;
        }
        // Each is let go of in the life it was given back in: a copy taken
        // here may be tried after the place was granted again or found as
        // another layer's, and then lets go of nothing of that life (None),
        // and is not told: the record has freed it already.
        let tried: Vec<(Kept, Option<LetGo>)> = waiting
            .into_iter()
            .map(|kept| {
                let answer = self.pools.give_back_in(&kept.segment, kept.life);
                (kept, answer)
            })
            .filter(|(_, answer)| *answer != Some(LetGo::NotYet))
            .collect();
        let mut done: Vec<(AnyLayer, Vec<(PoolName, u64)>)> = Vec::new();
        {
            let mut kept = self
                .given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (entry, answer) in tried {
                let Some(at) = kept.iter().position(|held| *held == entry) else {
                    continue;
                };
                let Kept { layer, segment, .. } = kept.remove(at);
                if answer.is_none() {
                    continue;
                }
                match done.iter_mut().find(|(held, _)| *held == layer) {
                    Some((_, segments)) => segments.push(segment),
                    None => done.push((layer, vec![segment])),
                }
            }
        }
        let handed = !done.is_empty();
        for (layer, segments) in done {
            self.cluster.tell(Told::GivenBack { layer, segments });
        }
        handed
    }

    /// Waits until no give-back of `layers` is kept for a put on its way,
    /// handing back what has landed meanwhile, until `until`.
    pub(super) fn kept_handed_back(
        &self,
        layers: &[AnyLayer],
        until: Instant,
    ) -> Result<(), KeptWait> {
        loop {
            let _ = self.give_back_later();
            if !self.keeps_any_of(layers) {
                return Ok(());
            }
            // Stopped: nothing is told, and the wait does not hold the stop.
            if self.is_stopped() {
                return Err(KeptWait::Stopped);
            }
            if Instant::now() >= until {
                return Err(KeptWait::Late);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits, within the shared bound, until no give-back of `layer` is kept
    /// for a put on its way, before the cluster is told it `what` (whole, or
    /// a point's state kept): that frees every place this worker holds for
    /// the layer that the report does not name, and a kept one would be
    /// freed, and could be granted again, under its put.
    pub(super) fn kept_gone_before(&self, layer: &AnyLayer, what: &str) -> Result<(), EngineError> {
        match self.kept_handed_back(
            std::slice::from_ref(layer),
            Instant::now() + self.kept_waits_most(),
        ) {
            Ok(()) => Ok(()),
            Err(KeptWait::Stopped) => Err(EngineError::Stopped),
            Err(KeptWait::Late) => Err(EngineError::Invalid(format!(
                "layer {layer}: a segment it gave back is still kept for a put on its way; it is not told {what} yet"
            ))),
        }
    }

    /// How long a wait for kept give-backs lasts at most.
    pub(super) fn kept_waits_most(&self) -> Duration {
        Duration::from_millis(self.kept_waits_most_ms.load(Ordering::Acquire))
    }

    /// Takes `segment`, granted to `layer`, as its `kind` segment `ordinal`.
    /// The cluster grants only a place it has freed: what was kept of it for
    /// a put of its life before is let go of here, and never given back
    /// later in the pool, where it would let go of the new life's writes.
    pub(super) fn take(
        &self,
        segment: Segment,
        kind: SegmentKind,
        ordinal: u32,
        layer: &AnyLayer,
    ) -> Result<PoolPlace, EngineError> {
        let place = (segment.on.clone(), segment.at);
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|kept| kept.segment != place);
        self.pools.take(segment, kind, ordinal, layer)
    }

    /// Finds `layer`'s places among `segments` (see [`Pools::find`]), as
    /// [`Self::adopt`] adopts them.
    pub(super) fn find(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<Found, EngineError> {
        let found = self.pools.find(layer, segments)?;
        self.adopt(layer, &found);
        Ok(found)
    }

    /// Finds `layer`'s places among `segments` (see [`Pools::find_all`]), as
    /// [`Self::adopt`] adopts them.
    pub(super) fn find_all(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<Found, EngineError> {
        let found = self
            .pools
            .find_all(layer, &self.not_gone(layer, segments))?;
        self.adopt(layer, &found);
        Ok(found)
    }

    /// Finds `layer`'s places for its writer (see [`Pools::find_writing`]),
    /// as [`Self::adopt`] adopts them.
    pub(super) fn find_writing(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<(Found, Vec<super::layer::Settled>), EngineError> {
        let segments = self.not_gone(layer, segments);
        let (found, settled) = self.pools.find_writing(layer, &segments)?;
        self.adopt(layer, &found);
        Ok((found, settled))
    }

    /// `segments` without those `layer` gave back as none of its segments and
    /// that are kept for a write on its way. That write may be the header that
    /// was missing there: taken for the layer's once it has landed, the place
    /// would be given back while it is used.
    fn not_gone(&self, layer: &AnyLayer, segments: &[Segment]) -> Vec<Segment> {
        let kept = self
            .given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let is_gone = |segment: &Segment| {
            kept.iter().any(|kept| {
                kept.was.is_none()
                    && kept.layer == *layer
                    && (&kept.segment.0, kept.segment.1) == (&segment.on, segment.at)
            })
        };
        segments
            .iter()
            .filter(|segment| !is_gone(segment))
            .cloned()
            .collect()
    }

    /// Takes the places found as `layer`'s as its own here. One kept for a
    /// put of another layer's life before was freed by the record and is
    /// `layer`'s now, adopted without a grant (an open, a take-over, a
    /// follow of a layer that came here): what was kept of it is let go of
    /// here, and it begins a new life in its pool, so that no give-back of
    /// the life before lets go of anything of this one. One kept for
    /// `layer` itself is still its own give-back, owed, and stays kept.
    fn adopt(&self, layer: &AnyLayer, found: &Found) {
        let kinds = [
            (SegmentKind::Log, &found.log),
            (SegmentKind::Map, &found.map),
            (SegmentKind::Memory, &found.memory),
            (SegmentKind::State, &found.state),
            (SegmentKind::Checkpoint, &found.checkpoint),
        ];
        let places: Vec<((PoolName, u64), (SegmentKind, u32))> = kinds
            .iter()
            .flat_map(|(kind, places)| {
                places
                    .iter()
                    .map(|(ordinal, place)| ((place.name.clone(), place.at), (*kind, *ordinal)))
            })
            .collect();
        // Another life: the place found for another layer, or for this one
        // as another of its segments than the one it gave back.
        let another = |kept: &Kept| {
            places.iter().any(|(segment, as_found)| {
                *segment == kept.segment
                    && (kept.layer != *layer || kept.was.is_some_and(|was| was != *as_found))
            })
        };
        let overtaken: Vec<(PoolName, u64)> = {
            let mut kept = self
                .given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let overtaken: Vec<(PoolName, u64)> = kept
                .iter()
                .filter(|kept| another(kept))
                .map(|kept| kept.segment.clone())
                .collect();
            kept.retain(|kept| !overtaken.contains(&kept.segment));
            overtaken
        };
        for segment in &overtaken {
            tracing::info!(%layer, ?segment, "a place kept for a put of a life before is found as this layer's in another: what was kept of it is let go of");
            self.pools.new_life(segment);
        }
    }

    /// Says that a local copy may have become droppable, once the state that
    /// makes it so is in place: a layer opened here, or one no longer open,
    /// pushed or used, what was written pushed through another segment, or
    /// a layer whole in the pool. (A fetched chunk kept says it through
    /// [`said_droppable`].)
    pub fn may_drop(&self) {
        said_droppable(&self.droppable);
    }

    /// How many times [`Shared::may_drop`] was said so far.
    pub fn droppable_count(&self) -> u64 {
        *self
            .droppable
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Waits at most `at_most` for [`Shared::may_drop`] to be said after
    /// `seen`, its count when the caller last looked, or for the engine to
    /// stop.
    pub fn wait_droppable(&self, seen: u64, at_most: Duration) {
        let (count, changed) = &*self.droppable;
        let count = count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = changed
            .wait_timeout_while(count, at_most, |count| *count == seen && !self.is_stopped())
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }

    /// Whether this engine has told the cluster that the layer is whole in
    /// the pool.
    pub fn told_whole(&self, layer: &super::cluster::LayerName) -> bool {
        self.whole.lock().is_ok_and(|whole| whole.contains(layer))
    }

    /// A segment granted to a layer of memory or a point's state, written
    /// by this worker alone, once, and sealed. Its pool is told it is fresh
    /// when it is taken ([`super::place::Pools::take`]), as any grant's is.
    pub fn segment_written_once(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.segment(layer)
    }

    /// A segment for `layer`, asked of the cluster once what was kept back
    /// for a write on its way and has landed since is given back: a place
    /// kept back goes back as a layer next asks for one, told or not.
    pub fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        let _ = self.give_back_later();
        let asked = self.cluster.segment(layer);
        let mut full = self
            .full
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &asked {
            Ok(_) => *full = None,
            Err(Asking::No(PoolFull)) => *full = Some(Instant::now()),
            // That says nothing of the pool.
            Err(Asking::Unanswered(_)) => {}
        }
        drop(full);
        asked
    }

    /// Whether the pool had no free segment a moment ago: what waits for it then
    /// would wait on any other server too.
    pub fn is_full(&self) -> bool {
        self.full
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some_and(|said| said.elapsed() < FULL_FOR)
    }

    /// A loan for `layer`, asked as [`Self::segment`] is.
    pub fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        let _ = self.give_back_later();
        self.cluster.lend(layer, count, returns)
    }

    pub fn segment_waiting(
        &self,
        layer: &AnyLayer,
        ended: impl Fn() -> bool,
    ) -> Result<Segment, EngineError> {
        let mut wait = Duration::from_millis(50);
        loop {
            if ended() {
                return Err(EngineError::Stopped);
            }
            match self.segment(layer.clone()) {
                Ok(segment) => return Ok(segment),
                Err(Asking::No(PoolFull)) => {
                    tracing::warn!(%layer, "the pool has no free segment; asking again")
                }
                Err(Asking::Unanswered(why)) => {
                    tracing::warn!(%layer, why, "no answer to a segment asked for; asking again")
                }
            }
            if self.pause(wait) {
                return Err(EngineError::Stopped);
            }
            wait = (wait * 2).min(Duration::from_secs(5));
        }
    }

    pub fn pause(&self, wait: Duration) -> bool {
        let step = Duration::from_millis(20);
        let mut waited = Duration::ZERO;
        while waited < wait {
            if self.is_stopped() {
                return true;
            }
            thread::sleep(step);
            waited += step;
        }
        self.is_stopped()
    }
}
