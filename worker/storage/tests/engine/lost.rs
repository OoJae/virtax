//! What a worker that is gone left of a disk, closed by another. Where the
//! log of a layer ends has tests of its own, in [`super::lost_log`].

use super::lost_log::{BLOCK_BYTES, Log, named, w};
use super::*;
use std::sync::atomic::AtomicUsize;
use virtax_storage::engine::{BLOCK, Descriptor, SegmentHeader, SegmentKind};

const SIZE: u64 = 32 * MIB;

fn v() -> VolumeName {
    VolumeName::from("v")
}

/// Everything told closed of `v`, in order: each layer with its places.
fn closings(place: &Place) -> Vec<(String, Vec<ClosedLayer>, Option<LayerName>)> {
    place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::Closed {
                attempt,
                layers,
                live,
                ..
            } => Some((attempt, layers, live)),
            _ => None,
        })
        .collect()
}

fn agreed(place: &Place) {
    let state = place.record.state.lock().expect("record");
    assert!(state.not_closed.is_empty(), "{:?}", state.not_closed);
    assert!(state.volumes.values().all(|volume| volume.lost.is_none()));
}

/// `v` open on worker-0, `writes` written to it, all of it in the pool, and
/// the worker gone.
fn left_by_worker_0(place: &Place, writes: usize) -> Model {
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&v()).expect("warm");
    scribble(&mut model, &disk, 7, writes);
    disk.flush().expect("a flush");
    settle(&engine);
    let _ = engine.stop();
    model
}

#[test]
fn a_disk_that_is_open_here_is_not_closed() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&v()).expect("warm");
    disk.write(0, &pattern(1, BLOCK)).expect("a write");
    settle(&engine);
    place.record.lose("v", "worker-0", "t1");
    let refused = engine.close_lost(&v(), "t1").expect_err("it is open");
    assert!(matches!(refused, EngineError::Invalid(_)), "{refused}");
    assert!(refused.to_string().contains("is open here"), "{refused}");
    assert!(closings(&place).is_empty());
}

/// Two volumes have a frozen layer in common. The one is open here, and the
/// layer is still pushed; the other was lost and is this same worker's again.
/// It is closed once the layer is whole, and that keeps the map it has.
#[test]
fn a_layer_that_is_still_written_here_is_not_closed_for_another_volume() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let disk = engine.warm(&v()).expect("warm");
    scribble(&mut model, &disk, 7, 100);
    pool.hold();
    engine.freeze(&v(), LayerName::from("v-1")).expect("freeze");
    let u = VolumeName::from("u");
    for (name, live) in [("v", "v-1"), ("u", "u-1")] {
        place
            .record
            .put(name, SIZE, &["v-0"], Some(live), Some("worker-0"));
    }
    place.record.lose("u", "worker-0", "t1");
    let refused = engine.close_lost(&u, "t1").expect_err("it is written here");
    assert!(matches!(refused, EngineError::Invalid(_)), "{refused}");
    assert!(closings(&place).is_empty());
    pool.let_go();
    settle(&engine);
    model.check(&disk);
    engine.close_lost(&u, "t1").expect("closed");
    agreed(&place);
    let layers = closings(&place).remove(0).1;
    assert!(layers[0].of.contains(&map_of(&place, "v-0")));
    model.check(&disk);
    model.check(&engine.warm(&u).expect("warm"));
}

/// A worker that followed a volume on its way here has it to close once the
/// one it was on is gone: what it had read of the log is let go of.
#[test]
fn a_volume_that_was_followed_is_not_once_it_is_closed() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 100);
    let engine = place.worker("worker-1");
    engine.follow(&v(), None).expect("a follow");
    assert_eq!(engine.followed_volumes().expect("followed"), [v()]);
    place.record.lose("v", "worker-1", "t1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    assert!(engine.followed_volumes().expect("followed").is_empty());
    model.check(&engine.warm(&v()).expect("warm"));
}

/// A server that is new has nothing of the volumes the cluster has open on
/// it, and serves none of them from less than it wrote. A lost one was never
/// written there: it is closed, and served.
#[test]
fn a_lost_volume_is_closed_and_served_by_a_server_that_is_new() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 100);
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    let store = place.dir.path().join("worker-1");
    let (identity, _) = virtax_storage::identity::Identity::open(&store).expect("a store");
    let id = identity.id().to_owned();
    engine.keep_identity(Arc::new(identity));
    assert!(engine.known_store(&id, &[v()]).expect("known"));
    let told = place.record.told();
    assert!(!told.iter().any(|told| matches!(told, Told::Behind { .. })));
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    model.check(&engine.warm(&v()).expect("warm"));
}

/// Nothing of the old worker's is written, named that the layer is not made
/// of, or given back: its places stay its own until it says that it writes
/// no more.
#[test]
fn what_the_old_worker_has_is_left_as_it_is() {
    let mut log = Log::new();
    let end = log.lay(0, (0..5).map(w));
    log.lay(1, [w(5)]);
    log.checkpoint(0, 0, end, &[w(0), w(1), w(2), w(3), w(4)]);
    let begun = log.granted(SegmentKind::Map, 0);
    let place = &log.place;
    let bytes = |at: u64| {
        let mut bytes = vec![0; place.segment as usize];
        place.pool_read(at, &mut bytes);
        bytes
    };
    let had = place.record.held_by("worker-0", "v-0");
    let held: Vec<(u64, Vec<u8>)> = had.iter().map(|(_, at)| (*at, bytes(*at))).collect();
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(place);
    assert_eq!(named(&log.on(&engine)), "w0 w1 w2 w3 w4 w5");
    assert!(held.iter().all(|(at, was)| bytes(*at) == *was));
    let told = place.record.told();
    assert!(
        !told
            .iter()
            .any(|told| matches!(told, Told::GivenBack { .. }))
    );
    // The checkpoint and the map it began: the layer is made of neither.
    let still = place.record.held_by("worker-0", "v-0");
    assert_eq!(still.len(), 2);
    assert!(still.iter().any(|(_, at)| *at == begun));
}

/// A pool where something else happens right before one of the reads.
struct Interrupted {
    pool: Arc<dyn PoolIo>,
    reads: AtomicU64,
    before: u64,
    happens: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Interrupted {
    fn reads_one(&self) {
        if self.reads.fetch_add(1, Ordering::SeqCst) == self.before
            && let Some(happens) = self.happens.lock().expect("happens").take()
        {
            happens();
        }
    }
}

impl Through for Interrupted {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.reads_one();
        self.pool.read(at, into)
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.reads_one();
        self.pool.read_then(at, len, done);
    }

    fn flush_others(&self) -> Result<(), PoolFailure> {
        self.pool.flush_others()
    }
}

through!(Interrupted);

/// A worker that is cut off and not gone writes on while it is read: the rest
/// of its log, into the segment read and into the next one, a checkpoint past
/// that, and the layer's map. At whatever moment this lands, what is closed
/// is the disk as it was after some first part of its writes, with all that
/// was there before, and stays that.
#[test]
fn a_worker_that_writes_on_while_it_is_read_takes_nothing_from_what_was_there() {
    for with_a_map in [false, true] {
        for before in 0.. {
            let mut log = Log::new();
            log.lay(0, (0..5).map(w));
            let end = log.lay(1, [w(5), w(6)]);
            let covers: Vec<_> = (0..3).map(w).collect();
            log.checkpoint(0, 0, 16 * BLOCK_BYTES, &covers);
            log.placed(2);
            let slot = log.granted(SegmentKind::Checkpoint, 1);
            let map = log.granted(SegmentKind::Map, 0);
            // What lands late, in the order its writer has it land.
            log.late = Some(Vec::new());
            log.lay_from(1, end, [w(7), w(8)]);
            let last = log.lay(2, [w(9), w(10)]);
            let all: Vec<_> = (0..11).map(w).collect();
            let whole = log.map_of(2, last, &all);
            let mut lands = log.late.take().expect("late");
            lands.push((slot + BLOCK_BYTES, whole.clone()));
            if with_a_map {
                lands.push((map + BLOCK_BYTES, whole));
            }

            let place = &log.place;
            place.record.lose("v", "worker-1", "t1");
            let base = place.base();
            let pool = Arc::new(Interrupted {
                pool: place.base(),
                reads: AtomicU64::new(0),
                before,
                happens: Mutex::new(Some(Box::new(move || {
                    for (at, bytes) in lands {
                        base.write(at, &bytes).expect("a late write");
                    }
                }))),
            });
            let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
            engine.close_lost(&v(), "t1").expect("closed");
            agreed(place);
            let landed = pool.happens.lock().expect("happens").is_none();
            let has = log.on(&engine);
            assert!(has.len() >= 7, "before read {before}: {}", named(&has));
            assert!(
                has.iter()
                    .enumerate()
                    .all(|(at, batch)| *batch == (0, at as u64)),
                "before read {before}: {}",
                named(&has)
            );
            assert!(!closings(place)[0].1[0].of.iter().any(|(_, at)| *at == map));
            let _ = engine.stop();
            if !landed {
                assert!(before > 10, "it reads at least that often");
                assert_eq!(has.len(), 7);
                break;
            }
        }
    }
}

/// `v` reads as `model` on a worker that has nothing of it.
fn reads_on(place: &Place, node: &str, model: &Model) {
    let volume = place.record.volume("v");
    let frozen: Vec<&str> = volume.chain.frozen.iter().map(LayerName::as_str).collect();
    let live = volume.chain.live.as_ref().map(LayerName::as_str);
    place.record.put("v", SIZE, &frozen, live, Some(node));
    let engine = place.worker(node);
    model.check(&engine.warm(&v()).expect("warm on another worker"));
    let _ = engine.stop();
}

#[test]
fn what_a_worker_left_is_closed_and_reads_the_same_everywhere() {
    for writes in [3, 60, 700, 2500] {
        let place = Place::small();
        let mut model = left_by_worker_0(&place, writes);
        place.record.lose("v", "worker-1", "t1");
        let engine = place.worker("worker-1");
        assert!(matches!(engine.warm(&v()), Err(EngineError::Lost(_))));
        engine.close_lost(&v(), "t1").expect("closed");
        agreed(&place);
        let disk = engine.warm(&v()).expect("warm");
        model.check(&disk);
        scribble(&mut model, &disk, 8, 300);
        disk.flush().expect("a flush");
        settle(&engine);
        model.check(&disk);
        let _ = engine.stop();
        reads_on(&place, "worker-2", &model);
        assert!(place.record.held_by("worker-1", "v-0").is_empty());
    }
}

#[test]
fn a_layer_of_zeroes_alone_is_closed() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let model = Model::new(SIZE);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&v()).expect("warm");
    disk.write_zeroes(0, 8 * MIB).expect("zeroes");
    disk.flush().expect("a flush");
    settle(&engine);
    let _ = engine.stop();
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    model.check(&engine.warm(&v()).expect("warm"));
    let _ = engine.stop();
    reads_on(&place, "worker-2", &model);
}

#[test]
fn a_write_that_lands_after_the_closing_changes_nothing() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    let gone = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let disk = gone.warm(&v()).expect("warm");
    scribble(&mut model, &disk, 7, 700);
    settle(&gone);
    // From here on nothing the worker writes reaches the pool in time.
    pool.passes_headers_of.store(0, Ordering::SeqCst);
    pool.hold();
    disk.write(MIB, &pattern(3, 3 * MIB as usize))
        .expect("a write");
    while pool.holds() == 0 {
        thread::sleep(Duration::from_millis(5));
    }
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    let disk = engine.warm(&v()).expect("warm");
    model.check(&disk);
    let _ = engine.stop();
    pool.let_go();
    thread::sleep(Duration::from_millis(300));
    reads_on(&place, "worker-2", &model);
    let _ = gone.stop();
    reads_on(&place, "worker-3", &model);
}

#[test]
fn only_the_first_part_of_a_push_cut_in_two_is_read() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    let gone = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let disk = gone.warm(&v()).expect("warm");
    model.write(&disk, 0, &pattern(1, MIB as usize));
    settle(&gone);
    pool.hold();
    // One push of three pieces: the second lands, the first does not.
    disk.write(4 * MIB, &pattern(2, 3 * MIB as usize / 2))
        .expect("a write");
    while pool.holds() < 1 {
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(100));
    if pool.holds() > 1 {
        let first = pool
            .held
            .lock()
            .expect("held")
            .as_mut()
            .expect("held")
            .remove(0);
        pool.let_one_go();
        drop(first);
    }
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    model.check(&engine.warm(&v()).expect("warm"));
    pool.fail();
    let _ = gone.stop();
}

/// The record as it was: what was agreed since is not.
fn as_before(place: &Place, volumes: HashMap<VolumeName, Volume>, segments: Vec<Segment>) {
    let mut state = place.record.state.lock().expect("record");
    state.volumes = volumes;
    state.segments = segments;
    state.closed.clear();
}

#[test]
fn closed_again_it_names_the_same_places_and_writes_nothing() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 700);
    place.record.lose("v", "worker-1", "t1");
    let volumes = place.record.state.lock().expect("record").volumes.clone();
    {
        let engine = place.worker("worker-1");
        engine.close_lost(&v(), "t1").expect("closed");
        let _ = engine.stop();
    }
    // The word never got to the cluster: what was granted stays granted.
    let segments: Vec<Segment> = {
        let state = place.record.state.lock().expect("record");
        let of: Vec<(PoolName, u64)> = closings_of(&state);
        state
            .segments
            .iter()
            .cloned()
            .map(|mut segment| {
                if let Use::Sealed { layer } = &segment.usage {
                    assert!(of.contains(&(segment.on.clone(), segment.at)));
                    let mut header = vec![0; BLOCK];
                    place.pool_read(segment.at, &mut header);
                    let header = SegmentHeader::decode(&header).expect("a header");
                    segment.usage = Use::Held {
                        by: NodeName::from(header.node.as_str()),
                        layer: layer.clone(),
                    };
                }
                segment
            })
            .collect()
    };
    as_before(&place, volumes, segments);
    let before = place.pool_snapshot();
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed again");
    agreed(&place);
    assert!(place.pool_snapshot() == before, "nothing was written");
    let told = closings(&place);
    assert_eq!(told.len(), 2);
    assert_eq!(told[0].1, told[1].1);
    model.check(&engine.warm(&v()).expect("warm"));
}

fn closings_of(state: &State) -> Vec<(PoolName, u64)> {
    state
        .told
        .iter()
        .filter_map(|(_, told)| match told {
            Told::Closed { layers, .. } => Some(layers.clone()),
            _ => None,
        })
        .flatten()
        .flat_map(|closed| closed.of)
        .collect()
}

/// A pool that takes this many writes and flushes, and none after them: its
/// worker ends there.
struct EndsAfter {
    pool: Arc<dyn PoolIo>,
    left: AtomicU64,
}

impl EndsAfter {
    fn takes(&self) -> Result<(), PoolFailure> {
        self.left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .map(|_| ())
            .map_err(|_| PoolFailure("the worker has ended".to_owned()))
    }
}

impl Through for EndsAfter {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.takes()?;
        self.pool.write(at, data)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.takes()?;
        self.pool.flush()
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        match self.takes() {
            Ok(()) => self.pool.write_then(at, data, done),
            Err(failure) => done(Err(failure)),
        }
    }
}

through!(EndsAfter);

#[test]
fn a_closing_cut_short_anywhere_is_taken_up_with_the_place_it_had() {
    for takes in 0.. {
        let mut log = Log::new();
        log.lay(0, (0..5).map(w));
        let place = &log.place;
        place.record.lose("v", "worker-1", "t1");
        let engine = place.worker_on(
            "worker-1",
            Arc::new(EndsAfter {
                pool: place.base(),
                left: AtomicU64::new(takes),
            }),
        );
        let ended = engine.close_lost(&v(), "t1").is_err();
        let _ = engine.stop();
        if !ended {
            // Two flushes, and a header and a map, each written and flushed.
            assert!(takes >= 6, "{takes} writes and flushes");
            agreed(place);
            break;
        }
        assert!(closings(place).is_empty(), "told after {takes}");
        let had = place.record.held_by("worker-1", "v-0");
        // The first two are flushes of what the lost worker wrote: before it
        // is read, and before a place is asked for.
        assert_eq!(had.len(), usize::from(takes > 1), "after {takes}");
        let engine = place.worker("worker-1");
        engine.close_lost(&v(), "t1").expect("closed");
        agreed(place);
        let of: BTreeSet<_> = closings(place)[0].1[0].of.iter().cloned().collect();
        assert!(had.is_subset(&of), "{had:?} {of:?}");
        assert_eq!(of.len(), 2, "one map and one segment of the log");
        assert_eq!(named(&log.on(&engine)), "w0 w1 w2 w3 w4");
    }
}

/// What a pool's target has in no more than its cache, whoever wrote it: a
/// power cut there takes what was not flushed.
struct Target {
    pool: Arc<dyn PoolIo>,
    before: Mutex<Vec<(u64, Vec<u8>)>>,
}

impl Target {
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        let mut was = vec![0; data.len()];
        self.pool.read(at, &mut was)?;
        self.before.lock().expect("before").push((at, was));
        self.pool.write(at, data)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.before.lock().expect("before").clear();
        self.pool.flush()
    }

    fn power_cut(&self) {
        let before = std::mem::take(&mut *self.before.lock().expect("before"));
        for (at, was) in before.iter().rev() {
            self.pool.write(*at, was).expect("what it had before");
        }
    }
}

/// One worker's way to a [`Target`]. As a pool's client does, it sends a
/// flush only for what it wrote itself, but for one asked for others.
struct Client {
    target: Arc<Target>,
    wrote: AtomicBool,
    writes: AtomicU64,
    /// How many of its flushes are good before those that fail, and how many
    /// do.
    good: AtomicU64,
    fail: AtomicU64,
    /// Whether the target has lost what it had to keep when one fails.
    loses: bool,
}

impl Client {
    fn of(target: &Arc<Target>, good: u64, fail: u64, loses: bool) -> Arc<Self> {
        Arc::new(Self {
            target: Arc::clone(target),
            wrote: AtomicBool::new(false),
            writes: AtomicU64::new(0),
            good: AtomicU64::new(good),
            fail: AtomicU64::new(fail),
            loses,
        })
    }

    fn flushed(&self, for_others: bool) -> Result<(), PoolFailure> {
        if !self.wrote.swap(false, Ordering::SeqCst) && !for_others {
            return Ok(());
        }
        let one_of = |count: &AtomicU64| {
            let less = |left: u64| left.checked_sub(1);
            count
                .try_update(Ordering::SeqCst, Ordering::SeqCst, less)
                .is_ok()
        };
        if !one_of(&self.good) && one_of(&self.fail) {
            if self.loses {
                self.target.power_cut();
            }
            return Err(PoolFailure("the pool keeps nothing".to_owned()));
        }
        self.target.flush()
    }
}

impl Through for Client {
    fn inner(&self) -> &dyn PoolIo {
        &*self.target.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.wrote.store(true, Ordering::SeqCst);
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.target.write(at, data)
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        done(Through::write(self, at, &data));
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.flushed(false)
    }

    fn flush_others(&self) -> Result<(), PoolFailure> {
        self.flushed(true)
    }
}

through!(Client);

/// The log of `v-0` with five batches, the last of them in the target's cache
/// alone: its writer was gone before it had it flushed. The place has
/// something else there otherwise.
fn log_with_its_end_in_the_cache() -> (Log, Arc<Target>) {
    let mut log = Log::new();
    let end = log.lay(0, (0..5).map(w));
    let place = &log.place;
    let target = Arc::new(Target {
        pool: place.base(),
        before: Mutex::default(),
    });
    let batch = 5 * BLOCK;
    let at = log.segments[&0] + end - batch as u64;
    let mut last = vec![0; batch];
    place.pool_read(at, &mut last);
    place.pool_write(at, &vec![0xaa; batch]);
    target.write(at, &last).expect("a write");
    (log, target)
}

/// What `v` has on a third worker once the pool's power was cut.
fn after_a_power_cut(log: &Log, target: &Target) -> String {
    target.power_cut();
    let volume = log.place.record.volume("v");
    let frozen: Vec<&str> = volume.chain.frozen.iter().map(LayerName::as_str).collect();
    let live = volume.chain.live.as_ref().map(LayerName::as_str);
    log.place
        .record
        .put("v", volume.size, &frozen, live, Some("worker-2"));
    named(&log.on(&log.place.worker("worker-2")))
}

/// A closing ends at every flush in turn, and is ordered again. At some time
/// it finds the map it wrote before, and has nothing to write: then what is
/// in the target's cache was written by another, by itself in the life
/// before, and is flushed all the same.
#[test]
fn nothing_is_told_before_the_pool_keeps_all_the_layer_is_made_of() {
    let (log, target) = log_with_its_end_in_the_cache();
    let place = &log.place;
    place.record.lose("v", "worker-1", "t1");
    for flushes in 0.. {
        let client = Client::of(&target, flushes, u64::MAX, false);
        let engine = place.worker_on("worker-1", Arc::clone(&client) as Arc<dyn PoolIo>);
        let closed = engine.close_lost(&v(), "t1");
        let _ = engine.stop();
        if closed.is_ok() {
            assert!(flushes > 0, "it was flushed");
            assert_eq!(client.writes.load(Ordering::SeqCst), 0);
            break;
        }
        assert!(closings(place).is_empty(), "after {flushes} flushes");
    }
    agreed(place);
    assert_eq!(after_a_power_cut(&log, &target), "w0 w1 w2 w3 w4");
}

/// With a flush that fails the target may lose all it was to keep: the end of
/// the log, or the map. The one is not in the map then, and the other is
/// written once more and not only flushed.
#[test]
fn what_a_failed_flush_took_is_not_part_of_the_layer() {
    for flushes in 0.. {
        let (log, target) = log_with_its_end_in_the_cache();
        let place = &log.place;
        place.record.lose("v", "worker-1", "t1");
        let client = Client::of(&target, flushes, 1, true);
        let engine = place.worker_on("worker-1", Arc::clone(&client) as Arc<dyn PoolIo>);
        if engine.close_lost(&v(), "t1").is_err() {
            assert!(closings(place).is_empty());
            engine.close_lost(&v(), "t1").expect("closed");
        }
        agreed(place);
        let _ = engine.stop();
        let has = match flushes {
            0 => "w0 w1 w2 w3",
            _ => "w0 w1 w2 w3 w4",
        };
        assert_eq!(
            after_a_power_cut(&log, &target),
            has,
            "after {flushes} flushes"
        );
        if client.fail.load(Ordering::SeqCst) > 0 {
            assert!(flushes > 2, "it flushes the log, a header and the map");
            break;
        }
    }
}

/// The pool's target is started again while the log is read, and has lost
/// what was in its cache: nobody says so to a worker that reads.
#[test]
fn what_a_target_loses_while_it_is_read_is_not_part_of_the_layer() {
    for before in 0.. {
        let (log, target) = log_with_its_end_in_the_cache();
        let place = &log.place;
        place.record.lose("v", "worker-1", "t1");
        let cut = Arc::clone(&target);
        let pool = Arc::new(Interrupted {
            pool: Client::of(&target, 0, 0, false),
            reads: AtomicU64::new(0),
            before,
            happens: Mutex::new(Some(Box::new(move || cut.power_cut()))),
        });
        let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
        engine.close_lost(&v(), "t1").expect("closed");
        agreed(place);
        let happened = pool.happens.lock().expect("happens").is_none();
        let _ = engine.stop();
        let has = after_a_power_cut(&log, &target);
        assert!(
            ["w0 w1 w2 w3", "w0 w1 w2 w3 w4"].contains(&has.as_str()),
            "{has}"
        );
        if !happened {
            assert!(before > 2, "{before}: the headers, the log and its end");
            assert_eq!(has, "w0 w1 w2 w3 w4");
            break;
        }
    }
}

/// Two volumes with a frozen layer in common that was not whole yet: the
/// closing of the one waits while the other writes the layer's map, and then
/// has only its own live layer left to close.
#[test]
fn a_layer_two_volumes_lost_is_closed_by_one_of_them() {
    let mut log = Log::new();
    log.lay(0, (0..5).map(w));
    let place = &log.place;
    let size = place.record.volume("v").size;
    let u = VolumeName::from("u");
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    place
        .record
        .put("u", size, &["v-0"], Some("u-1"), Some("worker-0"));
    place.record.lose("v", "worker-1", "t1");
    place.record.lose("u", "worker-1", "t2");
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.passes_headers_of
        .store(place.segment, Ordering::SeqCst);
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    thread::scope(|scope| {
        let first = scope.spawn(|| engine.close_lost(&v(), "t1"));
        while pool.holds() == 0 {
            thread::sleep(Duration::from_millis(5));
        }
        let second = scope.spawn(|| engine.close_lost(&u, "t2"));
        thread::sleep(Duration::from_millis(200));
        let writes = pool.holds();
        pool.let_go();
        assert_eq!(writes, 1, "one map is written");
        first.join().expect("no panic").expect("v closed");
        second.join().expect("no panic").expect("u closed");
    });
    agreed(place);
    assert!(place.record.held_by("worker-1", "v-0").is_empty());
    assert_eq!(named(&log.on(&engine)), "w0 w1 w2 w3 w4");
    let mut disk = vec![0; size as usize];
    let other = engine.warm(&u).expect("warm");
    other.read(0, &mut disk).expect("a read");
    assert!(disk.iter().any(|byte| *byte != 0));
}

#[test]
fn a_closing_ends_when_the_volume_is_recovered_again() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 700);
    place.record.lose("v", "worker-1", "t1");
    // The pool is full: the closing waits for a place.
    let taken: Vec<usize> = {
        let mut state = place.record.state.lock().expect("record");
        let free: Vec<usize> = (0..state.segments.len())
            .filter(|index| state.segments[*index].usage == Use::Free)
            .collect();
        for index in &free {
            state.segments[*index].usage = Use::Held {
                by: NodeName::from("worker-9"),
                layer: AnyLayer::Disk(LayerName::from("other")),
            };
        }
        free
    };
    let engine = place.worker("worker-1");
    let closing = {
        let engine = Arc::clone(&engine);
        thread::spawn(move || engine.close_lost(&v(), "t1"))
    };
    thread::sleep(Duration::from_millis(300));
    place.record.lose("v", "worker-2", "t2");
    assert!(matches!(
        closing.join().expect("no panic"),
        Err(EngineError::CalledOff(_))
    ));
    {
        let mut state = place.record.state.lock().expect("record");
        for index in taken {
            state.segments[index].usage = Use::Free;
        }
    }
    let other = place.worker("worker-2");
    other.close_lost(&v(), "t2").expect("closed");
    agreed(&place);
    model.check(&other.warm(&v()).expect("warm"));
    let _ = (engine.stop(), other.stop());
}

/// Recovered again to the same worker, a disk's next closing takes up the
/// place the last one had: no word of a worker about a layer recovered from
/// it counts, so it is not given back. Of a disk that is removed it is.
#[test]
fn a_closing_called_off_leaves_no_place_behind() {
    for removed in [false, true] {
        let mut log = Log::new();
        log.lay(0, (0..5).map(w));
        let place = &log.place;
        place.record.lose("v", "worker-1", "t1");
        let pool = Arc::new(WritesHeld::new(place.base()));
        pool.passes_headers_of
            .store(place.segment, Ordering::SeqCst);
        let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
        thread::scope(|scope| {
            let closing = scope.spawn(|| engine.close_lost(&v(), "t1"));
            while pool.holds() == 0 {
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(place.record.held_by("worker-1", "v-0").len(), 1);
            if removed {
                let mut state = place.record.state.lock().expect("record");
                state.volumes.remove(&v());
            } else {
                place.record.lose("v", "worker-1", "t2");
            }
            pool.let_go();
            assert!(matches!(
                closing.join().expect("no panic"),
                Err(EngineError::CalledOff(_))
            ));
        });
        assert!(closings(place).is_empty());
        if !removed {
            engine.close_lost(&v(), "t2").expect("closed");
            agreed(place);
            assert_eq!(closings(place)[0].1[0].of.len(), 2);
            assert_eq!(named(&log.on(&engine)), "w0 w1 w2 w3 w4");
        }
        assert!(place.record.held_by("worker-1", "v-0").is_empty());
    }
}

#[test]
fn what_a_second_worker_began_is_passed_over_by_the_third() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 700);
    place.record.lose("v", "worker-1", "t1");
    let volumes = place.record.state.lock().expect("record").volumes.clone();
    let second = place.worker("worker-1");
    second.close_lost(&v(), "t1").expect("closed");
    // Never agreed: the volume goes to a third.
    let segments: Vec<Segment> = {
        let state = place.record.state.lock().expect("record");
        state
            .segments
            .iter()
            .cloned()
            .map(|mut segment| {
                if let Use::Sealed { layer } = &segment.usage {
                    let mut header = vec![0; BLOCK];
                    place.pool_read(segment.at, &mut header);
                    let header = SegmentHeader::decode(&header).expect("a header");
                    segment.usage = Use::Held {
                        by: NodeName::from(header.node.as_str()),
                        layer: layer.clone(),
                    };
                }
                segment
            })
            .collect()
    };
    as_before(&place, volumes, segments);
    place.record.lose("v", "worker-2", "t2");
    let third = place.worker("worker-2");
    third.close_lost(&v(), "t2").expect("closed");
    agreed(&place);
    assert_eq!(place.record.held_by("worker-1", "v-0").len(), 1);
    model.check(&third.warm(&v()).expect("warm"));
    let _ = (second.stop(), third.stop());
    reads_on(&place, "worker-3", &model);
}

/// Two layers that are not whole, the older one with a place for its map that
/// has a header and nothing in it.
#[test]
fn several_layers_are_closed_with_a_map_the_old_worker_began_beside_them() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    let gone = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let disk = gone.warm(&v()).expect("warm");
    scribble(&mut model, &disk, 7, 300);
    settle(&gone);
    pool.passes_headers_of
        .store(place.segment, Ordering::SeqCst);
    pool.hold();
    gone.freeze(&v(), LayerName::from("v-1")).expect("freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    loop {
        // Asked in this order: what is held before its map has a place is a
        // checkpoint, and lands.
        match (pool.holds(), found_map_of(&place, "v-0")) {
            (0, _) => {}
            (_, Some(_)) => break,
            (_, None) => pool.let_one_go(),
        }
        thread::sleep(Duration::from_millis(5));
    }
    let begun = map_of_worker_0(&place);
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    let closed = &closings(&place)[0].1;
    assert_eq!(closed.len(), 2);
    assert_eq!(closed[0].layer.as_str(), "v-0");
    assert!(closed[1].of.is_empty(), "nothing was written to it");
    assert!(!closed[0].of.contains(&begun));
    assert_eq!(place.record.volume("v").chain.frozen.len(), 1);
    model.check(&engine.warm(&v()).expect("warm"));
    let _ = engine.stop();
    // It goes on with its map, and is not heard.
    pool.let_go();
    settle(&gone);
    let _ = gone.stop();
    assert_eq!(map_of_worker_0(&place), begun);
    reads_on(&place, "worker-2", &model);
}

/// The place of the map worker-0 writes for `v-0`, which stays its own.
fn map_of_worker_0(place: &Place) -> (PoolName, u64) {
    let map = map_of(place, "v-0");
    assert!(place.record.held_by("worker-0", "v-0").contains(&map));
    map
}

/// The first place that has a map of `layer`.
fn map_of(place: &Place, layer: &str) -> (PoolName, u64) {
    found_map_of(place, layer).expect("a place for its map")
}

fn found_map_of(place: &Place, layer: &str) -> Option<(PoolName, u64)> {
    let any = AnyLayer::Disk(LayerName::from(layer));
    let state = place.record.state.lock().expect("record");
    let of_layer = state
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(&any));
    of_layer
        .map(|segment| (segment.on.clone(), segment.at))
        .find(|(_, at)| {
            let mut header = vec![0; BLOCK];
            place.pool_read(*at, &mut header);
            SegmentHeader::decode(&header).is_ok_and(|header| header.kind == SegmentKind::Map)
        })
}

/// A layer that was lent segments gives back those its map does not reach
/// once that is safe, and says only after that it is whole. A worker gone
/// between the two leaves a log with holes behind its last checkpoint: what
/// was safe there is in its map alone. That is read, and is not named.
#[test]
fn a_whole_map_is_read_where_the_log_has_holes() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let state = || place.record.state.lock().expect("record");
    state().unheard.insert(NodeName::from("worker-0"));
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    pool.passes_headers_of
        .store(place.segment, Ordering::SeqCst);
    let gone = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let disk = gone.warm(&v()).expect("warm");
    for index in 0..8 {
        model.write(
            &disk,
            index * 4 * MIB,
            &pattern(index + 1, 4 * MIB as usize),
        );
    }
    settle(&gone);
    pool.hold();
    // Six segments are read no more, and the log needs places for three.
    model.zero(&disk, 0, 24 * MIB);
    for round in 0..3 {
        model.write(&disk, 24 * MIB, &pattern(20 + round, 4 * MIB as usize));
    }
    {
        let mut state = state();
        state.kept = state.free();
    }
    let until = Instant::now() + Duration::from_secs(60);
    while stats(&gone, "v-0").owed == 0 {
        assert!(Instant::now() < until, "lent nothing");
        pool.let_one_go();
        thread::sleep(Duration::from_millis(5));
    }
    gone.freeze(&v(), LayerName::from("v-1")).expect("freeze");
    state().kept = 0;
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    model.write(&disk, 0, &pattern(30, MIB as usize));
    pool.let_go();
    settle(&gone);
    let given_back = stats(&gone, "v-0").given_back;
    let _ = gone.stop();
    let (checkpoint, last) = checkpoint_and_last_segment(&place);
    let from = (checkpoint / place.segment) as u32;
    assert!(
        given_back.range(from..last).next().is_some(),
        "no hole between {from} and {last}: {given_back:?}"
    );

    let map = map_of_worker_0(&place);
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    assert!(!closings(&place)[0].1[0].of.contains(&map));
    model.check(&engine.warm(&v()).expect("warm"));
    let _ = engine.stop();
    reads_on(&place, "worker-2", &model);
}

#[test]
fn a_volume_nothing_was_written_to_gets_another_live_layer_and_no_place() {
    let place = Place::small();
    let free = place.record.state.lock().expect("record").free();
    place
        .record
        .put("v", SIZE, &["e-0"], Some("v-0"), Some("worker-0"));
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    let (_, closed, live) = closings(&place).remove(0);
    assert!(closed.iter().all(|closed| closed.of.is_empty()));
    assert_eq!(closed.len(), 2);
    let chain = place.record.volume("v").chain;
    assert!(chain.frozen.is_empty());
    assert_eq!(chain.live, live);
    assert_eq!(place.record.state.lock().expect("record").free(), free);
    Model::new(SIZE).check(&engine.warm(&v()).expect("warm"));
}

/// The segment files of `layer` on the own disk of `node`, by number.
fn segments_of(place: &Place, node: &str, layer: &str) -> Vec<(u64, std::path::PathBuf)> {
    let dir = place.dir.path().join(node).join("layers").join(layer);
    let mut found: Vec<_> = std::fs::read_dir(dir)
        .expect("the layer's directory")
        .filter_map(Result::ok)
        .filter_map(|entry| Some((entry.file_name().to_str()?.parse().ok()?, entry.path())))
        .collect();
    found.sort();
    found
}

fn local_segments(place: &Place, node: &str) -> Vec<(u64, std::path::PathBuf)> {
    segments_of(place, node, "v-0")
}

/// What a power cut leaves of a file whose first `kept` bytes alone were kept
/// by its disk: as long as it was, and zeroes.
fn cut_off(file: &Path, kept: u64) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(file)
        .expect("the segment");
    let len = file.metadata().expect("its size").len();
    file.set_len(kept.min(len)).expect("cut");
    file.set_len(len).expect("as long as before");
}

/// Cuts the local log of `v-0` off in its last segment.
fn cut_local_log(place: &Place, node: &str, kept: u64) {
    let (_, last) = local_segments(place, node).pop().expect("a segment");
    cut_off(&last, kept);
}

#[test]
fn a_worker_back_from_a_power_cut_closes_what_the_pool_has_not_what_it_has() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 700);
    cut_local_log(&place, "worker-0", 64 * 1024);
    place.record.lose("v", "worker-0", "t1");
    let engine = place.worker("worker-0");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    model.check(&engine.warm(&v()).expect("warm"));
    let _ = engine.stop();
    reads_on(&place, "worker-2", &model);
}

#[test]
fn a_log_that_went_on_from_a_shorter_copy_is_read_as_its_writer_went_on() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let at = {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&v()).expect("warm");
        model.write(&disk, 0, &pattern(1, 256 * 1024));
        disk.flush().expect("a flush");
        settle(&engine);
        let at = stats(&engine, "v-0").end;
        // Pushed, and lost here with the power.
        disk.write(0, &pattern(2, 256 * 1024)).expect("a write");
        disk.write(MIB, &pattern(3, 256 * 1024)).expect("a write");
        settle(&engine);
        let _ = engine.stop();
        at
    };
    cut_local_log(&place, "worker-0", at);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&v()).expect("warm");
        model.check(&disk);
        model.write(&disk, 2 * MIB, &pattern(4, 256 * 1024));
        disk.flush().expect("a flush");
        settle(&engine);
        model.check(&disk);
        let _ = engine.stop();
    }
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    model.check(&engine.warm(&v()).expect("warm"));
}

/// `v-0` written on worker-0 with batches of 500 KiB, eight to a segment. A
/// checkpoint covers the first 45, five of them in segment 5: enough that the
/// cleaner leaves that alone. The pool has all of segments 5 and 6 since, and
/// half of segment 7, where the log ends: the next checkpoint waits for the
/// rest of that, and the worker's own disk was not made to keep any of it.
/// Then its power is cut, and it is started again.
struct PowerCut {
    place: Place,
    model: Model,
    engine: Arc<Engine>,
    disk: Arc<Disk>,
}

const LARGE: usize = 500 * 1024;
/// How many writes the checkpoint covers.
const COVERED: u64 = 45;

/// Whether the disk has what was written before the power cut as write `index`.
fn has_large(bytes: &[u8], index: u64) -> bool {
    bytes[(index * MIB / 2) as usize..][..LARGE] == pattern(100 + index, LARGE)[..]
}

impl PowerCut {
    /// Whether the worker's own disk had kept what the segments 5, 6 and 7
    /// have past the checkpoint.
    fn that_kept(kept: [bool; 3]) -> Self {
        let place = Place::small();
        place
            .record
            .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(SIZE);
        let pool = Arc::new(WritesHeld::new(place.base()));
        pool.passes_headers_of
            .store(place.segment, Ordering::SeqCst);
        let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
        let disk = engine.warm(&v()).expect("warm");
        let until = Instant::now() + Duration::from_secs(60);
        for index in 0..COVERED {
            model.write(&disk, index * MIB / 2, &pattern(100 + index, LARGE));
        }
        let checkpoint = stats(&engine, "v-0").end;
        pool.let_go();
        while checkpoint_and_last_segment(&place) != (checkpoint, 5) {
            assert!(Instant::now() < until, "no checkpoint");
            thread::sleep(Duration::from_millis(5));
        }
        pool.hold();
        for index in COVERED..64 {
            disk.write(index * MIB / 2, &pattern(100 + index, LARGE))
                .expect("a write");
        }
        assert_eq!(stats(&engine, "v-0").end / place.segment, 7);
        while stats(&engine, "v-0").pushed < 7 * place.segment || pool.holds() < 4 {
            assert!(Instant::now() < until, "not pushed");
            if stats(&engine, "v-0").pushed < 7 * place.segment {
                pool.let_one_go();
            }
            thread::sleep(Duration::from_millis(1));
        }
        pool.let_one_go();
        pool.let_one_go();
        while !begins_with_a_batch(&place, 7) {
            assert!(Instant::now() < until, "not landed");
            thread::sleep(Duration::from_millis(1));
        }
        pool.fail();
        let _ = engine.stop();
        drop((disk, engine));
        assert_eq!(checkpoint_and_last_segment(&place), (checkpoint, 7));
        for (ordinal, segment) in local_segments(&place, "worker-0").into_iter().skip(5) {
            match ordinal {
                _ if kept[ordinal as usize - 5] => {}
                5 => cut_off(&segment, checkpoint % place.segment),
                _ => cut_off(&segment, 0),
            }
        }
        if kept[0] {
            for index in COVERED..48 {
                let at = (index * MIB / 2) as usize;
                model.bytes[at..at + LARGE].copy_from_slice(&pattern(100 + index, LARGE));
            }
        }
        let engine = place.worker("worker-0");
        let disk = engine.warm(&v()).expect("warm");
        model.check(&disk);
        assert_eq!(stats(&engine, "v-0").end / place.segment, 6);
        Self {
            place,
            model,
            engine,
            disk,
        }
    }

    /// Writes 40 small batches, far fewer bytes than a segment has.
    fn writes_small(&mut self) {
        for index in 0..40 {
            let at = 24 * MIB + index * MIB / 8;
            self.model
                .write(&self.disk, at, &pattern(200 + index, 4096));
        }
        self.disk.flush().expect("a flush");
        settle(&self.engine);
        let now = stats(&self.engine, "v-0");
        assert_eq!(now.end / self.place.segment, 6);
        let (checkpoint, _) = checkpoint_and_last_segment(&self.place);
        assert_eq!(checkpoint / self.place.segment, 5, "{now:?}");
    }

    /// `v` closed by another worker is what it was on worker-0.
    fn closes_as_it_was(self) {
        let _ = self.engine.stop();
        self.place.record.lose("v", "worker-1", "t1");
        let engine = self.place.worker("worker-1");
        engine.close_lost(&v(), "t1").expect("closed");
        agreed(&self.place);
        self.model.check(&engine.warm(&v()).expect("warm"));
    }
}

/// Its log goes on in segment 6, over what the pool has there, with batches
/// so small that they are more than that segment had: their numbers come to
/// be past the one segment 7 begins with, which is still what it was. What
/// segment 5 has past the checkpoint was given up too.
#[test]
fn a_log_written_over_with_smaller_batches_is_read_to_its_own_end() {
    let mut cut = PowerCut::that_kept([false, false, false]);
    cut.writes_small();
    cut.closes_as_it_was();
}

/// A worker that is started again reads its own log to where that ends, and
/// not on in a segment left of before the power cut: its own disk had kept
/// segment 7, and not segment 6.
#[test]
fn a_writer_does_not_go_on_into_a_segment_left_of_before_a_power_cut() {
    let mut cut = PowerCut::that_kept([false, false, true]);
    cut.writes_small();
    let _ = cut.engine.stop();
    cut.engine = cut.place.worker("worker-0");
    cut.disk = cut.engine.warm(&v()).expect("warm");
    cut.model.check(&cut.disk);
    cut.closes_as_it_was();
}

/// A worker that follows the log is told where it ends by the one that writes
/// it. Where that had gone on from an earlier state, what lies before the end
/// does not fit, and the follower says so: it takes nothing that was given up
/// for the disk's. Once a checkpoint covers the place it goes on.
#[test]
fn a_follower_does_not_read_past_what_its_writer_gave_up() {
    let mut cut = PowerCut::that_kept([false, false, false]);
    cut.writes_small();
    let other = cut.place.worker("worker-1");
    let pushed = stats(&cut.engine, "v-0").pushed;
    let refused = other.follow(&v(), Some(pushed));
    assert!(
        matches!(refused, Err(EngineError::Invalid(_))),
        "{refused:?}"
    );
    for index in 0..8 {
        cut.model
            .write(&cut.disk, index * MIB / 2, &pattern(400 + index, LARGE));
    }
    settle(&cut.engine);
    let until = Instant::now() + Duration::from_secs(60);
    while checkpoint_and_last_segment(&cut.place).0 < 6 * cut.place.segment {
        assert!(Instant::now() < until, "no checkpoint");
        thread::sleep(Duration::from_millis(5));
    }
    settle(&cut.engine);
    let written = stats(&cut.engine, "v-0");
    let followed = other.follow(&v(), Some(written.pushed)).expect("a follow");
    assert_eq!(followed.at, written.pushed);
    let _ = cut.engine.stop();
    cut.place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    cut.model.check(&other.warm(&v()).expect("warm"));
}

/// A layer frozen right after a power cut: its writer had less of it than the
/// pool has, and wrote its map of that. The word that it is whole is not
/// heard, and a new live layer is on top of it.
#[test]
fn a_layer_frozen_after_a_power_cut_is_what_its_map_says() {
    let mut cut = PowerCut::that_kept([false, false, false]);
    cut.place
        .record
        .state
        .lock()
        .expect("record")
        .unheard
        .insert(NodeName::from("worker-0"));
    cut.engine
        .freeze(&v(), LayerName::from("v-1"))
        .expect("freeze");
    cut.place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    cut.model.write(&cut.disk, 0, &pattern(300, 4096));
    settle(&cut.engine);
    map_of_worker_0(&cut.place);
    cut.closes_as_it_was();
}

/// A checkpoint covers no more than the worker's own disk has kept by then:
/// its log never goes on from before one. So a checkpoint is never within what
/// a writer gave up.
#[test]
fn a_log_does_not_go_on_from_before_a_checkpoint_the_pool_has() {
    let place = Place::small();
    let mut model = left_by_worker_0(&place, 700);
    let (checkpoint, last) = checkpoint_and_last_segment(&place);
    assert!(checkpoint / place.segment <= u64::from(last));
    // Of what it kept itself nothing is left past the checkpoint, and no
    // checkpoint of its own.
    let from = checkpoint / place.segment;
    for (ordinal, segment) in local_segments(&place, "worker-0") {
        if ordinal >= from {
            let kept = if ordinal == from {
                checkpoint % place.segment
            } else {
                0
            };
            cut_off(&segment, kept);
        }
    }
    let own = place.dir.path().join("worker-0/layers/v-0");
    for slot in ["checkpoint-0", "checkpoint-1"] {
        let _ = std::fs::remove_file(own.join(slot));
    }
    let engine = place.worker("worker-0");
    let disk = engine.warm(&v()).expect("warm");
    let opened = stats(&engine, "v-0");
    assert_eq!(opened.replayed_from, checkpoint);
    assert!(opened.end >= checkpoint);
    // The disk is what the checkpoint says, and goes on from there.
    let mut read = vec![0; SIZE as usize];
    disk.read(0, &mut read).expect("a read");
    model.bytes = read;
    model.write(&disk, 0, &pattern(9, MIB as usize));
    settle(&engine);
    let _ = engine.stop();
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    model.check(&engine.warm(&v()).expect("warm"));
}

/// What only a writer can prevent, by never going on with an old log after a
/// power cut: what lies right behind the end, and has the very number that is
/// next, reads as if it had been written now. Here every batch is as large as
/// those that were there, and the worker had lost none before them.
#[test]
fn what_lies_right_behind_the_end_with_the_next_number_is_taken_for_the_logs() {
    let mut cut = PowerCut::that_kept([true, false, false]);
    for index in 0..3 {
        cut.model
            .write(&cut.disk, index * MIB / 2, &pattern(300 + index, LARGE));
    }
    settle(&cut.engine);
    let _ = cut.engine.stop();
    cut.place.record.lose("v", "worker-1", "t1");
    let engine = cut.place.worker("worker-1");
    engine.close_lost(&v(), "t1").expect("closed");
    let mut read = vec![0; SIZE as usize];
    let disk = engine.warm(&v()).expect("warm");
    disk.read(0, &mut read).expect("a read");
    let as_it_was = 48 * MIB as usize / 2;
    assert!(read[..as_it_was] == cut.model.bytes[..as_it_was]);
    // The three it wrote over are gone, those behind them are there again.
    assert!(!(48..51).any(|index| has_large(&read, index)));
    assert!((51..56).all(|index| has_large(&read, index)));
}

/// Every place the pool has for `layer`, with what its header says and the
/// block behind that.
fn begins(place: &Place, layer: &str) -> Vec<(u64, SegmentHeader, Vec<u8>)> {
    let any = AnyLayer::Disk(LayerName::from(layer));
    let state = place.record.state.lock().expect("record");
    let of_layer = state
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(&any));
    of_layer
        .filter_map(|segment| {
            let mut blocks = vec![0; 2 * BLOCK];
            place.pool_read(segment.at, &mut blocks);
            let header = SegmentHeader::decode(&blocks[..BLOCK]).ok()?;
            Some((segment.at, header, blocks.split_off(BLOCK)))
        })
        .collect()
}

/// Where the newest checkpoint of `layer` in the pool ends, and the number of
/// the batch its log goes on with there.
fn newest_checkpoint(place: &Place, layer: &str) -> (u64, u64) {
    let number = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().expect("8 bytes"));
    begins(place, layer)
        .iter()
        .filter(|(_, header, begins)| {
            header.kind == SegmentKind::Checkpoint && begins.starts_with(b"VXMP")
        })
        .map(|(_, _, begins)| (number(&begins[16..24]), number(&begins[24..32])))
        .max()
        .unwrap_or((0, 0))
}

/// Where the newest checkpoint of layer `v-0` in the pool ends, and the last
/// segment of its log there.
fn checkpoint_and_last_segment(place: &Place) -> (u64, u32) {
    let last = begins(place, "v-0")
        .iter()
        .filter(|(_, header, _)| header.kind == SegmentKind::Log)
        .map(|(_, header, _)| header.ordinal)
        .max();
    (newest_checkpoint(place, "v-0").0, last.unwrap_or(0))
}

/// Whether segment `ordinal` of the log of `v-0` has a batch at its start.
fn begins_with_a_batch(place: &Place, ordinal: u32) -> bool {
    begins(place, "v-0").iter().any(|(_, header, begins)| {
        header.kind == SegmentKind::Log
            && header.ordinal == ordinal
            && Descriptor::decode(begins).is_ok()
    })
}

/// A read that fails says nothing of where a log ends, or of whether a
/// checkpoint is whole: whichever it is, nothing is told.
#[test]
fn a_read_that_fails_is_not_the_end_of_a_log() {
    let mut log = Log::new();
    let first = log.lay(0, (0..5).map(w));
    log.checkpoint(0, 0, first, &(0..5).map(w).collect::<Vec<_>>());
    let end = log.lay(1, [w(5)]);
    log.checkpoint(1, 1, end, &(0..6).map(w).collect::<Vec<_>>());
    log.lay(2, [w(6)]);
    let place = &log.place;
    place.record.lose("v", "worker-1", "t1");
    for fails in 0.. {
        let pool = Arc::new(OneReadFails {
            pool: place.base(),
            reads: AtomicU64::new(0),
            fails,
        });
        let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
        match engine.close_lost(&v(), "t1") {
            Ok(()) => {
                assert!(fails > 8, "it reads at least that often");
                assert!(
                    pool.reads.load(Ordering::SeqCst) <= fails,
                    "one read failed"
                );
                agreed(place);
                // The next read is the one that fails: another server's then.
                let _ = engine.stop();
                let engine = place.worker("worker-1");
                assert_eq!(named(&log.on(&engine)), "w0 w1 w2 w3 w4 w5 w6");
                break;
            }
            Err(EngineError::Pool(_)) => assert!(closings(place).is_empty()),
            Err(other) => panic!("read {fails}: {other}"),
        }
        let _ = engine.stop();
    }
}

/// A pool that fails one read, and answers those before and after it.
struct OneReadFails {
    pool: Arc<dyn PoolIo>,
    reads: AtomicU64,
    fails: u64,
}

impl OneReadFails {
    fn answers(&self) -> Result<(), PoolFailure> {
        match self.reads.fetch_add(1, Ordering::SeqCst) == self.fails {
            true => Err(PoolFailure("the pool does not answer".to_owned())),
            false => Ok(()),
        }
    }
}

impl Through for OneReadFails {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.answers()?;
        self.pool.read(at, into)
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        match self.answers() {
            Ok(()) => self.pool.read_then(at, len, done),
            Err(failure) => done(Err(failure)),
        }
    }
}

through!(OneReadFails);

#[test]
fn a_lost_volume_is_neither_warmed_nor_followed_nor_dropped_for_a_stop() {
    let place = Place::small();
    let model = left_by_worker_0(&place, 60);
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    assert!(matches!(engine.warm(&v()), Err(EngineError::Lost(_))));
    assert!(matches!(
        engine.follow(&v(), None),
        Err(EngineError::Lost(_))
    ));
    assert!(matches!(
        engine.drop_volume(&v()),
        Err(EngineError::Lost(_))
    ));
    assert!(matches!(
        engine.close_lost(&v(), "t0"),
        Err(EngineError::CalledOff(_))
    ));
    engine.close_lost(&v(), "t1").expect("closed");
    agreed(&place);
    engine.drop_volume(&v()).expect("dropped once it is closed");
    let _ = engine.stop();
    reads_on(&place, "worker-2", &model);
}

/// One write of the random test: where, and what.
struct Wrote {
    at: usize,
    data: Vec<u8>,
}

/// A worker whose writes are random, and what they were.
struct Scribbler {
    place: Place,
    state: u64,
    /// The writes that make the disk what it is now, in order.
    wrote: Vec<Wrote>,
    /// How many of these the pool had when it was last seen to have all, and
    /// how many the worker's own disk was last made to keep.
    safe: usize,
    kept: usize,
    freezes: usize,
    /// Whether a power cut took writes that were on their way to the pool.
    gave_up: bool,
}

const SMALL: u64 = 4 * MIB;

impl Scribbler {
    fn new(seed: u64) -> Self {
        let place = Place::small();
        place
            .record
            .put("v", SMALL, &[], Some("v-0"), Some("worker-0"));
        Self {
            place,
            state: next(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
            wrote: Vec::new(),
            safe: 0,
            kept: 0,
            freezes: 0,
            gave_up: false,
        }
    }

    fn random(&mut self, below: u64) -> u64 {
        self.state = next(self.state);
        (self.state >> 33) % below
    }

    fn write(&mut self, disk: &Disk) {
        let len = match self.random(4) {
            0 => 512,
            1 => 4096,
            2 => 4096 * (self.random(32) + 1),
            _ => 512 * (self.random(2000) + 1),
        };
        let at = self.random((SMALL - len) / 512 + 1) * 512;
        let data = match self.random(12) {
            0 => vec![0; len as usize],
            _ => pattern(self.random(u64::MAX >> 33), len as usize),
        };
        match data.iter().all(|byte| *byte == 0) {
            true => disk.write_zeroes(at, len).expect("zeroes"),
            false => disk.write(at, &data).expect("a write"),
        }
        self.wrote.push(Wrote {
            at: at as usize,
            data,
        });
    }

    fn live(&self) -> LayerName {
        LayerName::from(format!("v-{}", self.freezes).as_str())
    }

    fn freeze(&mut self, engine: &Engine) {
        self.freezes += 1;
        engine.freeze(&v(), self.live()).expect("freeze");
        let live = self.live();
        let mut state = self.place.record.state.lock().expect("record");
        let chain = &mut state.volumes.get_mut(&v()).expect("the volume").chain;
        chain.frozen.extend(chain.live.replace(live));
    }

    /// Lets some of the writes held land, in any order.
    fn some_land(&mut self, pool: &WritesHeld, most: u64) {
        for _ in 0..self.random(most) {
            let holds = pool.holds() as u64;
            if holds == 0 {
                return;
            }
            let index = self.random(holds) as usize;
            pool.held
                .lock()
                .expect("held")
                .as_mut()
                .expect("held")
                .swap(0, index);
            pool.let_one_go();
            thread::sleep(Duration::from_millis(self.random(15)));
        }
    }

    /// After how many of its writes the disk is `read`, looked for from the
    /// last on: with all of them, or with fewer.
    fn as_after(&self, read: &[u8]) -> Option<usize> {
        let mut disk = vec![0; SMALL as usize];
        let mut after = (disk == read).then_some(0);
        for (count, write) in self.wrote.iter().enumerate() {
            disk[write.at..write.at + write.data.len()].copy_from_slice(&write.data);
            if disk == read {
                after = Some(count + 1);
            }
        }
        after
    }

    /// One life of worker-0, up to its end: writes, freezes, and pushes that
    /// stop to land somewhere. It is stopped, or its power is cut and what
    /// its own disk was not made to keep is lost in part. Started again it has
    /// the disk as it was after some first part of the writes.
    fn lives(&mut self, power_cut: bool) {
        let pool = Arc::new(WritesHeld::new(self.place.base()));
        pool.let_go();
        pool.passes_headers_of
            .store(self.place.segment, Ordering::SeqCst);
        let engine = self
            .place
            .worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
        let disk = engine.warm(&v()).expect("warm");
        for _ in 0..self.random(60) {
            self.write(&disk);
            match self.random(40) {
                0 => {
                    disk.flush().expect("a flush");
                    self.kept = self.wrote.len();
                }
                1 => {
                    settle(&engine);
                    self.safe = self.wrote.len();
                }
                _ => {}
            }
        }
        let mut kept_to = stats(&engine, self.live().as_str()).end;
        disk.flush().expect("a flush");
        self.kept = self.wrote.len();
        if self.random(2) == 0 {
            pool.hold();
        }
        for _ in 0..self.random(40) {
            self.write(&disk);
        }
        if pool.held.lock().expect("held").is_some() {
            self.some_land(&pool, 12);
        } else {
            settle(&engine);
            self.safe = self.wrote.len();
        }
        let end = stats(&engine, self.live().as_str()).end;
        pool.fail();
        let _ = engine.stop();
        drop((disk, engine));
        if !power_cut {
            self.kept = self.wrote.len();
            return;
        }
        // A checkpoint had its own disk keep the log up to there.
        kept_to = kept_to.max(newest_checkpoint(&self.place, self.live().as_str()).0);
        let from = kept_to + self.random(end.saturating_sub(kept_to) / 512 + 1) * 512;
        let later_ones_too = self.random(3) > 0;
        let segment = self.place.segment;
        for (ordinal, file) in segments_of(&self.place, "worker-0", self.live().as_str()) {
            match ordinal.cmp(&(from / segment)) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => cut_off(&file, from % segment),
                std::cmp::Ordering::Greater if later_ones_too => cut_off(&file, 0),
                std::cmp::Ordering::Greater => {}
            }
        }
        let engine = self.place.worker("worker-0");
        let mut read = vec![0; SMALL as usize];
        engine
            .warm(&v())
            .expect("warm after a power cut")
            .read(0, &mut read)
            .expect("a read");
        let _ = engine.stop();
        let after = self.as_after(&read).expect("some first part of its writes");
        assert!(after >= self.kept, "{after} of {}", self.kept);
        self.gave_up |= after < self.wrote.len();
        self.wrote.truncate(after);
        self.safe = self.safe.min(after);
    }
}

/// Whether something that is no part of the log of `layer` lies where the pool
/// has that no further, and has the very number that is next: right behind
/// the last batch, or at the start of a later segment. Nothing in the pool
/// tells it from the log. `engine` writes the log, and its own disk has it.
fn left_where_it_ends(place: &Place, engine: &Engine, layer: &str) -> bool {
    use std::os::unix::fs::FileExt;
    let segment = place.segment;
    let end = stats(engine, layer).end;
    let pooled: HashMap<u64, u64> = begins(place, layer)
        .iter()
        .filter(|(_, header, _)| header.kind == SegmentKind::Log)
        .map(|(at, header, _)| (u64::from(header.ordinal), *at))
        .collect();
    let own: HashMap<u64, std::fs::File> = segments_of(place, "worker-0", layer)
        .into_iter()
        .map(|(ordinal, file)| (ordinal, std::fs::File::open(file).expect("a segment")))
        .collect();
    let batch = |read: &dyn Fn(u64, &mut [u8]) -> bool, at: u64, seq: u64| {
        let mut block = vec![0; BLOCK];
        let found = read(at, &mut block)
            .then(|| Descriptor::decode(&block).ok())
            .flatten()
            .filter(|found| found.seq == seq && at % segment + found.bytes() <= segment)?;
        let mut bytes = vec![0; found.bytes() as usize];
        read(at, &mut bytes).then_some(bytes)
    };
    let in_pool = |at: u64, into: &mut [u8]| {
        let place_at = pooled.get(&(at / segment));
        place_at
            .map(|place_at| place.pool_read(place_at + at % segment, into))
            .is_some()
    };
    let on_its_own = |at: u64, into: &mut [u8]| {
        let file = own.get(&(at / segment));
        file.is_some_and(|file| file.read_exact_at(into, at % segment).is_ok())
    };
    let (mut at, mut seq) = newest_checkpoint(place, layer);
    at = at.max(BLOCK_BYTES);
    let last = pooled.keys().max().copied().unwrap_or(0);
    let mut behind = false;
    loop {
        let own = (at < end).then(|| batch(&on_its_own, at, seq)).flatten();
        let pooled = batch(&in_pool, at, seq);
        match own {
            Some(own) if pooled.as_ref() == Some(&own) => {
                at += own.len() as u64;
                seq += 1;
                behind = false;
                if at % segment == 0 {
                    at += BLOCK_BYTES;
                }
            }
            // It goes on elsewhere, or not at all.
            _ => {
                behind |= pooled.is_some();
                at = (at / segment + 1) * segment + BLOCK_BYTES;
                if at / segment > last {
                    return behind;
                }
            }
        }
    }
}

/// A worker writes, is started again, loses its power, and goes on with its
/// log each time. Then its writes stop to land in the pool at some moment, a
/// part of those on their way still does, in any order, and the worker is
/// gone. What is closed is the disk as it was after some first part of the
/// writes that made it what it was at last, and that part has everything that
/// was safe in the pool.
#[test]
fn what_is_closed_is_some_first_part_of_the_writes_with_all_that_was_safe() {
    let number = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let runs = number("VIRTAX_LOST_RUNS", 12);
    let first = number("VIRTAX_LOST_SEED", 1);
    let (mut whole, mut cut, mut gave_up, mut by_chance) = (0, 0, 0, 0);
    for seed in first..first + runs {
        let mut worker = Scribbler::new(seed);
        for _ in 0..worker.random(4) {
            let power_cut = worker.random(3) > 0;
            worker.lives(power_cut);
        }
        let pool = Arc::new(WritesHeld::new(worker.place.base()));
        pool.let_go();
        pool.passes_headers_of
            .store(worker.place.segment, Ordering::SeqCst);
        let gone = worker
            .place
            .worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
        let disk = gone.warm(&v()).expect("warm");
        for _ in 0..worker.random(160) {
            worker.write(&disk);
            if worker.random(60) == 0 && worker.freezes < 2 {
                if worker.random(2) == 0 {
                    settle(&gone);
                }
                worker.freeze(&gone);
            }
        }
        settle(&gone);
        worker.safe = worker.wrote.len();
        pool.hold();
        for _ in 0..worker.random(40) {
            worker.write(&disk);
        }
        thread::sleep(Duration::from_millis(worker.random(40)));
        worker.some_land(&pool, 12);
        let place = &worker.place;
        let left = (0..=worker.freezes)
            .any(|layer| left_where_it_ends(place, &gone, &format!("v-{layer}")));
        gave_up += usize::from(worker.gave_up);
        place.record.lose("v", "worker-1", "t1");
        let engine = place.worker("worker-1");
        engine
            .close_lost(&v(), "t1")
            .unwrap_or_else(|error| panic!("seed {seed}: {error}"));
        agreed(place);
        // The rest lands late.
        pool.let_go();
        let mut read = vec![0; SMALL as usize];
        engine
            .warm(&v())
            .expect("warm")
            .read(0, &mut read)
            .expect("a read");
        match worker.as_after(&read) {
            Some(after) if after == worker.wrote.len() => whole += 1,
            Some(after) if after >= worker.safe => cut += 1,
            // What only the writer can prevent, by not going on with a log
            // after a power cut.
            _ if left => by_chance += 1,
            other => panic!(
                "seed {seed}: the disk is as after {other:?} of its {} writes, and {} were safe",
                worker.wrote.len(),
                worker.safe
            ),
        }
        let _ = (engine.stop(), gone.stop());
        // And elsewhere, now that everything of the old worker has landed.
        let volume = place.record.volume("v");
        let frozen: Vec<&str> = volume.chain.frozen.iter().map(LayerName::as_str).collect();
        let live = volume.chain.live.as_ref().map(LayerName::as_str);
        place
            .record
            .put("v", SMALL, &frozen, live, Some("worker-2"));
        let other = place.worker("worker-2");
        let mut again = vec![0; SMALL as usize];
        other
            .warm(&v())
            .expect("warm elsewhere")
            .read(0, &mut again)
            .expect("a read");
        assert!(again == read, "seed {seed}: it reads otherwise elsewhere");
        let _ = other.stop();
    }
    eprintln!(
        "{runs} runs from seed {first}: {whole} closed with every write, {cut} without the last ones, {by_chance} with what was left where the log ends; {gave_up} had lost writes the pool may have"
    );
}

/// Counts what the program has allocated, now and at its most since the last
/// time that was asked.
struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

fn grown(by: usize) {
    let now = NOW.fetch_add(by, Ordering::Relaxed) + by;
    MOST.fetch_max(now, Ordering::Relaxed);
}

// SAFETY: every call is handed to the system's allocator as it is.
unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        grown(layout.size());
        // SAFETY: the caller's promises are the system's allocator's.
        unsafe { std::alloc::System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: std::alloc::Layout) -> *mut u8 {
        grown(layout.size());
        // SAFETY: as in `alloc`.
        unsafe { std::alloc::System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: std::alloc::Layout) {
        NOW.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: as in `alloc`.
        unsafe { std::alloc::System.dealloc(at, layout) }
    }
    unsafe fn realloc(&self, at: *mut u8, layout: std::alloc::Layout, size: usize) -> *mut u8 {
        grown(size);
        NOW.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: as in `alloc`.
        unsafe { std::alloc::System.realloc(at, layout, size) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// How long a disk of VIRTAX_LOST_EXTENTS live extents written 8 KiB at a
/// time takes to be closed, in 64 MiB segments of a file pool.
#[test]
#[ignore = "a measurement: builds millions of extents"]
fn how_long_a_lost_disk_takes_to_be_closed() {
    let number = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let extents = number("VIRTAX_LOST_EXTENTS", 100_000);
    // 0: one sector of zeroes each, which is an extent and no data.
    let write = number("VIRTAX_LOST_WRITE", 8192);
    let step = write.max(512) * 2;
    let threads = 8;
    let place = Place::new(256 * 1024 * MIB, 64 * MIB, 2 * MIB);
    // Every other piece is written, so that no two extents join.
    let size = (extents * step).next_multiple_of(MIB);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let gone = place.worker("worker-0");
    let disk = gone.warm(&v()).expect("warm");
    let data = pattern(5, write as usize);
    let built = Instant::now();
    thread::scope(|scope| {
        for part in 0..threads {
            let (disk, data) = (&disk, &data);
            scope.spawn(move || {
                for index in (part..extents).step_by(threads as usize) {
                    match data.is_empty() {
                        true => disk.write_zeroes(index * step, 512).expect("zeroes"),
                        false => disk.write(index * step, data).expect("a write"),
                    }
                }
            });
        }
    });
    disk.flush().expect("a flush");
    assert!(gone.settle(Duration::from_secs(900)));
    let left = stats(&gone, "v-0");
    eprintln!(
        "built in {:?}: {} MiB of log, the newest checkpoint {} MiB before its end",
        built.elapsed(),
        left.end / MIB,
        (left.end - left.checkpoint) / MIB
    );
    drop(disk);
    let _ = gone.stop();
    drop(gone);
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    let (read, before) = (place.read_bytes(), NOW.load(Ordering::Relaxed));
    MOST.store(before, Ordering::Relaxed);
    let started = Instant::now();
    engine.close_lost(&v(), "t1").expect("closed");
    let took = started.elapsed();
    let most = MOST.load(Ordering::Relaxed) - before;
    agreed(&place);
    let read = place.read_bytes() - read;
    let places = closings(&place)[0].1[0].of.len();
    let started = Instant::now();
    engine.warm(&v()).expect("warm");
    eprintln!(
        "FIGURES extents={extents} write={write} closed in {took:?}, {} MiB read, at most {} MiB of memory, {places} places; the warm after it {:?}",
        read / MIB,
        most / MIB as usize,
        started.elapsed()
    );
}
