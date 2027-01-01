//! Writes that land after they have failed: their connection was lost with
//! them on the way.

use super::through::Through;
use super::*;
use std::collections::BTreeMap;
use virtax_storage::engine::{BLOCK, SegmentHeader, SegmentKind};

const A_WHILE: Duration = Duration::from_millis(200);

/// A pool whose writes of a segment's header fail while `fails` counts, each
/// to land when the test says: until then it may land late. That of a
/// checkpoint lands by itself after a while: the next one waits for it, and
/// with that one the guest's writes, and so the test.
struct HeadersAstray {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    fails: AtomicU64,
    astray: Mutex<Vec<(u64, Vec<u8>, Instant)>>,
}

impl HeadersAstray {
    fn lands(&self) {
        for (at, header, _) in self.astray.lock().expect("astray").drain(..) {
            self.pool.write(at, &header).expect("a late write");
        }
    }

    fn astray(&self) -> BTreeSet<u64> {
        let mut astray = self.astray.lock().expect("astray");
        astray.retain(|(at, header, since)| {
            let kind = SegmentHeader::decode(header).expect("a header").kind;
            let waits = kind != SegmentKind::Checkpoint || since.elapsed() < A_WHILE;
            if !waits {
                self.pool.write(*at, header).expect("a late write");
            }
            waits
        });
        astray.iter().map(|(at, _, _)| *at).collect()
    }
}

impl Through for HeadersAstray {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        let fails = |left: u64| left.checked_sub(1);
        if at.is_multiple_of(self.segment)
            && self
                .fails
                .try_update(Ordering::SeqCst, Ordering::SeqCst, fails)
                .is_ok()
        {
            let mut astray = self.astray.lock().expect("astray");
            astray.push((at, data.to_vec(), Instant::now()));
            return Err(PoolFailure(String::from("its connection was lost")));
        }
        self.pool.write(at, data)
    }

    fn may_land_late(&self, at: u64, len: u64) -> bool {
        self.astray()
            .range(at..at.saturating_add(len))
            .next()
            .is_some()
    }

    fn give_back(&self, at: u64, len: u64) -> Result<virtax_storage::engine::LetGo, PoolFailure> {
        match Through::may_land_late(self, at, len) {
            true => Ok(virtax_storage::engine::LetGo::NotYet),
            false => self.pool.give_back(at, len),
        }
    }

    fn give_back_in(
        &self,
        at: u64,
        len: u64,
        _life: u64,
    ) -> Result<Option<virtax_storage::engine::LetGo>, PoolFailure> {
        Through::give_back(self, at, len).map(Some)
    }
}

through!(HeadersAstray);

/// A segment's header fails for good while it may still land. Its place stays
/// the layer's, for the same segment, of the log, a checkpoint or the map:
/// with another one for it the layer would have two after a restart.
#[test]
fn a_place_whose_header_may_still_land_is_taken_again_for_the_same_segment() {
    let place = Place::small();
    place
        .record
        .put("v", 32 * MIB, &[], Some("v-0"), Some("worker-0"));
    let astray = Arc::new(HeadersAstray {
        pool: place.base(),
        segment: place.segment,
        fails: AtomicU64::new(0),
        astray: Mutex::default(),
    });
    let engine_over = |pool: Arc<dyn PoolIo>| {
        Engine::new(EngineConfig {
            node: NodeName::from("worker-0"),
            local: place.dir.path().join("worker-0"),
            pools: HashMap::from([(PoolName::from("pool-a"), pool)]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: place.record.view("worker-0"),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let volume = VolumeName::from("v");
    let mut model = Model::new(32 * MIB);
    let engine = engine_over(Arc::clone(&astray) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    let mut chain = vec![String::from("v-0")];
    for seed in 0..12 {
        // Each header is tried four times before its place is given up.
        astray.fails.store(4 + 4 * (seed % 3), Ordering::SeqCst);
        scribble(&mut model, &disk, seed, 60);
        disk.flush().expect("a flush");
        // A frozen layer is not told whole while a place of it is kept.
        let _ = engine.settle(Duration::from_millis(300));
        if seed % 4 == 3 {
            let live = format!("v-{}", chain.len());
            engine
                .freeze(&volume, LayerName::from(live.as_str()))
                .expect("a freeze");
            chain.push(live);
            let chain: Vec<&str> = chain.iter().map(String::as_str).collect();
            let (live, frozen) = chain.split_last().expect("a live layer");
            let record = &place.record;
            record.put("v", 32 * MIB, frozen, Some(live), Some("worker-0"));
        }
    }
    let failed = astray.astray();
    assert!(failed.len() >= 3, "headers failed: {failed:?}");
    {
        let state = place.record.state.lock().expect("record");
        let is_held = |at: &u64| {
            let segment = state.segments.iter().find(|segment| segment.at == *at);
            segment.is_some_and(|segment| segment.layer().is_some())
        };
        assert!(failed.iter().all(is_held), "a header may still land there");
    }
    drop(disk);
    let _ = engine.stop();
    // Over the same headers, written there since.
    astray.lands();
    let engine = engine_over(place.base());
    model.check(&engine.warm(&volume).expect("warm again"));
}

/// What a write that was lost on its way still does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lost {
    /// It was sent again and answered.
    SentAgain,
    /// It was the last that its worker did.
    WithItsWorker,
}

fn lost() -> PoolFailure {
    PoolFailure(String::from("its connection was lost"))
}

/// A pool on whose way one write into a segment of one kind is lost, once
/// asked for: it lands when the test says, and may land late until then.
struct OneAstray {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    loses: Mutex<Option<(SegmentKind, Lost)>>,
    kinds: Mutex<BTreeMap<u64, SegmentKind>>,
    astray: Mutex<Vec<(u64, Vec<u8>)>>,
    /// Writes that went where one may still land.
    over_it: AtomicU64,
    /// Whether the worker has ended: it writes nothing more.
    ended: AtomicBool,
    /// Whether a server before may have left writes on their way, anywhere.
    left: AtomicBool,
}

impl OneAstray {
    fn over(place: &Place) -> Arc<Self> {
        Arc::new(Self {
            pool: place.base(),
            segment: place.segment,
            loses: Mutex::default(),
            kinds: Mutex::default(),
            astray: Mutex::default(),
            over_it: AtomicU64::new(0),
            ended: AtomicBool::new(false),
            left: AtomicBool::new(false),
        })
    }

    fn loses(&self, kind: SegmentKind, how: Lost) {
        *self.loses.lock().expect("loses") = Some((kind, how));
    }

    fn is_astray(&self) -> bool {
        !self.astray.lock().expect("astray").is_empty()
    }

    fn lands(&self) {
        for (at, data) in self.astray.lock().expect("astray").drain(..) {
            self.pool.write(at, &data).expect("a late write");
        }
    }

    /// Whether nothing is done now of the write.
    fn is_lost(&self, at: u64, data: &[u8]) -> bool {
        if self.ended.load(Ordering::SeqCst) {
            return true;
        }
        let begins = at - at % self.segment;
        let mut kinds = self.kinds.lock().expect("kinds");
        if at == begins {
            if let Some(header) = data.get(..BLOCK).map(SegmentHeader::decode) {
                kinds.extend(header.ok().map(|header| (begins, header.kind)));
            }
            return false;
        }
        if Through::may_land_late(self, at, data.len() as u64) {
            self.over_it.fetch_add(1, Ordering::SeqCst);
        }
        let mut loses = self.loses.lock().expect("loses");
        let Some((kind, how)) = *loses else {
            return false;
        };
        if kinds.get(&begins) != Some(&kind) {
            return false;
        }
        *loses = None;
        let mut astray = self.astray.lock().expect("astray");
        astray.push((at, data.to_vec()));
        self.ended
            .store(how == Lost::WithItsWorker, Ordering::SeqCst);
        how == Lost::WithItsWorker
    }
}

impl Through for OneAstray {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        match self.is_lost(at, data) {
            true => Err(lost()),
            false => self.pool.write(at, data),
        }
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        match self.is_lost(at, &data) {
            true => done(Err(lost())),
            false => self.pool.write_then(at, data, done),
        }
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        match self.ended.load(Ordering::SeqCst) {
            true => Err(lost()),
            false => self.pool.flush(),
        }
    }

    fn may_land_late(&self, at: u64, len: u64) -> bool {
        self.left.load(Ordering::SeqCst) || Through::may_ours_land_late(self, at, len)
    }

    fn may_ours_land_late(&self, at: u64, len: u64) -> bool {
        let astray = self.astray.lock().expect("astray");
        astray
            .iter()
            .any(|(to, data)| *to < at + len && at < to + data.len() as u64)
    }

    fn give_back(&self, at: u64, len: u64) -> Result<virtax_storage::engine::LetGo, PoolFailure> {
        match Through::may_land_late(self, at, len) {
            true => Ok(virtax_storage::engine::LetGo::NotYet),
            false => self.pool.give_back(at, len),
        }
    }

    fn give_back_in(
        &self,
        at: u64,
        len: u64,
        _life: u64,
    ) -> Result<Option<virtax_storage::engine::LetGo>, PoolFailure> {
        Through::give_back(self, at, len).map(Some)
    }
}

through!(OneAstray);

/// A disk on worker-0 one of whose checkpoints is in the pool, and may land
/// there once more.
struct Checkpointed {
    place: Place,
    pool: Arc<OneAstray>,
    engine: Arc<Engine>,
    disk: Arc<Disk>,
    model: Model,
    seed: u64,
}

const DISK: u64 = 32 * MIB;

impl Checkpointed {
    fn new() -> Self {
        Self::losing(SegmentKind::Checkpoint)
    }

    /// The same with a part of `kind` in the pool that may land once more.
    fn losing(kind: SegmentKind) -> Self {
        let mut checkpointed = Self::begun();
        checkpointed.pool.loses(kind, Lost::SentAgain);
        while !checkpointed.pool.is_astray() {
            checkpointed.writes();
        }
        checkpointed
    }

    /// The same with nothing written yet.
    fn begun() -> Self {
        let place = Place::small();
        place
            .record
            .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
        let pool = OneAstray::over(&place);
        let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        Self {
            place,
            pool,
            engine,
            disk,
            model: Model::new(DISK),
            seed: 70,
        }
    }

    /// Its server ends, and another begins on the same store.
    fn starts_again(&mut self) {
        let _ = self.engine.stop();
        let pool = Arc::clone(&self.pool) as Arc<dyn PoolIo>;
        self.engine = self.place.worker_on("worker-0", pool);
        let volume = VolumeName::from("v");
        self.disk = self.engine.warm(&volume).expect("warm again");
    }

    /// Writes as much as one checkpoint takes, and has it in the pool.
    fn writes(&mut self) {
        self.seed += 1;
        scribble(&mut self.model, &self.disk, self.seed, 20);
        self.disk.flush().expect("a flush");
        settle(&self.engine);
    }

    /// Writes at `at` what neither a checkpoint nor another place is due for.
    fn writes_little(&mut self, at: u64) {
        let data = pattern(at / MIB + 7, MIB as usize / 4);
        self.model.write(&self.disk, at, &data);
        self.disk.flush().expect("a flush");
        settle(&self.engine);
    }

    fn checkpoint(&self) -> u64 {
        stats(&self.engine, "v-0").checkpoint
    }

    /// Writes until there is a checkpoint after `last`: where it ends.
    fn next_after(&mut self, last: u64) -> u64 {
        for _ in 0..20 {
            self.writes();
            if self.checkpoint() > last {
                return self.checkpoint();
            }
        }
        panic!("no checkpoint after {last}");
    }

    /// The disk as another worker reads it from the pool.
    fn reads_the_same_elsewhere(self) {
        let _ = self.engine.stop();
        let record = &self.place.record;
        record.put("v", DISK, &[], Some("v-0"), Some("worker-1"));
        let other = self.place.worker("worker-1");
        let disk = other.warm(&VolumeName::from("v")).expect("warm elsewhere");
        self.model.check(&disk);
    }
}

/// Two checkpoints later its place is due again. Were it written there and
/// the older one then landed over it, the only one left would need a part of
/// the log that was given back.
#[test]
fn no_checkpoint_goes_where_an_older_one_may_still_land() {
    let mut disk = Checkpointed::new();
    let first = disk.checkpoint();
    let second = disk.next_after(first);
    for _ in 0..3 {
        disk.writes();
    }
    assert_eq!(disk.checkpoint(), second, "the next one waits");
    assert_eq!(disk.pool.over_it.load(Ordering::SeqCst), 0);
    disk.pool.lands();
    let third = disk.next_after(second);
    disk.next_after(third);
    disk.reads_the_same_elsewhere();
}

/// The worker a disk is let go to knows its places, and not that a checkpoint
/// may still land in one of them.
#[test]
fn a_disk_is_not_let_go_while_a_checkpoint_of_it_may_still_land() {
    let mut disk = Checkpointed::new();
    let volume = VolumeName::from("v");
    let within = Duration::from_secs(30);
    let refused = disk.engine.release(&volume, within).expect_err("not yet");
    assert!(refused.to_string().contains("may still land"), "{refused}");
    disk.writes();
    disk.pool.lands();
    disk.engine.release(&volume, within).expect("it is let go");
    disk.reads_the_same_elsewhere();
}

/// Nor does it know of a part of the log: it gives back what the log needs no
/// more, and the write would land in what is granted there next.
#[test]
fn a_disk_is_not_let_go_while_a_part_of_its_log_may_still_land() {
    let disk = Checkpointed::losing(SegmentKind::Log);
    let volume = VolumeName::from("v");
    let within = Duration::from_secs(30);
    let refused = disk.engine.release(&volume, within).expect_err("not yet");
    assert!(refused.to_string().contains("may still land"), "{refused}");
    disk.pool.lands();
    disk.engine.release(&volume, within).expect("it is let go");
    disk.reads_the_same_elsewhere();
}

/// Nor of a place the log gave back, which this worker keeps until nothing
/// lands there any more: the switch does not name it, so the cluster would be
/// told that no one needs it.
#[test]
fn a_disk_is_not_let_go_while_a_write_may_land_in_what_it_gave_back() {
    let mut disk = Checkpointed::losing(SegmentKind::Log);
    let volume = VolumeName::from("v");
    let within = Duration::from_secs(30);
    let at = disk.pool.astray.lock().expect("astray")[0].0;
    let lost = at - at % disk.place.segment;
    let in_log = |disk: &Checkpointed| {
        let placed = disk.engine.log_places(&LayerName::from("v-0"));
        placed.iter().any(|(_, _, at)| *at == lost)
    };
    for _ in 0..200 {
        if !in_log(&disk) {
            break;
        }
        disk.writes();
    }
    assert!(!in_log(&disk), "the log needs its first part no more");
    let held = |disk: &Checkpointed| {
        let held = disk.place.record.held_by("worker-0", "v-0");
        held.iter().any(|(_, at)| *at == lost)
    };
    assert!(held(&disk), "it is kept: a write may still land there");
    let refused = disk.engine.release(&volume, within).expect_err("not yet");
    assert!(refused.to_string().contains("may still land"), "{refused}");
    disk.writes();
    disk.pool.lands();
    let released = disk.engine.release(&volume, within).expect("it is let go");
    assert!(!held(&disk), "it is given back first");
    assert!(released.held.iter().all(|(_, at)| *at != lost));
    disk.reads_the_same_elsewhere();
}

/// A server that has just begun cannot say what the one before left on its way,
/// nor where. None of it is in a place granted since.
#[test]
fn a_disk_is_let_go_at_once_where_only_a_server_before_it_may_have_left_writes() {
    let mut disk = Checkpointed::begun();
    let volume = VolumeName::from("v");
    let within = Duration::from_secs(30);
    disk.pool.left.store(true, Ordering::SeqCst);
    disk.next_after(0);
    disk.engine.release(&volume, within).expect("it is let go");
    disk.reads_the_same_elsewhere();
}

/// But what that one wrote of a disk may land in the places the disk has.
#[test]
fn a_disk_is_not_let_go_while_a_server_before_may_have_left_writes_of_it() {
    let mut disk = Checkpointed::begun();
    let volume = VolumeName::from("v");
    let within = Duration::from_secs(30);
    disk.writes_little(0);
    assert_eq!(disk.checkpoint(), 0, "only the log is in the pool");
    disk.starts_again();
    disk.pool.left.store(true, Ordering::SeqCst);
    disk.writes_little(MIB);
    let refused = disk.engine.release(&volume, within).expect_err("not yet");
    assert!(refused.to_string().contains("may still land"), "{refused}");
    disk.writes();
    disk.pool.left.store(false, Ordering::SeqCst);
    disk.engine.release(&volume, within).expect("it is let go");
    disk.reads_the_same_elsewhere();
}

/// Nor while the disk has a place that was granted to it before: nothing is
/// there yet, and what that server wrote there may be on its way.
#[test]
fn a_disk_is_not_let_go_while_a_first_write_of_a_server_before_may_land() {
    let place = Place::small();
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    {
        let mut state = place.record.state.lock().expect("record");
        let mut segments = state.segments.iter_mut();
        let free = segments.find(|one| one.usage == Use::Free);
        free.expect("a free place").usage = Use::Held {
            by: NodeName::from("worker-0"),
            layer: AnyLayer::Disk(LayerName::from("v-0")),
        };
    }
    let pool = OneAstray::over(&place);
    pool.left.store(true, Ordering::SeqCst);
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(DISK);
    model.write(&disk, 0, &pattern(8, MIB as usize / 4));
    disk.flush().expect("a flush");
    settle(&engine);
    let within = Duration::from_secs(30);
    let refused = engine.release(&volume, within).expect_err("not yet");
    assert!(refused.to_string().contains("may still land"), "{refused}");
    pool.left.store(false, Ordering::SeqCst);
    engine.release(&volume, within).expect("it is let go");
}

/// The worker gives back what it holds for a snapshot that failed once its
/// storage server says it does not write its state: not while a write of it
/// may still land.
#[test]
fn a_state_that_could_not_be_kept_is_in_hand_while_a_write_of_it_may_still_land() {
    let place = Place::small();
    let pool = OneAstray::over(&place);
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let point = PointId::from("pnt-astray");
    let is_in_hand = || {
        let in_hand = engine.tell_in_hand(|layers| layers).expect("it is told");
        in_hand.contains(&AnyLayer::State(point.clone()))
    };
    pool.loses(SegmentKind::State, Lost::WithItsWorker);
    let failed = engine.keep_state(&point, &pattern(5, 3 << 20));
    assert!(failed.is_err() && pool.is_astray(), "{failed:?}");
    assert!(is_in_hand(), "a write of it may still land");
    pool.lands();
    assert!(!is_in_hand(), "nothing of it is on its way");
}

/// A closing ends with its map on the way, and what the lost worker still had
/// on the way makes the log longer. The next closing writes a longer map,
/// and not where the shorter one may still land.
#[test]
fn a_map_is_not_written_where_one_of_a_closing_before_may_still_land() {
    let mut log = lost_log::Log::new();
    let volume = VolumeName::from("v");
    let end = log.lay(0, (0..5).map(lost_log::w));
    log.place.record.lose("v", "worker-1", "t1");
    let pool = OneAstray::over(&log.place);
    let engine = log
        .place
        .worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    pool.loses(SegmentKind::Map, Lost::WithItsWorker);
    let ended = engine.close_lost(&volume, "t1");
    ended.expect_err("its worker ends");
    let _ = engine.stop();
    assert!(pool.is_astray());
    pool.ended.store(false, Ordering::SeqCst);
    log.lay_from(0, end, (5..8).map(lost_log::w));
    let engine = log
        .place
        .worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.close_lost(&volume, "t1").expect("closed");
    assert_eq!(pool.over_it.load(Ordering::SeqCst), 0);
    pool.lands();
    let _ = engine.stop();
    let other = log.place.worker("worker-1");
    assert_eq!(lost_log::named(&log.on(&other)), "w0 w1 w2 w3 w4 w5 w6 w7");
}
