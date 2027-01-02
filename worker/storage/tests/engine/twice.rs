//! Two places that both say they are the same segment of a layer's log or map.
//! The header of the first was on its way when the server that wrote it ended,
//! and landed after the next one had found nothing there and had taken another
//! place for the segment.

use super::follow::{held_stray, pushed, switched, told_of};
use super::through::Through;
use super::*;
use std::collections::BTreeMap;
use virtax_storage::engine::{BLOCK, LetGo, SegmentHeader, SegmentKind};

type At = (PoolName, u64);

fn v_0() -> AnyLayer {
    AnyLayer::Disk(LayerName::from("v-0"))
}

/// What the place whose header landed late holds behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// Nothing of the layer.
    Nothing,
    /// What it held of the layer before it was given back and granted again:
    /// the log from long ago, or a checkpoint that is older than the map.
    Older,
    /// The same as the other one.
    Same,
}

/// Disk `v` on worker-0, its server ended, with a checkpoint and a log of
/// several segments in the pool and no copy of them on the worker.
struct Left {
    place: Place,
    model: Model,
}

impl Left {
    fn new() -> Self {
        let place = Place::small();
        open_on(&place, "worker-0");
        let mut model = Model::new(8 * MIB);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        written_through_checkpoints(&engine, &mut model, &disk, 2, 10);
        for seed in 70..73 {
            scribble(&mut model, &disk, seed, 150);
            overwrite(&mut model, &disk, 3, MIB);
        }
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
        let left = Self { place, model };
        left.loses_its_copy();
        left
    }

    /// The same with that layer frozen and whole in the pool, under another.
    fn frozen() -> Self {
        let mut left = Self::new();
        let engine = left.place.worker("worker-0");
        let volume = VolumeName::from("v");
        let disk = engine.warm(&volume).expect("warm");
        scribble(&mut left.model, &disk, 80, 100);
        engine
            .freeze(&volume, LayerName::from("v-1"))
            .expect("a freeze");
        settle(&engine);
        assert!(left.place.record.whole(&v_0()), "it is whole");
        left.place
            .record
            .put("v", 8 * MIB, &["v-0"], Some("v-1"), Some("worker-0"));
        let _ = engine.stop();
        left.loses_its_copy();
        left
    }

    fn loses_its_copy(&self) {
        let layers = self.place.dir.path().join("worker-0").join("layers");
        std::fs::remove_dir_all(layers).expect("the local copy is removed");
    }

    /// The places of `kind` of the layer, by segment.
    fn places(&self, kind: SegmentKind) -> BTreeMap<u32, Vec<At>> {
        let mut places: BTreeMap<u32, Vec<At>> = BTreeMap::new();
        for at in self.place.record.places_of(&v_0()) {
            if let Ok(header) = SegmentHeader::decode(&self.read(at.1, BLOCK))
                && (header.kind, header.at) == (kind, at.1)
                && header.layer == "v-0"
            {
                places.entry(header.ordinal).or_default().push(at);
            }
        }
        places
    }

    fn read(&self, at: u64, bytes: usize) -> Vec<u8> {
        let mut read = vec![0; bytes];
        self.place.pool_read(at, &mut read);
        read
    }

    /// What the place of the older of the layer's two checkpoints holds.
    fn older_checkpoint(&self) -> Vec<u8> {
        let slots = self.places(SegmentKind::Checkpoint);
        let held = [0, 1].map(|slot| self.read(slots[&slot][0].1, self.place.segment as usize));
        // The number of the batch its log goes on with.
        let seq = |held: &Vec<u8>| {
            let at = BLOCK + 24;
            u64::from_le_bytes(held[at..at + 8].try_into().expect("eight bytes"))
        };
        assert_ne!(seq(&held[0]), seq(&held[1]));
        held.into_iter().min_by_key(seq).expect("one of two")
    }

    fn header(&self, kind: SegmentKind, ordinal: u32, at: u64) {
        let header = SegmentHeader {
            kind,
            ordinal,
            segment: self.place.segment,
            at,
            layer: String::from("v-0"),
            node: String::from("worker-0"),
        };
        let header = header.encode().expect("a header");
        self.place.pool_write(at, &header);
    }

    /// Has two places for the last segment of `kind`, both orders of them in
    /// the pool: the one the layer went on in, and the one whose header landed
    /// late.
    fn twice(&self, kind: SegmentKind, holds: Holds, is_late_first: bool) -> (At, At) {
        let places = self.places(kind);
        let (ordinal, of_it) = places.last_key_value().expect("a place of the kind");
        let had = of_it[0].clone();
        let whole = self.place.segment as usize;
        let itself = self.read(had.1, whole);
        let before = match holds {
            Holds::Nothing => vec![0; whole],
            Holds::Same => itself.clone(),
            Holds::Older if kind == SegmentKind::Map => self.older_checkpoint(),
            Holds::Older => {
                let (first, older) = places.first_key_value().expect("an older one");
                assert!(first < ordinal, "the log has more than one");
                self.read(older[0].1, whole)
            }
        };
        let other = held_stray(&self.place, "worker-0", "v-0");
        let (real, late) = match is_late_first {
            true => (other, had.clone()),
            false => (had.clone(), other),
        };
        if is_late_first {
            let usage = {
                let state = self.place.record.state.lock().expect("record");
                let of = state.segments.iter().find(|segment| segment.at == had.1);
                of.expect("its place").usage.clone()
            };
            record_at(&self.place, &real, usage);
            let held = Use::Held {
                by: NodeName::from("worker-0"),
                layer: v_0(),
            };
            record_at(&self.place, &late, held);
            self.place.pool_write(real.1, &itself);
            self.header(kind, *ordinal, real.1);
        }
        self.place.pool_write(late.1, &before);
        self.header(kind, *ordinal, late.1);
        assert_eq!(self.places(kind)[ordinal].len(), 2);
        (real, late)
    }

    fn reads_the_same_on(&self, node: &str) -> Arc<Engine> {
        let engine = self.place.worker(node);
        let disk = engine.warm(&VolumeName::from("v")).expect("it is opened");
        self.model.check(&disk);
        engine
    }
}

/// The one that the layer went on in is its, whichever comes first in the
/// pool and whatever the other still holds. The other is given back, and the
/// disk goes on from there.
#[test]
fn of_two_places_for_one_segment_of_a_live_log_the_one_it_went_on_in_is_its() {
    for holds in [Holds::Nothing, Holds::Older] {
        for is_late_first in [false, true] {
            let mut left = Left::new();
            let (real, late) = left.twice(SegmentKind::Log, holds, is_late_first);
            let told = left.place.record.told().len();
            let engine = left.reads_the_same_on("worker-0");
            let given = given_back_since(&left.place, told);
            assert!(given.contains(&late), "{holds:?}: {given:?}");
            assert!(!given.contains(&real), "{holds:?}: {given:?}");
            let disk = engine.warm(&VolumeName::from("v")).expect("it is open");
            scribble(&mut left.model, &disk, 90, 200);
            disk.flush().expect("a flush");
            settle(&engine);
            let _ = engine.stop();
            let record = &left.place.record;
            record.put("v", 8 * MIB, &[], Some("v-0"), Some("worker-2"));
            let _ = left.reads_the_same_on("worker-2").stop();
        }
    }
}

/// Nothing of the log is in either: it ends before them, and one is enough.
/// The other may go back too, as a segment nothing is read from any more.
#[test]
fn of_two_places_for_a_segment_that_is_not_begun_one_is_given_back() {
    let left = Left::new();
    let places = left.places(SegmentKind::Log);
    let next = places.last_key_value().expect("a log").0 + 1;
    let both = [(); 2].map(|()| held_stray(&left.place, "worker-0", "v-0"));
    for at in &both {
        left.place.pool_write(at.1, &vec![0; 2 * BLOCK]);
        left.header(SegmentKind::Log, next, at.1);
    }
    let told = left.place.record.told().len();
    let engine = left.reads_the_same_on("worker-0");
    let given = given_back_since(&left.place, told);
    assert!(both.iter().any(|at| given.contains(at)), "{given:?}");
    let _ = engine.stop();
}

/// The same with the map of a frozen layer. A worker that does not hold the
/// other place reads the layer too, and gives nothing back.
#[test]
fn of_two_places_for_one_segment_of_a_map_the_one_it_reads_whole_from_is_its() {
    for holds in [Holds::Nothing, Holds::Older] {
        for is_late_first in [false, true] {
            let left = Left::frozen();
            let (real, late) = left.twice(SegmentKind::Map, holds, is_late_first);
            let told = left.place.record.told().len();
            let engine = left.reads_the_same_on("worker-0");
            let given = given_back_since(&left.place, told);
            assert_eq!(given, [late], "{holds:?}, not {real:?}");
            let _ = engine.stop();

            let left = Left::frozen();
            left.twice(SegmentKind::Map, holds, is_late_first);
            let told = left.place.record.told().len();
            let record = &left.place.record;
            record.put("v", 8 * MIB, &["v-0"], Some("v-1"), Some("worker-2"));
            let elsewhere = left.reads_the_same_on("worker-2");
            assert_eq!(given_back_since(&left.place, told), [], "{holds:?}");
            let _ = elsewhere.stop();
        }
    }
}

/// The layer may have been whole in neither: it is read from its log, and its
/// map is written once more.
#[test]
fn of_two_places_for_a_map_that_was_not_written_one_is_written_to() {
    let left = Left::frozen();
    let (real, late) = left.twice(SegmentKind::Map, Holds::Nothing, false);
    left.place.pool_write(real.1 + BLOCK as u64, &[0; BLOCK]);
    for at in left.place.record.places_of(&v_0()) {
        let held = Use::Held {
            by: NodeName::from("worker-0"),
            layer: v_0(),
        };
        record_at(&left.place, &at, held);
    }
    let wholes = left.place.record.wholes_of(&v_0()).len();
    let engine = left.reads_the_same_on("worker-0");
    settle(&engine);
    assert_eq!(left.place.record.wholes_of(&v_0()).len(), wholes + 1);
    let _ = engine.stop();
    let maps = left.places(SegmentKind::Map);
    assert_eq!(maps[&0].len(), 1, "{maps:?} of {real:?} and {late:?}");
    left.loses_its_copy();
    let _ = left.reads_the_same_on("worker-0").stop();
}

/// Nothing shows which of them the layer went on in: it is refused, as it is
/// for good where an image was imported twice, and nothing is given back.
#[test]
fn of_two_places_that_hold_the_same_neither_is_taken() {
    for kind in [SegmentKind::Log, SegmentKind::Map] {
        let left = match kind {
            SegmentKind::Map => Left::frozen(),
            _ => Left::new(),
        };
        left.twice(kind, Holds::Same, false);
        let told = left.place.record.told().len();
        let engine = left.place.worker("worker-0");
        let Err(refused) = engine.warm(&VolumeName::from("v")) else {
            panic!("{kind:?}: opened from either");
        };
        let says = format!("two segments are its {kind:?} segment");
        assert!(refused.to_string().contains(&says), "{refused}");
        assert_eq!(given_back_since(&left.place, told), []);
        let _ = engine.stop();
    }
}

/// A worker that follows the disk, and then takes it over, reads the one the
/// log goes on in, and does not give that one back.
#[test]
fn a_follower_reads_the_log_from_the_place_it_went_on_in() {
    for holds in [Holds::Nothing, Holds::Older] {
        let left = Left::new();
        let volume = VolumeName::from("v");
        let source = left.reads_the_same_on("worker-0");
        settle(&source);
        let (real, _) = left.twice(SegmentKind::Log, holds, false);
        let told = left.place.record.told().len();
        let destination = left.place.worker("worker-1");
        destination
            .follow(&volume, Some(pushed(&left.place, "v-0")))
            .expect("it is followed");
        let released = source
            .release(&volume, Duration::from_secs(30))
            .expect("a release");
        assert_eq!(told_of(&left.place, "worker-1", "v-0", told), []);
        switched(&left.place, "v-0", "worker-0", "worker-1");
        let taken = destination
            .take_over(&volume, &released.tail, false)
            .expect("it is taken over");
        left.model.check(&taken);
        source.give_up_volume(&volume).expect("given up");
        settle(&destination);
        let given = told_of(&left.place, "worker-1", "v-0", told);
        let has = |told: &Told| matches!(told, Told::GivenBack { segments, .. } if segments.contains(&real));
        assert!(!given.iter().any(has), "{given:?}");
        let _ = destination.stop();
        let _ = source.stop();
    }
}

/// A pool whose writes of headers of one kind are lost on their way, once
/// asked for. They land when the test says, and may land once more until it
/// says otherwise. Of its segments it may read the headers alone.
struct Late {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    loses: Mutex<Option<SegmentKind>>,
    lost: Mutex<BTreeMap<u64, Vec<u8>>>,
    reads_headers_alone: AtomicBool,
}

impl Late {
    fn new(left: &Left, loses: Option<SegmentKind>) -> Arc<Self> {
        Arc::new(Self {
            pool: left.place.base(),
            segment: left.place.segment,
            loses: Mutex::new(loses),
            lost: Mutex::default(),
            reads_headers_alone: AtomicBool::new(false),
        })
    }

    fn lost(&self) -> BTreeMap<u64, Vec<u8>> {
        self.lost.lock().expect("lost").clone()
    }

    fn land(&self) {
        for (at, header) in self.lost() {
            self.pool.write(at, &header).expect("a late write");
        }
    }

    fn is_over(&self) {
        self.land();
        self.lost.lock().expect("lost").clear();
    }
}

impl Through for Late {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        match self.reads_headers_alone.load(Ordering::SeqCst) && !at.is_multiple_of(self.segment) {
            true => done(Err(PoolFailure(String::from("it is not read for now")))),
            false => self.pool.read_then(at, len, done),
        }
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        let kind = match at.is_multiple_of(self.segment) {
            true => data.get(..BLOCK).map(SegmentHeader::decode),
            false => None,
        };
        let kind = kind.and_then(|header| Some(header.ok()?.kind));
        if kind.is_some() && kind == *self.loses.lock().expect("loses") {
            self.lost.lock().expect("lost").insert(at, data.to_vec());
            return Err(PoolFailure(String::from("its connection was lost")));
        }
        self.pool.write(at, data)
    }

    fn may_land_late(&self, at: u64, len: u64) -> bool {
        self.lost()
            .range(at..at.saturating_add(len))
            .next()
            .is_some()
    }

    fn give_back(&self, at: u64, len: u64) -> Result<LetGo, PoolFailure> {
        match Through::may_land_late(self, at, len) {
            true => Ok(LetGo::NotYet),
            false => self.pool.give_back(at, len),
        }
    }

    fn give_back_in(&self, at: u64, len: u64, _: u64) -> Result<Option<LetGo>, PoolFailure> {
        Through::give_back(self, at, len).map(Some)
    }
}

through!(Late);

fn until(what: &str, is_so: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !is_so() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// The whole of it: a header is lost on its way as its server ends, the next
/// server takes another place for the segment, the header lands, and a third
/// one opens the disk. The place it landed in goes back only once nothing may
/// land there any more, and until then the layer is not told whole: that would
/// free it too. So it is for a disk let go of meanwhile, however often that is
/// asked for: whole first, as letting go frees what is held for it.
#[test]
fn a_disk_is_opened_by_the_server_after_the_one_a_late_header_landed_under() {
    for (kind, is_let_go) in [
        (SegmentKind::Log, false),
        (SegmentKind::Map, false),
        (SegmentKind::Map, true),
    ] {
        let mut left = Left::new();
        let pool = Late::new(&left, None);
        let over = |left: &Left| {
            left.place
                .worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>)
        };
        let volume = VolumeName::from("v");
        let first = over(&left);
        let disk = first.warm(&volume).expect("warm");
        *pool.loses.lock().expect("loses") = Some(kind);
        if kind == SegmentKind::Map {
            scribble(&mut left.model, &disk, 80, 20);
            first
                .freeze(&volume, LayerName::from("v-1"))
                .expect("a freeze");
            let record = &left.place.record;
            record.put("v", 8 * MIB, &["v-0"], Some("v-1"), Some("worker-0"));
        }
        for seed in 90.. {
            if !pool.lost().is_empty() {
                break;
            }
            scribble(&mut left.model, &disk, seed, 50);
            disk.flush().expect("a flush");
            thread::sleep(Duration::from_millis(20));
        }
        let _ = first.stop();
        *pool.loses.lock().expect("loses") = None;
        let late = *pool.lost().first_key_value().expect("one is lost").0;
        let of = SegmentHeader::decode(&pool.lost()[&late]).expect("a header");

        let second = left.place.worker_on("worker-0", pool.clone());
        left.model.check(&second.warm(&volume).expect("warm again"));
        let goes_on = || {
            left.places(kind)
                .get(&of.ordinal)
                .is_some_and(|at| at[0].1 != late)
        };
        until("the segment has another place", goes_on);
        if kind == SegmentKind::Map {
            until("the map is written there", || {
                let at = left.places(kind)[&of.ordinal][0].1;
                left.read(at + BLOCK as u64, BLOCK) != [0; BLOCK]
            });
        }
        let _ = second.settle(Duration::from_secs(1));
        let _ = second.stop();
        pool.land();
        assert_eq!(left.places(kind)[&of.ordinal].len(), 2);

        left.loses_its_copy();
        let wholes = left.place.record.wholes_of(&v_0()).len();
        let third = over(&left);
        left.model
            .check(&third.warm(&volume).expect("it is opened"));
        thread::sleep(Duration::from_millis(300));
        let is_held = |at: u64| {
            let held = left.place.record.places_of(&v_0());
            held.iter().any(|(_, of_it)| *of_it == at)
        };
        assert!(is_held(late), "a write may still land there");
        assert_eq!(left.place.record.wholes_of(&v_0()).len(), wholes);
        if is_let_go {
            third.kept_waits_most(Duration::ZERO);
            let refused = third.drop_volume(&volume).expect_err("not yet");
            assert!(refused.to_string().contains("still kept"), "{refused}");
        }
        pool.is_over();
        if is_let_go {
            until("it is let go of", || third.drop_volume(&volume).is_ok());
            let told = left.place.record.told();
            let whole = |told: &Told| matches!(told, Told::Whole { layer, .. } if *layer == v_0());
            let last = told.iter().rposition(whole).expect("told whole");
            let gone = told
                .iter()
                .position(|told| *told == Told::Dropped(volume.clone()));
            assert!(Some(last) < gone, "{:?}", &told[last..]);
        }
        until("the place it landed in is given back", || {
            let _ = third.give_back_kept();
            !is_held(late)
        });
        if kind == SegmentKind::Map {
            until("the layer is told whole", || {
                left.place.record.wholes_of(&v_0()).len() > wholes
            });
        }
        settle(&third);
        let _ = third.stop();
        left.loses_its_copy();
        let _ = left.reads_the_same_on("worker-0").stop();
    }
}

/// A pool that is gone once the header of a segment of one kind is written.
/// Every place granted in it has `before` from its life before.
struct Ends {
    pool: Arc<dyn PoolIo>,
    before: Vec<u8>,
    segment: u64,
    with: SegmentKind,
    is_over: AtomicBool,
}

impl Ends {
    fn passes(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if self.is_over.load(Ordering::SeqCst) {
            return Err(PoolFailure(String::from("it is gone")));
        }
        let header = match at.is_multiple_of(self.segment) {
            true => data.get(..BLOCK).map(SegmentHeader::decode),
            false => None,
        };
        let is_it = matches!(header, Some(Ok(header)) if header.kind == self.with);
        self.is_over.store(is_it, Ordering::SeqCst);
        Ok(())
    }
}

impl Through for Ends {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.passes(at, data)?;
        self.pool.write(at, data)
    }

    fn fresh(&self, at: u64, _: u64) {
        self.pool.write(at, &self.before).expect("what it has");
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        match self.passes(at, &data) {
            Ok(()) => self.pool.write_then(at, data, done),
            Err(failure) => done(Err(failure)),
        }
    }
}

through!(Ends);

/// A place is granted to the layer once more, for its map, and has a checkpoint
/// of it from before. The server ends between the map's header and the map: what
/// the place has from before is not read as the map.
#[test]
fn a_map_that_was_not_written_is_not_the_checkpoint_its_place_had_before() {
    let mut left = Left::new();
    let older = left.older_checkpoint();
    let pool = Arc::new(Ends {
        pool: left.place.base(),
        segment: left.place.segment,
        before: older,
        with: SegmentKind::Map,
        is_over: AtomicBool::new(false),
    });
    let volume = VolumeName::from("v");
    let first = left
        .place
        .worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut left.model, &disk, 80, 100);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    let record = &left.place.record;
    record.put("v", 8 * MIB, &["v-0"], Some("v-1"), Some("worker-0"));
    until("the header of the map is written", || {
        pool.is_over.load(Ordering::SeqCst)
    });
    let _ = first.stop();
    assert_eq!(left.places(SegmentKind::Map)[&0].len(), 1);
    assert!(!left.place.record.whole(&v_0()));

    left.loses_its_copy();
    let second = left.reads_the_same_on("worker-0");
    settle(&second);
    assert!(left.place.record.whole(&v_0()));
    let _ = second.stop();
    left.loses_its_copy();
    let _ = left.reads_the_same_on("worker-0").stop();
}

/// A server cannot open a disk whose map's header is on its way: it had found
/// nothing at its place, which goes back once nothing may land there. Asked
/// again once the header has landed, it does not take that place for the map.
#[test]
fn a_place_on_its_way_back_is_not_taken_again_when_a_header_lands_there() {
    let mut left = Left::new();
    let pool = Late::new(&left, Some(SegmentKind::Map));
    let volume = VolumeName::from("v");
    let first = left
        .place
        .worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut left.model, &disk, 80, 20);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    let record = &left.place.record;
    record.put("v", 8 * MIB, &["v-0"], Some("v-1"), Some("worker-0"));
    until("the header is lost", || !pool.lost().is_empty());
    let _ = first.stop();
    *pool.loses.lock().expect("loses") = None;
    left.loses_its_copy();
    let late = (
        PoolName::from("pool-a"),
        *pool.lost().first_key_value().expect("one is lost").0,
    );
    left.place.pool_write(late.1, &[0; BLOCK]);

    let record = &left.place.record;
    let second = left
        .place
        .worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    pool.reads_headers_alone.store(true, Ordering::SeqCst);
    let Err(refused) = second.warm(&volume) else {
        panic!("its log is not read");
    };
    assert!(refused.to_string().contains("for now"), "{refused}");
    assert_eq!(second.kept_back(), 1, "{refused}");
    pool.reads_headers_alone.store(false, Ordering::SeqCst);
    pool.land();

    let disk = second.warm(&volume).expect("it is opened");
    left.model.check(&disk);
    pool.is_over();
    settle(&second);
    assert!(record.whole(&v_0()));
    assert!(!record.places_of(&v_0()).contains(&late));
    assert_eq!(left.places(SegmentKind::Map)[&0].len(), 1);
    let _ = second.stop();
    left.loses_its_copy();
    let _ = left.reads_the_same_on("worker-0").stop();
}

/// A layer that two disks stand on was lost with its writer, which had written
/// its map and told nobody. While it is closed for the one, the other is opened
/// here, and finds a place held for the layer and nothing in it yet: that is the
/// closing's, and is neither given back nor freed by telling the layer whole.
#[test]
fn what_a_closing_writes_its_map_to_is_left_alone_by_who_opens_the_layer() {
    let left = Left::frozen();
    for at in left.place.record.places_of(&v_0()) {
        let held = Use::Held {
            by: NodeName::from("worker-0"),
            layer: v_0(),
        };
        record_at(&left.place, &at, held);
    }
    let record = &left.place.record;
    record.state.lock().expect("record").told.clear();
    record.put("u", 8 * MIB, &["v-0"], Some("u-1"), Some("worker-1"));
    record.lose("v", "worker-1", "t1");
    let pool = Arc::new(WritesHeld::new(left.place.base()));
    let engine = left
        .place
        .worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let closes = Arc::clone(&engine);
    let closing = thread::spawn(move || closes.close_lost(&VolumeName::from("v"), "t1"));
    until("the closing has a place", || {
        !record.held_by("worker-1", "v-0").is_empty()
    });
    let its = record.held_by("worker-1", "v-0");
    let other = engine.warm(&VolumeName::from("u")).expect("warm");
    left.model.check(&other);
    assert_eq!(record.told(), []);
    assert_eq!(record.held_by("worker-1", "v-0"), its);
    pool.let_go();
    closing.join().expect("the closing").expect("closed");
    left.model.check(&other);
    left.model
        .check(&engine.warm(&VolumeName::from("v")).expect("warm"));
    let _ = engine.stop();
}
