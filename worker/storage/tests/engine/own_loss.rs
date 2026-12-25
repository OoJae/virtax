//! What a worker lost to its own power cut, recovered by it from the pool, and
//! a second loss while it goes on with what its cut left.

use super::behind::*;
use super::*;
use virtax_storage::engine::{SegmentHeader, SegmentKind};

const SIZE: u64 = 32 * MIB;

fn agreed(place: &Place) {
    let state = place.record.state.lock().expect("record");
    assert!(state.not_closed.is_empty(), "{:?}", state.not_closed);
}

/// `v` on worker-0, all of its live layer `v-0` in the pool; its local log lost
/// the last writes to a power cut. Answers the disk as the pool has it, and as
/// the local log has it.
fn cut_short(place: &Place, is_level: bool) -> (Model, Model) {
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let (mut pools, mut here) = (Model::new(SIZE), Model::new(SIZE));
    let (engine, _) = started(place, place.base(), "one");
    let disk = engine.warm(&name("v")).expect("warm");
    if is_level {
        level(place, "v-0");
    }
    for seed in [3, 4] {
        let data = pattern(seed, (2 * MIB) as usize);
        here.write(&disk, u64::from(seed) * 2 * MIB, &data);
        pools.write(&disk, u64::from(seed) * 2 * MIB, &data);
        settle(&engine);
    }
    let had = stats(&engine, "v-0");
    for seed in [5, 6] {
        pools.write(&disk, u64::from(seed) * MIB, &pattern(seed, 64 * 1024));
    }
    settle(&engine);
    drop(disk);
    let _ = engine.stop();
    lose_from(place, "v-0", had.end);
    (pools, here)
}

/// A level disk after a power cut: refused, recovered from this worker to
/// itself, let go of, closed from the pool and opened again, with every write
/// the pool had. The fence is lifted once its writes are quiet.
#[test]
fn a_level_disk_is_recovered_after_a_cut_by_its_own_worker_with_every_write_the_pool_had() {
    let place = Place::small();
    let (mut model, _) = cut_short(&place, true);
    let (engine, _) = started(&place, place.base(), "two");
    is_behind(engine.warm(&name("v")), "v-0");
    place.record.lose("v", "worker-0", "t1");
    place
        .record
        .change("v", |volume| volume.forget_first = true);
    is_lost(engine.warm(&name("v")));
    let layers = [layer("v-0")];
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("let go");
    place
        .record
        .change("v", |volume| volume.forget_first = false);
    is_lost(engine.warm(&name("v")));
    engine.close_lost(&name("v"), "t1").expect("closed");
    agreed(&place);
    assert_eq!(engine.quiet(&layers).writing, []);
    let disk = engine.warm(&name("v")).expect("opened");
    model.check(&disk);
    scribble(&mut model, &disk, 9, 30);
    settle(&engine);
    // The order again, as after a new link, touches nothing of the new disk.
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("told again");
    model.check(&disk);
    drop(disk);
    let _ = engine.stop();
    let (engine, _) = started(&place, place.base(), "two");
    model.check(&engine.warm(&name("v")).expect("warm"));
    let _ = engine.stop();
    place.record.change("v", |volume| volume.open = None);
    model.check(&place.worker("worker-1").warm(&name("v")).expect("warm"));
}

/// A pool where the map of `v-0` never lands, and everything else does.
struct NoMap {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    map: Mutex<BTreeSet<u64>>,
    held: Mutex<Option<Vec<WriteDone>>>,
}

impl NoMap {
    fn holds(&self) -> bool {
        let held = self.held.lock().expect("held");
        held.as_ref().is_some_and(|held| !held.is_empty())
    }

    fn fail(&self) {
        for done in self.held.lock().expect("held").take().into_iter().flatten() {
            done(Err(PoolFailure(String::from("the map does not land"))));
        }
    }
}

impl Through for NoMap {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if SegmentHeader::decode(data)
            .is_ok_and(|header| header.kind == SegmentKind::Map && header.layer == "v-0")
        {
            self.map.lock().expect("map").insert(at);
        }
        self.pool.write(at, data)
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if !self
            .map
            .lock()
            .expect("map")
            .contains(&(at - at % self.segment))
        {
            return self.pool.write_then(at, data, done);
        }
        match &mut *self.held.lock().expect("held") {
            Some(held) => held.push(done),
            None => done(Err(PoolFailure(String::from("the map does not land")))),
        }
    }
}

through!(NoMap);

/// A disk that is not level goes on over what its local log had. Its server is
/// lost for good before the old log is whole in the pool: the disk is as the
/// pool had it at the cut, with nothing of what was written since, which was
/// written on less.
#[test]
fn a_second_loss_before_the_old_log_is_whole_gives_the_disk_as_the_pool_had_it_at_the_cut() {
    let place = Place::small();
    let (pools, mut here) = cut_short(&place, false);
    let gated = Arc::new(NoMap {
        pool: place.base(),
        segment: place.segment,
        map: Mutex::default(),
        held: Mutex::new(Some(Vec::new())),
    });
    let (engine, _) = started(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, "two");
    let disk = engine.warm(&name("v")).expect("warm");
    place.record.agree("v");
    here.check(&disk);
    scribble(&mut here, &disk, 7, 30);
    until("the old log's map is on its way", || gated.holds());
    thread::sleep(Duration::from_millis(500));
    drop(disk);
    gated.fail();
    let _ = engine.stop();
    place.record.lose("v", "worker-1", "t1");
    let other = place.worker("worker-1");
    other.close_lost(&name("v"), "t1").expect("closed");
    agreed(&place);
    pools.check(&other.warm(&name("v")).expect("opened"));
}

/// The same, lost once the map is whole in the pool and before the cluster has
/// heard so: the old layer is what the map says, and what was written since is
/// there as far as the pool has it.
#[test]
fn a_second_loss_after_the_old_log_is_whole_gives_what_was_written_since_on_what_the_disk_had() {
    let place = Place::small();
    let (_, mut here) = cut_short(&place, false);
    place
        .record
        .state
        .lock()
        .expect("record")
        .unheard
        .insert(NodeName::from("worker-0"));
    let (engine, _) = started(&place, place.base(), "two");
    let disk = engine.warm(&name("v")).expect("warm");
    place.record.agree("v");
    scribble(&mut here, &disk, 7, 30);
    settle(&engine);
    here.check(&disk);
    drop(disk);
    let _ = engine.stop();
    assert!(!place.record.whole(&disk_layer("v-0")), "nobody heard");
    place.record.lose("v", "worker-1", "t1");
    let other = place.worker("worker-1");
    other.close_lost(&name("v"), "t1").expect("closed");
    agreed(&place);
    here.check(&other.warm(&name("v")).expect("opened"));
}
