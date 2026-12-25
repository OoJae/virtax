//! Writes that land after they have failed: their connection was lost with
//! them on the way.

use super::through::Through;
use super::*;

/// A pool whose writes of a segment's header fail while `fails` counts, each
/// to land when the test says: until then it may land late.
struct HeadersAstray {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    fails: AtomicU64,
    astray: Mutex<Vec<(u64, Vec<u8>)>>,
}

impl HeadersAstray {
    fn lands(&self) {
        for (at, header) in self.astray.lock().expect("astray").drain(..) {
            self.pool.write(at, &header).expect("a late write");
        }
    }

    fn astray(&self) -> BTreeSet<u64> {
        let astray = self.astray.lock().expect("astray");
        astray.iter().map(|(at, _)| *at).collect()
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
            astray.push((at, data.to_vec()));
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
