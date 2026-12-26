//! A read of the pool that fails is a failure, never an answer that nothing
//! is there: a disk is opened only from what the pool really holds, and a
//! later try opens it.

use super::*;

const SIZE: u64 = 32 * MIB;

/// A pool whose next `failing` reads past a segment's header fail, and
/// that answers every read again after them.
struct NextReadsFail {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    failing: AtomicU64,
}

impl NextReadsFail {
    fn fails(&self, at: u64) -> bool {
        !at.is_multiple_of(self.segment)
            && self
                .failing
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
    }
}

impl through::Through for NextReadsFail {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        match self.fails(at) {
            true => Err(PoolFailure(String::from("a read the pool did not answer"))),
            false => self.pool.read(at, into),
        }
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        match self.fails(at) {
            true => done(Err(PoolFailure(String::from(
                "a read the pool did not answer",
            )))),
            false => self.pool.read_then(at, len, done),
        }
    }
}

through!(NextReadsFail);

/// worker-0 writes the disk through checkpoints, everything flushed and in
/// the pool, and its storage server ends with the disk open. worker-1 opens
/// it while its next `failing` reads past a header fail: the open is
/// refused, and once the pool answers it is tried again and the disk reads
/// as written.
fn opened_while_reads_fail(failing: u64) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    written_through_checkpoints(&first, &mut model, &disk, 3, 40);
    drop(disk);
    assert!(first.stop(), "the server ended");
    drop(first);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let pool = Arc::new(NextReadsFail {
        pool: place.base(),
        segment: place.segment,
        failing: AtomicU64::new(failing),
    });
    let second = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let disk = match second.warm(&volume) {
        Ok(disk) => {
            assert_eq!(
                failing, 0,
                "no open while the pool fails a read of what it holds"
            );
            disk
        }
        Err(refused) => {
            pool.failing.store(0, Ordering::SeqCst);
            tracing::info!(%refused, "the open was refused while the pool failed reads");
            second
                .warm(&volume)
                .expect("the open tried again once the pool answers")
        }
    };
    model.check(&disk);
    drop(disk);
    let _ = second.stop();
}

#[test]
fn a_disk_opened_while_both_checkpoint_reads_fail_is_refused_and_opens_once_the_pool_answers() {
    opened_while_reads_fail(2);
}

#[test]
fn a_disk_opened_while_every_read_fails_is_refused_and_opens_once_the_pool_answers() {
    opened_while_reads_fail(u64::MAX);
}

#[test]
fn a_disk_opened_while_the_pool_answers_reads_as_written() {
    opened_while_reads_fail(0);
}

/// A pool whose reads, once `armed`, are held until `fail_held` answers
/// each of them as failed.
#[derive(Default)]
struct HeldThenFailed {
    armed: AtomicBool,
    held: Mutex<Vec<ReadDone>>,
}

struct HoldsReads {
    pool: Arc<dyn PoolIo>,
    reads: Arc<HeldThenFailed>,
}

impl through::Through for HoldsReads {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        match self.reads.armed.load(Ordering::SeqCst) {
            true => self.reads.held.lock().expect("held").push(done),
            false => self.pool.read_then(at, len, done),
        }
    }
}

through!(HoldsReads);

impl HeldThenFailed {
    fn holding(&self) -> usize {
        self.held.lock().expect("held").len()
    }

    fn fail_held(&self) {
        self.armed.store(false, Ordering::SeqCst);
        let held = std::mem::take(&mut *self.held.lock().expect("held"));
        for done in held {
            done(Err(PoolFailure(String::from(
                "a read the pool did not answer",
            ))));
        }
    }
}

/// Two reads of one chunk the pool has and this worker does not: the first
/// begins its fetch, the second joins it for a part the fetch reads in a
/// later, longer piece. The pool fails every piece: both reads fail, and
/// neither waits for ever; once the pool answers, the disk reads as written.
#[test]
fn a_read_that_joins_a_fetch_whose_pool_read_fails_fails_too() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    model.write(&disk, 0, &pattern(51, (2 * MIB) as usize));
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    settle(&first);
    drop(disk);
    assert!(first.stop(), "the server ended");
    drop(first);
    // A disk made of v-0, whole in the pool, on a worker that has none of it.
    place
        .record
        .put("copy", SIZE, &["v-0"], Some("copy-0"), Some("worker-1"));
    let reads = Arc::new(HeldThenFailed::default());
    let pool = Arc::new(HoldsReads {
        pool: place.base(),
        reads: Arc::clone(&reads),
    });
    let second = place.worker_on("worker-1", pool as Arc<dyn PoolIo>);
    let disk = second
        .warm(&VolumeName::from("copy"))
        .expect("opened from the pool");
    reads.armed.store(true, Ordering::SeqCst);
    let read_at = |at: u64| {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            let mut into = vec![0; 4096];
            disk.read(at, &mut into)
        })
    };
    let beginning = read_at(0);
    let since = Instant::now();
    while reads.holding() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "the fetch begins"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let joining = read_at(512 << 10);
    thread::sleep(Duration::from_millis(200));
    assert!(!joining.is_finished(), "the second read waits on the fetch");
    reads.fail_held();
    let since = Instant::now();
    while !(beginning.is_finished() && joining.is_finished()) {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "every read of a fetch whose pool read failed ends: the first {}, the one that joined {}",
            beginning.is_finished(),
            joining.is_finished()
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        beginning.join().expect("a reader").is_err(),
        "the first read fails"
    );
    assert!(
        joining.join().expect("a reader").is_err(),
        "the read that joined fails"
    );
    model.check(&disk);
    drop(disk);
    let _ = second.stop();
}

/// A layer written a sector at a time, as a file system of 512-byte blocks
/// writes, on a pool whose blocks are 4096 bytes: once its local copies are
/// let go, the cleaner reads what is still read of its log from the pool
/// wherever it lies, the segments it was in are given back, and the disk
/// reads as written after the cleaning and once it is opened again.
#[test]
fn a_layer_written_a_sector_at_a_time_is_cleaned_from_a_pool_of_larger_blocks() {
    let place = Place::small_of_blocks(4096);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    const SECTOR: u64 = 512;
    let sectors = MIB / SECTOR;
    // A log that cannot be cleaned stays over its bound, and the guest's
    // writes wait for good: past the limit the run ends, saying what waits.
    let _watch = crate::watch(
        "a log written a sector at a time, cleaned",
        Duration::from_secs(120),
        &place,
        &[(&engine, "v-0")],
    );
    // Every sector of the first MiB, one write each; then seven of each eight
    // written again: what the first writes left read lies a sector here and
    // there in the log's first segments.
    // Nothing is cleaned until the first writes are only in the pool: none
    // of them is dead yet, so the log stays within its bound meanwhile.
    engine.hold_cleaning(true);
    for sector in 0..sectors {
        model.write(
            &disk,
            sector * SECTOR,
            &pattern(sector + 1, SECTOR as usize),
        );
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let first: Vec<u32> = stats(&engine, "v-0").live.keys().copied().collect();
    // In the pool, and no longer on this worker's disk: the cleaner reads
    // them from the pool.
    assert!(
        engine.make_room(u64::MAX) > 0,
        "its local copies are let go"
    );
    engine.hold_cleaning(false);
    for sector in (0..sectors).filter(|sector| sector % 8 != 0) {
        model.write(
            &disk,
            sector * SECTOR,
            &pattern(sector + 7_000, SECTOR as usize),
        );
    }
    disk.flush().expect("a flush");
    // Written on, a sector at a time, until the cleaner has emptied the
    // first segments: it reads what they still hold from the pool.
    let since = Instant::now();
    let mut more = 0u64;
    loop {
        let now = stats(&engine, "v-0");
        if first.iter().all(|ordinal| !now.live.contains_key(ordinal)) {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the segments the first writes filled are cleaned: {first:?} {now:?}"
        );
        let at = 2 * MIB + (more % sectors) * SECTOR;
        model.write(&disk, at, &pattern(more + 20_000, SECTOR as usize));
        more += 1;
        if more.is_multiple_of(64) {
            disk.flush().expect("a flush");
            settle(&engine);
        }
    }
    model.check(&disk);
    disk.flush().expect("a flush");
    drop(disk);
    assert!(engine.stop(), "the server ended");
    drop(engine);
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}
