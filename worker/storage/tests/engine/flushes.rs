//! A disk whose flushes wait for the pool: a flush is answered only once the
//! pool has every write answered before it. Shown with a pool that holds what
//! each layer's push sends it, until the test lets it go one by one.

use std::collections::HashSet;
use std::sync::Condvar;
use std::sync::mpsc::{Receiver, TryRecvError};

use super::*;

#[path = "flushes_at_random.rs"]
mod at_random;

#[path = "flushes_gated.rs"]
mod gated;

#[path = "flushes_standby.rs"]
mod standby;

const SIZE: u64 = 32 * MIB;

/// How long what a test waits for may take on a busy machine.
const SOON: Duration = Duration::from_secs(30);

/// The name of the thread that pushes a layer, before the layer's own.
const PUSH: &str = "virtax-push-";

/// What a layer's push sends the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// A piece of the layer's log, of a checkpoint of it or of its map.
    Write,
    /// A flush after such pieces.
    Flush,
}

#[derive(Debug, Default)]
struct Turnstile {
    /// The layers whose pushes are held before each thing they send.
    held: BTreeSet<String>,
    /// What each held push waits to send.
    waits: HashMap<String, Sent>,
    /// The layers whose pushes may send one thing more.
    passes: BTreeSet<String>,
    /// The layers whose pushes sent pieces and no flush after them.
    unflushed: BTreeSet<String>,
    /// The layers whose pushes end with a panic at the next thing they send.
    ending: BTreeSet<String>,
}

/// A pool that holds the pushes of the layers a test names, each on its own
/// thread, before every write and every flush. A segment's header and the
/// flush after it pass, as does what any other thread sends.
struct PushesHeld {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    turnstile: Mutex<Turnstile>,
    changed: Condvar,
}

impl PushesHeld {
    fn new(place: &Place) -> Arc<Self> {
        Arc::new(Self {
            pool: place.base(),
            segment: place.segment,
            turnstile: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    fn turn(&self, turn: impl FnOnce(&mut Turnstile)) {
        turn(&mut self.turnstile.lock().expect("the turnstile"));
        self.changed.notify_all();
    }

    fn hold(&self, layer: &str) {
        self.turn(|turnstile| {
            turnstile.held.insert(layer.to_owned());
        });
    }

    fn let_go(&self, layer: &str) {
        self.turn(|turnstile| {
            turnstile.held.remove(layer);
            turnstile.waits.remove(layer);
        });
    }

    /// Lets the push of `layer` send what it waits to send, and holds it
    /// before what it sends next.
    fn let_one_go(&self, layer: &str) {
        self.turn(|turnstile| {
            turnstile.waits.remove(layer);
            turnstile.passes.insert(layer.to_owned());
        });
    }

    /// Ends the push of `layer` with a panic at the next thing it sends.
    fn end(&self, layer: &str) {
        self.turn(|turnstile| {
            turnstile.ending.insert(layer.to_owned());
        });
    }

    /// Waits until the push of `layer` is held before it sends `sent`.
    fn until_held(&self, layer: &str, sent: Sent) {
        let turnstile = self.turnstile.lock().expect("the turnstile");
        let (turnstile, late) = self
            .changed
            .wait_timeout_while(turnstile, SOON, |turnstile| {
                turnstile.waits.get(layer) != Some(&sent)
            })
            .expect("the turnstile");
        assert!(
            !late.timed_out(),
            "the push of {layer} comes to a {sent:?}: {turnstile:?}"
        );
    }

    /// Holds the thread that calls, where it pushes a layer that is held.
    fn pass(&self, sent: Sent) {
        let thread = thread::current();
        let Some(layer) = thread.name().and_then(|name| name.strip_prefix(PUSH)) else {
            return;
        };
        let mut turnstile = self.turnstile.lock().expect("the turnstile");
        if sent == Sent::Flush && !turnstile.unflushed.contains(layer) {
            return;
        }
        while turnstile.held.contains(layer) && !turnstile.passes.remove(layer) {
            turnstile.waits.insert(layer.to_owned(), sent);
            self.changed.notify_all();
            turnstile = self.changed.wait(turnstile).expect("the turnstile");
        }
        let ends = turnstile.ending.contains(layer);
        match sent {
            Sent::Write => turnstile.unflushed.insert(layer.to_owned()),
            Sent::Flush => turnstile.unflushed.remove(layer),
        };
        drop(turnstile);
        assert!(!ends, "the push of {layer} ends here, as its test wants");
    }
}

impl Through for PushesHeld {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if !at.is_multiple_of(self.segment) {
            self.pass(Sent::Write);
        }
        self.pool.write(at, data)
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if !at.is_multiple_of(self.segment) {
            self.pass(Sent::Write);
        }
        self.pool.write_then(at, data, done);
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pass(Sent::Flush);
        self.pool.flush()
    }
}

through!(PushesHeld);

/// What a flush is answered: the channel closes if it is let go of
/// unanswered.
type Answer = Receiver<Result<(), DiskError>>;

/// Asks for a flush of `disk`, and does not wait for its answer.
fn flush(disk: &Disk) -> Answer {
    let (sender, receiver) = std::sync::mpsc::channel();
    disk.flush_then(Box::new(move |how| {
        let _ = sender.send(how);
    }));
    receiver
}

fn waits(flush: &Answer) -> bool {
    matches!(flush.try_recv(), Err(TryRecvError::Empty))
}

/// The answer of a flush that is answered soon.
fn answered(flush: &Answer) -> Result<(), DiskError> {
    flush.recv_timeout(SOON).expect("the flush is answered")
}

/// Whether a flush was answered well before it was asked for by its answer.
fn answered_at_once(flush: &Answer) -> bool {
    matches!(flush.try_recv(), Ok(Ok(())))
}

fn until(what: &str, is_so: impl Fn() -> bool) {
    let began = Instant::now();
    while !is_so() {
        assert!(began.elapsed() < SOON, "{what}");
        thread::sleep(Duration::from_millis(2));
    }
}

fn volume() -> VolumeName {
    VolumeName::from("v")
}

/// Has the record say whether the flushes of `volume` wait for the pool.
fn wish(place: &Place, volume: &str, wait: bool) {
    let mut state = place.record.state.lock().expect("record");
    state
        .volumes
        .get_mut(&VolumeName::from(volume))
        .expect("the volume's record")
        .flushes_wait = wait;
}

/// The answers to orders about the flushes, in the order told.
fn answers(place: &Place) -> Vec<(bool, u64)> {
    place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::FlushesWait { wait, number, .. } => Some((wait, number)),
            _ => None,
        })
        .collect()
}

fn is_marked(place: &Place, node: &str, layer: &str) -> bool {
    mark_of(place, node, layer).is_file()
}

fn mark_of(place: &Place, node: &str, layer: &str) -> std::path::PathBuf {
    let layers = place.dir.path().join(node).join("layers");
    layers.join(layer).join("unsynced")
}

/// `place` after the loss of its worker at this moment, on `worker-9`: a copy
/// of the pool, and of the record with everything that was the worker's
/// `worker-9`'s. A frozen layer with no place in the pool is left out: no
/// flush was ever answered for it.
fn after_the_loss(place: &Place) -> Place {
    let dir = tempfile::tempdir().expect("a temporary directory");
    // Held while the pool is copied: no place is granted or given back.
    let state = place.record.state.lock().expect("record");
    std::fs::copy(place.dir.path().join("pool"), dir.path().join("pool"))
        .expect("a copy of the pool");
    let (mut volumes, mut segments) = (state.volumes.clone(), state.segments.clone());
    drop(state);
    let heir = NodeName::from("worker-9");
    for segment in &mut segments {
        if let Use::Held { by, .. } = &mut segment.usage {
            *by = heir.clone();
        }
    }
    let placed: HashSet<AnyLayer> = segments
        .iter()
        .filter_map(|segment| segment.layer().cloned())
        .collect();
    for volume in volumes.values_mut() {
        volume.open = Some(heir.clone());
        volume
            .chain
            .frozen
            .retain(|layer| placed.contains(&AnyLayer::Disk(layer.clone())));
    }
    let size = place.pool.size();
    let record = Record::range("pool-a", 0, 0, place.segment);
    {
        let mut state = record.state.lock().expect("record");
        state.volumes = volumes;
        state.segments = segments;
    }
    Place {
        pool: Arc::new(FilePool::create(&dir.path().join("pool"), size, 512).expect("a file pool")),
        dir,
        bucket: None,
        tally: None,
        record,
        segment: place.segment,
        chunk: place.chunk,
    }
}

/// Checks that the pool alone has what `model` holds: read by a worker with
/// nothing of its own, as if the disk's worker were lost now.
fn check_in_the_pool(place: &Place, model: &Model) {
    if !place.on_the_file() {
        return;
    }
    let after = after_the_loss(place);
    let engine = after.worker("worker-9");
    let disk = engine.warm(&volume()).expect("warm from the pool alone");
    model.check(&disk);
    let _ = engine.stop();
}

/// The volume `v`, open on `worker-0`, on a pool that holds its pushes.
struct Written {
    place: Place,
    pushes: Arc<PushesHeld>,
    engine: Arc<Engine>,
    disk: Arc<Disk>,
    model: Model,
}

impl Written {
    /// Opened with its flushes waiting for the pool, or not.
    fn new(wait: bool) -> Self {
        let place = Place::small();
        place
            .record
            .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
        wish(&place, "v", wait);
        let pushes = PushesHeld::new(&place);
        let engine = place.worker_on("worker-0", Arc::clone(&pushes) as Arc<dyn PoolIo>);
        let disk = engine.warm(&volume()).expect("warm");
        Self {
            place,
            pushes,
            engine,
            disk,
            model: Model::new(SIZE),
        }
    }

    fn write(&mut self, at: u64, seed: u64) {
        self.model.write(&self.disk, at, &pattern(seed, 64 << 10));
    }

    /// Freezes the live layer into `live`, and has the record say so.
    fn freeze(&self, frozen: &[&str], live: &str) {
        self.engine
            .freeze(&volume(), LayerName::from(live))
            .expect("a freeze");
        self.place
            .record
            .put("v", SIZE, frozen, Some(live), Some("worker-0"));
    }

    fn order(&self, wait: bool, number: u64) {
        self.engine
            .flushes_wait(&volume(), wait, number)
            .expect("the order is taken");
    }

    /// Orders the flushes to wait, or not, by the number a `round` gives it.
    fn disk_waits(&self, round: u64, wait: bool) {
        self.order(wait, 2 * round + u64::from(!wait));
    }

    fn is_marked(&self, layer: &str) -> bool {
        is_marked(&self.place, "worker-0", layer)
    }
}

#[test]
fn a_flush_is_answered_only_once_the_pool_has_flushed_what_was_written_before_it() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    v.write(0, 1);
    let flushed = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    assert!(waits(&flushed), "answered before the pool was sent a byte");
    v.pushes.let_one_go("v-0");
    v.pushes.until_held("v-0", Sent::Flush);
    assert!(waits(&flushed), "answered before the pool was flushed");
    v.pushes.let_one_go("v-0");
    answered(&flushed).expect("a flush");
    check_in_the_pool(&v.place, &v.model);
    v.pushes.let_go("v-0");
}

#[test]
fn a_flush_with_nothing_new_is_answered_at_once() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    assert!(
        answered_at_once(&flush(&v.disk)),
        "nothing was ever written"
    );
    v.pushes.let_go("v-0");
    v.write(0, 1);
    v.disk.flush().expect("a flush");
    v.pushes.hold("v-0");
    assert!(answered_at_once(&flush(&v.disk)), "nothing since the last");
    assert_eq!(v.disk.on_the_way(), Some(0));
    v.pushes.let_go("v-0");
}

#[test]
fn a_flush_waits_only_for_what_was_written_before_it() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    v.write(0, 1);
    v.pushes.until_held("v-0", Sent::Write);
    let first = flush(&v.disk);
    v.write(MIB, 2);
    let second = flush(&v.disk);
    v.pushes.let_one_go("v-0");
    v.pushes.until_held("v-0", Sent::Flush);
    v.pushes.let_one_go("v-0");
    answered(&first).expect("the first flush");
    // The push of what was written since is not let go.
    v.pushes.until_held("v-0", Sent::Write);
    assert!(waits(&second), "the second write is not in the pool");
    assert!(v.disk.on_the_way().is_some_and(|bytes| bytes >= 64 << 10));
    v.pushes.let_go("v-0");
    answered(&second).expect("the second flush");
    check_in_the_pool(&v.place, &v.model);
}

#[test]
fn a_flush_waits_for_a_frozen_layer_too_and_not_for_its_map() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    v.write(0, 1);
    v.pushes.until_held("v-0", Sent::Write);
    v.freeze(&["v-0"], "v-1");
    v.write(MIB, 2);
    v.pushes.hold("v-1");
    let flushed = flush(&v.disk);
    let live = |v: &Written| stats(&v.engine, "v-1");
    until("the write is in the new live layer", || live(&v).end > 4096);
    v.pushes.let_one_go("v-0");
    v.pushes.until_held("v-0", Sent::Flush);
    // The new live layer may be in the pool only once the frozen one is.
    thread::sleep(Duration::from_millis(300));
    assert!(waits(&flushed), "the frozen layer is not flushed there");
    assert_eq!(live(&v).pushed, 4096, "only what every layer begins with");
    v.pushes.let_one_go("v-0");
    v.pushes.until_held("v-1", Sent::Write);
    assert!(waits(&flushed), "the new live layer is not in the pool");
    v.pushes.let_go("v-1");
    answered(&flushed).expect("a flush");
    // What comes next of the frozen layer is its map.
    v.pushes.until_held("v-0", Sent::Write);
    let frozen = AnyLayer::Disk(LayerName::from("v-0"));
    assert!(!v.place.record.whole(&frozen));
    check_in_the_pool(&v.place, &v.model);
    v.pushes.let_go("v-0");
    until("the frozen layer is whole", || {
        v.place.record.whole(&frozen)
    });
}

#[test]
fn a_write_answered_while_a_freeze_goes_on_is_waited_for_in_whichever_layer_it_is() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    wish(&place, "v", true);
    let pushes = PushesHeld::new(&place);
    let engine = place.worker_on("worker-0", Arc::clone(&pushes) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume()).expect("warm");
    let mut frozen = Vec::new();
    for round in 0..40u64 {
        let live = format!("v-{round}");
        let next = format!("v-{}", round + 1);
        pushes.hold(&live);
        pushes.hold(&next);
        thread::scope(|scope| {
            let writer = scope.spawn(|| {
                thread::sleep(Duration::from_micros((round % 10) * 30));
                disk.write((round % 8) * MIB, &pattern(round, 4096))
                    .expect("a write");
                let flushed = flush(&disk);
                // Neither layer's push is let go, so the pool has no byte of
                // the write.
                thread::sleep(Duration::from_millis(3));
                assert!(waits(&flushed), "round {round}: answered with no push");
                flushed
            });
            engine
                .freeze(&volume(), LayerName::from(next.as_str()))
                .expect("a freeze");
            let flushed = writer.join().expect("the writer");
            pushes.let_go(&live);
            pushes.let_go(&next);
            answered(&flushed).expect("a flush");
        });
        frozen.push(live);
        let names: Vec<&str> = frozen.iter().map(String::as_str).collect();
        place
            .record
            .put("v", SIZE, &names, Some(&next), Some("worker-0"));
    }
}

#[test]
fn a_new_layer_is_marked_before_it_takes_a_write() {
    let mut v = Written::new(true);
    assert!(v.is_marked("v-0"), "the first live layer, opened new");
    // The pool takes nothing: no push marks a layer.
    v.pushes.hold("v-0");
    v.pushes.hold("v-1");
    v.write(0, 1);
    v.freeze(&["v-0"], "v-1");
    assert!(v.is_marked("v-1"));
    v.pushes.let_go("v-0");
    v.pushes.let_go("v-1");
    // Nor is there a moment in which a live layer takes writes unmarked.
    let writing = AtomicBool::new(true);
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut unmarked = BTreeSet::new();
            while writing.load(Ordering::SeqCst) {
                v.disk.write(0, &[7; 4096]).expect("a write");
                let live = v.engine.live_of(&volume()).expect("a live layer");
                if !v.is_marked(live.as_str()) {
                    unmarked.insert(live);
                }
            }
            unmarked
        });
        for round in 2..20 {
            v.engine
                .freeze(&volume(), LayerName::from(format!("v-{round}").as_str()))
                .expect("a freeze");
        }
        writing.store(false, Ordering::SeqCst);
        assert_eq!(writer.join().expect("the writer"), BTreeSet::new());
    });
}

#[test]
fn an_older_layer_is_marked_and_the_order_answered_only_once_the_pool_has_all_of_it() {
    let mut v = Written::new(false);
    v.pushes.hold("v-0");
    v.pushes.hold("v-1");
    v.write(0, 1);
    assert!(
        answered_at_once(&flush(&v.disk)),
        "as long as they do not wait"
    );
    v.freeze(&["v-0"], "v-1");
    v.write(MIB, 2);
    assert_eq!(v.disk.on_the_way(), None);
    v.order(true, 1);
    let flushed = flush(&v.disk);
    for layer in ["v-0", "v-1"] {
        v.pushes.until_held(layer, Sent::Write);
        v.pushes.let_one_go(layer);
        v.pushes.until_held(layer, Sent::Flush);
        assert!(!v.is_marked(layer), "the pool has not flushed {layer}");
        assert!(waits(&flushed), "{layer} is not in the pool");
        assert_eq!(answers(&v.place), []);
        v.pushes.let_one_go(layer);
        until("the layer is marked", || v.is_marked(layer));
    }
    answered(&flushed).expect("a flush");
    until("the order is answered", || answers(&v.place) == [(true, 1)]);
    check_in_the_pool(&v.place, &v.model);
    v.pushes.let_go("v-0");
    v.pushes.let_go("v-1");
}

#[test]
fn a_flush_and_the_order_wait_for_a_mark_that_cannot_be_written_yet() {
    let mut v = Written::new(false);
    v.write(0, 1);
    settle(&v.engine);
    // Something else in its place: the mark cannot be put there.
    let mark = mark_of(&v.place, "worker-0", "v-0");
    std::fs::create_dir(&mark).expect("a directory in the mark's place");
    v.order(true, 1);
    let first = flush(&v.disk);
    v.write(MIB, 2);
    let second = flush(&v.disk);
    settle(&v.engine);
    thread::sleep(Duration::from_millis(1200));
    assert!(waits(&first) && waits(&second), "the layer is not marked");
    assert_eq!(answers(&v.place), []);
    std::fs::remove_dir(&mark).expect("the directory goes");
    answered(&first).expect("the first flush");
    answered(&second).expect("the second flush");
    until("the order is answered", || answers(&v.place) == [(true, 1)]);
    assert!(v.is_marked("v-0"));
}

#[test]
fn an_order_called_off_is_never_answered_as_carried_out() {
    let mut v = Written::new(false);
    v.pushes.hold("v-0");
    v.write(0, 1);
    v.order(true, 1);
    let first = flush(&v.disk);
    assert!(waits(&first));
    v.order(false, 2);
    // A flush that waited is answered as any other is from now on.
    answered(&first).expect("a flush that waited");
    assert!(answered_at_once(&flush(&v.disk)));
    assert_eq!(v.disk.on_the_way(), None);
    v.order(true, 3);
    let second = flush(&v.disk);
    v.order(true, 4);
    v.pushes.until_held("v-0", Sent::Write);
    assert!(waits(&second));
    assert_eq!(
        answers(&v.place),
        [(false, 1), (false, 2)],
        "neither of the orders to wait is carried out yet"
    );
    v.pushes.let_go("v-0");
    answered(&second).expect("the second flush");
    until("the orders are answered", || answers(&v.place).len() == 4);
    let mut told = answers(&v.place).split_off(2);
    told.sort_unstable();
    assert_eq!(told, [(true, 3), (true, 4)]);
    check_in_the_pool(&v.place, &v.model);
}

#[test]
fn an_order_with_nothing_to_do_is_answered_at_once() {
    let v = Written::new(true);
    v.order(true, 1);
    v.order(false, 2);
    v.order(false, 3);
    v.engine
        .flushes_wait(&VolumeName::from("w"), true, 4)
        .expect("the order is taken");
    assert_eq!(
        answers(&v.place),
        [(true, 1), (false, 2), (false, 3), (false, 4)],
        "those of a volume not open here do not wait"
    );
}

#[test]
fn a_layer_marked_once_stays_marked_when_the_flushes_wait_no_longer() {
    let mut v = Written::new(true);
    v.write(0, 1);
    v.order(false, 1);
    assert!(v.is_marked("v-0"), "what was not synced is still not");
    v.freeze(&["v-0"], "v-1");
    v.write(MIB, 2);
    assert!(!v.is_marked("v-1"), "a layer made since is as any other");
}

#[test]
fn checkpoints_of_a_marked_layer_sync_nothing_on_this_workers_disk() {
    let mut v = Written::new(false);
    // Checkpoints until one more was written, and the syncs they took.
    let syncs_of_a_checkpoint = |v: &mut Written| {
        let before = stats(&v.engine, "v-0");
        for step in 0.. {
            v.write(step % 64 * (64 << 10), step);
            v.disk.flush().expect("a flush");
            settle(&v.engine);
            let now = stats(&v.engine, "v-0");
            if now.older_checkpoint > before.older_checkpoint {
                return now.syncs - before.syncs;
            }
            assert!(step < 2000, "no checkpoint comes: {now:?}");
        }
        unreachable!()
    };
    let synced = syncs_of_a_checkpoint(&mut v);
    assert!(
        synced >= 2,
        "a segment of the log and the checkpoint: {synced}"
    );
    v.order(true, 1);
    until("the order is answered", || answers(&v.place) == [(true, 1)]);
    assert_eq!(syncs_of_a_checkpoint(&mut v), 0);
    v.engine.write_out();
    assert_eq!(
        syncs_of_a_checkpoint(&mut v),
        0,
        "nor does a stop's writing out"
    );
}

/// What a write waits for that has no room on its way to the pool.
#[test]
fn a_push_is_said_where_the_flushes_wait_and_so_is_their_end() {
    let mut v = Written::new(false);
    let said = Arc::new(AtomicU64::new(0));
    let saying = Arc::clone(&said);
    v.engine.on_push(move || {
        saying.fetch_add(1, Ordering::SeqCst);
    });
    let said = || said.load(Ordering::SeqCst);
    v.write(0, 1);
    settle(&v.engine);
    assert_eq!(said(), 0, "nothing waits for a push of this disk");
    v.order(true, 1);
    v.write(0, 2);
    v.disk.flush().expect("a flush");
    until("the push is said", || said() > 0);
    v.pushes.hold("v-0");
    v.write(0, 3);
    v.pushes.until_held("v-0", Sent::Write);
    let before = said();
    v.order(false, 2);
    assert_eq!(said(), before + 1, "what waited for the push goes on");
    v.pushes.let_go("v-0");
}

#[test]
fn a_flush_asked_for_as_the_flushes_are_switched_off_is_not_left_waiting() {
    let mut v = Written::new(false);
    v.pushes.hold("v-0");
    v.write(0, 1);
    v.pushes.until_held("v-0", Sent::Write);
    for round in 0..2000 {
        v.disk_waits(round, true);
        let flushed = thread::scope(|scope| {
            let flushing = scope.spawn(|| flush(&v.disk));
            v.disk_waits(round, false);
            flushing.join().expect("the flush is asked for")
        });
        assert!(
            answered_at_once(&flushed),
            "round {round}: it waits for a push that does not come"
        );
    }
    v.pushes.let_go("v-0");
}

#[test]
fn a_disk_opened_again_goes_on_waiting_and_finds_its_layers_marked() {
    let mut v = Written::new(true);
    v.write(0, 1);
    v.disk.flush().expect("a flush");
    v.pushes.hold("v-0");
    v.write(MIB, 2);
    let flushed = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    let stopping = {
        let engine = Arc::clone(&v.engine);
        thread::spawn(move || engine.stop_within(Duration::from_millis(300)))
    };
    assert!(!stopping.join().expect("the stop"), "its push is held");
    assert!(waits(&flushed), "the push may still have it in the pool");
    v.pushes.end("v-0");
    v.pushes.let_go("v-0");
    assert_eq!(
        flushed.recv_timeout(SOON).err(),
        Some(std::sync::mpsc::RecvTimeoutError::Disconnected),
        "let go of unanswered, for the next server to take again"
    );
    let Written { place, model, .. } = v;
    // Opened by a new server, as the machine's next session does.
    let pushes = PushesHeld::new(&place);
    pushes.hold("v-0");
    let engine = place.worker_on("worker-0", Arc::clone(&pushes) as Arc<dyn PoolIo>);
    wish(&place, "v", true);
    let disk = engine.warm(&volume()).expect("warm again");
    assert!(is_marked(&place, "worker-0", "v-0"));
    let again = flush(&disk);
    pushes.until_held("v-0", Sent::Write);
    assert!(waits(&again), "the log's tail is not in the pool");
    pushes.let_go("v-0");
    answered(&again).expect("a flush");
    model.check(&disk);
    check_in_the_pool(&place, &model);
}

#[test]
fn an_engine_that_stops_lets_go_of_the_flushes_that_wait_and_of_the_order_unanswered() {
    let mut v = Written::new(false);
    v.place.set_broken(true);
    v.write(0, 1);
    v.order(true, 1);
    let before = flush(&v.disk);
    until("a push fails", || v.place.commands() > 0);
    assert!(waits(&before));
    assert!(v.engine.stop(), "every thread ends");
    let after = flush(&v.disk);
    for flushed in [before, after] {
        assert_eq!(
            flushed.recv_timeout(SOON).err(),
            Some(std::sync::mpsc::RecvTimeoutError::Disconnected),
            "neither answered nor failed"
        );
    }
    assert_eq!(answers(&v.place), []);
    v.place.set_broken(false);
}

#[test]
fn a_flush_waits_out_a_pool_that_takes_no_writes_for_a_while() {
    let mut v = Written::new(true);
    v.place.set_broken(true);
    v.write(0, 1);
    let flushed = flush(&v.disk);
    // Long enough for the push to wait its longest between two tries.
    thread::sleep(Duration::from_millis(3300));
    assert!(waits(&flushed), "the pool takes nothing");
    // A bucket is asked nothing for a flush of nothing.
    let is_bucket = v.place.bucket.is_some();
    assert_eq!(v.engine.reaches_pools(), is_bucket);
    v.place.set_broken(false);
    assert!(v.engine.reaches_pools());
    let mended = Instant::now();
    answered(&flushed).expect("a flush");
    let took = mended.elapsed();
    assert!(
        took < Duration::from_millis(2500),
        "it goes on soon after the pool does: {took:?}"
    );
    check_in_the_pool(&v.place, &v.model);
}

/// What waits for room in a pool that is full would wait on every other server
/// too, and the server says so. It does not once there is room.
#[test]
fn a_flush_that_waits_for_room_is_told_from_one_that_the_pool_keeps() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    v.write(0, 1);
    let kept = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    assert!(v.engine.longest_flush().is_some(), "it waits for the pool");
    assert!(!v.engine.is_pool_full(), "and the pool has room");
    v.pushes.let_go("v-0");
    answered(&kept).expect("a flush");

    let keep = |segments| v.place.record.state.lock().expect("record").kept = segments;
    // More than the pool has, and far from what the count of them can hold.
    keep(1 << 30);
    let (disk, model, pieces) = (&v.disk, &mut v.model, 2 * v.place.segment / (64 << 10));
    thread::scope(|scope| {
        let writing = scope.spawn(move || {
            for at in 0..pieces {
                model.write(disk, at * (64 << 10), &pattern(at, 64 << 10));
                disk.flush().expect("a flush");
            }
        });
        let began = Instant::now();
        let waits_for_room = || v.engine.is_pool_full() && v.engine.longest_flush().is_some();
        while !waits_for_room() && began.elapsed() < SOON {
            thread::sleep(Duration::from_millis(2));
        }
        let seen = (
            waits_for_room(),
            v.engine.reaches_pools(),
            writing.is_finished(),
        );
        // Before anything can fail, as the writes would never end.
        keep(0);
        assert_eq!(
            seen,
            (true, true, false),
            "it waits for room, and the pool answers all the same"
        );
    });
    assert!(!v.engine.is_pool_full(), "it was given room");
    check_in_the_pool(&v.place, &v.model);
}

#[test]
fn a_disk_that_is_removed_fails_its_flushes_and_never_leaves_one_waiting() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    v.write(0, 1);
    let before = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    assert!(waits(&before));
    let layers = [LayerName::from("v-0")];
    v.engine.mark_removed(&layers);
    assert!(matches!(
        answered(&before),
        Err(DiskError::FlushGivenUp(volume)) if volume.as_str() == "v"
    ));
    assert!(matches!(
        answered(&flush(&v.disk)),
        Err(DiskError::FlushGivenUp(_))
    ));
    assert_eq!(
        v.disk.on_the_way(),
        Some(0),
        "no write waits for the push of what is removed"
    );
    v.pushes.let_go("v-0");
    v.engine
        .let_go_removed(&volume(), &layers, SOON)
        .expect("let go of");
}

#[test]
fn a_disk_given_up_after_a_switch_fails_a_flush_though_the_pool_has_everything() {
    let mut v = Written::new(true);
    v.write(0, 1);
    v.engine.release(&volume(), SOON).expect("a release");
    assert!(
        answered_at_once(&flush(&v.disk)),
        "let go of and not given up: the pool has it"
    );
    v.engine.give_up_volume(&volume()).expect("given up");
    assert!(
        matches!(answered(&flush(&v.disk)), Err(DiskError::FlushGivenUp(_))),
        "the disk is another worker's now"
    );
}

#[test]
fn a_flush_fails_once_nothing_pushes_the_layer_any_more() {
    let mut v = Written::new(true);
    v.pushes.hold("v-0");
    v.write(0, 1);
    v.order(true, 1);
    let flushed = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    v.pushes.end("v-0");
    v.pushes.let_go("v-0");
    assert!(matches!(
        answered(&flushed),
        Err(DiskError::FlushGivenUp(_))
    ));
    until("the order is answered", || {
        answers(&v.place) == [(false, 1)]
    });
}

#[test]
fn a_disk_taken_over_with_its_flushes_waiting_waits_on_from_its_first() {
    let mut v = Written::new(true);
    v.write(0, 1);
    v.disk.flush().expect("a flush");
    let pushes = PushesHeld::new(&v.place);
    let heir = v
        .place
        .worker_on("worker-1", Arc::clone(&pushes) as Arc<dyn PoolIo>);
    heir.follow(&volume(), None).expect("a follow");
    v.write(MIB, 2);
    let released = v.engine.release(&volume(), SOON).expect("a release");
    {
        let mut state = v.place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if let Use::Held { by, .. } = &mut segment.usage {
                *by = NodeName::from("worker-1");
            }
        }
        let record = state.volumes.get_mut(&volume()).expect("the record");
        record.open = Some(NodeName::from("worker-1"));
    }
    let taken = heir
        .take_over(&volume(), &released.tail, false)
        .expect("a take-over");
    v.engine.give_up_volume(&volume()).expect("given up");
    assert!(is_marked(&v.place, "worker-1", "v-0"));
    assert!(answered_at_once(&flush(&taken)), "nothing new");
    pushes.hold("v-0");
    v.model.write(&taken, 2 * MIB, &pattern(3, 64 << 10));
    let flushed = flush(&taken);
    pushes.until_held("v-0", Sent::Write);
    assert!(waits(&flushed));
    pushes.let_go("v-0");
    answered(&flushed).expect("a flush");
    check_in_the_pool(&v.place, &v.model);
    let _ = heir.stop();
}

/// Two disks over one frozen layer that is not in the pool yet: each has its
/// own flushes, and its own word on whether they wait.
#[test]
fn two_disks_over_one_frozen_layer_wait_for_it_each_by_its_own_word() {
    let mut v = Written::new(false);
    v.pushes.hold("v-0");
    v.write(0, 1);
    v.freeze(&["v-0"], "v-1");
    v.place
        .record
        .put("w", SIZE, &["v-0"], Some("w-0"), Some("worker-0"));
    wish(&v.place, "w", true);
    let second = v
        .engine
        .warm(&VolumeName::from("w"))
        .expect("warm the second");
    assert!(answered_at_once(&flush(&v.disk)), "the first does not wait");
    let of_second = flush(&second);
    assert!(waits(&of_second), "the second waits for the frozen layer");
    v.order(true, 1);
    let of_first = flush(&v.disk);
    assert!(waits(&of_first));
    v.order(false, 2);
    answered(&of_first).expect("the first waits no longer");
    v.pushes.until_held("v-0", Sent::Write);
    v.pushes.let_one_go("v-0");
    v.pushes.until_held("v-0", Sent::Flush);
    assert!(waits(&of_second), "the second still does");
    assert!(!v.is_marked("v-0"));
    v.pushes.let_go("v-0");
    answered(&of_second).expect("a flush of the second");
    // The first goes, and the layer they share stays the second's.
    v.engine.drop_volume(&volume()).expect("the first dropped");
    let wrote = pattern(9, 4096);
    second.write(0, &wrote).expect("a write");
    second.flush().expect("a flush");
    assert!(is_marked(&v.place, "worker-0", "w-0"));
}

/// How long each of `rounds` writes of 4 KiB with a flush after it took, `of`
/// 100 in order of how long: beside a stream of large writes, or alone.
fn measured(disk: &Disk, rounds: u64, beside: bool) -> Vec<Duration> {
    let writing = AtomicBool::new(beside);
    thread::scope(|scope| {
        scope.spawn(|| {
            let data = pattern(3, 128 << 10);
            let mut at = 0;
            while writing.load(Ordering::SeqCst) {
                // As the block server's gate holds them.
                if disk.on_the_way().is_some_and(|bytes| bytes > 15 * MIB) {
                    thread::sleep(Duration::from_micros(100));
                    continue;
                }
                disk.write(at, &data).expect("a write of the stream");
                at = (at + data.len() as u64) % (disk.size() / 2);
                thread::sleep(Duration::from_micros(500));
            }
        });
        let mut seed = 17;
        let mut took: Vec<Duration> = (0..rounds)
            .map(|_| {
                seed = next(seed);
                let at = disk.size() / 2 + (seed >> 12) % (disk.size() / 8192) * 4096;
                disk.write(at, &pattern(seed, 4096)).expect("a write");
                let asked = Instant::now();
                disk.flush().expect("a flush");
                let took = asked.elapsed();
                thread::sleep(Duration::from_micros(200));
                took
            })
            .collect();
        writing.store(false, Ordering::SeqCst);
        took.sort();
        took
    })
}

#[test]
#[ignore = "measures a flush after a write of 4 KiB, alone and beside a stream, where flushes wait and where not"]
fn a_flush_after_a_small_write() {
    for wait in [false, true] {
        for beside in [false, true] {
            let place = Place::new(8192 * MIB, 64 * MIB, 2 * MIB);
            place
                .record
                .put("v", 1024 * MIB, &[], Some("v-0"), Some("worker-0"));
            wish(&place, "v", wait);
            let engine = place.worker("worker-0");
            let disk = engine.warm(&volume()).expect("warm");
            let took = measured(&disk, 1000, beside);
            let at = |hundredths: usize| took[(took.len() - 1) * hundredths / 100];
            println!(
                "flushes wait: {wait}, beside a stream: {beside}: the middle {:?}, 90 of 100 {:?}, 99 of 100 {:?}, the slowest {:?}; {} MiB of log",
                at(50),
                at(90),
                at(99),
                at(100),
                stats(&engine, "v-0").end / MIB
            );
            let _ = engine.stop();
        }
    }
}
