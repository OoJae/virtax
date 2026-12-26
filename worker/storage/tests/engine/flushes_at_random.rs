//! Threads that write, flush, freeze and switch at once, at random: whatever a
//! flush was answered for, the pool alone has it at that moment.

use super::*;

const BLOCK: u64 = 4096;
const BLOCKS: u64 = 2048;
const WRITERS: u64 = 4;
/// The pool alone is looked at more often than this.
const LOOKS: usize = 5;

/// A cluster that agrees each freeze as it is told: the volume's chain has the
/// new live layer from then on, and no layer is granted a place before.
struct Agreeing(Arc<View>);

impl Cluster for Agreeing {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.0.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        if let AnyLayer::Disk(name) = &layer {
            let state = self.0.record.state.lock().expect("record");
            let is_known = state.volumes.values().any(|volume| {
                volume.chain.live.as_ref() == Some(name) || volume.chain.frozen.contains(name)
            });
            if !is_known {
                return Err(Asking::Unanswered(format!("no volume names {name} yet")));
            }
        }
        self.0.segment(layer)
    }

    fn room(&self) -> Option<(u64, u64)> {
        self.0.room()
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        self.0.lend(layer, count, returns)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.0.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.0.state(point)
    }

    fn disk_layer(&self, layer: &LayerName) -> Result<Vec<Segment>, Asking<NoSuchDiskLayer>> {
        self.0.disk_layer(layer)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.0.place(on, at)
    }

    fn tell(&self, told: Told) {
        if let Told::Frozen { volume, live, .. } = &told {
            let mut state = self.0.record.state.lock().expect("record");
            let chain = &mut state.volumes.get_mut(volume).expect("the volume").chain;
            if chain.live.as_ref() != Some(live) {
                let frozen = chain.live.replace(live.clone());
                chain.frozen.extend(frozen);
            }
        }
        self.0.tell(told);
    }
}

/// What one block was written with, by the number of its writer's step: said
/// before a write is made, and once it is answered.
#[derive(Default)]
struct Block {
    begun: AtomicU64,
    begun_zeros: AtomicU64,
    answered: AtomicU64,
}

struct Blocks(Vec<Block>);

impl Blocks {
    fn new() -> Self {
        Self((0..BLOCKS).map(|_| Block::default()).collect())
    }

    /// The steps answered by now, block by block.
    fn answered(&self) -> Vec<u64> {
        self.0
            .iter()
            .map(|block| block.answered.load(Ordering::SeqCst))
            .collect()
    }

    /// Checks that `disk` has of each block what was `answered`, or what was
    /// written after it.
    fn check(&self, disk: &Disk, answered: &[u64], when: &str) {
        let mut read = vec![0; (BLOCKS * BLOCK) as usize];
        disk.read(0, &mut read).expect("a read of the whole disk");
        for ((index, found), answered) in read.chunks(BLOCK as usize).enumerate().zip(answered) {
            let block = &self.0[index];
            let (step, of) = (word_at(found, 0), word_at(found, 8));
            if found.iter().all(|byte| *byte == 0) {
                let zeros = block.begun_zeros.load(Ordering::SeqCst);
                assert!(
                    zeros >= *answered,
                    "{when}: block {index} has nothing of step {answered}, answered before"
                );
                continue;
            }
            assert_eq!(of, index as u64, "{when}: block {index} is its own");
            assert!(
                found == contents(step, of),
                "{when}: block {index} is one write's"
            );
            assert!(
                (*answered..=block.begun.load(Ordering::SeqCst)).contains(&step),
                "{when}: block {index} is of step {step}, older than {answered}, answered before"
            );
        }
    }
}

fn word_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"))
}

fn contents(step: u64, block: u64) -> Vec<u8> {
    let mut contents = pattern(step ^ (block << 32), BLOCK as usize);
    contents[..8].copy_from_slice(&step.to_le_bytes());
    contents[8..16].copy_from_slice(&block.to_le_bytes());
    contents
}

/// A disk and what its threads know of it together.
struct Shaken {
    place: Place,
    engine: Arc<Engine>,
    disk: Arc<Disk>,
    blocks: Blocks,
    /// Even while the flushes wait: a flush between two equal even looks
    /// waited.
    turns: AtomicU64,
    ends: AtomicBool,
    flushes: AtomicU64,
    /// The workers that looked at the pool alone, to be stopped at the end: a
    /// stop waits for threads that sleep.
    looked: Mutex<Vec<(Arc<Engine>, Place)>>,
}

impl Shaken {
    fn new() -> Self {
        let place = Place::new(1024 * MIB, MIB, 256 << 10);
        place.set_delay(Duration::from_micros(300));
        place
            .record
            .put("v", BLOCKS * BLOCK, &[], Some("v-0"), Some("worker-0"));
        wish(&place, "v", true);
        let engine = Self::engine(&place);
        let disk = engine.warm(&volume()).expect("warm");
        Self {
            place,
            engine,
            disk,
            blocks: Blocks::new(),
            turns: AtomicU64::new(0),
            ends: AtomicBool::new(false),
            flushes: AtomicU64::new(0),
            looked: Mutex::default(),
        }
    }

    fn engine(place: &Place) -> Arc<Engine> {
        Engine::new(EngineConfig {
            node: NodeName::from("worker-0"),
            local: place.dir.path().join("worker-0"),
            pools: HashMap::from([(PoolName::from("pool-a"), place.base())]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(Agreeing(place.record.view("worker-0"))),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    }

    fn goes_on(&self) -> bool {
        !self.ends.load(Ordering::SeqCst)
    }

    /// Writes and zeroes runs of the blocks that are `writer`'s.
    fn write(&self, writer: u64) {
        let own = BLOCKS / WRITERS;
        let mut seed = 77 + writer;
        let mut step = 0;
        while self.goes_on() {
            step += 1;
            seed = next(seed);
            let run = (seed >> 50) % 16 + 1;
            let first = writer * own + (seed >> 20) % (own - run + 1);
            let zeros = (seed >> 58).is_multiple_of(8);
            let blocks = first..first + run;
            for block in blocks.clone() {
                let block = &self.blocks.0[block as usize];
                if zeros {
                    block.begun_zeros.store(step, Ordering::SeqCst);
                }
                block.begun.store(step, Ordering::SeqCst);
            }
            match zeros {
                true => self.disk.write_zeroes(first * BLOCK, run * BLOCK),
                false => {
                    let data: Vec<u8> = blocks
                        .clone()
                        .flat_map(|block| contents(step, block))
                        .collect();
                    self.disk.write(first * BLOCK, &data)
                }
            }
            .expect("a write");
            for block in blocks {
                self.blocks.0[block as usize]
                    .answered
                    .store(step, Ordering::SeqCst);
            }
            // Slower than the pool: the log is not only over its bound.
            thread::sleep(Duration::from_micros((seed >> 40) % 400));
        }
    }

    /// Flushes, and checks each `every`-th that waited.
    fn flush(&self, every: u64) {
        let mut waited = 0u64;
        while self.goes_on() {
            let turn = self.turns.load(Ordering::SeqCst);
            let answered = self.blocks.answered();
            self.disk.flush().expect("a flush");
            if turn % 2 == 1 || self.turns.load(Ordering::SeqCst) != turn {
                continue;
            }
            waited += 1;
            self.flushes.fetch_add(1, Ordering::SeqCst);
            if waited.is_multiple_of(every) {
                self.check(&answered, "a flush");
                self.check_marks(turn);
            }
        }
    }

    fn freeze(&self, layers: u64) {
        let mut seed = 5;
        for layer in 1..=layers {
            seed = next(seed);
            thread::sleep(Duration::from_millis((seed >> 40) % 200));
            if !self.goes_on() {
                return;
            }
            self.engine
                .freeze(&volume(), LayerName::from(format!("v-{layer}").as_str()))
                .expect("a freeze");
        }
    }

    /// Has the flushes wait no longer and wait again, at times at once; checks
    /// what the last order to wait was answered for.
    fn switch(&self) {
        let mut seed = 9;
        let mut number = 0;
        while self.goes_on() {
            seed = next(seed);
            thread::sleep(Duration::from_millis((seed >> 40) % 150));
            self.turns.fetch_add(1, Ordering::SeqCst);
            let mut answered = Vec::new();
            for _ in 0..=(seed >> 50) % 3 {
                self.order(false, number + 1);
                thread::sleep(Duration::from_millis((seed >> 30) % 20));
                answered = self.blocks.answered();
                self.order(true, number + 2);
                number += 2;
            }
            let turn = self.turns.fetch_add(1, Ordering::SeqCst) + 1;
            until("the last order is answered", || {
                self.is_answered(true, number)
            });
            self.check(&answered, "an order to wait");
            self.check_marks(turn);
        }
    }

    fn order(&self, wait: bool, number: u64) {
        self.engine
            .flushes_wait(&volume(), wait, number)
            .expect("the order is taken");
    }

    fn is_answered(&self, waits: bool, order: u64) -> bool {
        let state = self.place.record.state.lock().expect("record");
        state.told.iter().any(|(_, told)| {
            matches!(told, Told::FlushesWait { wait, number, .. } if *wait == waits && *number == order)
        })
    }

    /// Checks that the pool alone has what was `answered`.
    fn check(&self, answered: &[u64], when: &str) {
        if !self.place.on_the_file() {
            return;
        }
        let after = after_the_loss(&self.place);
        let engine = after.worker("worker-9");
        let disk = engine.warm(&volume()).expect("warm from the pool alone");
        self.blocks.check(&disk, answered, when);
        self.looked.lock().expect("looked").push((engine, after));
    }

    /// Checks that each layer that is not whole is marked as one that is not
    /// synced here, unless the flushes were switched since `turn`.
    fn check_marks(&self, turn: u64) {
        let unmarked: Vec<LayerName> = {
            let state = self.place.record.state.lock().expect("record");
            let chain = &state.volumes[&volume()].chain;
            chain
                .frozen
                .iter()
                .chain(&chain.live)
                .filter(|layer| {
                    !is_marked(&self.place, "worker-0", layer.as_str())
                        && !state.told.iter().any(|(_, told)| {
                            matches!(told, Told::Whole { layer: whole, .. } if *whole == AnyLayer::Disk((*layer).clone()))
                        })
                })
                .cloned()
                .collect()
        };
        assert!(
            unmarked.is_empty() || self.turns.load(Ordering::SeqCst) != turn,
            "not marked, not whole: {unmarked:?}"
        );
    }
}

#[test]
fn whatever_a_flush_was_answered_for_the_pool_alone_has() {
    let seconds = std::env::var("VIRTAX_TEST_FLUSHES_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(6);
    let shaken = Shaken::new();
    thread::scope(|scope| {
        let shaken = &shaken;
        for writer in 0..WRITERS {
            scope.spawn(move || shaken.write(writer));
        }
        for every in [3, 7] {
            scope.spawn(move || shaken.flush(every));
        }
        scope.spawn(move || shaken.freeze(seconds * 6));
        scope.spawn(move || shaken.switch());
        thread::sleep(Duration::from_secs(seconds));
        // On a slow server it goes on until enough was looked at.
        let latest = Instant::now() + Duration::from_secs(60);
        while shaken.place.on_the_file()
            && shaken.looked.lock().expect("looked").len() <= LOOKS
            && Instant::now() < latest
        {
            thread::sleep(Duration::from_millis(20));
        }
        shaken.ends.store(true, Ordering::SeqCst);
    });
    let looks = shaken.looked.lock().expect("looked").len();
    println!(
        "{} flushes waited, {looks} times the pool alone was looked at",
        shaken.flushes.load(Ordering::SeqCst)
    );
    assert!(looks > LOOKS || !shaken.place.on_the_file());
    // The next server finds everything here again, the machine's last writes
    // too, and its flushes go on waiting.
    let answered = shaken.blocks.answered();
    assert!(shaken.engine.stop(), "every thread ends");
    let engine = Shaken::engine(&shaken.place);
    let disk = engine.warm(&volume()).expect("warm again");
    shaken
        .blocks
        .check(&disk, &answered, "the next server's start");
    disk.flush().expect("a flush");
    shaken.check(&answered, "the next server's first flush");
    let looked = std::mem::take(&mut *shaken.looked.lock().expect("looked"));
    thread::scope(|scope| {
        for (engine, _) in &looked {
            scope.spawn(|| engine.stop());
        }
    });
}
