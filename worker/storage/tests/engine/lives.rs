//! One disk through many lives, at random: its server is started again, loses
//! its power, is lost for good, or is cut off and comes back later, and the
//! disk goes on there or on another one. Whatever happens, the disk is what its
//! machine had written up to some moment, and that is never before the last
//! flush that was answered while the flushes wait for the pool.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
use std::sync::mpsc::{Receiver, TryRecvError};

use super::behind::name;
use super::*;
use virtax_storage::engine::LayerState;
use virtax_storage::identity::Identity;

const BLOCK: u64 = 4096;
const BLOCKS: u64 = 1024;
const NODES: usize = 3;

/// How long what a life waits for may take on a busy machine.
const SOON: Duration = Duration::from_secs(30);

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = next(self.0);
        (self.0 >> 33) % sides
    }

    fn one_in(&mut self, sides: u64) -> bool {
        self.roll(sides) == 0
    }

    fn another(&mut self) -> Self {
        self.0 = next(self.0);
        Self(self.0 ^ 0x5851_f42d_4c95_7f2d)
    }
}

/// What the write at `time` puts into `block`.
fn contents(time: u64, block: u64) -> Vec<u8> {
    let mut word = time ^ (block << 40);
    let rest = std::iter::repeat_with(|| {
        word = next(word);
        word
    });
    [time, block]
        .into_iter()
        .chain(rest)
        .take(BLOCK as usize / 8)
        .flat_map(u64::to_le_bytes)
        .collect()
}

/// When what each block of `disk` has was written; 0 for zeroes.
fn read(disk: &Disk) -> Vec<u64> {
    let mut bytes = vec![0; (BLOCKS * BLOCK) as usize];
    disk.read(0, &mut bytes).expect("a read of the whole disk");
    let blocks = bytes.chunks(BLOCK as usize).enumerate();
    blocks
        .map(|(block, found)| {
            if found.iter().all(|byte| *byte == 0) {
                return 0;
            }
            let time = u64::from_le_bytes(found[..8].try_into().expect("8 bytes"));
            assert!(
                found == contents(time, block as u64),
                "block {block} is one write's, whole: {time}"
            );
            time
        })
        .collect()
}

/// What the machine wrote, as far back as a loss may take the disk.
struct History {
    /// For each block when it was written, and with what: the first is what it
    /// had at `sure`.
    versions: Vec<Vec<(u64, u64)>>,
    /// Everything written until then is there after any loss.
    sure: u64,
    last: u64,
    /// Whether a loss leaves what was written up to one moment. Not so once a
    /// kernel's start took some of several layers whose flushes do not wait.
    is_ordered: bool,
}

impl History {
    fn new() -> Self {
        Self {
            versions: vec![vec![(0, 0)]; BLOCKS as usize],
            sure: 0,
            last: 0,
            is_ordered: true,
        }
    }

    fn write(&mut self, blocks: Range<u64>, zeroes: bool) -> u64 {
        self.last += 1;
        let what = if zeroes { 0 } else { self.last };
        for block in blocks {
            self.versions[block as usize].push((self.last, what));
        }
        self.last
    }

    fn is_sure(&mut self, time: u64) {
        self.sure = self.sure.max(time);
        self.is_ordered = true;
        for versions in &mut self.versions {
            let later = versions.iter().rposition(|(time, _)| *time <= self.sure);
            versions.drain(..later.unwrap_or(0));
        }
    }

    fn is_as_it_was(&self, found: &[u64]) {
        for (block, (found, versions)) in found.iter().zip(&self.versions).enumerate() {
            let (time, what) = versions.last().expect("a version");
            assert!(
                found == what,
                "block {block} has {found} for {what}, written at {time}; the last is {}",
                self.last
            );
        }
    }

    /// The last moment the disk may be of.
    fn moment_of(&self, found: &[u64]) -> u64 {
        let len = (self.last - self.sure + 1) as usize;
        let mut changes = vec![0i64; len + 1];
        for (versions, found) in self.versions.iter().zip(found) {
            for (at, (from, what)) in versions.iter().enumerate() {
                let until = versions
                    .get(at + 1)
                    .map_or(self.last + 1, |(time, _)| *time);
                if what == found && until > self.sure {
                    changes[(from.max(&self.sure) - self.sure) as usize] += 1;
                    changes[(until - self.sure) as usize] -= 1;
                }
            }
        }
        let mut have = 0;
        let as_found: Vec<i64> = changes[..len]
            .iter()
            .map(|change| {
                have += change;
                have
            })
            .collect();
        let all = BLOCKS as i64;
        if let Some(at) = as_found.iter().rposition(|have| *have == all) {
            return self.sure + at as u64;
        }
        let nearest = (0..len).max_by_key(|at| as_found[*at]).expect("a moment");
        let time = self.sure + nearest as u64;
        let others: Vec<String> = found
            .iter()
            .zip(&self.versions)
            .enumerate()
            .filter_map(|(block, (found, versions))| {
                let then = versions.iter().rev().find(|(from, _)| *from <= time)?;
                (then.1 != *found)
                    .then(|| format!("{block}: {found}, not {then:?} of {versions:?}"))
            })
            .take(8)
            .collect();
        panic!(
            "the disk is of no moment from {} to {}; nearest is {time}, with {} other blocks: {others:#?}",
            self.sure,
            self.last,
            all - as_found[nearest],
        );
    }

    /// The disk was found so by a worker that has it from the pool: that is
    /// what it has from now on.
    fn is_recovered(&mut self, found: &[u64]) -> u64 {
        let moment = match self.is_ordered {
            true => self.moment_of(found),
            false => self.is_of_some_moments(found),
        };
        let lost = self.last - moment;
        self.last += 1;
        self.sure = self.last;
        self.is_ordered = true;
        self.versions = found
            .iter()
            .map(|found| vec![(self.last, *found)])
            .collect();
        lost
    }

    /// The disk was found so by its own worker after its kernel's start, not
    /// from the pool: a later loss may still take it back further.
    fn is_opened_again(&mut self, found: &[u64], is_level: bool) {
        if is_level && self.is_ordered {
            let moment = self.moment_of(found);
            for versions in &mut self.versions {
                versions.retain(|(time, _)| *time <= moment);
            }
            return;
        }
        self.is_of_some_moments(found);
        self.is_ordered = false;
        self.last += 1;
        for (versions, found) in self.versions.iter_mut().zip(found) {
            versions.push((self.last, *found));
        }
    }

    fn is_of_some_moments(&self, found: &[u64]) -> u64 {
        for (block, (found, versions)) in found.iter().zip(&self.versions).enumerate() {
            assert!(
                versions.iter().any(|(_, what)| what == found),
                "block {block} has {found}, none of {versions:?}"
            );
        }
        self.last
    }
}

/// What the cluster is told and has not agreed yet, and who has yet to forget
/// the disk.
struct Agreement {
    record: Record,
    frozen: Mutex<Vec<(Instant, NodeName, Told)>>,
    owed: Mutex<BTreeSet<NodeName>>,
    answers: Mutex<Vec<(bool, u64)>>,
    /// Whose each place was, one after another.
    places: Mutex<Vec<String>>,
    dice: Mutex<Dice>,
}

impl Agreement {
    fn note(&self, place: String) {
        self.places.lock().expect("places").push(place);
    }

    /// Agrees what is due of what was told frozen, or all of it.
    fn agree(&self, all: bool) {
        let mut frozen = self.frozen.lock().expect("frozen");
        let now = Instant::now();
        while let Some((due, node, _)) = frozen.first()
            && (all || *due <= now)
        {
            let forgets = self.owed.lock().expect("owed").contains(node);
            let (_, node, told) = frozen.remove(0);
            let Told::Frozen { volume, live, .. } = &told else {
                continue;
            };
            let mut state = self.record.state.lock().expect("record");
            let known = state.volumes.get_mut(volume).expect("the volume");
            if known.open.as_ref() != Some(&node) || known.lost.is_some() || forgets {
                continue;
            }
            let chain = &mut known.chain;
            if chain.live.as_ref() != Some(live) && !chain.frozen.contains(live) {
                chain.frozen.extend(chain.live.replace(live.clone()));
            }
            state.told.push((node, told));
        }
    }

    fn is_waiting(&self) -> bool {
        !self.frozen.lock().expect("frozen").is_empty()
    }

    fn owes(&self, node: &str) -> bool {
        let owed = self.owed.lock().expect("owed");
        owed.contains(&NodeName::from(node))
    }

    fn lost(&self) -> Option<Lost> {
        self.record.volume("v").lost
    }
}

/// One start of a server's word with the cluster.
struct Link {
    view: Arc<View>,
    agreement: Arc<Agreement>,
    is_cut: AtomicBool,
}

impl Link {
    fn is_cut(&self) -> bool {
        self.is_cut.load(Ordering::SeqCst)
    }

    /// Whether a volume names `layer`: none is granted a place before.
    fn is_named(&self, layer: &AnyLayer) -> bool {
        self.agreement.agree(false);
        let AnyLayer::Disk(name) = layer else {
            return true;
        };
        let state = self.agreement.record.state.lock().expect("record");
        state.volumes.values().any(|volume| {
            volume.chain.live.as_ref() == Some(name) || volume.chain.frozen.contains(name)
        })
    }
}

fn unanswered<T, E>(why: &str) -> Result<T, Asking<E>> {
    Err(Asking::Unanswered(why.to_owned()))
}

impl Cluster for Link {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        if self.is_cut() {
            return unanswered("cut off");
        }
        self.agreement.agree(false);
        let (mut found, segments) = self.view.volume(volume)?;
        found.forget_first = self.agreement.owes(self.view.node.as_str());
        Ok((found, segments))
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        if self.is_cut() {
            return unanswered("cut off");
        }
        if !self.is_named(&layer) {
            return unanswered("no volume names it yet");
        }
        let granted = self.view.segment(layer.clone());
        if let Ok(segment) = &granted {
            let node = &self.view.node;
            self.agreement
                .note(format!("{} granted to {node} for {layer}", segment.at));
        }
        granted
    }

    fn room(&self) -> Option<(u64, u64)> {
        self.view.room()
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        if self.is_cut() || !self.is_named(&layer) {
            return Vec::new();
        }
        let lent = self.view.lend(layer.clone(), count, returns);
        for segment in &lent {
            let node = &self.view.node;
            self.agreement
                .note(format!("{} lent to {node} for {layer}", segment.at));
        }
        lent
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.view.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.view.state(point)
    }

    fn disk_layer(&self, layer: &LayerName) -> Result<Vec<Segment>, Asking<NoSuchDiskLayer>> {
        self.view.disk_layer(layer)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.view.place(on, at)
    }

    fn tell(&self, told: Told) {
        if self.is_cut() {
            return;
        }
        self.agreement.agree(false);
        let node = &self.view.node;
        match &told {
            Told::Frozen { .. } => {
                let mut dice = self.agreement.dice.lock().expect("dice");
                let late = if dice.one_in(3) { dice.roll(20) } else { 0 };
                let mut frozen = self.agreement.frozen.lock().expect("frozen");
                // In the order they were told.
                let after = frozen.last().map(|(due, ..)| *due);
                let due = Instant::now() + Duration::from_millis(late);
                let due = after.map_or(due, |after| after.max(due));
                frozen.push((due, node.clone(), told));
                return;
            }
            Told::GivenBack { layer, segments } => {
                for (_, at) in segments {
                    self.agreement
                        .note(format!("{at} given back by {node} for {layer}"));
                }
            }
            Told::ForgotLost { .. } => {
                self.agreement.owed.lock().expect("owed").remove(node);
            }
            Told::FlushesWait { wait, number, .. } => {
                let mut answers = self.agreement.answers.lock().expect("answers");
                answers.push((*wait, *number));
            }
            _ => {}
        }
        self.view.tell(told);
    }
}

/// One start of a server's way to the pool. Once it is dead nothing is
/// answered on it, and what was on its way may still land, much later.
#[derive(Clone)]
struct Wire(Arc<Way>);

/// A write that may still land: until when, where, and what.
type Late = (Instant, u64, Arc<[u8]>);

struct Way {
    pool: Arc<dyn PoolIo>,
    is_dead: AtomicBool,
    /// How many writes and flushes it takes before it dies.
    takes: Mutex<Option<u64>>,
    late: Mutex<Vec<Late>>,
    /// Where something may still land, each until when.
    astray: Mutex<Vec<(Instant, Range<u64>)>>,
    /// Whether every write to half of the segments is slow: a layer is then
    /// long in getting there, and one over it is not.
    drags: AtomicBool,
    dice: Mutex<Dice>,
}

fn dead() -> PoolFailure {
    PoolFailure(String::from("the way to the pool is dead"))
}

impl Wire {
    fn new(pool: Arc<dyn PoolIo>, dice: Dice) -> Self {
        Self(Arc::new(Way {
            pool,
            is_dead: AtomicBool::new(false),
            takes: Mutex::new(None),
            late: Mutex::default(),
            astray: Mutex::default(),
            drags: AtomicBool::new(false),
            dice: Mutex::new(dice),
        }))
    }

    fn is_dead(&self) -> bool {
        self.0.is_dead.load(Ordering::SeqCst)
    }

    fn dies(&self) {
        self.0.is_dead.store(true, Ordering::SeqCst);
    }

    fn dies_after(&self, takes: u64) {
        *self.0.takes.lock().expect("takes") = Some(takes);
    }

    fn lives_on(&self) {
        *self.0.takes.lock().expect("takes") = None;
        self.0.is_dead.store(false, Ordering::SeqCst);
    }

    /// Whether one thing more goes out on it.
    fn takes(&self) -> bool {
        let mut takes = self.0.takes.lock().expect("takes");
        match &mut *takes {
            Some(0) => self.dies(),
            Some(left) => *left -= 1,
            None => {}
        }
        !self.is_dead()
    }

    /// A write that nobody answers: it lands within a time, or never.
    fn is_late(&self, at: u64, data: Arc<[u8]>) {
        let to = at + data.len() as u64;
        let mut dice = self.0.dice.lock().expect("dice");
        let until = Instant::now() + Duration::from_micros(dice.roll(400_000));
        let mut astray = self.0.astray.lock().expect("astray");
        astray.push((until, at..to));
        if dice.one_in(2) {
            self.0.late.lock().expect("late").push((until, at, data));
        }
    }

    /// Lands some of what is late; of all of it the rest is gone.
    fn lands(&self, all: bool) -> usize {
        let mut dice = self.0.dice.lock().expect("dice");
        // Held as it lands: nothing is let go of meanwhile.
        let mut astray = self.0.astray.lock().expect("astray");
        let mut late = self.0.late.lock().expect("late");
        let now = Instant::now();
        let mut landed = 0;
        late.retain(|(until, at, data)| {
            let lands = now < *until && dice.one_in(3);
            if lands {
                self.0.pool.write(*at, data).expect("a late write");
                landed += 1;
            }
            now < *until && !lands && !all
        });
        if all {
            astray.clear();
        }
        landed
    }

    /// Takes over what the server before left on its way, which this one knows
    /// nothing of but that there may be something, anywhere.
    fn begins_after(&self, before: &Self) {
        let mut astray = self.0.astray.lock().expect("astray");
        let theirs = std::mem::take(&mut *before.0.astray.lock().expect("astray"));
        astray.extend(theirs.iter().map(|(until, _)| (*until, 0..u64::MAX)));
        let mut late = self.0.late.lock().expect("late");
        late.append(&mut before.0.late.lock().expect("late"));
    }

    /// How long a write is on its way, longer than the one after it at times.
    fn delay(&self, at: u64) -> Option<Duration> {
        let mut dice = self.0.dice.lock().expect("dice");
        if self.0.drags.load(Ordering::SeqCst) && (at / MIB).is_multiple_of(2) {
            return Some(Duration::from_millis(dice.roll(30)));
        }
        let is_slow = dice.one_in(6);
        is_slow.then(|| Duration::from_micros(dice.roll(1500)))
    }

    fn send(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if self.is_dead() {
            self.is_late(at, data);
            return done(Err(dead()));
        }
        self.0.pool.write_then(at, data, done);
    }
}

impl Through for Wire {
    fn inner(&self) -> &dyn PoolIo {
        &*self.0.pool
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        match self.is_dead() {
            true => Err(dead()),
            false => self.0.pool.read(at, into),
        }
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        match self.is_dead() {
            true => done(Err(dead())),
            false => self.0.pool.read_then(at, len, done),
        }
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if let Some(delay) = self.delay(at) {
            thread::sleep(delay);
        }
        if !self.takes() {
            self.is_late(at, Arc::from(data));
            return Err(dead());
        }
        self.0.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        Through::write(self, at, &vec![0; len as usize])
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if !self.takes() {
            self.is_late(at, data);
            return done(Err(dead()));
        }
        match self.delay(at) {
            None => self.send(at, data, done),
            Some(delay) => {
                let wire = self.clone();
                thread::spawn(move || {
                    thread::sleep(delay);
                    wire.send(at, data, done);
                });
            }
        }
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        match self.takes() {
            true => self.0.pool.flush(),
            false => Err(dead()),
        }
    }

    fn may_land_late(&self, at: u64, len: u64) -> bool {
        let astray = self.0.astray.lock().expect("astray");
        let now = Instant::now();
        astray
            .iter()
            .any(|(until, to)| now < *until && to.start < at + len && at < to.end)
    }

    fn give_back(&self, at: u64, len: u64) -> Result<virtax_storage::engine::LetGo, PoolFailure> {
        match Through::may_land_late(self, at, len) {
            true => Ok(virtax_storage::engine::LetGo::NotYet),
            false => self.0.pool.give_back(at, len),
        }
    }

    /// As the pool's trait has it, by the one above.
    fn give_back_in(
        &self,
        at: u64,
        len: u64,
        _life: u64,
    ) -> Result<Option<virtax_storage::engine::LetGo>, PoolFailure> {
        Through::give_back(self, at, len).map(Some)
    }
}

through!(Wire);

/// A server while it runs.
struct Server {
    engine: Arc<Engine>,
    wire: Wire,
    link: Arc<Link>,
}

struct Node {
    name: String,
    boot: u64,
    server: Option<Server>,
    /// The way to the pool of its last start, with what was still on it.
    late: Option<Wire>,
    /// The layers that were recovered from it, until it writes them no more.
    lost: BTreeSet<LayerName>,
}

/// How the disk is there again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Comes {
    /// With everything that was written.
    Whole,
    /// After its worker's kernel was started again.
    Cut,
    /// From the pool, as a lost worker left it.
    Recovered,
}

/// A flush asked for: what was written before, and by which order.
struct Asked {
    time: u64,
    turn: u64,
    answer: Receiver<Result<(), DiskError>>,
}

struct World {
    seed: u64,
    dice: Dice,
    place: Place,
    agreement: Arc<Agreement>,
    nodes: Vec<Node>,
    history: History,
    layers: u64,
    attempts: u64,
    /// Whether the flushes are to wait, and by which order.
    waits: bool,
    turn: u64,
    /// The order to wait that is not answered yet, and what was written before.
    ordered: Option<(u64, u64)>,
    /// Whether the power went while the flushes waited: not so while the order
    /// to wait had no answer yet. What was written before it is as it is when
    /// they do not wait.
    was_level: bool,
    asked: Vec<Asked>,
    /// What was asked of a worker the disk was recovered from, until it lets
    /// go of it: until then it may answer, as the pool does have it.
    left: Vec<(usize, Asked)>,
    said: Vec<String>,
    counts: BTreeMap<&'static str, u64>,
}

impl Drop for World {
    fn drop(&mut self) {
        if thread::panicking() {
            let from = self.said.len().saturating_sub(60);
            println!("seed {}, the last of what happened:", self.seed);
            for said in &self.said[from..] {
                println!("  {said}");
            }
            println!("the places:");
            for place in self.agreement.places.lock().expect("places").iter() {
                println!("  {place}");
            }
        }
        for node in &self.nodes {
            if let Some(server) = &node.server {
                server.wire.dies();
                let _ = server.engine.stop();
            }
        }
    }
}

/// Whether the server writes the log it has in `layer`, and did not only keep
/// what it read from the pool: that it syncs before it says it has it.
fn is_written_here(layer: &Path) -> bool {
    let record = std::fs::read(layer.join("layer")).unwrap_or_default();
    LayerState::decode(&record).is_ok_and(|state| state.local_from != u64::MAX)
}

fn numbered(file: &Path) -> Option<u64> {
    file.file_name()?.to_str()?.parse().ok()
}

fn zero(file: &Path, range: Range<u64>) {
    use std::os::unix::fs::FileExt;
    let to = std::fs::OpenOptions::new().write(true).open(file);
    let zeroes = vec![0; (range.end - range.start) as usize];
    to.expect("a segment")
        .write_all_at(&zeroes, range.start)
        .expect("zeroed");
}

impl World {
    fn new(seed: u64) -> Self {
        let mut dice = Dice(seed);
        let place = Place::new(1024 * MIB, MIB, 256 << 10);
        place
            .record
            .put("v", BLOCKS * BLOCK, &[], Some("v-0"), Some("worker-0"));
        let agreement = Arc::new(Agreement {
            record: place.record.clone(),
            frozen: Mutex::default(),
            owed: Mutex::default(),
            answers: Mutex::default(),
            places: Mutex::default(),
            dice: Mutex::new(dice.another()),
        });
        let nodes = (0..NODES).map(|node| Node {
            name: format!("worker-{node}"),
            boot: 0,
            server: None,
            late: None,
            lost: BTreeSet::new(),
        });
        let mut world = Self {
            seed,
            place,
            agreement,
            nodes: nodes.collect(),
            history: History::new(),
            layers: 0,
            attempts: 0,
            waits: false,
            turn: 0,
            ordered: None,
            was_level: false,
            asked: Vec::new(),
            left: Vec::new(),
            said: Vec::new(),
            counts: BTreeMap::new(),
            dice,
        };
        let waits = !world.dice.one_in(4);
        world.wish(waits);
        world
    }

    fn say(&mut self, said: String) {
        self.said.push(said);
    }

    fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    fn wish(&mut self, waits: bool) {
        self.waits = waits;
        let record = &self.agreement.record;
        record.change("v", |volume| volume.flushes_wait = waits);
    }

    fn server(&self, on: usize) -> &Server {
        self.nodes[on].server.as_ref().expect("it runs")
    }

    fn starts(&mut self, on: usize) {
        let node = &mut self.nodes[on];
        assert!(node.server.is_none());
        let wire = Wire::new(self.place.base(), self.dice.another());
        if let Some(before) = node.late.take() {
            wire.begins_after(&before);
        }
        let link = Arc::new(Link {
            view: self.place.record.view(&node.name),
            agreement: Arc::clone(&self.agreement),
            is_cut: AtomicBool::new(false),
        });
        let local = self.place.dir.path().join(&node.name);
        std::fs::create_dir_all(&local).expect("the store's directory");
        let (identity, _) = Identity::open(&local).expect("the store");
        identity.known(&identity.id()).expect("known");
        let identity = Arc::new(identity);
        let engine = Engine::new(EngineConfig {
            node: NodeName::from(node.name.as_str()),
            local,
            pools: HashMap::from([(
                PoolName::from("pool-a"),
                Arc::new(wire.clone()) as Arc<dyn PoolIo>,
            )]),
            chunk: self.place.chunk,
            segment: self.place.segment,
            cluster: Arc::clone(&link) as Arc<dyn Cluster>,
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine");
        engine.keep_identity(Arc::clone(&identity));
        let boot = format!("{}-{}", node.name, node.boot);
        if identity.cut(Some(&boot)) {
            engine.mark_cut().expect("marked");
            wire.0.drags.store(self.dice.one_in(2), Ordering::SeqCst);
        }
        identity.booted(Some(&boot)).expect("noted");
        node.server = Some(Server { engine, wire, link });
    }

    /// Ends the server on `on`; its kernel and what it had written stay.
    fn stops(&mut self, on: usize) {
        let node = &mut self.nodes[on];
        let server = node.server.take().expect("it runs");
        server.wire.dies();
        server.link.is_cut.store(true, Ordering::SeqCst);
        assert!(server.engine.stop(), "every thread ends");
        node.late = Some(server.wire);
    }

    /// Takes the power of `on`: what its disk had not synced may be gone.
    fn loses_power(&mut self, on: usize) {
        let mut synced = BTreeMap::new();
        let engine = Arc::clone(&self.server(on).engine);
        self.stops(on);
        let chain = self.place.record.volume("v").chain;
        for layer in chain.frozen.iter().chain(&chain.live) {
            if let Some(log) = engine.log_stats(layer) {
                let synced_to = log.synced_to.max(log.replayed_from).max(BLOCK);
                synced.insert(layer.to_string(), synced_to..log.end);
            }
        }
        drop(engine);
        self.nodes[on].boot += 1;
        let layers = self
            .place
            .dir
            .path()
            .join(&self.nodes[on].name)
            .join("layers");
        for layer in std::fs::read_dir(layers).expect("the layers") {
            let layer = layer.expect("a layer").path();
            if !is_written_here(&layer) {
                continue;
            }
            let mut files: Vec<_> = std::fs::read_dir(&layer)
                .into_iter()
                .flatten()
                .map(|file| file.expect("a file").path())
                .filter(|file| numbered(file).is_some())
                .collect();
            files.sort();
            if layer.join("unsynced").exists() {
                for file in files {
                    let len = file.metadata().expect("its size").len();
                    let (one, other) = (self.dice.roll(len + 1), self.dice.roll(len + 1));
                    match self.dice.roll(4) {
                        0 => {}
                        1 => std::fs::OpenOptions::new()
                            .write(true)
                            .open(&file)
                            .and_then(|file| file.set_len(one))
                            .expect("cut short"),
                        2 => zero(&file, one.min(other)..one.max(other)),
                        _ => zero(&file, 0..len),
                    }
                }
            } else if let Some(range) = layer
                .file_name()
                .and_then(|name| synced.get(name.to_str()?))
                && self.dice.one_in(2)
                && range.start < range.end
            {
                let from = range.start + self.dice.roll(range.end - range.start);
                let name = layer.file_name().expect("a name").to_string_lossy();
                self.said
                    .push(format!("{name} is cut at {from}, synced to {range:?}"));
                for file in files {
                    let begins = numbered(&file).expect("a number") * self.place.segment;
                    let len = file.metadata().expect("its size").len();
                    if begins + len > from {
                        zero(&file, from.saturating_sub(begins)..len);
                    }
                }
            }
        }
    }

    /// What was told frozen by then is agreed, or nobody ever heard of it.
    fn agrees_or_not(&mut self) {
        match self.dice.one_in(2) {
            true => self.agreement.agree(true),
            false => self.agreement.frozen.lock().expect("frozen").clear(),
        }
    }

    /// `on`, which the disk was recovered from, is there again, and lets go of
    /// what it had of it.
    fn forgets(&mut self, on: usize) {
        self.say(format!("worker-{on} is back and forgets"));
        match &self.nodes[on].server {
            Some(server) => {
                server.wire.lives_on();
                server.link.is_cut.store(false, Ordering::SeqCst);
                thread::sleep(Duration::from_micros(self.dice.roll(3000)));
            }
            None => self.starts(on),
        }
        let layers: Vec<LayerName> = self.nodes[on].lost.iter().cloned().collect();
        let engine = Arc::clone(&self.server(on).engine);
        engine.mark_lost(&name("v"), &layers);
        engine.let_go_lost(&name("v"), &layers).expect("let go");
        assert!(!self.agreement.owes(&self.nodes[on].name));
        self.left.retain(|(by, asked)| {
            let is_left = || matches!(asked.answer.try_recv(), Err(TryRecvError::Empty));
            assert!(*by != on || !is_left(), "a flush is left waiting");
            *by != on
        });
        self.count("forgotten");
    }

    /// `on` says that it writes no more to what was recovered from it: its
    /// places are free for anything.
    fn writes_no_more(&mut self, on: usize) {
        let node = &self.nodes[on];
        let is_closed = self.agreement.lost().is_none_or(|lost| {
            lost.layers
                .iter()
                .all(|lost| !node.lost.contains(&lost.name))
        });
        let Some(server) = &node.server else {
            return;
        };
        if node.lost.is_empty() || self.agreement.owes(&node.name) || !is_closed {
            return;
        }
        let layers: Vec<LayerName> = node.lost.iter().cloned().collect();
        if !server.engine.quiet(&layers).writing.is_empty() {
            return;
        }
        server.wire.lands(true);
        let by = NodeName::from(node.name.as_str());
        let mut state = self.place.record.state.lock().expect("record");
        state.fenced.retain(|(node, _)| *node != by);
        for segment in &mut state.segments {
            if let Use::Held {
                by: holder,
                layer: AnyLayer::Disk(layer),
            } = &segment.usage
                && *holder == by
                && layers.contains(layer)
            {
                self.agreement
                    .note(format!("{} let go of by {by} for {layer}", segment.at));
                segment.usage = Use::Free;
            }
        }
        drop(state);
        self.nodes[on].lost.clear();
        self.say(format!("worker-{on} writes no more of {layers:?}"));
        self.count("quiet");
    }

    /// Has the disk recovered from `from` to `to`, or to another when that ends
    /// too: answers who has closed it.
    fn is_recovered(&mut self, mut from: usize, mut to: usize) -> usize {
        self.agrees_or_not();
        loop {
            self.attempts += 1;
            let attempt = format!("t{}", self.attempts);
            self.place
                .record
                .lose("v", &format!("worker-{to}"), &attempt);
            let lost = self.agreement.lost().expect("lost").layers;
            self.say(format!("{attempt}: worker-{from} to worker-{to}: {lost:?}"));
            let gone = NodeName::from(self.nodes[from].name.as_str());
            self.agreement.owed.lock().expect("owed").insert(gone);
            for lost in &lost {
                let by = self
                    .nodes
                    .iter()
                    .position(|node| lost.by.as_str() == node.name);
                for node in [from, by.expect("a worker")] {
                    self.nodes[node].lost.insert(lost.name.clone());
                }
            }
            if self.closes(to, &attempt) {
                self.count("recovered");
                return to;
            }
            from = to;
            to = self.another(from);
        }
    }

    /// Has `on` close the disk, ended in the middle of it at times and started
    /// again; answers whether it did, or is lost too.
    fn closes(&mut self, on: usize, attempt: &str) -> bool {
        loop {
            if self.agreement.owes(&self.nodes[on].name) {
                self.forgets(on);
            }
            if self.nodes[on].server.is_none() {
                self.starts(on);
            }
            if self.dice.one_in(3) {
                let takes = self.dice.roll(8);
                self.server(on).wire.dies_after(takes);
            }
            let closed = self.server(on).engine.close_lost(&name("v"), attempt);
            let wire = self.server(on).wire.clone();
            let refused =
                std::mem::take(&mut self.place.record.state.lock().expect("record").not_closed);
            assert!(refused.is_empty(), "{refused:?}");
            if closed.is_ok() {
                wire.lives_on();
                assert!(self.agreement.lost().is_none(), "told closed");
                self.say(format!("closed by worker-{on}"));
                return true;
            }
            assert!(wire.is_dead(), "{closed:?}");
            self.count("cut short closing");
            match self.dice.roll(3) {
                0 => {
                    self.say(format!("worker-{on} ends while it closes"));
                    self.stops(on);
                }
                1 => {
                    self.say(format!("worker-{on} loses its power while it closes"));
                    self.loses_power(on);
                }
                _ => return false,
            }
        }
    }

    fn another(&mut self, than: usize) -> usize {
        (than + 1 + self.dice.roll(NODES as u64 - 1) as usize) % NODES
    }

    /// Opens the disk on `on`, or where it is recovered to when it is not to be
    /// opened there.
    fn opens(&mut self, mut on: usize, mut comes: Comes) -> (usize, Arc<Disk>) {
        loop {
            if self.nodes[on].server.is_none() {
                self.starts(on);
            }
            if self.agreement.owes(&self.nodes[on].name) {
                self.forgets(on);
            }
            match self.server(on).engine.warm(&name("v")) {
                Ok(disk) => {
                    self.look_at_flushes(comes != Comes::Whole);
                    let found = read(&disk);
                    let chain = self.place.record.volume("v").chain;
                    self.say(format!("opened on worker-{on}, {comes:?}: {chain:?}"));
                    match comes {
                        Comes::Whole => self.history.is_as_it_was(&found),
                        Comes::Cut => {
                            self.history.is_opened_again(&found, self.was_level);
                            self.count("opened from here");
                        }
                        Comes::Recovered => {
                            let lost = self.history.is_recovered(&found);
                            self.say(format!("the last {lost} writes are gone"));
                        }
                    }
                    return (on, disk);
                }
                Err(EngineError::Behind { .. }) if comes == Comes::Cut => {
                    self.count("behind");
                    let to = match self.dice.one_in(3) {
                        true => self.another(on),
                        false => on,
                    };
                    on = self.is_recovered(on, to);
                    comes = Comes::Recovered;
                }
                Err(error) => panic!("not opened on worker-{on}, {comes:?}: {error}"),
            }
        }
    }

    /// Takes the answers of the flushes that have one.
    fn look_at_flushes(&mut self, may_fail: bool) {
        let mut sure = None;
        let (waits, turn) = (self.waits, self.turn);
        self.asked.retain(|asked| match asked.answer.try_recv() {
            Ok(Ok(())) => {
                if waits && asked.turn == turn {
                    sure = sure.max(Some(asked.time));
                }
                false
            }
            Ok(Err(_)) | Err(TryRecvError::Disconnected) => {
                assert!(may_fail, "a flush fails and nothing else does");
                false
            }
            Err(TryRecvError::Empty) => true,
        });
        if let Some((number, time)) = self.ordered {
            let answers = self.agreement.answers.lock().expect("answers");
            if answers.contains(&(true, number)) {
                sure = sure.max(Some(time));
                self.ordered = None;
            }
        }
        if let Some(sure) = sure {
            self.history.is_sure(sure);
            *self.counts.entry("sure").or_default() += 1;
        }
    }

    fn asks_for_a_flush(&mut self, disk: &Disk) {
        let (sender, answer) = std::sync::mpsc::channel();
        disk.flush_then(Box::new(move |how| {
            let _ = sender.send(how);
        }));
        self.asked.push(Asked {
            time: self.history.last,
            turn: self.turn,
            answer,
        });
    }

    fn writes(&mut self, disk: &Disk) {
        let run = self.dice.roll(16) + 1;
        let first = self.dice.roll(BLOCKS - run + 1);
        let zeroes = self.dice.one_in(8);
        let time = self.history.write(first..first + run, zeroes);
        match zeroes {
            true => disk.write_zeroes(first * BLOCK, run * BLOCK),
            false => {
                let data: Vec<u8> = (first..first + run)
                    .flat_map(|block| contents(time, block))
                    .collect();
                disk.write(first * BLOCK, &data)
            }
        }
        .expect("a write");
    }

    /// Orders the flushes to wait for the pool, or no longer.
    fn orders(&mut self, on: usize, waits: bool) {
        self.turn += 1;
        self.wish(waits);
        let number = self.turn;
        self.ordered = waits.then_some((number, self.history.last));
        self.server(on)
            .engine
            .flushes_wait(&name("v"), waits, number)
            .expect("the order is taken");
    }

    /// Lands some of what a worker had on its way to the pool.
    fn lands(&mut self) {
        let node = self.dice.roll(NODES as u64) as usize;
        let node = &self.nodes[node];
        let running = node.server.as_ref().map(|server| &server.wire);
        if let Some(wire) = node.late.as_ref().or(running) {
            let landed = wire.lands(false);
            *self.counts.entry("landed late").or_default() += landed as u64;
        }
    }

    /// The machine runs on `on` for a while, or until the way to the pool dies.
    fn runs(&mut self, on: usize, disk: &Disk) {
        let wire = self.server(on).wire.clone();
        let mut left = self.dice.roll(80) + 1;
        while left > 0 {
            left -= 1;
            if wire.is_dead() {
                left = left.min(self.dice.roll(6));
            }
            if self.dice.one_in(4) {
                self.lands();
            }
            match self.dice.roll(24) {
                0..13 => self.writes(disk),
                13..17 => self.asks_for_a_flush(disk),
                17 => {
                    self.asks_for_a_flush(disk);
                    let began = Instant::now();
                    while !self.asked.is_empty() && !wire.is_dead() {
                        assert!(began.elapsed() < SOON, "a flush is answered");
                        self.look_at_flushes(wire.is_dead());
                        thread::sleep(Duration::from_micros(100));
                    }
                }
                18 if !self.agreement.is_waiting() => {
                    self.layers += 1;
                    let live = format!("v-{}", self.layers);
                    self.say(format!("frozen, on to {live}"));
                    self.server(on)
                        .engine
                        .freeze(&name("v"), LayerName::from(live.as_str()))
                        .expect("a freeze");
                }
                19 if self.dice.one_in(4) => {
                    let waits = !self.waits;
                    self.say(format!("the flushes wait: {waits}"));
                    self.orders(on, waits);
                }
                20 => thread::sleep(Duration::from_millis(self.dice.roll(20))),
                21 => {
                    let node = self.dice.roll(NODES as u64) as usize;
                    if self.agreement.owes(&self.nodes[node].name) {
                        self.forgets(node);
                    }
                    self.writes_no_more(node);
                }
                _ => thread::sleep(Duration::from_micros(self.dice.roll(2000))),
            }
            self.look_at_flushes(wire.is_dead());
        }
    }

    /// One life of the disk on `on`, and how it ends: where it goes on. After
    /// a power cut it often ends soon and by a loss: with what the cut left
    /// half done.
    fn lives(&mut self, on: usize, disk: Arc<Disk>, is_after_a_cut: bool) -> (usize, Comes) {
        let (mut end, mut most) = (self.dice.roll(10), 60);
        if is_after_a_cut && !self.dice.one_in(3) {
            (end, most) = (4 + end % 6, 12);
        }
        if end >= 2 && !self.dice.one_in(4) {
            let takes = self.dice.roll(most);
            self.server(on).wire.dies_after(takes);
        }
        self.runs(on, &disk);
        self.history.is_as_it_was(&read(&disk));
        self.say(format!("{} writes in all", self.history.last));
        match end {
            0..2 => {
                self.say(format!("let go of by worker-{on}"));
                self.count("let go");
                drop(disk);
                self.server(on)
                    .engine
                    .drop_volume(&name("v"))
                    .expect("let go");
                self.look_at_flushes(false);
                self.agreement.agree(true);
                self.ordered = None;
                self.asked.clear();
                let to = self.dice.roll(NODES as u64) as usize;
                let open = NodeName::from(self.nodes[to].name.as_str());
                let record = &self.agreement.record;
                record.change("v", |volume| volume.open = Some(open));
                (to, Comes::Whole)
            }
            2..4 => {
                self.say(format!("the server of worker-{on} is started again"));
                self.count("started again");
                drop(disk);
                self.stops(on);
                self.look_at_flushes(true);
                self.agreement.agree(true);
                self.ordered = None;
                (on, Comes::Whole)
            }
            4..7 => {
                self.say(format!("worker-{on} loses its power"));
                self.count("power lost");
                drop(disk);
                self.loses_power(on);
                self.look_at_flushes(true);
                self.agrees_or_not();
                self.was_level = self.waits && self.ordered.take().is_none();
                if self.dice.one_in(2) {
                    return (on, Comes::Cut);
                }
                let to = self.another(on);
                (self.is_recovered(on, to), Comes::Recovered)
            }
            _ => {
                self.say(format!("worker-{on} is cut off"));
                self.count("cut off");
                let server = self.server(on);
                server.wire.dies();
                server.link.is_cut.store(true, Ordering::SeqCst);
                let to = self.another(on);
                let to = self.is_recovered(on, to);
                self.look_at_flushes(true);
                self.ordered = None;
                let asked = std::mem::take(&mut self.asked);
                self.left.extend(asked.into_iter().map(|asked| (on, asked)));
                // It may write on: nobody ever reads that. One that needs a
                // new place may wait for good, as nothing it asks is answered
                // any more, and the others go on meanwhile.
                if self.agreement.owes(&self.nodes[on].name) {
                    let blocks: Vec<u64> = (0..self.dice.roll(4))
                        .map(|_| self.dice.roll(BLOCKS))
                        .collect();
                    let writing = thread::spawn(move || {
                        for block in blocks {
                            let _ = disk.write(block * BLOCK, &contents(u64::MAX, block));
                        }
                    });
                    let began = Instant::now();
                    while !writing.is_finished() && began.elapsed() < Duration::from_secs(1) {
                        thread::sleep(Duration::from_micros(100));
                    }
                }
                (to, Comes::Recovered)
            }
        }
    }
}

/// Says that a world has failed, for the others to end too.
struct Watched<'a>(&'a AtomicBool);

impl Drop for Watched<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.store(true, Ordering::SeqCst);
        }
    }
}

fn number_from(variable: &str, otherwise: u64) -> u64 {
    std::env::var(variable)
        .ok()
        .and_then(|number| number.parse().ok())
        .unwrap_or(otherwise)
}

#[test]
fn a_disk_is_never_older_than_its_last_flush_through_any_lives() {
    let seconds = number_from("VIRTAX_TEST_LIVES_SECONDS", 10);
    let first = number_from("VIRTAX_TEST_LIVES_SEED", 1);
    let began = Instant::now();
    let counts: Mutex<BTreeMap<&str, u64>> = Mutex::default();
    let seeds = AtomicU64::new(first);
    let has_failed = AtomicBool::new(false);
    thread::scope(|scope| {
        for _ in 0..number_from("VIRTAX_TEST_LIVES_AT_ONCE", 4) {
            scope.spawn(|| {
                let _watched = Watched(&has_failed);
                while began.elapsed() < Duration::from_secs(seconds) {
                    let seed = seeds.fetch_add(1, Ordering::SeqCst);
                    let mut world = World::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
                    world.seed = seed;
                    let (mut on, mut disk) = world.opens(0, Comes::Whole);
                    let mut is_after_a_cut = false;
                    for _ in 0..30 {
                        if has_failed.load(Ordering::SeqCst) {
                            break;
                        }
                        world.count("lives");
                        let (to, comes) = world.lives(on, disk, is_after_a_cut);
                        is_after_a_cut = comes == Comes::Cut;
                        (on, disk) = world.opens(to, comes);
                    }
                    drop(disk);
                    let mut counts = counts.lock().expect("counts");
                    for (what, count) in &world.counts {
                        *counts.entry(what).or_default() += count;
                    }
                }
            });
        }
    });
    println!("{:?}", counts.into_inner().expect("counts"));
}
