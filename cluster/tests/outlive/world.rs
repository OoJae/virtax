//! The world around the cluster's rules: a pool, workers, guests, users and an
//! operator, each doing its part in small steps, in any order.
//!
//! What a worker does here is the contract between the parts of level disk in
//! short: a guest's write goes into the newest layer of its disk, each into a
//! place of the pool that the cluster granted first; a layer that takes no more
//! writes is finished with a map of it; and a disk is let go of once all its
//! layers are whole. A worker decides by its own copy of the agreed state, which
//! is as old as it happens to be.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use virtax_cluster::apply::recover::{heard, takes};
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto::change::Change;
use virtax_cluster::proto::recover::What;
use virtax_cluster::proto::reported::Reported;
use virtax_cluster::proto::segment::Use;
use virtax_cluster::proto::stored_layer_name::Name;
use virtax_cluster::proto::{self, chain_layer::Is};
use virtax_cluster::state::runs::PLACE;
use virtax_cluster::state::{
    AskedOn, Fences, LayerKey, Layers, Machines, Members, State, Volumes, member_name,
};
use virtax_machine::proto::{self as model, Phase};

/// Nothing, or what is wrong with the history.
pub type Right<T = ()> = Result<T, String>;

const POOL: &str = "pool";
/// The disks machines boot from, each with one machine at a time.
const BOOTS: [&str; 2] = ["d1", "d3"];
/// The disk that is unplugged, and plugged into another machine.
const LOOSE: &str = "d2";
const DISKS: [&str; 3] = [BOOTS[0], BOOTS[1], LOOSE];
/// How many steps a history takes before everything is healed.
const STEPS: usize = 1500;
/// How many rounds everything has to come to rest in after that.
const ROUNDS: usize = 300;

/// A rule that is broken on purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broken {
    Nothing,
    /// A flush is answered at once, whatever the pool has, as on a machine that
    /// is not protected.
    FlushesAtOnce,
    /// A worker that starts goes by its copy of the agreed state, however old,
    /// before the cluster has heard of its new run.
    NoGate,
    /// A worker says that it writes no more while a write of its last run may
    /// still land.
    QuietTooEarly,
    /// The operator says that a server is off, and it is not.
    WrongWord,
    /// What was heard of a worker last is read after its server was looked at,
    /// and not before.
    HeardTooLate,
    /// A server that lost its power opens its disks from what it has itself.
    OwnLog,
    /// A server is taken out of the cluster while a write of it may still land.
    OutTooEarly,
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, end: usize) -> usize {
        let end = u64::try_from(end.max(1)).expect("a small number");
        usize::try_from(self.next() % end).expect("a small number")
    }

    fn one_in(&mut self, many: usize) -> bool {
        self.below(many) == 0
    }

    fn of<'t, T>(&mut self, things: &'t [T]) -> Option<&'t T> {
        things.get(self.below(things.len()))
    }
}

/// What one place of the pool holds.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Piece {
    layer: String,
    is: Holds,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Holds {
    /// The layer's write number `at`.
    Write { at: usize, write: u64 },
    /// All the layer is made of: each of its writes, in order, and where it is.
    Map(Vec<(usize, u64)>),
}

/// A write to the pool that has left its worker.
#[derive(Clone, Debug)]
struct Flying {
    by: String,
    place: usize,
    piece: Piece,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Here,
    Sent,
    Landed,
}

/// A piece on its way from a worker into the pool.
#[derive(Clone, Debug)]
struct Part {
    piece: Piece,
    /// The question for a place of it that is under way.
    asked: Option<u64>,
    place: Option<usize>,
    way: Way,
}

impl Part {
    fn new(layer: &str, is: Holds) -> Self {
        Self {
            piece: Piece {
                layer: String::from(layer),
                is,
            },
            asked: None,
            place: None,
            way: Way::Here,
        }
    }

    fn landed(&self) -> bool {
        self.way == Way::Landed
    }
}

/// A layer that a worker writes, or has yet to finish.
#[derive(Clone, Debug)]
struct Layer {
    name: String,
    writes: Vec<Part>,
    map: Option<Part>,
}

impl Layer {
    fn new(name: &str) -> Self {
        Self {
            name: String::from(name),
            writes: Vec::new(),
            map: None,
        }
    }

    fn all_landed(&self) -> bool {
        self.writes.iter().all(Part::landed)
    }

    fn parts(&self) -> impl Iterator<Item = &Part> {
        self.writes.iter().chain(&self.map)
    }
}

/// A disk as the worker that has it open knows it.
#[derive(Clone, Debug)]
struct Open {
    /// The writes in the layers that are whole.
    below: Vec<u64>,
    /// The others, the oldest first. The last one takes the guest's writes.
    layers: Vec<Layer>,
    /// The worker has said that it lets go of it.
    let_go: bool,
}

impl Open {
    /// How many of the disk's writes the pool has, with every one before them.
    fn pushed(&self) -> usize {
        let writes = self.layers.iter().flat_map(|layer| &layer.writes);
        self.below.len() + writes.take_while(|part| part.landed()).count()
    }

    fn all_landed(&self) -> bool {
        self.layers.iter().all(Layer::all_landed)
    }

    fn live(&self) -> &Layer {
        self.layers.last().expect("a disk has a live layer")
    }
}

/// A lost disk that a worker closes.
#[derive(Clone, Debug)]
struct Closing {
    attempt: String,
    /// The disk's next live layer; empty when it has none.
    live: String,
    layers: Vec<Closed>,
}

#[derive(Clone, Debug)]
struct Closed {
    layer: String,
    found: Vec<(usize, u64)>,
    /// None when nothing of the layer was found.
    map: Option<Part>,
}

struct Report {
    sequence: u64,
    reported: Reported,
}

#[derive(Default)]
struct Worker {
    name: String,
    on: bool,
    /// Its server is off for good.
    gone: bool,
    hears: bool,
    reaches_pool: bool,
    run: u64,
    sequence: u64,
    /// Its copy of the agreed state, which a power cut leaves as it was, and how
    /// many changes that has seen.
    copy: Arc<State>,
    at: u64,
    /// Its copy has to be this new before it decides anything: the last answer
    /// it was given came with this change.
    waits_for: u64,
    outbox: VecDeque<Report>,
    /// Places it has asked for and does not know the answer of.
    asking: BTreeMap<u64, (String, usize)>,
    /// The machines and disks it recovers from itself, by the change that asks
    /// for it.
    recovering: BTreeMap<String, u64>,
    disks: BTreeMap<String, Open>,
    closing: BTreeMap<String, Closing>,
    /// The layers it began, or opened empty, since it has power.
    own: BTreeSet<String>,
    /// The machines that run here: the wish for which their flushes wait, or
    /// none while they are answered at once.
    running: BTreeMap<String, Option<u64>>,
}

impl Worker {
    fn says(&mut self, reported: Reported) {
        self.sequence += 1;
        self.outbox.push_back(Report {
            sequence: self.sequence,
            reported,
        });
    }

    fn parts(&self) -> impl Iterator<Item = &Part> {
        let open = self.disks.values().flat_map(|open| &open.layers);
        let closed = self.closing.values().flat_map(|closing| &closing.layers);
        open.flat_map(Layer::parts)
            .chain(closed.filter_map(|closed| closed.map.as_ref()))
    }

    fn parts_mut(&mut self) -> impl Iterator<Item = &mut Part> {
        let open = self.disks.values_mut().flat_map(|open| &mut open.layers);
        let closed = self
            .closing
            .values_mut()
            .flat_map(|closing| &mut closing.layers);
        open.flat_map(|layer| layer.writes.iter_mut().chain(&mut layer.map))
            .chain(closed.filter_map(|closed| closed.map.as_mut()))
    }

    /// Takes the report the cluster has agreed off its list, with every one
    /// before it.
    fn agreed_up_to(&mut self, run: u64, sequence: u64) {
        if run == self.run {
            self.outbox.retain(|report| report.sequence > sequence);
        }
    }
}

/// Who waits for the answer to a change.
#[derive(Clone, Copy, Debug)]
enum Of {
    Report {
        worker: usize,
        run: u64,
        sequence: u64,
    },
    /// Whoever remembers this number.
    Asked(u64),
    Nobody,
}

#[derive(Clone)]
struct Post {
    change: Change,
    of: Of,
}

/// Somebody is about to say that a server is off.
struct Word {
    from: usize,
    /// What is recovered; none when the server is to leave.
    what: Option<What>,
    /// What was heard of it, and what it had, before anybody looked at it.
    heard: Option<proto::Heard>,
    taken: Vec<proto::recover::Taken>,
    looked: bool,
}

/// What the guests were told about a disk.
#[derive(Default)]
struct Disk {
    /// The writes the disk has, in order.
    writes: Vec<u64>,
    /// How many of them, from the first on, a flush was answered for.
    flushed: usize,
    /// Writes that were flushed may be missing: the machine was not safe when its
    /// worker lost its power, or when it was recovered.
    may_lack: bool,
    /// No machine has it, and the last one that had was safe.
    was_safe: bool,
}

pub struct World {
    random: Random,
    broken: Broken,
    state: Arc<State>,
    /// How many changes were agreed.
    at: u64,
    /// The last few states that were agreed, the newest last.
    recent: VecDeque<(u64, Arc<State>)>,
    pool: Vec<Option<Piece>>,
    workers: Vec<Worker>,
    /// Writes a worker waits for.
    sent: Vec<Flying>,
    /// Writes nobody waits for any more: they land at some time, or never.
    astray: Vec<Flying>,
    /// Changes on their way to the cluster.
    post: Vec<Post>,
    /// The answers to those somebody remembers: since when it is agreed, or
    /// none when it was refused or never came.
    answers: BTreeMap<u64, Option<u64>>,
    words: Vec<Word>,
    disks: BTreeMap<String, Disk>,
    /// What each whole layer is made of.
    whole: BTreeMap<String, BTreeSet<u64>>,
    names: u64,
    /// How often each thing worth a test happened.
    seen: BTreeMap<&'static str, u64>,
    story: Option<Vec<String>>,
}

fn disk_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Disk(String::from(name))),
    }
}

fn volume<'s>(state: &'s State, disk: &str) -> Option<&'s proto::Volume> {
    state.table::<Volumes>().get(&String::from(disk))
}

fn machine<'s>(state: &'s State, id: &str) -> Option<&'s proto::Placed> {
    state.table::<Machines>().get(&String::from(id))
}

fn machines(state: &State) -> Vec<String> {
    let all = state.table::<Machines>().in_order();
    all.map(|machine| machine.id.clone()).collect()
}

/// The worker the machine `id` is on.
fn place_of(state: &State, id: &str) -> Option<String> {
    machine(state, id).and_then(|machine| machine.on.clone())
}

fn is_whole(state: &State, layer: &str) -> bool {
    let known = state
        .table::<Layers>()
        .get(&LayerKey::Disk(String::from(layer)));
    known.is_some_and(|known| known.whole)
}

fn is_safe(state: &State, id: &str) -> bool {
    let protection = machine(state, id).and_then(|machine| machine.protection.as_ref());
    protection.is_some_and(|protection| protection.safe)
}

/// Whether nobody has to read `layer` from what a lost worker left of it: it is
/// whole, or no disk has it any more.
fn is_closed(state: &State, layer: &str) -> bool {
    let mut volumes = state.table::<Volumes>().in_order();
    is_whole(state, layer)
        || !volumes.any(|volume| volume.chain.iter().any(|known| known.layer == layer))
}

fn is_member(state: &State, name: &str) -> bool {
    let mut members = state.table::<Members>().in_order();
    members.any(|member| member_name(member) == Some(name))
}

/// The places of `layer` by number, each with who holds it; none when it is
/// sealed.
fn places<'s>(state: &'s State, layer: &str) -> Vec<(usize, Option<&'s str>)> {
    let listed = state.segments().on_layer(&disk_layer(layer));
    listed
        .filter_map(|(_, place)| {
            let at = usize::try_from(place.at / PLACE).expect("a small pool");
            match place.r#use.as_ref()? {
                Use::Held(held) => Some((at, Some(held.by.as_str()))),
                Use::Sealed(_) => Some((at, None)),
                Use::Free(_) => None,
            }
        })
        .collect()
}

fn block(disk: &str) -> proto::NewDevice {
    proto::NewDevice {
        kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
            name: String::from(disk),
            disk: String::from(disk),
            mount_at: None,
        })),
    }
}

fn at(place: usize) -> u64 {
    u64::try_from(place).expect("a small pool") * PLACE
}

fn machine_with(state: &State, disk: &str) -> Option<String> {
    let has = |id: &String| disks_of(state, id).iter().any(|its| its == disk);
    machines(state).into_iter().find(has)
}

fn disks_of(state: &State, id: &str) -> Vec<String> {
    let shape = machine(state, id).and_then(|machine| machine.shape.as_ref());
    let devices = shape.into_iter().flat_map(|shape| &shape.devices);
    let disk = |device: &model::Device| match &device.kind {
        Some(model::device::Kind::Block(block)) => Some(block.disk.clone()),
        _ => None,
    };
    devices.filter_map(disk).collect()
}

/// A disk is recovered with its machine, or alone when it has none.
fn what_has(state: &State, disk: &str) -> What {
    match machine_with(state, disk) {
        Some(id) => What::Machine(id),
        None => What::Disk(String::from(disk)),
    }
}

impl World {
    pub fn new(seed: u64, broken: Broken, tells: bool) -> Self {
        let mut world = Self {
            random: Random(seed),
            broken,
            state: Arc::new(State::default().with_rules(virtax_cluster::rules::OUTLIVE)),
            at: 0,
            recent: VecDeque::new(),
            pool: Vec::new(),
            workers: Vec::new(),
            sent: Vec::new(),
            astray: Vec::new(),
            post: Vec::new(),
            answers: BTreeMap::new(),
            words: Vec::new(),
            disks: BTreeMap::new(),
            whole: BTreeMap::new(),
            names: 0,
            seen: BTreeMap::new(),
            story: tells.then(Vec::new),
        };
        for _ in 0..3 {
            world.joins();
        }
        world
    }

    pub fn seen(&self) -> &BTreeMap<&'static str, u64> {
        &self.seen
    }

    fn sees(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }

    pub fn story(&self) -> String {
        self.story
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The whole history: `STEPS` steps of anybody's, then rest.
    pub fn goes_through(&mut self) -> Right {
        self.makes_the_machines()?;
        for _ in 0..STEPS {
            self.steps()?;
        }
        self.comes_to_rest()
    }

    fn tells(&mut self, what: impl FnOnce() -> String) {
        if let Some(story) = &mut self.story {
            story.push(format!("{:4} {}", self.at, what()));
        }
    }

    fn name(&mut self, of: &str) -> String {
        self.names += 1;
        format!("{of}-{}", self.names)
    }

    // The cluster.

    /// Agrees `change`, and looks at what became of the state.
    fn agrees(&mut self, change: Change) -> Right<Outcome> {
        let before = Arc::clone(&self.state);
        let shown = self.story.is_some().then(|| in_short(&change));
        let named = match &change {
            Change::Recover(change) => Some(change.clone()),
            _ => None,
        };
        // The machine that loses a disk, or all of them.
        let loses = match &change {
            Change::UnplugDevice(change) => Some(change.machine.clone()),
            Change::RemoveMachine(change) => Some(change.machine.clone()),
            _ => None,
        };
        let outcome = apply_to(
            Arc::make_mut(&mut self.state),
            proto::Change {
                change: Some(change),
            },
        );
        self.at += 1;
        self.recent.push_back((self.at, Arc::clone(&self.state)));
        if self.recent.len() > 12 {
            self.recent.pop_front();
        }
        if let Some(shown) = shown {
            let ended = match &outcome {
                Outcome::Done(_) => String::new(),
                Outcome::Refused(refusal) => format!("  REFUSED: {}", refusal.reason),
            };
            self.tells(|| format!("agreed: {shown}{ended}"));
            for disk in DISKS {
                let (was, is) = (whose(&before, disk), whose(&self.state, disk));
                if was != is {
                    self.tells(|| format!("        {disk} was {was}, and is {is}"));
                }
            }
        }
        if let Some(change) = named {
            match &outcome {
                Outcome::Done(_) => self.was_recovered(&before, &change),
                Outcome::Refused(_) => self.sees("a recovery that is refused"),
            }
        }
        if matches!(outcome, Outcome::Done(_)) {
            if let Some(id) = loses {
                let was_safe = is_safe(&before, &id);
                for disk in disks_of(&before, &id) {
                    if machine_with(&self.state, &disk).is_none() {
                        self.disks.entry(disk).or_default().was_safe = was_safe;
                    }
                }
            }
            for disk in DISKS {
                let waits = |state: &State| {
                    let on = machine_with(state, disk).and_then(|id| place_of(state, &id));
                    let held = volume(state, disk).and_then(|known| known.held.clone());
                    on.is_some() && held.is_some() && on != held
                };
                if waits(&self.state) && !waits(&before) {
                    self.sees("a machine that waits for a disk of another worker");
                }
            }
        }
        self.is_right()?;
        Ok(outcome)
    }

    /// Writes that were flushed may be missing from the disks of a machine that
    /// was not safe when it was recovered.
    fn was_recovered(&mut self, before: &State, change: &proto::Recover) {
        let to_itself = change.from == change.on;
        let (on, disk) = match &change.what {
            Some(What::Machine(id)) => (place_of(before, id), None),
            Some(What::Disk(disk)) => (None, Some(disk)),
            None => return,
        };
        let elsewhere = on.is_some_and(|on| on != change.from);
        self.sees(match (to_itself, elsewhere, disk) {
            (true, true, _) => "a recovery from itself for a machine elsewhere",
            (true, false, None) => "a recovery from itself",
            (true, false, Some(_)) => "a recovery from itself of a disk alone",
            (false, true, _) => "disks that go where the machine is",
            (false, false, None) => "a machine that goes elsewhere",
            (false, false, Some(_)) => "a disk alone that goes elsewhere",
        });
        let again = |taken: &proto::recover::Taken| {
            volume(before, &taken.volume).is_some_and(|known| known.lost.is_some())
        };
        if change.taken.iter().any(again) {
            self.sees("a disk that is lost again before it was closed");
        }
        for taken in &change.taken {
            if !self.is_kept(before, &taken.volume) {
                self.may_lack(&taken.volume);
            }
        }
    }

    /// Whether every flushed write of `disk` is in the pool, as the cluster has
    /// it.
    fn is_kept(&self, state: &State, disk: &str) -> bool {
        match machine_with(state, disk) {
            Some(id) => is_safe(state, &id),
            None => self.disks.get(disk).is_some_and(|known| known.was_safe),
        }
    }

    fn may_lack(&mut self, disk: &str) {
        self.disks.entry(String::from(disk)).or_default().may_lack = true;
    }

    /// What holds in every agreed state.
    fn is_right(&mut self) -> Right {
        let state = Arc::clone(&self.state);
        for volume in state.table::<Volumes>().in_order() {
            for has in [&volume.open, &volume.held].into_iter().flatten() {
                if !is_member(&state, has) {
                    return Err(format!("{has} is no member and has {}", volume.name));
                }
            }
            if volume.lost.is_some() && (volume.held.is_none() || volume.open.is_some()) {
                return Err(format!("{} is lost and nobody closes it", volume.name));
            }
        }
        for fence in state.table::<Fences>().in_order() {
            if !is_member(&state, &fence.node) {
                return Err(format!("{} is no member and has a fence", fence.node));
            }
        }
        for place in state.segments().iter() {
            if let Some(Use::Held(held)) = &place.r#use
                && !is_member(&state, &held.by)
            {
                return Err(format!("{} is no member and has a place", held.by));
            }
        }
        for layer in state
            .table::<Layers>()
            .in_order()
            .filter(|known| known.whole)
        {
            let Some(Name::Disk(name)) = layer.layer.as_ref().and_then(|name| name.name.as_ref())
            else {
                continue;
            };
            let sealed: BTreeSet<u64> = state
                .segments()
                .on_layer(&disk_layer(name))
                .filter(|(_, place)| matches!(place.r#use, Some(Use::Sealed(_))))
                .map(|(_, place)| place.at)
                .collect();
            let known = self
                .whole
                .entry(name.clone())
                .or_insert_with(|| sealed.clone());
            if *known != sealed {
                return Err(format!(
                    "{name} is whole, and is made of other places than before"
                ));
            }
        }
        Ok(())
    }

    // The pool.

    /// A write reaches the pool.
    fn lands(&mut self, write: &Flying) -> Right {
        let state = Arc::clone(&self.state);
        let used = state
            .segments()
            .at(POOL, at(write.place))
            .and_then(|(_, place)| place.r#use.as_ref());
        let layer = Some(disk_layer(&write.piece.layer));
        let there = self.pool.get_mut(write.place).expect("a place of the pool");
        let fits = match used {
            Some(Use::Held(held)) => held.by == write.by && held.layer == layer,
            Some(Use::Sealed(sealed)) => {
                sealed.layer == layer && there.as_ref() == Some(&write.piece)
            }
            Some(Use::Free(_)) | None => false,
        };
        *there = Some(write.piece.clone());
        self.tells(|| format!("{} lands in {}: {:?}", write.by, write.place, write.piece));
        if !fits {
            return Err(format!(
                "a write of {} to {} lands in place {}, which is not its own any more: {used:?}",
                write.by, write.piece.layer, write.place
            ));
        }
        Ok(())
    }

    /// The writes of a whole layer, as they are in the pool.
    fn reads(&self, state: &State, layer: &str) -> Right<Vec<u64>> {
        let sealed: Vec<usize> = places(state, layer)
            .into_iter()
            .filter(|(_, by)| by.is_none())
            .map(|(place, _)| place)
            .collect();
        if sealed.is_empty() {
            return Ok(Vec::new());
        }
        let maps: Vec<&Vec<(usize, u64)>> = sealed
            .iter()
            .filter_map(|place| match &self.pool.get(*place)?.as_ref()?.is {
                Holds::Map(map) => Some(map),
                Holds::Write { .. } => None,
            })
            .collect();
        let [map] = maps.as_slice() else {
            return Err(format!("{layer} is whole and has {} maps", maps.len()));
        };
        self.holds(layer, map)?;
        if let Some((place, _)) = map.iter().find(|(place, _)| !sealed.contains(place)) {
            return Err(format!(
                "{layer} is whole, and its place {place} is not its own"
            ));
        }
        Ok(map.iter().map(|(_, write)| *write).collect())
    }

    /// Whether each place of `map` holds what the map says.
    fn holds(&self, layer: &str, map: &[(usize, u64)]) -> Right {
        for (at, (place, write)) in map.iter().enumerate() {
            let expected = Piece {
                layer: String::from(layer),
                is: Holds::Write { at, write: *write },
            };
            let there = self.pool.get(*place).and_then(Option::as_ref);
            if there != Some(&expected) {
                return Err(format!(
                    "{layer} is damaged: place {place} has {there:?} and not {expected:?}"
                ));
            }
        }
        Ok(())
    }

    /// What `by` left of a layer that it did not finish: from its map when it
    /// got that far, or else each write up to the first that is missing.
    fn found(&self, state: &State, layer: &str, by: &str) -> Right<Vec<(usize, u64)>> {
        let mut log = BTreeMap::new();
        for (place, holder) in places(state, layer) {
            if holder.is_some_and(|holder| holder != by) {
                continue;
            }
            let Some(Some(piece)) = self.pool.get(place) else {
                continue;
            };
            if piece.layer != layer {
                continue;
            }
            match &piece.is {
                Holds::Map(map) => {
                    self.holds(layer, map)?;
                    return Ok(map.clone());
                }
                Holds::Write { at, write } => {
                    if let Some((_, other)) = log.insert(*at, (place, *write))
                        && other != *write
                    {
                        return Err(format!("{layer} has two histories in one log"));
                    }
                }
            }
        }
        let in_order = (0..).map_while(|at| log.get(&at).copied());
        Ok(in_order.collect())
    }

    // A worker's connections to the pool.

    /// Each piece of `worker` goes one step on its way into the pool: a place is
    /// asked for, or its answer taken, or it is sent.
    fn pushes(&mut self, index: usize) {
        let mut me = std::mem::take(&mut self.workers[index]);
        if me.on {
            if me.hears {
                let asked: Vec<u64> = me.asking.keys().copied().collect();
                for id in asked {
                    let waited_for = me.parts().any(|part| part.asked == Some(id));
                    if !waited_for && self.answers.contains_key(&id) {
                        self.forgets(&mut me, id);
                    }
                }
            }
            let mut disks = std::mem::take(&mut me.disks);
            for open in disks.values_mut() {
                // Nothing of a layer is sent before all of the log below it is there.
                let mut below = true;
                for layer in &mut open.layers {
                    let landed = layer.all_landed();
                    for part in layer.writes.iter_mut().chain(&mut layer.map) {
                        self.goes_on(&mut me, part, below);
                    }
                    below &= landed;
                }
            }
            me.disks = disks;
            let mut closing = std::mem::take(&mut me.closing);
            for closed in closing.values_mut().flat_map(|closing| &mut closing.layers) {
                if let Some(map) = &mut closed.map {
                    self.goes_on(&mut me, map, true);
                }
            }
            me.closing = closing;
        }
        self.workers[index] = me;
    }

    /// An answer nobody waited for any more: a place it was given is a stray one
    /// from here on, which it gives back.
    fn forgets(&mut self, me: &mut Worker, id: u64) {
        if let Some(Some(since)) = self.answers.get(&id) {
            me.waits_for = me.waits_for.max(*since);
        }
        me.asking.remove(&id);
    }

    fn goes_on(&mut self, me: &mut Worker, part: &mut Part, may_send: bool) {
        match (part.place, part.asked) {
            (None, None) => {
                if me.hears {
                    self.asks_for_a_place(me, part);
                }
            }
            (None, Some(id)) => match self.answers.get(&id) {
                Some(Some(since)) if me.hears => {
                    let (_, place) = me.asking[&id];
                    me.waits_for = me.waits_for.max(*since);
                    me.asking.remove(&id);
                    part.asked = None;
                    part.place = Some(place);
                }
                Some(None) if me.hears => {
                    me.asking.remove(&id);
                    part.asked = None;
                }
                // It asks for another, and what comes of this one is seen later.
                _ if self.random.one_in(40) => part.asked = None,
                _ => {}
            },
            (Some(place), _) => {
                if part.way == Way::Here && may_send && me.reaches_pool {
                    part.way = Way::Sent;
                    self.sent.push(Flying {
                        by: me.name.clone(),
                        place,
                        piece: part.piece.clone(),
                    });
                }
            }
        }
    }

    /// Asks for a place that is free in its own copy, mostly the first, so that
    /// a place that was given back is soon somebody else's.
    fn asks_for_a_place(&mut self, me: &mut Worker, part: &mut Part) {
        let taken = |place: usize| {
            let known = me.copy.segments().is_taken(POOL, at(place));
            known
                || me.asking.values().any(|(_, asked)| *asked == place)
                || me.parts().any(|part| part.place == Some(place))
        };
        let mut free = (0..).filter(|place| !taken(*place));
        let past = if self.random.one_in(4) { 2 } else { 0 };
        let place = free.nth(past).expect("the pool has no end");
        if self.pool.len() <= place {
            self.pool.resize(place + 1, None);
        }
        self.names += 1;
        let id = self.names;
        part.asked = Some(id);
        me.asking.insert(id, (part.piece.layer.clone(), place));
        let granted = proto::reported::Granted {
            granted: Some(proto::Segment {
                on: String::from(POOL),
                at: at(place),
                r#use: None,
            }),
            to: Some(disk_layer(&part.piece.layer)),
            by: me.name.clone(),
            also: Vec::new(),
            runs: Vec::new(),
        };
        self.post.push(Post {
            change: Change::Reported(proto::Reported {
                reported: Some(Reported::Granted(granted)),
                ..Default::default()
            }),
            of: Of::Asked(id),
        });
    }

    /// One of the writes that are under way lands, in any order.
    fn one_lands(&mut self) -> Right {
        if self.sent.is_empty() {
            return Ok(());
        }
        let one = self.random.below(self.sent.len());
        let write = self.sent.swap_remove(one);
        self.lands(&write)?;
        if self.random.one_in(16) {
            // Sent twice, as after a connection that broke.
            self.astray.push(write.clone());
        }
        let worker = self
            .workers
            .iter_mut()
            .find(|worker| worker.name == write.by);
        let worker = worker.expect("its worker waits for it");
        for part in worker.parts_mut() {
            if part.place == Some(write.place) && part.piece == write.piece {
                part.way = Way::Landed;
            }
        }
        self.answers_flushes();
        Ok(())
    }

    /// A guest flushes all the time: every write the level lets be answered for
    /// is.
    fn answers_flushes(&mut self) {
        for worker in &self.workers {
            for (id, waits) in &worker.running {
                for name in disks_of(&worker.copy, id) {
                    let Some(open) = worker.disks.get(&name) else {
                        continue;
                    };
                    let disk = self.disks.entry(name).or_default();
                    let now = match waits {
                        Some(_) if self.broken != Broken::FlushesAtOnce => open.pushed(),
                        _ => disk.writes.len(),
                    };
                    disk.flushed = disk.flushed.max(now.min(disk.writes.len()));
                }
            }
        }
    }

    /// The connection of a worker to the pool breaks: it sends everything again
    /// that was under way, and what it had sent may land all the same.
    fn loses_the_pool(&mut self, index: usize) {
        let me = &mut self.workers[index];
        me.reaches_pool = false;
        for part in me.parts_mut().filter(|part| part.way == Way::Sent) {
            part.way = Way::Here;
        }
        let name = me.name.clone();
        self.are_astray(&name);
        self.tells(|| format!("{name} loses the pool"));
    }

    fn are_astray(&mut self, name: &str) {
        let (its, others) = std::mem::take(&mut self.sent)
            .into_iter()
            .partition(|write| write.by == name);
        self.sent = others;
        self.astray.extend::<Vec<Flying>>(its);
    }

    /// Time goes by: whatever `name` sent and no longer waits for has landed by
    /// now, or never will.
    fn settles(&mut self, name: &str) -> Right {
        let (its, others): (Vec<Flying>, Vec<Flying>) = std::mem::take(&mut self.astray)
            .into_iter()
            .partition(|write| write.by == name);
        self.astray = others;
        for write in its {
            if !self.random.one_in(3) {
                self.sees("a write that lands late");
                self.lands(&write)?;
            }
        }
        Ok(())
    }

    /// Whether nothing that `name` sent can land any more but what it waits for.
    fn is_settled(&self, name: &str) -> bool {
        !self.astray.iter().any(|write| write.by == name)
    }

    // A worker.

    fn joins(&mut self) {
        let name = format!("w{}", self.workers.len() + 1);
        let joined = self.agrees(Change::Join(proto::JoinNode {
            name: name.clone(),
            at: format!("{name}:1"),
            kind: proto::NodeKind::Worker.into(),
            applies: Some(virtax_cluster::APPLIES),
            has: Some(model::Has {
                architecture: model::Architecture::X8664.into(),
                interrupt_controllers: Vec::new(),
            }),
        }));
        assert!(matches!(joined, Ok(Outcome::Done(_))), "{joined:?}");
        self.workers.push(Worker {
            name,
            on: true,
            hears: true,
            reaches_pool: true,
            run: 1,
            copy: Arc::clone(&self.state),
            at: self.at,
            ..Worker::default()
        });
    }

    /// Everything a worker does is over, but what it sent may still land. A disk
    /// it had open lacks no write that was flushed if its machine was safe.
    fn loses_power(&mut self, index: usize) {
        let open: Vec<String> = self.workers[index].disks.keys().cloned().collect();
        for disk in open {
            if !self.is_kept(&Arc::clone(&self.state), &disk) {
                self.may_lack(&disk);
            }
        }
        let me = &mut self.workers[index];
        let name = me.name.clone();
        *me = Worker {
            name: name.clone(),
            run: me.run,
            gone: me.gone,
            copy: Arc::clone(&me.copy),
            at: me.at,
            ..Worker::default()
        };
        self.are_astray(&name);
        self.tells(|| format!("{name} loses its power"));
    }

    fn starts(&mut self, index: usize) {
        let me = &mut self.workers[index];
        me.on = true;
        me.hears = true;
        me.reaches_pool = true;
        me.run += 1;
        let name = me.name.clone();
        self.tells(|| format!("{name} has power again"));
    }

    /// Its copy of the agreed state gets newer, though not always as new as can
    /// be.
    fn hears(&mut self, index: usize, all: bool) {
        let me = &mut self.workers[index];
        if !me.on || !me.hears {
            return;
        }
        let newer: Vec<&(u64, Arc<State>)> =
            self.recent.iter().filter(|(at, _)| *at > me.at).collect();
        let picked = match all {
            true => newer.last(),
            false => newer.get(self.random.below(newer.len())),
        };
        if let Some((at, state)) = picked {
            me.at = *at;
            me.copy = Arc::clone(state);
        }
        if let Some(told) = heard(&me.copy, &me.name) {
            me.agreed_up_to(told.incarnation, told.sequence);
        }
    }

    /// The first of its reports goes to the cluster, again if need be: it cannot
    /// know whether the last one got there.
    fn posts(&mut self, index: usize) {
        let me = &self.workers[index];
        let Some(first) = me.outbox.front().filter(|_| me.on && me.hears) else {
            return;
        };
        let (run, sequence) = (me.run, first.sequence);
        let on_its_way = self.post.iter().any(|post| {
            matches!(post.of, Of::Report { worker, run: of, sequence: number }
                if (worker, of, number) == (index, run, sequence))
        });
        if on_its_way && !self.random.one_in(10) {
            return;
        }
        self.post.push(Post {
            change: Change::Reported(proto::Reported {
                reported: Some(first.reported.clone()),
                by: me.name.clone(),
                incarnation: run,
                sequence,
                made_of: self.made_of(me, &first.reported),
            }),
            of: Of::Report {
                worker: index,
                run,
                sequence,
            },
        });
    }

    /// The places of a layer that is told whole.
    fn made_of(&self, me: &Worker, reported: &Reported) -> Option<proto::Places> {
        let Reported::Whole(name) = reported else {
            return None;
        };
        let layers = me.disks.values().flat_map(|open| &open.layers);
        let mut its = layers.filter(|layer| disk_layer(&layer.name) == *name);
        let its = its.next()?;
        Some(proto::Places {
            places: its
                .parts()
                .filter_map(|part| part.place)
                .map(|place| proto::SegmentAt {
                    on: String::from(POOL),
                    at: at(place),
                })
                .collect(),
        })
    }

    /// A worker compares what it has with its copy of the agreed state, and does
    /// what follows from it.
    fn looks(&mut self, index: usize) -> Right {
        let mut me = std::mem::take(&mut self.workers[index]);
        let looked = self.looked(&mut me);
        self.workers[index] = me;
        looked?;
        self.answers_flushes();
        Ok(())
    }

    fn looked(&mut self, me: &mut Worker) -> Right {
        if !me.on || !me.outbox.is_empty() || me.at < me.waits_for {
            return Ok(());
        }
        let copy = Arc::clone(&me.copy);
        let is_made = |disk: &&str| volume(&copy, disk).is_some();
        if !is_member(&copy, &me.name) || !DISKS.iter().all(is_made) {
            return Ok(());
        }
        let is_known = heard(&copy, &me.name).is_some_and(|told| told.incarnation == me.run);
        if !is_known && self.broken != Broken::NoGate {
            me.says(Reported::Dropped(proto::reported::Dropped {
                node: me.name.clone(),
                volumes: Vec::new(),
            }));
            return Ok(());
        }
        me.recovering.retain(|_, id| !self.answers.contains_key(id));
        Self::ends_what_is_elsewhere(me, &copy);
        self.writes_no_more(me, &copy);
        self.closes(me, &copy)?;
        self.runs(me, &copy)?;
        self.finishes_layers(me, &copy);
        self.lets_go(me, &copy);
        self.gives_back(me, &copy);
        Ok(())
    }

    /// A machine that is not to run here is ended, and a disk that is not this
    /// worker's any more, or is another by now, is forgotten.
    fn ends_what_is_elsewhere(me: &mut Worker, copy: &State) {
        me.running.retain(|id, _| machine(copy, id).is_some());
        for id in machines(copy) {
            let known = machine(copy, &id).expect("it is listed");
            let here = known.on.as_deref() == Some(me.name.as_str());
            if here && known.wanted() == Phase::Running {
                continue;
            }
            me.running.remove(&id);
            if here && known.phase() != Phase::Stopped {
                me.says(Reported::Transition(proto::Transition {
                    machine: id,
                    to: Phase::Stopped.into(),
                    on: me.name.clone(),
                }));
            }
        }
        let name = me.name.clone();
        let mut forgotten = Vec::new();
        me.disks.retain(|disk, open| {
            let known = volume(copy, disk).expect("nobody removes a disk here");
            let its = known.held.as_deref() == Some(name.as_str()) && known.lost.is_none();
            let same = known
                .chain
                .last()
                .is_some_and(|top| top.layer == open.live().name);
            let keeps = its && same && !open.let_go;
            if !keeps {
                forgotten.push(disk.clone());
                for layer in &open.layers {
                    me.own.remove(&layer.name);
                }
            }
            keeps
        });
        for disk in forgotten {
            if let Some(id) = machine_with(copy, &disk) {
                me.running.remove(&id);
            }
        }
    }

    /// For each layer that was recovered from it, once nothing of it is under
    /// way: the word that lifts the fence. Not before the layer is closed.
    fn writes_no_more(&mut self, me: &mut Worker, copy: &State) {
        let early = self.broken == Broken::QuietTooEarly;
        if !early && !self.is_settled(&me.name) {
            return;
        }
        let layers: BTreeSet<String> = copy
            .table::<Fences>()
            .in_order()
            .filter(|fence| fence.node == me.name && is_closed(copy, &fence.layer))
            .map(|fence| fence.layer.clone())
            .filter(|layer| {
                let sent = self.sent.iter();
                !sent
                    .into_iter()
                    .any(|write| write.by == me.name && write.piece.layer == *layer)
                    && !me.asking.values().any(|(asked, _)| asked == layer)
                    && !me.parts().any(|part| part.piece.layer == *layer)
            })
            .collect();
        if !layers.is_empty() {
            self.sees("a worker that writes no more");
            me.says(Reported::WritesNoMore(proto::WritesNoMore {
                node: me.name.clone(),
                layers: layers.into_iter().collect(),
            }));
        }
    }

    /// Each lost disk this worker has now is read and closed.
    fn closes(&mut self, me: &mut Worker, copy: &State) -> Right {
        let name = me.name.clone();
        let lost = |disk: &str| {
            let known = volume(copy, disk).expect("nobody removes a disk here");
            let its = known.held.as_deref() == Some(name.as_str());
            known.lost.as_ref().filter(|_| its)
        };
        me.closing
            .retain(|disk, closing| lost(disk).is_some_and(|lost| lost.attempt == closing.attempt));
        for disk in DISKS {
            let Some(lost) = lost(disk) else {
                continue;
            };
            if !me.closing.contains_key(disk) {
                let mut layers = Vec::new();
                for layer in &lost.layers {
                    let found = self.found(copy, &layer.layer, &layer.by)?;
                    layers.push(Closed {
                        layer: layer.layer.clone(),
                        map: (!found.is_empty())
                            .then(|| Part::new(&layer.layer, Holds::Map(found.clone()))),
                        found,
                    });
                }
                let chain = &volume(copy, disk).expect("it is lost").chain;
                let has_live = chain.last().is_some_and(|top| top.is() == Is::Live);
                let live = match has_live {
                    true => self.name(disk),
                    false => String::new(),
                };
                me.closing.insert(
                    String::from(disk),
                    Closing {
                        attempt: lost.attempt.clone(),
                        live,
                        layers,
                    },
                );
            }
            let closing = &me.closing[disk];
            let maps = closing
                .layers
                .iter()
                .filter_map(|closed| closed.map.as_ref());
            if maps.clone().all(Part::landed) {
                let report = proto::Recovered {
                    volume: String::from(disk),
                    attempt: closing.attempt.clone(),
                    layers: closing.layers.iter().map(Closed::told).collect(),
                    live: closing.live.clone(),
                };
                me.says(Reported::Recovered(report));
            }
        }
        Ok(())
    }

    /// Whether this server may lack writes of the disk that the pool has: it
    /// does not have the disk open, and some layer is neither whole nor one of
    /// its own since it has power.
    fn is_behind(me: &Worker, copy: &State, disk: &str) -> bool {
        let known = volume(copy, disk).expect("nobody removes a disk here");
        !me.disks.contains_key(disk)
            && known.chain.iter().any(|known| {
                !is_whole(copy, &known.layer)
                    && !me.own.contains(&known.layer)
                    && (known.is() == Is::Frozen || !places(copy, &known.layer).is_empty())
            })
    }

    /// What this worker has of a machine or a disk is recovered from this worker
    /// to itself.
    fn recovers_itself(&mut self, me: &mut Worker, copy: &State, what: What) {
        let (What::Machine(id) | What::Disk(id)) = &what;
        if me.recovering.contains_key(id) || !me.hears {
            return;
        }
        self.names += 1;
        let change = self.names;
        me.recovering.insert(id.clone(), change);
        let recover = proto::Recover {
            from: me.name.clone(),
            on: me.name.clone(),
            attempt: self.name("attempt"),
            taken: takes(copy, &me.name, &what),
            what: Some(what),
            heard: None,
        };
        self.post.push(Post {
            change: Change::Recover(recover),
            of: Of::Asked(change),
        });
    }

    /// Each machine that is to run here does, once all its disks are this
    /// worker's and open.
    fn runs(&mut self, me: &mut Worker, copy: &State) -> Right {
        for id in machines(copy) {
            let id = id.as_str();
            let known = machine(copy, id).expect("it is listed");
            if known.on.as_deref() != Some(me.name.as_str()) || known.wanted() != Phase::Running {
                continue;
            }
            let disks = disks_of(copy, id);
            let wish = known.protection.as_ref().map(|_| known.wish);
            let has = |disk: &String| {
                volume(copy, disk).is_some_and(|known| {
                    known.held.as_deref() == Some(me.name.as_str()) && known.lost.is_none()
                })
            };
            let has: Vec<&String> = disks.iter().filter(|disk| has(disk)).collect();
            let is_behind = |disk: &&String| Self::is_behind(me, copy, disk);
            if self.broken != Broken::OwnLog && has.iter().any(is_behind) {
                if me.running.remove(id).is_some() {
                    self.sees("a machine that ends for a disk it was given");
                }
                self.recovers_itself(me, copy, What::Machine(String::from(id)));
                continue;
            }
            if me.running.contains_key(id) {
                for disk in has {
                    self.opens(me, copy, disk)?;
                }
            } else {
                if has.len() < disks.len() {
                    continue;
                }
                for disk in has {
                    self.opens(me, copy, disk)?;
                }
                let elsewhere = self
                    .workers
                    .iter()
                    .find(|other| other.running.contains_key(id));
                if let Some(other) = elsewhere {
                    return Err(format!(
                        "{id} starts on {} and runs on {}",
                        me.name, other.name
                    ));
                }
                self.tells(|| format!("{id} runs on {}, flushes wait: {wish:?}", me.name));
            }
            me.running.insert(String::from(id), wish);
            if known.phase() != Phase::Running {
                me.says(Reported::Transition(proto::Transition {
                    machine: String::from(id),
                    to: Phase::Running.into(),
                    on: me.name.clone(),
                }));
            }
            let safe = known.protection.as_ref().is_none_or(|known| known.safe);
            let landed = |disk: &String| me.disks.get(disk).is_some_and(Open::all_landed);
            let landed = disks.iter().all(landed);
            if let Some(wish) = wish.filter(|_| !safe && landed) {
                me.says(Reported::FlushesWait(proto::FlushesWait {
                    machine: String::from(id),
                    wish,
                }));
            }
        }
        Ok(())
    }

    /// Opens a disk, and compares what is on it with what the guest was told.
    fn opens(&mut self, me: &mut Worker, copy: &State, disk: &str) -> Right {
        if me.disks.contains_key(disk) {
            return Ok(());
        }
        let known = volume(copy, disk).expect("nobody removes a disk here");
        let mut below = Vec::new();
        for layer in &known.chain {
            if is_whole(copy, &layer.layer) {
                below.extend(self.reads(copy, &layer.layer)?);
            } else if self.broken == Broken::OwnLog {
                let mut own = self.found(copy, &layer.layer, &me.name)?;
                own.truncate(self.random.below(own.len() + 1));
                below.extend(own.into_iter().map(|(_, write)| write));
            }
        }
        let live = &known.chain.last().expect("a disk has a live layer").layer;
        let has_it = |other: &&Worker| other.disks.get(disk).is_some_and(|open| !open.let_go);
        if let Some(other) = self.workers.iter().find(has_it) {
            return Err(format!(
                "{disk} is open on {} and on {}",
                me.name, other.name
            ));
        }
        let told = self.disks.entry(String::from(disk)).or_default();
        if !told.writes.starts_with(&below) {
            return Err(format!(
                "{disk} opens on {} with writes it never had: {below:?} for {:?}",
                me.name, told.writes
            ));
        }
        if below.len() < told.flushed && !told.may_lack {
            return Err(format!(
                "{disk} opens on {} with {} writes, and {} were flushed",
                me.name,
                below.len(),
                told.flushed
            ));
        }
        let lacks = below.len() < told.flushed;
        let flushed = told.flushed > 0 && !lacks;
        told.writes.clone_from(&below);
        told.flushed = told.flushed.min(below.len());
        told.may_lack = false;
        if lacks {
            self.sees("a disk that was not safe lacks flushed writes");
        } else if flushed {
            self.sees("a disk opens with every flushed write");
        }
        me.own.insert(live.clone());
        let open = Open {
            below,
            layers: vec![Layer::new(live)],
            let_go: false,
        };
        self.tells(|| format!("{} opens {disk}: {:?} under {live}", me.name, open.below));
        me.disks.insert(String::from(disk), open);
        Ok(())
    }

    /// The live layer of `disk` takes no more writes, and a new one does.
    fn freezes(&mut self, me: &mut Worker, disk: &str) {
        let live = self.name(disk);
        me.own.insert(live.clone());
        let open = me.disks.get_mut(disk).expect("it is open");
        open.layers.push(Layer::new(&live));
        me.says(Reported::Frozen(proto::reported::Frozen {
            frozen: String::from(disk),
            live,
        }));
    }

    /// A layer that takes no more writes gets its map once all of it is in the
    /// pool, and is told whole once the map is.
    fn finishes_layers(&mut self, me: &mut Worker, copy: &State) {
        let mut whole = Vec::new();
        for (disk, open) in &mut me.disks {
            let known = volume(copy, disk).expect("nobody removes a disk here");
            while open.layers.len() > 1 && is_whole(copy, &open.layers[0].name) {
                let layer = open.layers.remove(0);
                open.below
                    .extend(layer.writes.iter().map(|part| match part.piece.is {
                        Holds::Write { write, .. } => write,
                        Holds::Map(_) => unreachable!("a map is no write"),
                    }));
            }
            let frozen = open.layers.len() - 1;
            for layer in &mut open.layers[..frozen] {
                let agreed = known
                    .chain
                    .iter()
                    .any(|known| known.layer == layer.name && known.is() == Is::Frozen);
                if !agreed || is_whole(copy, &layer.name) || !layer.all_landed() {
                    continue;
                }
                match &layer.map {
                    Some(map) if map.landed() => whole.push(disk_layer(&layer.name)),
                    Some(_) => {}
                    None => {
                        let map = layer.writes.iter().map(|part| match part.piece.is {
                            Holds::Write { write, .. } => {
                                (part.place.expect("it landed there"), write)
                            }
                            Holds::Map(_) => unreachable!("a map is no write"),
                        });
                        layer.map = Some(Part::new(&layer.name, Holds::Map(map.collect())));
                    }
                }
            }
        }
        for layer in whole {
            me.says(Reported::Whole(layer));
        }
    }

    /// A disk without a machine, or with one that does not run here, is let go
    /// of once all of it is whole.
    fn lets_go(&mut self, me: &mut Worker, copy: &State) {
        for disk in DISKS {
            let is_here = machine_with(copy, disk).is_some_and(|id| {
                place_of(copy, &id).as_ref() == Some(&me.name) || me.running.contains_key(&id)
            });
            let known = volume(copy, disk).expect("nobody removes a disk here");
            let its = known.held.as_deref() == Some(me.name.as_str()) && known.lost.is_none();
            if is_here || !its {
                continue;
            }
            if Self::is_behind(me, copy, disk) {
                self.recovers_itself(me, copy, what_has(copy, disk));
                continue;
            }
            let open = me.disks.get(disk);
            if open.is_some_and(|open| !open.live().writes.is_empty()) {
                self.freezes(me, disk);
            } else if open.is_none_or(|open| open.layers.len() == 1) {
                if let Some(open) = me.disks.get_mut(disk) {
                    open.let_go = true;
                }
                me.says(Reported::Dropped(proto::reported::Dropped {
                    node: me.name.clone(),
                    volumes: vec![String::from(disk)],
                }));
            }
        }
    }

    /// Places nobody uses: granted when it no longer waited for them, or for a
    /// closing that another took over.
    fn gives_back(&mut self, me: &mut Worker, copy: &State) {
        if !self.is_settled(&me.name) {
            return;
        }
        let mut stray: BTreeMap<String, Vec<proto::SegmentAt>> = BTreeMap::new();
        for place in copy.segments().iter() {
            let Some(Use::Held(held)) = &place.r#use else {
                continue;
            };
            let Some(Name::Disk(layer)) = held.layer.as_ref().and_then(|name| name.name.as_ref())
            else {
                continue;
            };
            let number = usize::try_from(place.at / PLACE).expect("a small pool");
            let used = me.parts().any(|part| part.place == Some(number))
                || me.asking.values().any(|(_, asked)| *asked == number)
                || self
                    .sent
                    .iter()
                    .any(|write| write.by == me.name && write.place == number);
            let fenced = copy
                .table::<Fences>()
                .in_order()
                .any(|fence| fence.node == me.name && fence.layer == *layer);
            if held.by == me.name
                && !used
                && !fenced
                && (is_whole(copy, layer) || me.own.contains(layer))
            {
                stray
                    .entry(layer.clone())
                    .or_default()
                    .push(proto::SegmentAt {
                        on: place.on.clone(),
                        at: place.at,
                    });
            }
        }
        for (layer, segments) in stray {
            me.says(Reported::GivenBack(proto::reported::GivenBack {
                layer: Some(disk_layer(&layer)),
                segments,
                node: me.name.clone(),
                runs: Vec::new(),
            }));
        }
    }

    // What comes from outside.

    fn makes_the_machines(&mut self) -> Right {
        for disk in DISKS {
            self.makes_a_disk(disk)?;
        }
        let first = self.a_machine(BOOTS[0], &[LOOSE], String::new());
        self.is_done(first)?;
        let second = self.a_machine(BOOTS[1], &[], String::new());
        self.is_done(second)
    }

    fn a_machine(&mut self, boot: &str, others: &[&str], on: String) -> Change {
        let create = proto::CreateMachine {
            id: self.name("m"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from(boot),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: others.iter().map(|disk| block(disk)).collect(),
            on,
        };
        match self.random.one_in(4) {
            true => Change::CreateMachine(create),
            false => Change::CreateProtected(proto::CreateProtected {
                machine: Some(create),
                level: model::Level::Disk.into(),
            }),
        }
    }

    /// An empty disk, with nothing below its live layer that is not whole.
    fn makes_a_disk(&mut self, disk: &str) -> Right {
        let base = format!("{disk}-base");
        self.is_done(Change::CreateDisk(proto::CreateDisk {
            id: String::from(disk),
            size: 1 << 30,
            live: format!("{disk}-0"),
            base: base.clone(),
            ..Default::default()
        }))?;
        let said = |reported| {
            Change::Reported(proto::Reported {
                reported: Some(reported),
                ..Default::default()
            })
        };
        self.is_done(said(Reported::Ready(proto::ReadyDisk {
            disk: String::from(disk),
            size: 0,
            says: None,
        })))?;
        if volume(&self.state, disk)
            .is_some_and(|known| known.chain.iter().any(|known| known.layer == base))
            && !is_whole(&self.state, &base)
        {
            self.is_done(said(Reported::Empty(base)))?;
        }
        Ok(())
    }

    fn is_done(&mut self, change: Change) -> Right {
        match self.agrees(change)? {
            Outcome::Done(_) => Ok(()),
            Outcome::Refused(refusal) => Err(format!("refused: {}", refusal.reason)),
        }
    }

    /// One step of anybody's.
    fn steps(&mut self) -> Right {
        let index = self.random.below(self.workers.len());
        match self.random.below(100) {
            0..22 => self.one_is_delivered(),
            22..36 => self.one_lands(),
            36..52 => {
                self.pushes(index);
                Ok(())
            }
            52..66 => {
                self.hears(index, false);
                self.posts(index);
                Ok(())
            }
            66..80 => self.looks(index),
            80..90 => {
                self.a_guest_writes(index);
                Ok(())
            }
            90 => {
                self.something_breaks(index);
                Ok(())
            }
            91..93 => {
                self.something_heals(index);
                Ok(())
            }
            93 => {
                let name = self.workers[index].name.clone();
                self.settles(&name)
            }
            94..96 => self.somebody_asks(),
            _ => self.the_operator_acts(),
        }
    }

    /// Any one of the changes under way gets to the cluster, or is lost.
    fn one_is_delivered(&mut self) -> Right {
        if self.post.is_empty() {
            return Ok(());
        }
        let one = self.random.below(self.post.len());
        let post = self.post.swap_remove(one);
        if self.random.one_in(20) {
            if let Of::Asked(id) = post.of {
                self.answers.entry(id).or_insert(None);
            }
            return Ok(());
        }
        // Whoever sent it may not know that it got there, and send it again.
        if self.random.one_in(12) {
            self.post.push(post.clone());
        }
        self.is_delivered(post)
    }

    fn is_delivered(&mut self, post: Post) -> Right {
        let leaves = matches!(post.change, Change::OffForGood(_));
        let done = matches!(self.agrees(post.change)?, Outcome::Done(_));
        if leaves && done {
            self.sees("a worker that is off for good");
        }
        match post.of {
            Of::Report {
                worker,
                run,
                sequence,
            } => {
                let at = self.at;
                let worker = &mut self.workers[worker];
                if worker.on && worker.hears && worker.run == run {
                    worker.agreed_up_to(run, sequence);
                    worker.waits_for = worker.waits_for.max(at);
                }
            }
            Of::Asked(id) => {
                let answer = done.then_some(self.at);
                let known = self.answers.entry(id).or_insert(answer);
                *known = known.or(answer);
            }
            Of::Nobody => {}
        }
        Ok(())
    }

    fn a_guest_writes(&mut self, index: usize) {
        let me = &self.workers[index];
        let running: Vec<String> = me.running.keys().cloned().collect();
        let Some(id) = self.random.of(&running).cloned() else {
            return;
        };
        let mut disks = disks_of(&me.copy, &id);
        disks.retain(|disk| me.disks.get(disk).is_some_and(|open| !open.let_go));
        let Some(disk) = self.random.of(&disks).map(String::as_str) else {
            return;
        };
        if self.random.one_in(8) && !self.workers[index].disks[disk].live().writes.is_empty() {
            let mut me = std::mem::take(&mut self.workers[index]);
            self.freezes(&mut me, disk);
            self.workers[index] = me;
            return;
        }
        self.names += 1;
        let write = self.names;
        let open = self.workers[index].disks.get_mut(disk).expect("it runs");
        let live = open.layers.last_mut().expect("a live layer");
        let at = live.writes.len();
        let part = Part::new(&live.name, Holds::Write { at, write });
        live.writes.push(part);
        let told = self.disks.entry(String::from(disk)).or_default();
        told.writes.push(write);
        self.answers_flushes();
    }

    fn something_breaks(&mut self, index: usize) {
        if !self.workers[index].on {
            return;
        }
        match self.random.below(4) {
            0 | 1 => self.loses_power(index),
            2 => {
                self.workers[index].hears = false;
                let name = self.workers[index].name.clone();
                self.tells(|| format!("{name} loses the cluster"));
            }
            _ => self.loses_the_pool(index),
        }
    }

    fn something_heals(&mut self, index: usize) {
        let me = &mut self.workers[index];
        match (me.on, me.gone) {
            (false, false) => self.starts(index),
            (false, true) => {}
            (true, _) => {
                me.hears = true;
                me.reaches_pool = true;
            }
        }
    }

    /// A user wants something of a machine, or the cluster finds out how a
    /// worker is.
    fn somebody_asks(&mut self) -> Right {
        let boot = *self.random.of(&BOOTS).expect("there are some");
        let index = self.random.below(self.workers.len());
        let worker = &self.workers[index];
        let node = worker.name.clone();
        let Some(id) = machine_with(&self.state, boot) else {
            let with = match machine_with(&self.state, LOOSE).is_none() && self.random.one_in(2) {
                true => &[LOOSE][..],
                false => &[],
            };
            let change = self.a_machine(boot, with, node);
            return self.agrees(change).map(|_| ());
        };
        let change = match self.random.below(11) {
            0 | 1 => Change::StopMachine(proto::StopMachine {
                machine: id,
                force: true,
                grace: 0,
            }),
            2..5 => Change::StartMachine(proto::StartMachine {
                machine: id,
                on: match self.random.one_in(2) {
                    true => node,
                    false => String::new(),
                },
            }),
            5 => Change::Protect(proto::Protect {
                machine: id,
                level: match self.random.one_in(3) {
                    true => model::Level::None.into(),
                    false => model::Level::Disk.into(),
                },
            }),
            6 => match machine_with(&self.state, LOOSE) {
                Some(id) => Change::UnplugDevice(proto::UnplugDevice {
                    machine: id,
                    name: String::from(LOOSE),
                }),
                None => Change::PlugDevice(proto::PlugDevice {
                    machine: id,
                    device: Some(block(LOOSE)),
                }),
            },
            7 | 8 => Change::RemoveMachine(proto::RemoveMachine { machine: id }),
            _ => {
                let found = match worker.on && worker.hears {
                    true => proto::Found::Alive,
                    false => proto::Found::Dead,
                };
                Change::Health(proto::FoundHealth {
                    node,
                    found: found.into(),
                })
            }
        };
        self.agrees(change).map(|_| ())
    }

    /// The operator starts to look after a server that says nothing, looks at
    /// it, or gives their word.
    fn the_operator_acts(&mut self) -> Right {
        if self.words.is_empty() || self.random.one_in(3) {
            let from = self.random.below(self.workers.len());
            let disk = *self.random.of(&DISKS).expect("there are some");
            let leaves = self.random.one_in(6);
            let what = (!leaves).then(|| what_has(&self.state, disk));
            self.begins_to_look(from, what);
            return Ok(());
        }
        let one = self.random.below(self.words.len());
        let mut word = self.words.swap_remove(one);
        if !word.looked {
            let server = &self.workers[word.from];
            let off = !server.on;
            let wrong = self.broken == Broken::WrongWord && !server.hears;
            if off || wrong {
                word.looked = true;
                self.words.push(word);
            }
            return Ok(());
        }
        self.gives_their_word(word);
        Ok(())
    }

    fn begins_to_look(&mut self, from: usize, what: Option<What>) {
        let name = &self.workers[from].name;
        let taken = what.as_ref().map(|what| takes(&self.state, name, what));
        self.words.push(Word {
            from,
            heard: heard(&self.state, name),
            taken: taken.unwrap_or_default(),
            what,
            looked: false,
        });
    }

    fn gives_their_word(&mut self, mut word: Word) {
        let name = self.workers[word.from].name.clone();
        let Some(what) = word.what else {
            // Two workers are to stay, and a server that is said to be off for
            // good never starts again.
            let left = self.workers.iter().filter(|worker| !worker.gone).count();
            let off = !self.workers[word.from].on;
            let waited = self.is_settled(&name) || self.broken == Broken::OutTooEarly;
            if off && waited && (left > 2 || self.workers[word.from].gone) {
                self.workers[word.from].gone = true;
                self.post.push(Post {
                    change: Change::OffForGood(proto::OffForGood {
                        node: name,
                        heard: word.heard,
                    }),
                    of: Of::Nobody,
                });
            }
            return;
        };
        if self.broken == Broken::HeardTooLate {
            word.heard = heard(&self.state, &name);
            word.taken = takes(&self.state, &name, &what);
        }
        let attempt = self.name("attempt");
        self.post.push(Post {
            change: Change::Recover(proto::Recover {
                from: name,
                on: String::new(),
                attempt,
                what: Some(what),
                taken: word.taken,
                heard: word.heard,
            }),
            of: Of::Nobody,
        });
    }

    // The end.

    /// Everything heals, and nobody asks for anything new: each machine has to
    /// end as it is wanted, with nothing left over.
    fn comes_to_rest(&mut self) -> Right {
        self.tells(|| String::from("everything heals"));
        for index in 0..self.workers.len() {
            self.something_heals(index);
            let worker = &self.workers[index];
            let found = match worker.on {
                true => proto::Found::Alive,
                false => proto::Found::Dead,
            };
            if is_member(&self.state, &worker.name) {
                let node = worker.name.clone();
                self.is_done(Change::Health(proto::FoundHealth {
                    node,
                    found: found.into(),
                }))?;
            }
        }
        self.words.clear();
        let mut quiet = 0;
        for _ in 0..ROUNDS {
            let before = (self.at, self.names);
            for post in std::mem::take(&mut self.post) {
                self.is_delivered(post)?;
            }
            while !self.sent.is_empty() {
                self.one_lands()?;
            }
            for index in 0..self.workers.len() {
                let name = self.workers[index].name.clone();
                // Nobody waits for the writes of a server that is off for good.
                let hurries = self.broken == Broken::OutTooEarly && self.workers[index].gone;
                if !hurries || !is_member(&self.state, &name) {
                    self.settles(&name)?;
                }
                self.hears(index, true);
                self.looks(index)?;
                self.pushes(index);
                self.posts(index);
            }
            self.the_gone_are_taken_out();
            // What a worker learned at the end of a round it acts on in the next.
            quiet = match before == (self.at, self.names) && self.post.is_empty() {
                true => quiet + 1,
                false => 0,
            };
            if quiet == 3 {
                return self.is_at_rest();
            }
        }
        Err(format!("it never comes to rest: {}", self.what_is_left()))
    }

    /// Whoever is off for good is recovered from, and leaves.
    fn the_gone_are_taken_out(&mut self) {
        for from in 0..self.workers.len() {
            let name = self.workers[from].name.clone();
            if !self.workers[from].gone || !is_member(&self.state, &name) {
                continue;
            }
            let had = |what: &What| {
                let on = match what {
                    What::Machine(id) => place_of(&self.state, id),
                    What::Disk(_) => None,
                };
                on.as_ref() == Some(&name) || !takes(&self.state, &name, what).is_empty()
            };
            let had = DISKS
                .iter()
                .map(|disk| what_has(&self.state, disk))
                .find(had);
            self.begins_to_look(from, had);
            let word = self.words.pop().expect("it was just begun");
            self.gives_their_word(word);
        }
    }

    fn what_is_left(&self) -> String {
        let state = &self.state;
        let machines = state.table::<Machines>().in_order().map(|known| {
            format!(
                "{} {:?} on {:?}, wanted {:?}",
                known.id,
                known.phase(),
                known.on,
                known.wanted()
            )
        });
        let volumes = state.table::<Volumes>().in_order().map(|known| {
            format!(
                "{} held by {:?}, lost {:?}",
                known.name, known.held, known.lost
            )
        });
        machines.chain(volumes).collect::<Vec<_>>().join("; ")
    }

    fn is_at_rest(&self) -> Right {
        let state = &self.state;
        let wrong = |what: &str| Err(format!("at rest, {what}: {}", self.what_is_left()));
        if state.table::<Fences>().in_order().next().is_some() {
            return wrong("a fence stands");
        }
        for disk in DISKS
            .iter()
            .filter(|disk| machine_with(state, disk).is_none())
        {
            let known = volume(state, disk).expect("nobody removes a disk here");
            if known.held.is_some() || known.lost.is_some() {
                return wrong("a disk without a machine is not let go of");
            }
        }
        let running = self.workers.iter().flat_map(|worker| worker.running.keys());
        if running.into_iter().any(|id| machine(state, id).is_none()) {
            return wrong("a machine that was removed runs");
        }
        for id in &machines(state) {
            let known = machine(state, id).expect("it is listed");
            let on = self
                .workers
                .iter()
                .filter(|worker| worker.running.contains_key(id));
            let on: Vec<&str> = on.map(|worker| worker.name.as_str()).collect();
            // A machine that was asked for on one worker waits for that one, also
            // when it left the cluster.
            let asked = state.table::<AskedOn>().get(id);
            let waits = asked.is_some_and(|asked| !is_member(state, &asked.worker));
            let as_wanted = match known.wanted() {
                Phase::Running if waits => on.is_empty() && known.on.is_none(),
                Phase::Running => on == [known.on.as_deref().unwrap_or_default()],
                _ => on.is_empty() && known.on.is_none(),
            };
            if !as_wanted || (known.phase != known.wanted && !waits) {
                return wrong("a machine is not as it is wanted");
            }
            if known.protection.as_ref().is_some_and(|known| !known.safe) {
                return wrong("a protected machine is not safe");
            }
            for disk in disks_of(state, id) {
                let known = volume(state, &disk).expect("nobody removes a disk here");
                if known.lost.is_some() || known.held.as_deref() != on.first().copied() {
                    return wrong("a disk is not where its machine is");
                }
            }
        }
        for place in state.segments().iter() {
            let Some(Use::Held(held)) = &place.r#use else {
                continue;
            };
            let number = usize::try_from(place.at / PLACE).expect("a small pool");
            let holder = self.workers.iter().find(|worker| worker.name == held.by);
            let uses = |worker: &Worker| worker.parts().any(|part| part.place == Some(number));
            if !holder.is_some_and(uses) {
                return wrong(&format!("place {number} is held for nothing: {held:?}"));
            }
        }
        Ok(())
    }
}

impl Closed {
    fn told(&self) -> proto::recovered::Layer {
        let map = self.map.as_ref().and_then(|map| map.place);
        let places = self.found.iter().map(|(place, _)| *place).chain(map);
        proto::recovered::Layer {
            layer: self.layer.clone(),
            runs: places
                .map(|place| proto::PlaceRun {
                    on: String::from(POOL),
                    at: at(place),
                    length: 1,
                })
                .collect(),
        }
    }
}

/// Who has a disk, and where its machine is.
fn whose(state: &State, disk: &str) -> String {
    let Some(known) = volume(state, disk) else {
        return String::from("not there");
    };
    let has = match (&known.held, &known.open, &known.lost) {
        (Some(held), _, Some(_)) => format!("lost and held by {held}"),
        (Some(held), Some(open), None) if held == open => format!("open on {held}"),
        (Some(held), None, None) => format!("held by {held}"),
        (None, None, None) => String::from("nobody's"),
        (held, open, _) => format!("held by {held:?} and open on {open:?}"),
    };
    match machine_with(state, disk) {
        Some(id) => format!("{has}, of {id} on {:?}", place_of(state, &id)),
        None => format!("{has}, of no machine"),
    }
}

/// A change in a line.
fn in_short(change: &Change) -> String {
    let shown = format!("{change:?}");
    match change {
        Change::Reported(reported) => {
            let what = format!("{:?}", reported.reported);
            format!(
                "{} ({}, {}) says {what}",
                reported.by, reported.incarnation, reported.sequence
            )
        }
        _ => shown,
    }
}
