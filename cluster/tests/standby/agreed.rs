//! The agreed states of a small cluster, each made by the real rules: three
//! workers, one machine at level restart or continue, one or two disks.
//!
//! The walk meets the same few hundred states again and again, by many ways.
//! Each is kept once, under a number, with what a worker reads of it, and each
//! change is applied to it once.

use std::collections::HashMap;

use prost::encoding::decode_varint;
use virtax_cluster::apply::recover::{heard, takes};
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto;
use virtax_cluster::proto::change::Change;
use virtax_cluster::proto::recover::What;
use virtax_cluster::proto::reported::Reported;
use virtax_cluster::proto::segment::Use;
use virtax_cluster::state::runs::PLACE;
use virtax_cluster::state::{Machines, Members, State, Volumes, member_name};
use virtax_machine::proto::{self as model, Level, Phase};
use virtax_pair::witness::Named;
use virtax_pair::{Agreed as Said, Pair, Vouched};

pub const WORKERS: usize = 3;
const MACHINE: &str = "m";
const POOL: &str = "pool";
/// A disk that is made has a layer with nothing in it and a live one. Each
/// time it is closed it has one more.
const LAYERS_AT_FIRST: usize = 2;
/// The most disks the machine has.
const DISKS: usize = 2;

/// How far the log of each disk goes in a cut of the machine: how many writes
/// were sent to its live layer.
pub type Ends = [u8; DISKS];

pub fn name(worker: usize) -> String {
    format!("w{}", worker + 1)
}

fn number(name: &str) -> usize {
    (0..WORKERS)
        .find(|worker| self::name(*worker) == name)
        .expect("one of the workers")
}

fn disk_name(disk: usize) -> String {
    format!("d{disk}")
}

/// A change somebody proposes, as short as the walk tells them apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Step {
    Begins {
        worker: usize,
        run: u64,
    },
    StandBy {
        on: usize,
    },
    StandDown {
        generation: u64,
    },
    Stands {
        by: usize,
        generation: u64,
    },
    TakesOver {
        from: usize,
        on: usize,
        pair: Pair,
        /// The cut it goes on from, at level continue.
        at: Option<Ends>,
    },
    /// Somebody gives their word that the machine's worker is off, and with it
    /// the standby that stood for it when they looked, by its number.
    Word {
        from: usize,
        on: usize,
        standby: Option<(usize, u64)>,
    },
    /// A worker that lost its power and is back takes its disks from itself.
    FromItself,
    /// The worker that has a lost disk has read it and closes it.
    Closes {
        disk: usize,
    },
    /// The machine's worker has started it.
    Runs,
}

/// What a disk is, as a worker reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Disk {
    pub held: Option<usize>,
    /// The recovery it was lost with and is not closed under yet.
    pub lost: Option<String>,
    /// Where it is to be closed, when that is not at its end.
    pub closes_at: Option<usize>,
    /// How often it was closed: which of its live layers is the last one.
    pub layer: usize,
}

impl Disk {
    /// Whether whoever closes it does so at a cut that was another's: of the
    /// standby that took the machine over and was lost before it had closed it.
    pub fn closes_for_another(&self) -> bool {
        let is_its_own = |attempt: &String| attempt.starts_with(OVER);
        self.closes_at.is_some() && !self.lost.as_ref().is_some_and(is_its_own)
    }
}

/// What a worker reads of an agreed state.
#[derive(Clone, Debug)]
pub struct Facts {
    pub on: Option<usize>,
    pub runs: bool,
    /// How many standbys the machine was given, and the one it has.
    pub generation: u64,
    pub pair: Option<Pair>,
    /// Whether that one is to have the machine's memory as well.
    pub continues: bool,
    /// The worker that stands by, and whether it may take the machine over.
    pub standby: Option<(usize, bool)>,
    pub disks: Vec<Disk>,
}

impl Facts {
    /// What `worker` is the standby of.
    pub fn named(&self, worker: usize) -> Option<Named> {
        match (self.standby, self.pair) {
            (Some((node, stands)), Some(pair)) if node == worker => Some(Named {
                machine: String::from(MACHINE),
                pair,
                stands,
            }),
            _ => None,
        }
    }

    /// The standby that may take the machine over, and its number.
    pub fn stands(&self) -> Option<(usize, u64)> {
        let (node, stands) = self.standby?;
        stands.then_some((node, self.generation))
    }

    pub fn is_lost(&self) -> bool {
        self.disks.iter().any(|disk| disk.lost.is_some())
    }

    /// Whether the standby `pair` names has just taken the machine over.
    pub fn is_over(&self, pair: Pair) -> bool {
        let attempt = over(pair);
        self.disks
            .iter()
            .any(|disk| disk.lost.as_ref() == Some(&attempt))
    }

    /// What the machine's worker tells its gates, when it may have `vouched`.
    pub fn tells(&self, vouched: Vouched) -> Said {
        let stands = self.stands().is_some();
        match self.pair {
            None => Said::Alone {
                generation: self.generation,
            },
            Some(pair) => Said::Standby {
                pair,
                counts: vouched.counts(pair.generation, stands),
            },
        }
    }
}

/// How the name of a take-over by a standby begins.
const OVER: &str = "over-";

/// What the take-over by the standby `pair` names is called.
fn over(pair: Pair) -> String {
    format!("{OVER}{}", pair.generation)
}

pub struct Agreed {
    states: Vec<State>,
    facts: Vec<Facts>,
    numbers: HashMap<Vec<u8>, u32>,
    applied: HashMap<(u32, Step), Option<u32>>,
}

impl Agreed {
    /// The machine runs on the first worker at `level`, with `disks` disks, and
    /// each of its flushes waits. Every program is in its first run.
    pub fn new(disks: usize, runs: &[u64], level: Level) -> Self {
        let rules = match level {
            Level::Continue => virtax_cluster::rules::CONTINUE,
            _ => virtax_cluster::rules::STANDBY,
        };
        let mut state = State::default().with_rules(rules);
        for (worker, run) in runs.iter().enumerate() {
            done(&mut state, joins(&name(worker)));
            let began = began(worker, *run);
            done(&mut state, began);
        }
        for disk in 0..disks {
            let id = disk_name(disk);
            done(
                &mut state,
                Change::CreateDisk(proto::CreateDisk {
                    live: format!("{id}-0"),
                    base: format!("{id}-base"),
                    id: id.clone(),
                    size: 1 << 30,
                    ..Default::default()
                }),
            );
            done(
                &mut state,
                Change::Reported(proto::Reported {
                    reported: Some(Reported::Ready(proto::ReadyDisk {
                        disk: id,
                        size: 0,
                        says: None,
                    })),
                    ..Default::default()
                }),
            );
        }
        done(&mut state, creates(disks, level));
        let runs_there = runs_on(&state, 0);
        done(&mut state, runs_there);
        let wish = machine(&state).wish;
        let waits = says(
            &state,
            0,
            Reported::FlushesWait(proto::FlushesWait {
                machine: String::from(MACHINE),
                wish,
            }),
        );
        done(&mut state, waits);
        for disk in 0..disks {
            grant(&mut state, 0, &format!("{}-0", disk_name(disk)));
        }
        let mut agreed = Self {
            states: Vec::new(),
            facts: Vec::new(),
            numbers: HashMap::new(),
            applied: HashMap::new(),
        };
        agreed.keeps(state);
        agreed
    }

    pub fn facts(&self, state: u32) -> &Facts {
        &self.facts[state as usize]
    }

    pub fn many(&self) -> usize {
        self.states.len()
    }

    /// The number of `state`. How far each worker has reported is left out of
    /// it: here every word may come at any time, whatever came before.
    fn keeps(&mut self, state: State) -> u32 {
        let bytes = without_reports(&state.encode_to_vec());
        if let Some(number) = self.numbers.get(&bytes) {
            return *number;
        }
        let state = State::decode(bytes.as_slice()).expect("it decodes");
        let number = u32::try_from(self.states.len()).expect("few states");
        self.facts.push(facts(&state));
        self.states.push(state);
        self.numbers.insert(bytes, number);
        number
    }

    /// The state after `step`; none when it is refused or changes nothing.
    pub fn after(&mut self, state: u32, step: Step) -> Option<u32> {
        if let Some(known) = self.applied.get(&(state, step)) {
            return *known;
        }
        let mut next = self.states[state as usize].clone();
        let went = apply(&mut next, step);
        let after = went
            .then(|| self.keeps(next))
            .filter(|after| *after != state);
        self.applied.insert((state, step), after);
        after
    }
}

/// The number of the field of an encoded state that says how far each worker
/// has reported.
const REPORTED: u64 = 29;

/// `state` as it is encoded, without that field.
fn without_reports(state: &[u8]) -> Vec<u8> {
    let mut rest = state;
    let mut kept = Vec::with_capacity(state.len());
    while !rest.is_empty() {
        let field = rest;
        let key = decode_varint(&mut rest).expect("the key of a field");
        let length = match key & 7 {
            0 => decode_varint(&mut rest).map(|_| 0),
            2 => decode_varint(&mut rest),
            other => panic!("a field of wire type {other}"),
        };
        let length = usize::try_from(length.expect("a whole field")).expect("a short field");
        rest = &rest[length..];
        if key >> 3 != REPORTED {
            kept.extend(&field[..field.len() - rest.len()]);
        }
    }
    kept
}

/// Every kind of word about a standby that has ended is refused, or changes
/// nothing, in every state the walk meets: so the walk need not keep those
/// that are still on their way when one ends.
pub fn late_words(facts: &Facts, runs: &[u64]) -> Vec<Step> {
    let newest = facts.generation;
    let ended = match facts.pair {
        Some(_) => 1..newest,
        None => 1..newest + 1,
    };
    let mut words = Vec::new();
    for generation in ended {
        words.push(Step::StandDown { generation });
        for by in 0..WORKERS {
            words.push(Step::Stands { by, generation });
            for from in 0..WORKERS {
                for run in runs {
                    let pair = Pair {
                        generation,
                        run: *run,
                    };
                    words.extend([None, Some([1; DISKS])].map(|at| Step::TakesOver {
                        from,
                        on: by,
                        pair,
                        at,
                    }));
                }
            }
        }
    }
    words
}

/// Whether `step` went through.
fn apply(state: &mut State, step: Step) -> bool {
    let on = machine(state).on.clone();
    let recover = |state: &State, from: usize, to: usize, attempt: String| {
        let what = What::Machine(String::from(MACHINE));
        let from = name(from);
        proto::Recover {
            taken: takes(state, &from, &what),
            heard: heard(state, &from),
            from,
            on: name(to),
            attempt,
            what: Some(what),
            ..Default::default()
        }
    };
    let change = match step {
        Step::Begins { worker, run } => began(worker, run),
        Step::StandBy { on } => Change::StandBy(proto::StandBy {
            machine: String::from(MACHINE),
            node: name(on),
        }),
        Step::StandDown { generation } => Change::StandDown(proto::StandDown {
            machine: String::from(MACHINE),
            generation,
        }),
        Step::Stands { by, generation } => says(
            state,
            by,
            Reported::Stands(proto::Stands {
                machine: String::from(MACHINE),
                generation,
            }),
        ),
        Step::TakesOver { from, on, pair, at } => Change::Recover(proto::Recover {
            from: name(from),
            on: name(on),
            attempt: over(pair),
            at: at.map(|ends| cut_at(state, ends)).unwrap_or_default(),
            what: Some(What::Machine(String::from(MACHINE))),
            over: Some(proto::Over {
                generation: pair.generation,
                run: pair.run,
            }),
            ..Default::default()
        }),
        Step::Word { from, on, standby } => {
            let attempt = format!("word-{}-{}-{}", length(state), name(from), name(on));
            Change::Recover(proto::Recover {
                standby: standby.map(|(node, generation)| proto::JudgedWith {
                    generation,
                    heard: heard(state, &name(node)),
                }),
                ..recover(state, from, on, attempt)
            })
        }
        Step::FromItself => {
            let Some(on) = &on else { return false };
            let itself = number(on);
            let attempt = format!("itself-{}", length(state));
            Change::Recover(recover(state, itself, itself, attempt))
        }
        Step::Closes { disk } => return closes(state, disk),
        Step::Runs => {
            let Some(on) = &on else { return false };
            runs_on(state, number(on))
        }
    };
    applied(state, change)
}

fn applied(state: &mut State, change: Change) -> bool {
    let outcome = apply_to(
        state,
        proto::Change {
            change: Some(change),
        },
    );
    matches!(outcome, Outcome::Done(_))
}

fn done(state: &mut State, change: Change) {
    let shown = format!("{change:?}");
    assert!(applied(state, change), "refused: {shown}");
}

fn says(state: &State, by: usize, reported: Reported) -> Change {
    let by = name(by);
    let sequence = heard(state, &by).map_or(0, |heard| heard.sequence) + 1;
    Change::Reported(proto::Reported {
        reported: Some(reported),
        by,
        incarnation: 1,
        sequence,
        made_of: None,
    })
}

fn joins(name: &str) -> Change {
    Change::Join(proto::JoinNode {
        name: String::from(name),
        at: format!("{name}:1"),
        kind: proto::NodeKind::Worker as i32,
        applies: Some(virtax_cluster::APPLIES),
        has: Some(model::Has {
            architecture: model::Architecture::X8664 as i32,
            interrupt_controllers: Vec::new(),
        }),
    })
}

fn began(worker: usize, run: u64) -> Change {
    Change::Reported(proto::Reported {
        reported: Some(Reported::Began(proto::Began {
            node: name(worker),
            run,
        })),
        ..Default::default()
    })
}

fn creates(disks: usize, level: Level) -> Change {
    let block = |disk: usize| proto::NewDevice {
        kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
            name: disk_name(disk),
            disk: disk_name(disk),
            mount_at: None,
        })),
    };
    Change::CreateProtected(proto::CreateProtected {
        machine: Some(proto::CreateMachine {
            id: String::from(MACHINE),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: disk_name(0),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: (1..disks).map(block).collect(),
            on: name(0),
        }),
        level: level.into(),
    })
}

fn runs_on(state: &State, worker: usize) -> Change {
    says(
        state,
        worker,
        Reported::Transition(proto::Transition {
            machine: String::from(MACHINE),
            to: Phase::Running as i32,
            on: name(worker),
        }),
    )
}

fn machine(state: &State) -> &proto::Placed {
    state
        .table::<Machines>()
        .get(&String::from(MACHINE))
        .expect("the machine")
}

fn volume(state: &State, disk: usize) -> &proto::Volume {
    state
        .table::<Volumes>()
        .get(&disk_name(disk))
        .expect("the volume")
}

/// How many layers the first disk has: each time a disk is closed it has one
/// more, so what is named after it is named once.
fn length(state: &State) -> usize {
    volume(state, 0).chain.len()
}

fn disk_layer(layer: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(layer))),
    }
}

/// `ends` as a take-over names them: for the live layer of each disk.
fn cut_at(state: &State, ends: Ends) -> Vec<proto::LogAt> {
    let volumes = (0..).map_while(|disk| state.table::<Volumes>().get(&disk_name(disk)));
    volumes
        .zip(ends)
        .map(|(volume, end)| proto::LogAt {
            layer: volume.chain.last().expect("a live layer").layer.clone(),
            end: end.into(),
            sequence: u64::from(end) + 1,
        })
        .collect()
}

/// One more place of the pool for `layer`, for `by` to write to.
fn grant(state: &mut State, by: usize, layer: &str) {
    let at = state.segments().len() * PLACE;
    done(
        state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Granted(proto::reported::Granted {
                granted: Some(proto::Segment {
                    on: String::from(POOL),
                    at,
                    r#use: None,
                }),
                to: Some(disk_layer(layer)),
                by: name(by),
                also: Vec::new(),
                runs: Vec::new(),
            })),
            ..Default::default()
        }),
    );
}

/// The worker that has the lost disk writes the map of what it read of each
/// layer to a fresh place, says what each is made of, and is given a place for
/// the new live layer.
fn closes(state: &mut State, disk: usize) -> bool {
    let volume = volume(state, disk).clone();
    let (Some(lost), Some(by)) = (volume.lost, volume.held) else {
        return false;
    };
    let by = number(&by);
    let mut layers = Vec::new();
    for layer in &lost.layers {
        let named = disk_layer(&layer.layer);
        if state.segments().held_by(&layer.by, &named).next().is_some() {
            grant(state, by, &layer.layer);
        }
        let runs = state
            .segments()
            .on_layer(&named)
            .filter(|(_, place)| match &place.r#use {
                Some(Use::Held(held)) => held.by == layer.by || held.by == name(by),
                Some(Use::Sealed(_)) => true,
                Some(Use::Free(_)) | None => false,
            })
            .map(|(_, place)| proto::PlaceRun {
                on: String::from(POOL),
                at: place.at,
                length: 1,
            })
            .collect();
        layers.push(proto::recovered::Layer {
            layer: layer.layer.clone(),
            runs,
        });
    }
    let live = format!("{}-{}", disk_name(disk), volume.chain.len());
    let word = Reported::Recovered(proto::Recovered {
        volume: disk_name(disk),
        attempt: lost.attempt,
        layers,
        live: live.clone(),
    });
    let word = says(state, by, word);
    if !applied(state, word) {
        return false;
    }
    grant(state, by, &live);
    true
}

/// Where the live layer of `volume` is to be closed, when that is not at its end.
fn closes_at(volume: &proto::Volume) -> Option<usize> {
    let live = volume.chain.last()?;
    let mut lost = volume.lost.as_ref()?.layers.iter();
    let at = lost.find(|lost| lost.layer == live.layer)?.at?;
    assert_eq!(at.sequence, at.end + 1, "it is as it was named");
    Some(usize::try_from(at.end).expect("few writes"))
}

fn facts(state: &State) -> Facts {
    let machine = machine(state);
    let on = machine.on.as_deref().map(number);
    let disks = (0..)
        .map_while(|disk| state.table::<Volumes>().get(&disk_name(disk)))
        .map(|volume| Disk {
            held: volume.held.as_deref().map(number),
            lost: volume.lost.as_ref().map(|lost| lost.attempt.clone()),
            closes_at: closes_at(volume),
            layer: volume.chain.len() - LAYERS_AT_FIRST,
        })
        .collect();
    Facts {
        on,
        runs: machine.phase() == Phase::Running,
        generation: machine.generation,
        pair: machine.standby.as_ref().map(|standby| Pair {
            generation: standby.generation,
            run: standby.run,
        }),
        continues: machine
            .standby
            .as_ref()
            .is_some_and(|standby| standby.continues.is_some()),
        standby: machine
            .standby
            .as_ref()
            .map(|standby| (number(&standby.node), standby.stands)),
        disks,
    }
}

/// The run of each worker's program the state has.
pub fn runs(agreed: &Agreed, state: u32) -> Vec<Option<u64>> {
    let members = agreed.states[state as usize].table::<Members>();
    let mut runs = vec![None; WORKERS];
    for member in members.in_order() {
        if let Some(name) = member_name(member) {
            runs[number(name)] = member.run;
        }
    }
    runs
}
