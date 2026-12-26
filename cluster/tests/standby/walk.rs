//! Every order in which a machine's worker, its standby, a third worker, the
//! pool, the network between them and an operator can do what they do.
//!
//! The rules of the two workers are the real ones ([`virtax_pair`]), and so
//! are the cluster's (`agreed.rs`). What is a model here is small: a guest
//! that writes and flushes, and a pool that has each write some time after it
//! was sent.
//!
//! Three things keep the walk short and leave nothing out:
//!
//! - A datagram once sent may arrive at any time, or never. So a question is
//!   sent, answered and its yes delivered as early as each can be: what may
//!   leave with a yes still may leave later, or not at all. Only the first yes
//!   of a standby arrives when it arrives, as it shuts the gate.
//! - A change once proposed may be agreed at any time, or never. One about a
//!   standby that has ended is not kept: in each agreed state all of those
//!   are tried ([`super::agreed::late_words`]).
//! - What a worker does by an old copy of the agreed state, it does by a copy
//!   that only ever goes forward.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};

use virtax_pair::{Gate, Pair, Passage, Question, Ticket, Vouched, Witness};

use crate::agreed::{Agreed, Disk, Facts, Step, WORKERS, late_words, runs};

const MACHINE: &str = "m";

/// How far the walk goes.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub disks: usize,
    /// How many writes the guest makes in all.
    pub writes: usize,
    /// How many standbys the machine is given.
    pub standbys: u64,
    /// How often the machine goes to another worker, or back to its own.
    pub moves: usize,
    pub power_cuts: u8,
    /// How often a worker's program starts again while its server runs on.
    pub programs: u8,
    /// How often a storage server does.
    pub storages: u8,
}

/// A rule that is broken on purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broken {
    Nothing,
    /// A flush does not wait for the pool, as on a machine without a level.
    FlushesAtOnce,
    /// A flush asks for its yes before the pool has the write.
    AsksTooEarly,
    /// The machine's worker opens its gates when it hears nothing.
    OpensByItself,
    /// A storage server that starts again lets everything pass until it is
    /// told of the standby.
    ForgetsTheGate,
    /// A storage server that starts again shuts its gates only for a standby
    /// that counts by its worker's copy of the agreed state, though the worker
    /// has told the cluster so by now.
    ForgetsItsWord,
    /// A worker's program that starts again takes the standby it finds for a
    /// new one, though its last run may have told the cluster that it counts.
    TakesItForNew,
    /// A yes to an earlier run of the storage server counts as one to this.
    AnyAsker,
    /// The machine's worker says that it waits for its standby before it does.
    StandsTooEarly,
    /// The standby says yes after it has begun to take the machine over.
    YesAfterAll,
    /// A worker's program that starts again goes by the number it had.
    SameRun,
    /// The standby reads the disks before the cluster agreed that it takes the
    /// machine over.
    ReadsTooEarly,
    /// The operator is wrong about both workers.
    WrongAboutBoth,
    /// The operator's word names the standby the machine has when the cluster
    /// hears it, and not the one it had when they looked.
    NamesItTooLate,
    /// A worker's program that starts again goes by an old copy of the agreed
    /// state.
    OldCopy,
}

/// A write of the guest: by which start of the machine, and which one of all.
type Write = (u8, u8);

/// What the pool has of a disk.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
struct Pool {
    /// What each closed layer holds.
    closed: Vec<Vec<Write>>,
    /// What was sent for the live layer, in order, and how much of it landed.
    sent: Vec<Write>,
    landed: usize,
    /// Whether each live layer it ever had was opened: whoever did may have
    /// written to it.
    opened: Vec<bool>,
    /// Who has read the lost layer, up to where.
    read: Option<(usize, usize)>,
}

/// What the machine's worker has in memory of it: the guest, and the storage
/// server with a gate for each disk.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Machine {
    start: u8,
    history: Vec<Write>,
    flushed: usize,
    ticket: Option<Ticket>,
    gates: Vec<Gate>,
    /// The number the storage server drew for its gates.
    asker: u8,
    /// Whether the storage server was told of the standby since it started.
    told: bool,
    /// The live layer of each disk it writes to, by its number.
    layers: Vec<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Worker {
    has_power: bool,
    run: u64,
    /// Which of the kept agreed states its copy is; none while its program
    /// has not caught up since it started.
    copy: Option<usize>,
    witness: Witness,
    /// What it may have told the cluster of the standby of its machine.
    vouched: Vouched,
    machine: Option<Machine>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Asked {
    asker: u8,
    gate: usize,
    question: Question,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    /// The agreed states from the oldest a worker goes by to the newest.
    agreed: Vec<u32>,
    pools: Vec<Pool>,
    workers: Vec<Worker>,
    /// What was proposed and may still be agreed.
    proposed: BTreeSet<Step>,
    asked: BTreeSet<Asked>,
    said_yes: BTreeSet<Asked>,
    /// The longest history anybody outside has seen the machine answer for.
    seen: Vec<Write>,
    starts: u8,
    moves: usize,
    power_cuts: u8,
    programs: u8,
    storages: u8,
}

/// What came of a walk.
#[derive(Debug)]
pub struct Walked {
    pub worlds: usize,
    pub states: usize,
    /// How often each thing worth a walk was met.
    pub met: HashMap<&'static str, usize>,
    /// What went wrong, and every step up to it.
    pub wrong: Option<(String, Vec<String>)>,
    /// Whether every order was gone through.
    pub whole: bool,
}

pub struct Walk {
    bounds: Bounds,
    broken: Broken,
    agreed: Agreed,
    /// The runs a program may be in, for the late words.
    all_runs: Vec<u64>,
    checked: usize,
}

type Next = (String, Result<World, String>);

fn digest(world: &World) -> u128 {
    let mut halves = [0_u64; 2];
    for (salt, half) in halves.iter_mut().enumerate() {
        let mut hasher = std::hash::DefaultHasher::new();
        salt.hash(&mut hasher);
        world.hash(&mut hasher);
        *half = hasher.finish();
    }
    u128::from(halves[0]) << 64 | u128::from(halves[1])
}

impl Walk {
    pub fn new(bounds: Bounds, broken: Broken) -> Self {
        let first: Vec<u64> = (1..=WORKERS as u64).collect();
        let more = u64::from(bounds.power_cuts + bounds.programs);
        Self {
            bounds,
            broken,
            agreed: Agreed::new(bounds.disks, &first),
            all_runs: (1..=WORKERS as u64 + more).collect(),
            checked: 0,
        }
    }

    /// Goes through every order within the bounds, or through the first `most`
    /// worlds of them, breadth first: what goes wrong is told by the shortest
    /// way to it.
    pub fn goes(mut self, most: usize) -> Walked {
        let first = self.first();
        let mut known = HashSet::from([digest(&first)]);
        let mut came: Vec<(u32, u16)> = vec![(0, 0)];
        let mut at_once = vec![(0_u32, first)];
        let mut met = HashMap::new();
        let mut wrong = None;
        'walk: while !at_once.is_empty() {
            let mut next = Vec::new();
            for (number, world) in at_once {
                self.meets(&world, &mut met);
                if let Err(what) = self.late_words_change_nothing() {
                    wrong = Some((what, number, None));
                    break 'walk;
                }
                for (which, (_, after)) in self.steps(&world).into_iter().enumerate() {
                    let which = u16::try_from(which).expect("few steps");
                    let after = match after {
                        Ok(after) => after,
                        Err(what) => {
                            wrong = Some((what, number, Some(which)));
                            break 'walk;
                        }
                    };
                    if known.insert(digest(&after)) {
                        let fresh = u32::try_from(came.len()).expect("not that many worlds");
                        came.push((number, which));
                        next.push((fresh, after));
                    }
                }
                if came.len() > most {
                    return self.walked(&came, met, None, false);
                }
            }
            at_once = next;
        }
        self.walked(&came, met, wrong, true)
    }

    fn walked(
        mut self,
        came: &[(u32, u16)],
        met: HashMap<&'static str, usize>,
        wrong: Option<(String, u32, Option<u16>)>,
        whole: bool,
    ) -> Walked {
        let wrong = wrong.map(|(what, number, last)| {
            let told = self.way(came, number, last);
            (what, told)
        });
        Walked {
            worlds: came.len(),
            states: self.agreed.many(),
            met,
            wrong,
            whole,
        }
    }

    /// The steps from the first world to number `number`, and one more.
    fn way(&mut self, came: &[(u32, u16)], number: u32, last: Option<u16>) -> Vec<String> {
        let mut steps: Vec<u16> = last.into_iter().collect();
        let mut at = number;
        while at != 0 {
            let (before, which) = came[at as usize];
            steps.push(which);
            at = before;
        }
        let mut world = self.first();
        let mut told = Vec::new();
        for which in steps.into_iter().rev() {
            let (what, after) = self.steps(&world).swap_remove(usize::from(which));
            told.push(what);
            match after {
                Ok(after) => world = after,
                Err(_) => break,
            }
        }
        told
    }

    fn first(&self) -> World {
        let facts = self.agreed.facts(0).clone();
        let workers = (0..WORKERS)
            .map(|worker| Worker {
                has_power: true,
                run: worker as u64 + 1,
                copy: Some(0),
                witness: Witness::new(worker as u64 + 1),
                vouched: Vouched::default(),
                machine: (worker == 0).then(|| self.started(0, &facts, Vouched::default(), &[])),
            })
            .collect();
        World {
            agreed: vec![0],
            pools: vec![
                Pool {
                    opened: vec![true],
                    ..Pool::default()
                };
                self.bounds.disks
            ],
            workers,
            proposed: BTreeSet::new(),
            asked: BTreeSet::new(),
            said_yes: BTreeSet::new(),
            seen: Vec::new(),
            starts: 1,
            moves: 0,
            power_cuts: 0,
            programs: 0,
            storages: 0,
        }
    }

    fn started(&self, start: u8, facts: &Facts, vouched: Vouched, has: &[Write]) -> Machine {
        let mut machine = Machine {
            start,
            history: has.to_vec(),
            flushed: has.len(),
            ticket: None,
            gates: vec![Gate::new(); self.bounds.disks],
            asker: 0,
            told: false,
            layers: facts.disks.iter().map(|disk| disk.layer).collect(),
        };
        self.tells(&mut machine, facts, vouched);
        machine
    }

    /// The worker tells the gates of its machine what its copy says.
    fn tells(&self, machine: &mut Machine, facts: &Facts, vouched: Vouched) {
        let vouched = match self.broken {
            Broken::ForgetsItsWord => Vouched::default(),
            _ => vouched,
        };
        for gate in &mut machine.gates {
            gate.agreed(facts.tells(vouched));
        }
        machine.told = true;
    }

    /// In every agreed state that is new, each word about a standby that has
    /// ended changes nothing.
    fn late_words_change_nothing(&mut self) -> Result<(), String> {
        while self.checked < self.agreed.many() {
            let state = u32::try_from(self.checked).expect("few states");
            self.checked += 1;
            for word in late_words(self.agreed.facts(state), &self.all_runs) {
                if self.agreed.after(state, word).is_some() {
                    return Err(format!("{word:?} changes a state it comes too late for"));
                }
            }
        }
        Ok(())
    }

    fn meets(&self, world: &World, met: &mut HashMap<&'static str, usize>) {
        let facts = self.agreed.facts(world.newest());
        let on = facts.on;
        let is_off = |worker: usize| !world.workers[worker].has_power;
        let answers = |worker: usize, start: u8| {
            world.workers[worker]
                .machine
                .as_ref()
                .is_some_and(|machine| {
                    machine.start == start
                        && world.seen.last().is_some_and(|write| write.0 == start)
                })
        };
        let last = world.starts - 1;
        let mut sees = |what, is: bool| *met.entry(what).or_default() += usize::from(is);
        sees(
            "the standby has the machine, and answered a write",
            last > 0 && on.is_some_and(|on| on != 0 && answers(on, last)),
        );
        sees(
            "both workers of a pair are off",
            on.is_some_and(is_off)
                && facts
                    .standby
                    .is_some_and(|(node, stands)| stands && is_off(node)),
        );
        sees(
            "the first worker is the standby of the one that took over",
            facts.standby.is_some_and(|(node, _)| node == 0),
        );
        sees(
            "the first worker runs on, while the machine is another's",
            world.workers[0].machine.is_some() && on.is_some_and(|on| on != 0),
        );
        sees(
            "a write lands in a layer that is lost",
            facts.is_lost() && world.pools.iter().any(|pool| pool.landed < pool.sent.len()),
        );
        sees("a third start of the machine", world.starts > 2);
    }
}

impl Machine {
    /// The standby all its gates are shut for, once each has had a yes.
    fn stands(&self) -> Option<Pair> {
        let first = self.gates.first()?.stands()?;
        self.gates
            .iter()
            .all(|gate| gate.stands() == Some(first))
            .then_some(first)
    }
}

impl World {
    fn newest(&self) -> u32 {
        *self.agreed.last().expect("there is always one")
    }
}

/// The steps from a world, each with what it is in words.
struct Steps<'w> {
    from: &'w World,
    next: Vec<Next>,
}

impl Steps<'_> {
    fn add(
        &mut self,
        what: impl Into<String>,
        does: impl FnOnce(&mut World) -> Result<(), String>,
    ) {
        let mut world = self.from.clone();
        let went = does(&mut world).map(|()| world);
        self.next.push((what.into(), went));
    }
}

impl Walk {
    fn steps(&mut self, world: &World) -> Vec<Next> {
        let mut steps = Steps {
            from: world,
            next: Vec::new(),
        };
        let newest = self.agreed.facts(world.newest()).clone();
        self.the_pool(&mut steps);
        for worker in 0..WORKERS {
            self.power_and_programs(&mut steps, worker);
            Self::first_yes(&mut steps, worker);
            self.the_guest(&mut steps, worker);
            self.the_worker(&mut steps, worker, &newest);
        }
        self.the_cluster(&mut steps, &newest);
        let mut next = steps.next;
        for (_, after) in &mut next {
            if let Ok(after) = after {
                self.settles(after);
            }
        }
        next
    }

    /// A write that was sent lands: whatever became of who sent it.
    fn the_pool(&self, steps: &mut Steps) {
        for disk in 0..self.bounds.disks {
            let pool = &steps.from.pools[disk];
            if pool.landed < pool.sent.len() {
                steps.add(format!("a write lands on d{disk}"), |world| {
                    world.pools[disk].landed += 1;
                    Ok(())
                });
            }
        }
    }

    fn power_and_programs(&self, steps: &mut Steps, index: usize) {
        let world = steps.from;
        let name = crate::agreed::name(index);
        let again = |world: &World| match self.broken {
            Broken::SameRun => world.workers[index].run,
            _ => WORKERS as u64 + u64::from(world.power_cuts + world.programs),
        };
        if !world.workers[index].has_power {
            steps.add(format!("{name} has power again"), |world| {
                world.workers[index].has_power = true;
                Ok(())
            });
            return;
        }
        if world.power_cuts < self.bounds.power_cuts {
            steps.add(format!("{name} loses its power"), |world| {
                world.power_cuts += 1;
                let run = again(world);
                world.workers[index] = Worker {
                    has_power: false,
                    run,
                    copy: None,
                    witness: Witness::new(run),
                    vouched: Vouched::default(),
                    machine: None,
                };
                world.forgets_what_it_read(index);
                Ok(())
            });
        }
        if world.programs < self.bounds.programs {
            steps.add(format!("the program of {name} starts again"), |world| {
                world.programs += 1;
                let run = again(world);
                let worker = &mut world.workers[index];
                worker.run = run;
                worker.witness = Witness::new(run);
                worker.vouched = Vouched::default();
                worker.copy = None;
                world.forgets_what_it_read(index);
                Ok(())
            });
        }
        if world.storages < self.bounds.storages && world.workers[index].machine.is_some() {
            steps.add(
                format!("the storage server of {name} starts again"),
                |world| {
                    world.storages += 1;
                    let asker = match self.broken {
                        Broken::AnyAsker => 0,
                        _ => world.storages,
                    };
                    let worker = &mut world.workers[index];
                    let copy = worker.copy.map(|copy| world.agreed[copy]);
                    let machine = worker.machine.as_mut().expect("it runs");
                    machine.gates = vec![Gate::new(); self.bounds.disks];
                    machine.asker = asker;
                    machine.ticket = None;
                    machine.told = false;
                    if self.broken == Broken::ForgetsTheGate {
                        machine.told = true;
                    } else if let Some(copy) = copy {
                        self.tells(machine, self.agreed.facts(copy), worker.vouched);
                    }
                    Ok(())
                },
            );
        }
    }

    /// A gate that is open yet hears its standby's first yes, and shuts.
    fn first_yes(steps: &mut Steps, index: usize) {
        let world = steps.from;
        let Some(machine) = &world.workers[index].machine else {
            return;
        };
        for yes in &world.said_yes {
            let disk = yes.gate;
            let mut gate = machine.gates[disk].clone();
            if yes.asker != machine.asker || gate.shut_for().is_some() {
                continue;
            }
            gate.yes(yes.question);
            if gate.shut_for().is_some() {
                let name = crate::agreed::name(index);
                steps.add(
                    format!("the first yes for d{disk} reaches {name}"),
                    |world| {
                        let machine = world.workers[index].machine.as_mut().expect("it runs");
                        machine.gates[disk] = gate;
                        Ok(())
                    },
                );
            }
        }
    }

    /// The guest writes to one disk after the other. On a machine with more
    /// than one it writes to the next only once the last write was flushed.
    fn the_guest(&self, steps: &mut Steps, index: usize) {
        let Some(machine) = &steps.from.workers[index].machine else {
            return;
        };
        let name = crate::agreed::name(index);
        let disks = self.bounds.disks;
        let all_flushed = machine.flushed == machine.history.len();
        if machine.history.len() < self.bounds.writes && (disks == 1 || all_flushed) {
            steps.add(format!("the guest on {name} writes"), |world| {
                let machine = world.workers[index].machine.as_mut().expect("it runs");
                let number = machine.history.len();
                let disk = number % disks;
                let write = (machine.start, u8::try_from(number).expect("few writes"));
                machine.history.push(write);
                if self.broken == Broken::AsksTooEarly {
                    machine.ticket = machine.gates[disk].comes();
                }
                if machine.layers[disk] == world.pools[disk].closed.len() {
                    world.pools[disk].sent.push(write);
                }
                Ok(())
            });
        }
        if all_flushed || !machine.told {
            return;
        }
        let disk = machine.flushed % disks;
        // What is sent for a layer that another worker has closed lands too,
        // where nobody reads it: its writer sees no difference.
        let pool = &steps.from.pools[disk];
        let is_its_own = machine.layers[disk] == pool.closed.len();
        let is_there =
            !is_its_own || pool.sent[..pool.landed].contains(&machine.history[machine.flushed]);
        if !is_there && self.broken != Broken::FlushesAtOnce {
            return;
        }
        let goes = |world: &mut World| {
            let machine = world.workers[index].machine.as_mut().expect("it runs");
            machine.ticket = None;
            machine.flushed += 1;
            let answered = machine.history[..machine.flushed].to_vec();
            world.is_seen(answered)
        };
        match machine.ticket {
            None => steps.add(format!("the flush on {name} is ready"), |world| {
                let machine = world.workers[index].machine.as_mut().expect("it runs");
                match machine.gates[disk].comes() {
                    None => goes(world),
                    Some(ticket) => {
                        machine.ticket = Some(ticket);
                        Ok(())
                    }
                }
            }),
            Some(ticket) => match machine.gates[disk].passes(ticket) {
                Passage::Goes => steps.add(format!("the flush on {name} is answered"), goes),
                Passage::Waits => {}
                Passage::Again => steps.add(format!("the flush on {name} asks anew"), |world| {
                    let machine = world.workers[index].machine.as_mut().expect("it runs");
                    machine.ticket = None;
                    Ok(())
                }),
            },
        }
    }

    /// What a worker's program does by its copy of the agreed state.
    fn the_worker(&mut self, steps: &mut Steps, index: usize, newest: &Facts) {
        let world = steps.from;
        let me = &world.workers[index];
        let name = crate::agreed::name(index);
        if !me.has_power {
            return;
        }
        let last = world.agreed.len() - 1;
        let Some(copy) = me.copy else {
            // The first thing a program says is its run. It goes by no copy
            // of the agreed state that does not have it.
            let began = Step::Begins {
                worker: index,
                run: me.run,
            };
            let knows = runs(&self.agreed, world.newest())[index] == Some(me.run);
            let after = match knows {
                true => None,
                false => self.agreed.after(world.newest(), began),
            };
            steps.add(format!("the program of {name} catches up"), |world| {
                world.agreed.extend(after);
                world.speaks(index);
                let last = world.agreed.len() - 1;
                self.looks(world, index, last);
                Ok(())
            });
            if self.broken == Broken::OldCopy && last > 0 {
                steps.add(
                    format!("the program of {name} goes by an old copy"),
                    |world| {
                        self.looks(world, index, 0);
                        Ok(())
                    },
                );
            }
            return;
        };
        if copy < last {
            steps.add(format!("{name} hears what was agreed next"), |world| {
                self.looks(world, index, copy + 1);
                Ok(())
            });
        }
        let mine = self.agreed.facts(world.agreed[copy]).clone();
        if self.broken == Broken::OpensByItself && me.machine.is_some() {
            steps.add(format!("{name} opens its gates by itself"), |world| {
                let machine = world.workers[index].machine.as_mut().expect("it runs");
                machine.gates = vec![Gate::new(); self.bounds.disks];
                machine.ticket = None;
                Ok(())
            });
        }
        for (machine, may) in me.witness.machines() {
            if !may {
                continue;
            }
            assert_eq!(machine, MACHINE);
            let from = mine.on.expect("a machine with a standby is on a worker");
            steps.add(format!("{name} begins to take the machine over"), |world| {
                let witness = &mut world.workers[index].witness;
                let pair = match self.broken {
                    Broken::YesAfterAll => witness.clone().takes_over(MACHINE),
                    _ => witness.takes_over(MACHINE),
                };
                world.proposed.insert(Step::TakesOver {
                    from,
                    on: index,
                    pair: pair.expect("it may"),
                });
                Ok(())
            });
        }
        self.disks_of(steps, index, &mine, newest);
    }

    /// Reads what is lost, closes it, and starts the machine from it.
    fn disks_of(&mut self, steps: &mut Steps, index: usize, mine: &Facts, newest: &Facts) {
        let world = steps.from;
        let name = crate::agreed::name(index);
        for (disk, its) in mine.disks.iter().enumerate() {
            let is_lost_to_it = its.lost.is_some() && its.held == Some(index);
            let too_early = self.broken == Broken::ReadsTooEarly
                && its.lost.is_none()
                && mine.standby == Some((index, true));
            let pool = &world.pools[disk];
            let still = its.lost == newest.disks[disk].lost && newest.disks[disk].held == its.held;
            if (is_lost_to_it || too_early) && still && pool.read.is_none_or(|(by, _)| by != index)
            {
                steps.add(format!("{name} reads d{disk}"), |world| {
                    let pool = &mut world.pools[disk];
                    pool.read = Some((index, pool.landed));
                    Ok(())
                });
            }
            let Some((by, read)) = pool.read else {
                continue;
            };
            if by != index || !is_lost_to_it || !still {
                continue;
            }
            let closed = self.agreed.after(world.newest(), Step::Closes { disk });
            let closed = closed.expect("the worker that has a lost disk closes it");
            steps.add(format!("{name} closes d{disk}"), |world| {
                world.agreed.push(closed);
                world.speaks(index);
                let pool = &mut world.pools[disk];
                let has = pool.sent[..read].to_vec();
                pool.closed.push(has);
                pool.sent.clear();
                pool.landed = 0;
                pool.opened.push(false);
                pool.read = None;
                Ok(())
            });
        }
        let all_its_own = mine
            .disks
            .iter()
            .all(|disk| disk.held == Some(index) && disk.lost.is_none());
        if mine.on != Some(index) || !all_its_own || world.workers[index].machine.is_some() {
            return;
        }
        let was_opened = |(disk, pool): (&Disk, &Pool)| pool.opened[disk.layer];
        if mine.disks.iter().zip(&world.pools).any(was_opened) {
            let after = match world.moves < self.bounds.moves && newest.on == Some(index) {
                true => self.agreed.after(world.newest(), Step::FromItself),
                false => None,
            };
            if let Some(after) = after {
                steps.add(format!("{name} takes its disks from itself"), |world| {
                    world.agreed.push(after);
                    world.moves += 1;
                    Ok(())
                });
            }
            return;
        }
        let after = match newest.on == Some(index) && !newest.runs {
            true => self.agreed.after(world.newest(), Step::Runs),
            false => None,
        };
        steps.add(format!("{name} starts the machine"), |world| {
            let has = world.reads_all(mine)?;
            if !has.starts_with(&world.seen) {
                return Err(format!(
                    "an answered write is lost: {:?} was answered for, and {name} starts from {has:?}",
                    world.seen
                ));
            }
            let vouched = world.workers[index].vouched;
            let machine = self.started(world.starts, mine, vouched, &has);
            world.starts += 1;
            world.workers[index].machine = Some(machine);
            for (pool, disk) in world.pools.iter_mut().zip(&mine.disks) {
                pool.opened[disk.layer] = true;
            }

            if after.is_some() {
                world.speaks(index);
            }
            world.agreed.extend(after);
            Ok(())
        });
    }

    /// What is agreed next: what was proposed, a standby that somebody asks
    /// for or ends, and an operator's word.
    fn the_cluster(&mut self, steps: &mut Steps, newest: &Facts) {
        let world = steps.from;
        let state = world.newest();
        let stands_now = newest.stands();
        let mut agrees = |agreed: &mut Agreed, step: Step, moves: usize| {
            if let Some(after) = agreed.after(state, step) {
                steps.add(format!("agreed: {step:?}"), |world| {
                    world.agreed.push(after);
                    world.moves += moves;
                    if let Step::Stands { by, .. } = step {
                        world.speaks(by);
                    }
                    Ok(())
                });
            }
        };
        for step in &world.proposed {
            let step = &match (self.broken, *step) {
                (Broken::NamesItTooLate, Step::Word { from, on, .. }) => Step::Word {
                    from,
                    on,
                    standby: stands_now,
                },
                (_, step) => step,
            };
            let moves = usize::from(!matches!(step, Step::Stands { .. }));
            if world.moves + moves <= self.bounds.moves {
                agrees(&mut self.agreed, *step, moves);
            }
        }
        if newest.generation < self.bounds.standbys && newest.standby.is_none() {
            for on in 0..WORKERS {
                agrees(&mut self.agreed, Step::StandBy { on }, 0);
            }
        }
        if newest.standby.is_some() {
            let generation = newest.generation;
            agrees(&mut self.agreed, Step::StandDown { generation }, 0);
        }
        self.the_operator(steps, newest);
    }

    /// The operator looks at what the cluster shows, and at the servers, and
    /// gives their word. It is agreed at some later time, or never.
    fn the_operator(&self, steps: &mut Steps, newest: &Facts) {
        let world = steps.from;
        let Some(from) = newest.on else { return };
        if world.moves >= self.bounds.moves {
            return;
        }
        let is_off = |worker: usize| !world.workers[worker].has_power;
        let standby = newest.stands();
        // Of two that may have answered one is off, and the operator may be
        // wrong about the other. While a disk is lost nobody has started the
        // machine since: then no word is needed.
        let may = is_off(from)
            || standby.is_some_and(|(node, _)| is_off(node))
            || newest.is_lost()
            || self.broken == Broken::WrongAboutBoth;
        for on in (0..WORKERS).filter(|on| may && *on != from) {
            let word = Step::Word { from, on, standby };
            if !world.proposed.contains(&word) {
                let (from, on) = (crate::agreed::name(from), crate::agreed::name(on));
                steps.add(
                    format!("the operator says that {from} is off, and names {on}"),
                    |world| {
                        world.proposed.insert(word);
                        Ok(())
                    },
                );
            }
        }
    }

    /// The copy of worker `index` is the agreed state at `at` from now on.
    fn looks(&self, world: &mut World, index: usize, at: usize) {
        let facts = self.agreed.facts(world.agreed[at]);
        let worker = &mut world.workers[index];
        let is_first = worker.copy.is_none();
        worker.copy = Some(at);
        worker.witness.agreed(facts.named(index));
        let is_its_own = facts.on == Some(index) && !facts.is_lost();
        if facts.on != Some(index) {
            worker.vouched = Vouched::default();
        } else if is_first && self.broken != Broken::TakesItForNew {
            worker.vouched = Vouched::when_it_began(facts.generation);
        }
        match &mut worker.machine {
            Some(machine) if is_its_own => self.tells(machine, facts, worker.vouched),
            _ => worker.machine = None,
        }
    }

    /// What follows at once, or as early as it can: questions leave, are
    /// answered and their answers arrive; a worker says that it waits for its
    /// standby. And what can never matter again is forgotten.
    fn settles(&self, world: &mut World) {
        let newest = self.agreed.facts(world.newest());
        loop {
            let before = (world.asked.len(), world.said_yes.len());
            for worker in &mut world.workers {
                let Some(machine) = &mut worker.machine else {
                    continue;
                };
                for (gate, asks) in machine.gates.iter_mut().enumerate() {
                    if let Some(question) = asks.asks() {
                        world.asked.insert(Asked {
                            asker: machine.asker,
                            gate,
                            question,
                        });
                    }
                }
            }
            for asked in &world.asked {
                let says_yes = |worker: &Worker| {
                    worker.has_power && worker.witness.says_yes(MACHINE, asked.question)
                };
                if world.workers.iter().any(says_yes) {
                    world.said_yes.insert(*asked);
                }
            }
            for worker in &mut world.workers {
                let Some(machine) = &mut worker.machine else {
                    continue;
                };
                for yes in &world.said_yes {
                    let gate = &mut machine.gates[yes.gate];
                    if yes.asker == machine.asker && gate.shut_for().is_some() {
                        gate.yes(yes.question);
                    }
                }
            }
            if before == (world.asked.len(), world.said_yes.len()) {
                break;
            }
        }
        for (index, worker) in world.workers.iter_mut().enumerate() {
            let stands = worker.machine.as_ref().and_then(Machine::stands);
            let stands = match (self.broken, newest.pair, newest.on) {
                (Broken::StandsTooEarly, Some(pair), Some(on)) if on == index => Some(pair),
                _ => stands,
            };
            if let Some(pair) = stands
                && worker.copy.is_some()
            {
                worker.vouched.gives(pair.generation);
                world.proposed.insert(Step::Stands {
                    by: index,
                    generation: pair.generation,
                });
            }
        }
        // A copy that is behind every worker's is nobody's any more.
        let oldest = world.workers.iter().filter_map(|worker| worker.copy).min();
        let mut unread = oldest.unwrap_or(world.agreed.len() - 1);
        if self.broken == Broken::OldCopy {
            unread = 0;
        }
        world.agreed.drain(..unread);
        for worker in &mut world.workers {
            worker.copy = worker.copy.map(|copy| copy - unread);
        }
        let ended = |generation: u64| {
            generation < newest.generation
                || (generation == newest.generation && newest.standby.is_none())
        };
        world.proposed.retain(|step| match step {
            Step::Stands { generation, .. } => {
                !ended(*generation) && newest.standby.is_some_and(|(_, stands)| !stands)
            }
            Step::TakesOver { pair, .. } => !ended(pair.generation),
            Step::Word { from, .. } => newest.on == Some(*from),
            _ => true,
        });
        let oldest = self.agreed.facts(world.agreed[0]).generation;
        world
            .asked
            .retain(|asked| asked.question.pair.generation >= oldest);
        world
            .said_yes
            .retain(|asked| asked.question.pair.generation >= oldest);
        for pool in &mut world.pools {
            if pool
                .read
                .is_some_and(|(by, _)| !world.workers[by].has_power)
            {
                pool.read = None;
            }
        }
    }
}

impl World {
    /// A report of worker `index` is agreed. A word that it is off, from
    /// before, is refused from now on: it names what was heard of it last.
    fn speaks(&mut self, index: usize) {
        self.proposed.retain(|step| match step {
            Step::Word { from, standby, .. } => {
                *from != index && standby.is_none_or(|(node, _)| node != index)
            }
            _ => true,
        });
    }

    fn forgets_what_it_read(&mut self, worker: usize) {
        for pool in &mut self.pools {
            pool.read = pool.read.filter(|(by, _)| *by != worker);
        }
    }

    /// Somebody outside hears that everything up to `answered` is safe.
    fn is_seen(&mut self, answered: Vec<Write>) -> Result<(), String> {
        if self.seen.starts_with(&answered) {
            return Ok(());
        }
        if !answered.starts_with(&self.seen) {
            return Err(format!(
                "two machines answer: one for {:?}, one for {answered:?}",
                self.seen
            ));
        }
        self.seen = answered;
        Ok(())
    }

    /// What the closed layers of the disks hold together, by a copy of the
    /// agreed state: what one machine wrote, one after the other.
    fn reads_all(&self, copy: &Facts) -> Result<Vec<Write>, String> {
        let mut disks: Vec<_> = copy
            .disks
            .iter()
            .zip(&self.pools)
            .map(|(disk, pool)| pool.closed[..disk.layer].iter().flatten())
            .collect();
        let mut all = Vec::new();
        let many = disks.len();
        while let Some(write) = disks[all.len() % many].next() {
            all.push(*write);
        }
        match disks.iter_mut().all(|disk| disk.next().is_none()) {
            true => Ok(all),
            false => Err(String::from(
                "the disks of the machine are of different ages",
            )),
        }
    }
}
