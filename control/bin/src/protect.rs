//! Gives each machine at level restart or continue a standby, and another one
//! when that ends: from rules 1011, and by the leading control node.
//!
//! No safety rests on anything here. A standby takes nothing over before the
//! machine's own worker has heard its yes, and one that ends takes nothing
//! over any more: both are the cluster's rules (`virtax_cluster::apply::standby`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use prost::Message;
use tokio_util::sync::CancellationToken;
use virtax_cluster::apply::{Outcome, apply_to, recover};
use virtax_cluster::proto::{
    Change, Health, Heard, Membership, Noted, Placed, StandBy, StandDown, Standby, change,
};
use virtax_cluster::rules;
use virtax_cluster::state::{
    ByOf, Fences, Machines, Members, Points, State, member_name, takes_machines,
};
use virtax_machine::proto::{Level, Phase};

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(1);
/// How long a worker is passed over when it was given up as a standby for the
/// first time. Its server may be off, and the cluster needs half a minute to
/// find that out: it would be picked again at once, and given up again.
const PASSED_OVER_FOR: Duration = Duration::from_secs(2);
/// How long one is taken for off, and is passed over, once its machine was taken
/// over from it and it has said nothing since: for longer than the cluster needs
/// to find that out. A machine that is given a standby is not heard until that
/// one has answered, for a second if it never does.
const OFF_FOR: Duration = Duration::from_secs(40);
/// The longest it is passed over, however often it was given up.
const PASSED_OVER_AT_MOST: Duration = Duration::from_secs(60);
/// How long one has to stand by for what was before to be forgotten.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(60);

/// A worker, and one that stands by for its machines. It is the two of them
/// that did not reach each other: others may reach both.
type Pair = (String, String);
/// The same for one machine alone. Its standby may be given up again and again
/// for what the machine does, while the others between the two do well.
type Alone = (Pair, String);

/// Holds for one run of its program: one that has started since then is back.
struct PassedOver {
    run: Option<u64>,
    times: u32,
    until: Duration,
    /// What it had reported last when its machine was taken over from it. One
    /// that reports anything after that is not off.
    said: Option<Heard>,
}

/// The standby a machine had when it was last looked at, or was given then.
struct Had {
    standby: Standby,
    /// Since when it stands.
    since: Option<Duration>,
    /// What the machine's own worker had reported last by then.
    said: Option<Heard>,
    /// The points there were of the machine: one that is taken at level continue
    /// ends the standby, and nobody gave that up.
    points: BTreeSet<String>,
}

impl Had {
    fn of(state: &State, machine: &str, standby: &Standby, since: Option<Duration>) -> Self {
        Self {
            standby: standby.clone(),
            since,
            said: recover::heard(state, &standby.from),
            points: points_of(state, machine),
        }
    }
}

/// What the leader remembers of the standbys it has seen. Times are since
/// whatever moment the caller counts from.
#[derive(Default)]
struct Care {
    had: BTreeMap<String, Had>,
    passed_over: BTreeMap<Pair, PassedOver>,
    passed_over_alone: BTreeMap<Alone, PassedOver>,
}

/// One change to propose, for a machine.
#[derive(Debug, Clone, PartialEq)]
enum Next {
    Give { machine: String, node: String },
    End { machine: String, generation: u64 },
}

impl Next {
    fn change(&self) -> change::Change {
        match self.clone() {
            Self::Give { machine, node } => change::Change::StandBy(StandBy { machine, node }),
            Self::End {
                machine,
                generation,
            } => change::Change::StandDown(StandDown {
                machine,
                generation,
            }),
        }
    }
}

impl Care {
    /// What is to be proposed for `state` at `now`, in that order.
    fn looks(&mut self, state: &State, now: Duration) -> Vec<Next> {
        if !rules::standby(state) {
            return Vec::new();
        }
        self.remembers(state, now);
        // Each of them is tried on a copy that has those before it: so each
        // finds the room that is left, and none is proposed to be refused.
        let mut copy = state.clone();
        let mut next = Vec::new();
        for machine in state.taken_order::<Machines>() {
            if !matches!(level(machine), Level::Restart | Level::Continue) {
                continue;
            }
            if let Some(standby) = &machine.standby {
                if !is_to_be_replaced(state, standby) {
                    continue;
                }
                let end = Next::End {
                    machine: machine.id.clone(),
                    generation: standby.generation,
                };
                let mut without = copy.clone();
                let given = agrees(&mut without, &end)
                    .then(|| self.picks(&mut without, machine, now))
                    .flatten();
                if let Some(given) = given {
                    next.extend([end, given]);
                    copy = without;
                }
            } else if may_have_one(machine) {
                next.extend(self.picks(&mut copy, machine, now));
            }
        }
        // One that is given up before the next look was given all the same.
        let machines = copy.table::<Machines>();
        for next in &next {
            if let Next::Give { machine, .. } = next
                && let Some(standby) = machines.get(machine).and_then(|has| has.standby.as_ref())
            {
                let had = Had::of(state, machine, standby, None);
                self.had.insert(machine.clone(), had);
            }
        }
        next
    }

    /// Takes in how the standbys of the last time ended, and which there are.
    fn remembers(&mut self, state: &State, now: Duration) {
        let machines = state.table::<Machines>();
        self.passed_over_alone
            .retain(|(_, machine), _| machines.get(machine).is_some());
        for (id, had) in std::mem::take(&mut self.had) {
            let Some(machine) = machines.get(&id) else {
                continue;
            };
            let Standby {
                from, node, run, ..
            } = &had.standby;
            let pair = || (from.clone(), node.clone());
            if was_given_up(state, machine, &had) {
                passes_over(&mut self.passed_over, pair(), Some(*run), now);
                let alone = (pair(), id);
                passes_over(&mut self.passed_over_alone, alone, Some(*run), now);
            } else if is_with(machine, &had.standby) {
                let back = (node.clone(), from.clone());
                let run = run_of(state, from);
                if is_silent(state, from, had.said) {
                    let off = PassedOver {
                        run,
                        times: 0,
                        until: now + OFF_FOR,
                        said: had.said,
                    };
                    self.passed_over.insert(back, off);
                } else {
                    passes_over(&mut self.passed_over, back, run, now);
                }
            } else {
                let stood = had.since.map(|since| now.saturating_sub(since));
                if stood.is_some_and(|stood| stood >= FORGOTTEN_AFTER) {
                    self.passed_over.remove(&pair());
                    self.passed_over_alone.remove(&(pair(), id.clone()));
                }
                self.had.insert(id, had);
            }
        }
        let had = std::mem::take(&mut self.had);
        for machine in state.taken_order::<Machines>() {
            let Some(standby) = &machine.standby else {
                continue;
            };
            let since = had
                .get(&machine.id)
                .filter(|had| had.standby.generation == standby.generation)
                .and_then(|had| had.since);
            let since = standby.stands.then(|| since.unwrap_or(now));
            let has = Had::of(state, &machine.id, standby, since);
            self.had.insert(machine.id.clone(), has);
        }
    }

    /// Whether `node` is passed over as the standby of `machine`, which is on
    /// `from`.
    fn is_passed_over(
        &self,
        state: &State,
        (from, machine): (&str, &str),
        node: &str,
        now: Duration,
    ) -> bool {
        let pair = (from.to_owned(), node.to_owned());
        let between_them = self.passed_over.get(&pair);
        let alone = self.passed_over_alone.get(&(pair, machine.to_owned()));
        between_them.into_iter().chain(alone).any(|over| {
            now < over.until
                && over.run == run_of(state, node)
                && (over.said.is_none() || over.said == recover::heard(state, node))
        })
    }

    /// The standby `machine` is given in `copy`: the one the cluster would
    /// pick, or, while that one is passed over, the one with the least given
    /// to it of those that would do.
    fn picks(&self, copy: &mut State, machine: &Placed, now: Duration) -> Option<Next> {
        let from = (machine.on.as_deref()?, machine.id.as_str());
        let gives = |node: &str| Next::Give {
            machine: machine.id.clone(),
            node: node.to_owned(),
        };
        let mut tried = copy.clone();
        if !agrees(&mut tried, &gives("")) {
            return None;
        }
        let machines = tried.table::<Machines>();
        let picked = machines.get(&machine.id)?.standby.as_ref()?.node.clone();
        if !self.is_passed_over(copy, from, &picked, now) {
            *copy = tried;
            return Some(gives(&picked));
        }
        let mut others: Vec<&str> = copy
            .taken_order::<Members>()
            .filter(|member| takes_machines(member))
            .filter_map(member_name)
            .filter(|node| !self.is_passed_over(copy, from, node, now))
            .collect();
        others.sort_by_key(|node| copy.derived().given(node));
        let (given, tried) = others.into_iter().find_map(|node| {
            let given = gives(node);
            let mut tried = copy.clone();
            agrees(&mut tried, &given).then_some((given, tried))
        })?;
        *copy = tried;
        Some(given)
    }
}

/// Counts once for all the machines that lost the same standby at a time.
fn passes_over<K: Ord>(
    all: &mut BTreeMap<K, PassedOver>,
    whom: K,
    run: Option<u64>,
    now: Duration,
) {
    let as_new = || PassedOver {
        run,
        times: 0,
        until: now,
        said: None,
    };
    let passed_over = all.entry(whom).or_insert_with(as_new);
    if passed_over.run != run || passed_over.said.is_some() {
        *passed_over = as_new();
    }
    if now >= passed_over.until {
        let longer = 2_u32.saturating_pow(passed_over.times);
        let long = PASSED_OVER_FOR.saturating_mul(longer);
        passed_over.until = now + long.min(PASSED_OVER_AT_MOST);
        passed_over.times += 1;
    }
}

/// The points of `machine`, ready or not.
fn points_of(state: &State, machine: &str) -> BTreeSet<String> {
    let machine = machine.to_owned();
    let points = state.table::<Points>();
    let its = points.by_in_order::<ByOf>(machine.clone()..=machine);
    its.map(|point| point.id.clone()).collect()
}

/// Whether the cluster would agree to `next`; `state` has it then.
fn agrees(state: &mut State, next: &Next) -> bool {
    let change = Change {
        change: Some(next.change()),
    };
    matches!(apply_to(state, change), Outcome::Done(_))
}

fn level(machine: &Placed) -> Level {
    machine
        .protection
        .as_ref()
        .map_or(Level::None, |protection| protection.level())
}

/// Whether it is worth asking for: what the rules look at first.
fn may_have_one(machine: &Placed) -> bool {
    machine.phase() == Phase::Running
        && machine.wanted() == Phase::Running
        && machine.protection.is_some_and(|protection| protection.safe)
}

/// Whether the machine's worker, or whoever else, gave up what it `had` while
/// all that was given for is as it was: they do not reach each other, or the
/// machine writes more than can be sent.
fn was_given_up(state: &State, machine: &Placed, before: &Had) -> bool {
    let had = &before.standby;
    let run = state.table::<Members>().get(&had.node);
    let has_it = |has: &Standby| has.generation == had.generation;
    let is_as_it_was = had.continues.is_none() || had.continues == machine.shape;
    is_as_it_was
        && points_of(state, &machine.id).is_subset(&before.points)
        && machine.generation >= had.generation
        && !machine.standby.as_ref().is_some_and(has_it)
        && machine.on.as_deref() == Some(had.from.as_str())
        && machine.wish == had.wish
        && machine.wanted() == Phase::Running
        && run.is_some_and(|member| member.run == Some(had.run))
}

/// Whether the machine is where its standby `had` was. It went there by a move,
/// or was taken over.
fn is_with(machine: &Placed, had: &Standby) -> bool {
    machine.on.as_deref() == Some(had.node.as_str())
}

/// Whether `node`, which `said` this last while it had a machine, lost that one
/// to its standby and has reported nothing since: it is most likely off then.
/// One that lives reports at once that it let go of the machine's disks.
fn is_silent(state: &State, node: &str, said: Option<Heard>) -> bool {
    said.is_some() && said == recover::heard(state, node) && is_fenced(state, node)
}

/// Whether disks were recovered from `node`, and it has not said since that it
/// writes no more to them.
fn is_fenced(state: &State, node: &str) -> bool {
    let of_it = (node.to_owned(), String::new(), String::new())..;
    let first = state.table::<Fences>().scan(of_it).next();
    first.is_some_and(|fence| fence.node == node)
}

/// The run of its program that `node` last said it began.
fn run_of(state: &State, node: &str) -> Option<u64> {
    state.table::<Members>().get(&node.to_owned())?.run
}

/// Whether a standby is better given up for another one: its worker is dead,
/// or everything is to leave it. Not while the machine's own worker is dead
/// too: then this one is all there is that can go on by itself.
fn is_to_be_replaced(state: &State, standby: &Standby) -> bool {
    let members = state.table::<Members>();
    let is_dead = |node: &String| {
        members
            .get(node)
            .is_none_or(|member| member.health() == Health::Dead)
    };
    let is_drained = members
        .get(&standby.node)
        .is_some_and(|member| member.membership() != Membership::Serving);
    (is_dead(&standby.node) || is_drained) && !is_dead(&standby.from)
}

pub async fn keep(api: Api, stop: CancellationToken) {
    let began = Instant::now();
    let mut care = Care::default();
    let mut told: BTreeSet<String> = BTreeSet::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        if !api.cluster.is_leader() {
            care = Care::default();
            told.clear();
            continue;
        }
        let state = api.state();
        for next in care.looks(&state, began.elapsed()) {
            proposes(&api, &next, &mut told).await;
        }
    }
}

/// Proposes `next`. A refusal is said once for each machine, until one is
/// agreed: the state has moved on, and the next look sees it.
async fn proposes(api: &Api, next: &Next, told: &mut BTreeSet<String>) {
    let (machine, node, went) = match next {
        Next::Give { machine, node } => {
            let went = asks::<Placed>(api, next).await;
            (machine, Some(node), went)
        }
        Next::End { machine, .. } => (machine, None, asks::<Noted>(api, next).await),
    };
    match (went, node) {
        (Ok(()), Some(node)) => tracing::info!(machine, node, "a machine is given a standby"),
        (Ok(()), None) => tracing::info!(machine, "the standby of a machine is given up"),
        (Err(why), _) => {
            if told.insert(machine.clone()) {
                tracing::info!(machine, why, "a machine is given no standby for now");
            }
            return;
        }
    }
    told.remove(machine);
}

async fn asks<A: Message + Default + Send>(api: &Api, next: &Next) -> Result<(), String> {
    api.propose::<A>(next.change())
        .await
        .map(|_| ())
        .map_err(|status| status.message().to_owned())
}

#[cfg(test)]
#[path = "protect_tests.rs"]
mod tests;
