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
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto::{
    Change, Health, Membership, Noted, Placed, StandBy, StandDown, Standby, change,
};
use virtax_cluster::rules;
use virtax_cluster::state::{Machines, Members, State, member_name, takes_machines};
use virtax_machine::proto::{Level, Phase};

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(1);
/// How long a worker is passed over when it was given up as a standby for the
/// first time. Its server may be off, and the cluster needs half a minute to
/// find that out: it would be picked again at once, and given up again.
const PASSED_OVER_FOR: Duration = Duration::from_secs(2);
/// The longest it is passed over, however often it was given up.
const PASSED_OVER_AT_MOST: Duration = Duration::from_secs(60);
/// How long one has to stand by for what was before to be forgotten.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(60);

/// A worker, and one that stands by for its machines. It is the two of them
/// that did not reach each other: others may reach both.
type Pair = (String, String);

/// Holds for one run of its program: one that has started since then is back.
struct PassedOver {
    run: Option<u64>,
    times: u32,
    until: Duration,
}

/// What the leader remembers of the standbys it has seen. Times are since
/// whatever moment the caller counts from.
#[derive(Default)]
struct Care {
    /// The standby each machine had when it was last looked at, or was given
    /// then, and since when it stands.
    had: BTreeMap<String, (Standby, Option<Duration>)>,
    passed_over: BTreeMap<Pair, PassedOver>,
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
                self.had.insert(machine.clone(), (standby.clone(), None));
            }
        }
        next
    }

    /// Takes in how the standbys of the last time ended, and which there are.
    fn remembers(&mut self, state: &State, now: Duration) {
        let machines = state.table::<Machines>();
        for (id, (had, since)) in std::mem::take(&mut self.had) {
            let Some(machine) = machines.get(&id) else {
                continue;
            };
            if was_given_up(state, machine, &had) {
                self.passes_over((had.from, had.node), Some(had.run), now);
            } else if is_with(machine, &had) {
                // The server it was on is most likely off. After a move it is
                // not, and is only picked a little later.
                let run = run_of(state, &had.from);
                self.passes_over((had.node, had.from), run, now);
            } else if since.is_some_and(|since| now.saturating_sub(since) >= FORGOTTEN_AFTER) {
                self.passed_over
                    .remove(&(had.from.clone(), had.node.clone()));
                self.had.insert(id, (had, since));
            } else {
                self.had.insert(id, (had, since));
            }
        }
        let had = std::mem::take(&mut self.had);
        for machine in state.taken_order::<Machines>() {
            let Some(standby) = &machine.standby else {
                continue;
            };
            let since = had
                .get(&machine.id)
                .filter(|(had, _)| had.generation == standby.generation)
                .and_then(|(_, since)| *since);
            let since = standby.stands.then(|| since.unwrap_or(now));
            self.had
                .insert(machine.id.clone(), (standby.clone(), since));
        }
    }

    /// Counts once for all the machines that lost the same standby at a time.
    fn passes_over(&mut self, pair: Pair, run: Option<u64>, now: Duration) {
        let as_new = || PassedOver {
            run,
            times: 0,
            until: now,
        };
        let passed_over = self.passed_over.entry(pair).or_insert_with(as_new);
        if passed_over.run != run {
            *passed_over = as_new();
        }
        if now >= passed_over.until {
            let longer = 2_u32.saturating_pow(passed_over.times);
            let long = PASSED_OVER_FOR.saturating_mul(longer);
            passed_over.until = now + long.min(PASSED_OVER_AT_MOST);
            passed_over.times += 1;
        }
    }

    fn is_passed_over(&self, state: &State, from: &str, node: &str, now: Duration) -> bool {
        self.passed_over
            .get(&(from.to_owned(), node.to_owned()))
            .is_some_and(|over| now < over.until && over.run == run_of(state, node))
    }

    /// The standby `machine` is given in `copy`: the one the cluster would
    /// pick, or, while that one is passed over, the one with the least given
    /// to it of those that would do.
    fn picks(&self, copy: &mut State, machine: &Placed, now: Duration) -> Option<Next> {
        let from = machine.on.as_deref()?;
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

/// Whether the machine's worker, or whoever else, gave `had` up while all it
/// was given for is as it was: they do not reach each other.
fn was_given_up(state: &State, machine: &Placed, had: &Standby) -> bool {
    let run = state.table::<Members>().get(&had.node);
    let has_it = |has: &Standby| has.generation == had.generation;
    machine.generation >= had.generation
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
