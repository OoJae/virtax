//! A machine whose worker is gone, given to another, and a worker that is
//! gone for good: from rules 1010.
//!
//! Nothing in the cluster can know that a server is off. One that is only cut
//! off still runs its machines, and a machine recovered from it would run
//! twice. So two things are asked for: the caller's word that the server is
//! off, and that the server itself does not answer when this node asks it for
//! a connection. The word alone may be about the wrong server; silence alone
//! may be the network's.

use std::time::Duration;

use prost::Message;
use tonic::{Code, Status};
use virtax_cluster::apply::recover::{heard, judged_with, takes};
use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto::recover::What;
use virtax_cluster::proto::{
    Change, Left, Member, NotRecovered, OffForGood, Placed, Recover, Recovering, change, learner,
};
use virtax_cluster::rules;
use virtax_cluster::state::{FenceByVolume, Fences, Machines, Members, State};
use virtax_control_api::cluster::StillAnswers;
use virtax_control_api::machine::{NotSaidOff, RecoverAnswer, RecoverRequest};

use crate::api::{Agrees, Kind, new_id, rules_not_agreed};
use crate::failure;
use crate::machine::{arriving, no_such_machine};
use crate::protected::{disks_of, is_safe};
use crate::reach::{Asks, There, worker_address};

/// How long a write that left a server before it was switched off may still
/// be on its way to the pool: twice what the pool's client keeps a silent
/// connection for.
pub(crate) const LANDED: Duration = Duration::from_secs(60);

pub(crate) fn not_recovered(what: &str, why: String) -> Status {
    failure::of_refusal(
        NotRecovered {
            what: what.to_owned(),
            why,
        }
        .into(),
    )
}

fn still_answers(state: &State, worker: &str, how: &str) -> Status {
    failure::failure(
        Code::FailedPrecondition,
        "the worker's server still answers: switch it off first, or leave its machines to it",
        "virtax.control.cluster.StillAnswers",
        &StillAnswers {
            worker: worker.to_owned(),
            at: worker_address(state, worker).unwrap_or_default(),
            how: how.to_owned(),
        },
    )
}

/// The refusal of what is only done to a worker that is off, unless the
/// server of `worker` is silent.
fn silent(state: &State, worker: &str, there: There) -> Result<(), Status> {
    match there {
        There::Silent => Ok(()),
        There::Takes => Err(still_answers(state, worker, "takes connections")),
        There::Refuses => Err(still_answers(state, worker, "refuses connections")),
        There::Unknown => Err(Status::unavailable(format!(
            "this control node cannot tell whether {worker} answers"
        ))),
    }
}

/// What the cluster would answer to `change` now: tried on a copy of the
/// state, so that a refusal is known before anybody is asked for anything.
fn tried<A: Message + Default>(state: &State, change: change::Change) -> Result<A, Status> {
    let change = Change {
        change: Some(change),
    };
    match apply_to(&mut state.clone(), change) {
        Outcome::Done(answer) => answer
            .decode()
            .map_err(|error| Status::internal(error.to_string())),
        Outcome::Refused(refusal) => Err(failure::of_refusal(refusal)),
    }
}

/// The workers that have something of `machine` the pool may not have, the
/// one it is on first.
fn had_by(state: &State, machine: &Placed) -> Vec<String> {
    let what = What::Machine(machine.id.clone());
    let others = state
        .taken_order::<Members>()
        .filter_map(worker_name)
        .filter(|name| machine.on.as_deref() != Some(*name))
        .filter(|name| !takes(state, name, &what).is_empty())
        .map(str::to_owned);
    machine.on.iter().cloned().chain(others).collect()
}

fn worker_name(member: &Member) -> Option<&str> {
    match member.node.as_ref()?.kind.as_ref()? {
        learner::Kind::Worker(worker) => Some(&worker.name),
        learner::Kind::Ingress(_) => None,
    }
}

fn is_alive(state: &State, worker: &str) -> bool {
    state
        .table::<Members>()
        .get(&worker.to_owned())
        .is_some_and(|member| member.health() == virtax_cluster::proto::Health::Alive)
}

/// Whether `machine` was recovered from `worker` already: the cluster still
/// keeps the places the worker had of one of its disks from others.
fn was_recovered(state: &State, machine: &Placed, worker: &str) -> bool {
    let fences = state.table::<Fences>();
    disks_of(machine)
        .any(|disk| fences.count::<FenceByVolume>(&(worker.to_owned(), disk.clone())) > 0)
}

/// The first of `workers` whose server does not answer. When all of them
/// answer, or this node cannot tell, the refusal for the first.
async fn first_silent(
    state: &State,
    asks: &impl Asks,
    workers: &[String],
) -> Result<String, Status> {
    let mut refused = None;
    for worker in workers {
        match silent(state, worker, asks.there(worker).await) {
            Ok(()) => return Ok(worker.clone()),
            Err(why) => refused = refused.or(Some(why)),
        }
    }
    Err(refused.unwrap_or_else(|| Status::internal("no worker was asked")))
}

/// Recovers a machine, on the word of `person`. Whoever had it is found and
/// asked anew when the cluster has gone on in between, once.
pub(crate) async fn recovered(
    agrees: &impl Agrees,
    asks: &impl Asks,
    controls: &[String],
    person: &str,
    request: RecoverRequest,
) -> Result<RecoverAnswer, Status> {
    let mut again = true;
    loop {
        match recovered_once(agrees, asks, controls, person, &request).await {
            Err(Refused::ByTheCluster(why))
                if again && failure::detail_of::<NotRecovered>(&why).is_some() =>
            {
                tracing::info!(machine = %request.machine, %why, "the machine is not as it was when it was looked at, and is looked at again");
                again = false;
            }
            Err(Refused::ByTheCluster(why) | Refused::Here(why)) => return Err(why),
            Ok(answer) => return Ok(answer),
        }
    }
}

enum Refused {
    /// Before anything was proposed.
    Here(Status),
    /// As the recovery was applied.
    ByTheCluster(Status),
}

impl From<Status> for Refused {
    fn from(status: Status) -> Self {
        Self::Here(status)
    }
}

async fn recovered_once(
    agrees: &impl Agrees,
    asks: &impl Asks,
    controls: &[String],
    person: &str,
    request: &RecoverRequest,
) -> Result<RecoverAnswer, Refused> {
    let state = agrees.state();
    if !rules::outlive(&state) {
        return Err(rules_not_agreed(&state, controls, rules::OUTLIVE).into());
    }
    let id = &request.machine;
    let machine = state
        .table::<Machines>()
        .get(id)
        .ok_or_else(|| no_such_machine(id))?;
    let what = What::Machine(id.clone());
    let from = match &request.off {
        Some(off) => {
            let has = machine.on.as_ref() == Some(off) || !takes(&state, off, &what).is_empty();
            if !has && was_recovered(&state, machine, off) {
                return Ok(answer(&state, id, off.clone(), None)?);
            }
            if !has {
                let why = format!("{off} has nothing of the machine");
                return Err(not_recovered(id, why).into());
            }
            first_silent(&state, asks, std::slice::from_ref(off)).await?
        }
        None => {
            let had_by = had_by(&state, machine);
            if had_by.is_empty() {
                let why = "no worker has anything of the machine that the pool has not";
                return Err(not_recovered(id, why.to_owned()).into());
            }
            first_silent(&state, asks, &had_by).await?
        }
    };
    if request.on.as_ref() == Some(&from) {
        let why = format!("it cannot go on at {from}, which it is recovered from");
        return Err(not_recovered(id, why).into());
    }
    // A worker the machine is on its way from still has it, with its memory.
    if let Some(source) = machine.arriving.as_ref().map(|arriving| &arriving.from)
        && *source != from
        && is_alive(&state, source)
        && let Some(refusal) = arriving(&state, id)
    {
        return Err(refusal.into());
    }
    let standby = machine
        .standby
        .as_ref()
        .filter(|standby| standby.stands && standby.from == from)
        .map(|standby| &standby.node);
    if let Some(standby) = standby {
        match asks.there(standby).await {
            There::Takes => {
                let why = format!(
                    "its standby {standby} answers, and takes it over by itself once it hears nothing of {from}"
                );
                return Err(not_recovered(id, why).into());
            }
            // Nobody is there to take it over, so it is not to be promised. That
            // program may have begun to before it ended, though, and the cluster
            // hears no more of it until it starts, which ends the standby.
            There::Refuses => {
                let why = format!(
                    "its standby {standby} does not take it over: that server is on, and its worker program does not answer. Start that program, which ends the standby, or switch that server off too and say so, then recover it again"
                );
                return Err(not_recovered(id, why).into());
            }
            there @ (There::Silent | There::Unknown) => silent(&state, standby, there)?,
        }
    }
    let writes_may_be_missing = !is_safe(machine);
    let change = change::Change::Recover(Recover {
        at: Vec::new(),
        from: from.clone(),
        on: request.on.clone().unwrap_or_default(),
        attempt: new_id(Kind::Attempt)?,
        taken: takes(&state, &from, &what),
        heard: heard(&state, &from),
        what: Some(what),
        over: None,
        standby: judged_with(&state, machine, &from),
    });
    let would: Recovering = tried(&state, change.clone())?;
    let alive = is_alive(&state, &from);
    if request.off.is_none() || (standby.is_some() && request.standby_off.as_ref() != standby) {
        return Err(failure::failure(
            Code::FailedPrecondition,
            "the worker is silent, and nobody has said that its server is off",
            "virtax.control.machine.NotSaidOff",
            &NotSaidOff {
                machine: id.clone(),
                worker: from,
                on: Some(would.on).filter(|on| !on.is_empty()),
                writes_may_be_missing,
                heard: alive,
                standby: standby.cloned(),
            },
        )
        .into());
    }
    tracing::warn!(machine = %id, %from, on = %would.on, %person, alive, writes_may_be_missing, "a machine is recovered: somebody says that its worker's server is off");
    let done: Recovering = agrees
        .propose(change)
        .await
        .map_err(Refused::ByTheCluster)?;
    let mut answer = answer(&agrees.state(), id, from, Some(writes_may_be_missing))?;
    answer.on = Some(done.on).filter(|on| !on.is_empty());
    Ok(answer)
}

/// The machine as it is now, recovered from `from`.
fn answer(
    state: &State,
    machine: &str,
    from: String,
    writes_may_be_missing: Option<bool>,
) -> Result<RecoverAnswer, Status> {
    let placed = state
        .table::<Machines>()
        .get(&machine.to_owned())
        .cloned()
        .ok_or_else(|| no_such_machine(machine))?;
    let placed = crate::answered::answered_in(state, placed);
    Ok(RecoverAnswer {
        on: placed
            .recovery
            .as_ref()
            .and_then(|recovery| recovery.on.clone())
            .or_else(|| placed.on.clone()),
        machine: Some(placed),
        from,
        writes_may_be_missing,
    })
}

/// Has `node` leave without being drained, as somebody says that its server
/// is off and never comes back. What it sent last to the pool has landed by
/// the time the cluster is told: this waits for that long, and asks the
/// server again after.
pub(crate) async fn left_for_good(
    agrees: &impl Agrees,
    asks: &impl Asks,
    controls: &[String],
    person: &str,
    node: &str,
) -> Result<Left, Status> {
    let state = agrees.state();
    if !rules::outlive(&state) {
        return Err(rules_not_agreed(&state, controls, rules::OUTLIVE));
    }
    let change = change::Change::OffForGood(OffForGood {
        node: node.to_owned(),
        heard: heard(&state, node),
    });
    let _: Left = tried(&state, change.clone())?;
    silent(&state, node, asks.there(node).await)?;
    tracing::warn!(%node, %person, wait = ?LANDED, "somebody says that a worker is off for good: it leaves once nothing it sent can be on its way to the pool");
    tokio::time::sleep(LANDED).await;
    silent(&state, node, asks.there(node).await)?;
    agrees.propose(change).await
}

#[cfg(test)]
#[path = "recover_tests.rs"]
mod tests;
