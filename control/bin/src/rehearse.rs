//! A machine at level continue goes on at its standby because somebody says
//! so, with its server well: from rules 1012.
//!
//! It is the take-over that the loss of its server would bring, on the
//! standby's own judgement, and nothing is agreed here. The standby is only
//! told not to wait for the silence. Its worker keeps the machine running until
//! the cluster has agreed that the standby has it, so one that the standby
//! does not get goes on where it is.

use std::time::Duration;

use tokio::time::Instant;
use tonic::{Code, Status};
use virtax_cluster::apply::standby::why_none;
use virtax_cluster::proof::NodeProof;
use virtax_cluster::proto::{Health, Placed};
use virtax_cluster::rules;
use virtax_cluster::state::{Machines, Members, State};
use virtax_control_api::machine::RehearseAnswer;
use virtax_machine::proto::{Level, Phase};

use crate::api::{Agrees, Api, rules_not_agreed};
use crate::machine::no_such_machine;
use crate::reach::proto::workers_client::WorkersClient;
use crate::reach::proto::{GoOnRequest, StandsBy};
use crate::reach::worker_address;
use crate::recover::not_recovered;

/// How long the standby has to say whether it does.
const ANSWERS_WITHIN: Duration = Duration::from_secs(5);
/// How long the machine may take from then on until it runs there: the cluster
/// agrees, its disks are closed, and its last cut is restored.
const RUNS_WITHIN: Duration = Duration::from_secs(60);
/// How long one that did not answer is waited for, as it may have heard it.
const RUNS_WITHIN_UNHEARD: Duration = Duration::from_secs(10);
const LOOKS_EVERY: Duration = Duration::from_millis(10);

/// The machine, where it is, and which standby is asked: as they were agreed
/// when it was looked at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Pair {
    machine: String,
    from: String,
    on: String,
    generation: u64,
    run: u64,
}

/// What a standby said that was told to go on with the machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Said {
    Yes,
    No(String),
    Nothing,
}

/// Tells a machine's standby to go on with it; a stand-in in the tests.
pub(crate) trait Tells: Sync {
    fn tell(&self, pair: &Pair) -> impl Future<Output = Said> + Send;
}

impl Tells for Api {
    async fn tell(&self, pair: &Pair) -> Said {
        let address = worker_address(&self.state(), &pair.on);
        let Some(channel) = address.and_then(|at| {
            let workers = virtax_cluster::ports::WORKERS;
            self.workers.to(&at, workers).ok()
        }) else {
            return Said::No(String::from("it has no address that could be asked"));
        };
        let proof = NodeProof::new(self.cluster.common().node_key.as_ref());
        let mut standby = WorkersClient::with_interceptor(channel, proof.carry());
        let asked = standby.go_on(GoOnRequest {
            machine: pair.machine.clone(),
            standby: Some(StandsBy {
                generation: pair.generation,
                run: pair.run,
            }),
        });
        match tokio::time::timeout(ANSWERS_WITHIN, asked).await {
            Ok(Ok(_)) => Said::Yes,
            Ok(Err(status)) if status.code() == Code::FailedPrecondition => {
                Said::No(status.message().to_owned())
            }
            Ok(Err(_)) | Err(_) => Said::Nothing,
        }
    }
}

/// Who would go on with `machine`; why nobody is asked, when nobody is.
fn pair_of(state: &State, machine: &Placed) -> Result<Pair, String> {
    let level = machine
        .protection
        .as_ref()
        .map_or(Level::None, |protection| protection.level());
    match level {
        Level::Continue => {}
        Level::Restart => {
            return Err(String::from(
                "at level restart it would lose its memory and boot again on its standby: only level continue is rehearsed",
            ));
        }
        Level::None | Level::Disk => {
            return Err(String::from(
                "nothing takes it over by itself: only level continue is rehearsed",
            ));
        }
    }
    let Some(standby) = &machine.standby else {
        return Err(match why_none(state, machine) {
            Some(why) => format!("it has no standby: {why}"),
            None => String::from("it has no standby yet"),
        });
    };
    let on = &standby.node;
    if !standby.stands {
        return Err(format!("its standby {on} does not have all of it yet"));
    }
    let is_alive = state
        .table::<Members>()
        .get(on)
        .is_some_and(|member| member.health() == Health::Alive);
    if !is_alive {
        return Err(format!("its standby {on} is not alive"));
    }
    Ok(Pair {
        machine: machine.id.clone(),
        from: standby.from.clone(),
        on: on.clone(),
        generation: standby.generation,
        run: standby.run,
    })
}

/// How it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ended {
    /// It runs at its standby.
    WentOn,
    /// The standby was given up first, and it runs where it was.
    Stayed,
    /// Neither, and for which reason.
    Otherwise(String),
}

/// How it ended for `pair` by `state`; none while it has not.
fn ended(state: &State, pair: &Pair) -> Option<Ended> {
    let Some(machine) = state.table::<Machines>().get(&pair.machine) else {
        return Some(Ended::Otherwise(String::from("it was removed meanwhile")));
    };
    let has_it = |worker: &str| machine.on.as_deref() == Some(worker);
    let stands_by = machine
        .standby
        .as_ref()
        .is_some_and(|standby| standby.generation == pair.generation);
    if stands_by {
        return None;
    }
    if machine.wanted() != Phase::Running {
        return Some(Ended::Otherwise(String::from(
            "it was to stop running meanwhile",
        )));
    }
    if !has_it(&pair.on) && !has_it(&pair.from) {
        return Some(Ended::Otherwise(String::from(
            "it was given to another worker meanwhile",
        )));
    }
    (machine.phase() == Phase::Running).then(|| match has_it(&pair.on) {
        true => Ended::WentOn,
        false => Ended::Stayed,
    })
}

/// Has the standby of `id` go on with it now, on the word of `person`, and
/// waits until it runs there, or goes on where it was.
pub(crate) async fn rehearsed(
    agrees: &impl Agrees,
    tells: &impl Tells,
    controls: &[String],
    person: &str,
    id: &str,
) -> Result<RehearseAnswer, Status> {
    let state = agrees.state();
    if virtax_cluster::rules_of(&state) < rules::CONTINUE {
        return Err(rules_not_agreed(&state, controls, rules::CONTINUE));
    }
    let machine = state
        .table::<Machines>()
        .get(&id.to_owned())
        .ok_or_else(|| no_such_machine(id))?;
    let pair = pair_of(&state, machine).map_err(|why| not_recovered(id, why))?;
    let (from, on) = (&pair.from, &pair.on);
    tracing::warn!(machine = %id, %from, %on, %person, "somebody has the machine's standby take it over, with its worker well");
    let began = Instant::now();
    let within = match tells.tell(&pair).await {
        Said::No(why) => {
            return Err(not_recovered(id, format!("its standby {on} says: {why}")));
        }
        Said::Yes => RUNS_WITHIN,
        Said::Nothing => RUNS_WITHIN_UNHEARD,
    };
    loop {
        let state = agrees.state();
        let after = began.elapsed();
        match ended(&state, &pair) {
            Some(Ended::Otherwise(why)) => {
                return Err(Status::aborted(format!(
                    "{on} was told to go on with the machine, and how that ended cannot be told: {why}"
                )));
            }
            Some(how @ (Ended::WentOn | Ended::Stayed)) => {
                let machine = state.table::<Machines>().get(&pair.machine).cloned();
                return Ok(RehearseAnswer {
                    machine: machine.map(|machine| crate::answered::answered_in(&state, machine)),
                    from: pair.from,
                    on: pair.on,
                    went_on: how == Ended::WentOn,
                    after_ms: u64::try_from(after.as_millis()).unwrap_or(u64::MAX),
                });
            }
            None if after > within => {
                return Err(Status::unavailable(format!(
                    "{on} was told to go on with the machine {} s ago, and it does not run there yet: it may still",
                    after.as_secs()
                )));
            }
            None => tokio::time::sleep(LOOKS_EVERY).await,
        }
    }
}

#[cfg(test)]
#[path = "rehearse_tests.rs"]
mod tests;
