//! The worker that stands by for a machine, from rules 1011.
//!
//! A machine at level restart is given a second worker, its standby, by one
//! agreed change ([`stand_by`]). The machine's own worker then lets nothing
//! that the machine is told is safe leave without a yes of that one, and says
//! so ([`stands`]). From there on the standby may take the machine over on its
//! own judgement, right or wrong: that is a recovery ([`super::recover`])
//! which names the standby's number in place of an operator's word.
//!
//! What makes it safe is that a standby ends for good, and that both sides
//! know it from the agreed state alone. A standby that has ended takes nothing
//! over, as its number is never given again; and the machine's worker opens
//! its gates only once it has seen the end. So ending one is always safe, and
//! [`settle`] does it after every change that takes away what the standby was
//! made for.

use std::collections::BTreeSet;

use super::{
    Answer, Applied, Phase, Refusal, change_machine, disks_of, given, in_place, machine_at,
    member_at, model, noted, place, proto, volume, worker_at, written,
};
use crate::state::{MachineStandby, Machines, Members, State};

fn no_standby(machine: &str, why: impl Into<String>) -> Refusal {
    proto::NoStandby {
        machine: String::from(machine),
        why: why.into(),
    }
    .into()
}

/// A worker's program has started and drew a number. Whatever its last run
/// stood by for ends here ([`settle`]): that run is gone, and this one knows
/// nothing of what it promised.
pub(super) fn began(state: &mut State, by: &str, report: &proto::Began) -> Applied {
    given(&report.node, "the worker whose program started")?;
    if !by.is_empty() && by != report.node {
        return Err(proto::NoSuchNode {
            node: report.node.clone(),
        }
        .into());
    }
    member_at(state, &report.node)?;
    in_place(state, &report.node, |member| {
        member.run = Some(report.run);
    });
    noted()
}

/// Gives a machine its standby. The machine runs, on a worker that has all
/// its disks and has said that their flushes wait for the pool; nothing is
/// under way that would take it from there. A machine that has one already
/// keeps it, when that is the one asked for or any will do.
pub(super) fn stand_by(state: &mut State, change: &proto::StandBy) -> Applied {
    let id = change.machine.as_str();
    let machine = machine_at(state, id)?;
    if let Some(standby) = &machine.standby
        && (change.node.is_empty() || change.node == standby.node)
    {
        return Ok(Answer::of(machine));
    }
    let from = may_have_one(state, machine).map_err(|why| no_standby(id, why))?;
    let node = place::on(
        state,
        &change.node,
        place::Need::of_machine(state, machine),
        Some(&from),
        place::MadeFrom::NOTHING,
    )?;
    if node == from {
        return Err(no_standby(id, "it is on that worker itself"));
    }
    let run = worker_at(state, &node)?
        .run
        .ok_or_else(|| no_standby(id, format!("the program of {node} cannot stand by yet")))?;
    let answer = change_machine(state, id, |machine| {
        machine.generation += 1;
        machine.standby = Some(proto::Standby {
            node,
            run,
            from,
            generation: machine.generation,
            wish: machine.wish,
            stands: false,
        });
        Answer::of(&*machine)
    })?;
    Ok(answer)
}

/// The worker `machine` is on, when it can be given a standby there; why not,
/// when it cannot.
fn may_have_one(state: &State, machine: &proto::Placed) -> Result<String, &'static str> {
    if machine.standby.is_some() {
        return Err("it has another one");
    }
    if level(machine) != model::Level::Restart {
        return Err("it is not protected at level restart");
    }
    if !machine.protection.is_some_and(|protection| protection.safe) {
        return Err("not every flush of its disks waits for the pool yet");
    }
    let on = machine.on.as_deref().ok_or("it is on no worker")?;
    if !runs(machine) || machine.wanted() != Phase::Running {
        return Err("it does not run");
    }
    if machine.moving.is_some() || machine.arriving.is_some() {
        return Err("it is moving");
    }
    let has_all = disks_of(machine)
        .iter()
        .filter_map(|disk| volume(state, disk))
        .all(|volume| volume.lost.is_none() && volume.held.as_deref() == Some(on));
    match has_all {
        true => Ok(String::from(on)),
        false => Err("its worker does not have all its disks"),
    }
}

fn level(machine: &proto::Placed) -> model::Level {
    machine
        .protection
        .as_ref()
        .map_or(model::Level::None, model::Protection::level)
}

fn runs(machine: &proto::Placed) -> bool {
    matches!(machine.phase(), Phase::Running | Phase::Paused)
}

/// The machine's worker says that nothing leaves without a yes of the standby
/// with that number, and that it has had one. A word about one that has ended
/// changes nothing.
pub(super) fn stands(state: &mut State, by: &str, report: &proto::Stands) -> Applied {
    let machine = machine_at(state, &report.machine)?;
    let holds = machine.standby.as_ref().is_some_and(|standby| {
        standby.generation == report.generation && !standby.stands && standby.from == by
    });
    if holds {
        change_machine(state, &report.machine, |machine| {
            if let Some(standby) = &mut machine.standby {
                standby.stands = true;
            }
        })?;
    }
    noted()
}

/// Ends the standby with that number; one that has ended already stays so.
pub(super) fn stand_down(state: &mut State, change: &proto::StandDown) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    let its = machine
        .standby
        .as_ref()
        .is_some_and(|standby| standby.generation == change.generation);
    if its {
        ends(state, &change.machine);
    }
    noted()
}

/// The machine is about to need what `grows` makes of its need. A standby that
/// could not take it over like that is ended where another worker could stand
/// by: the leading control node names that one next. Where none could it is
/// refused, so nobody loses a standby by a word that says nothing of it.
///
/// It is the last that is asked before the machine is changed, as a refused
/// change changes nothing.
pub(super) fn keeps_up(
    state: &mut State,
    id: &str,
    grows: impl FnOnce(&mut place::Need<'_>),
) -> Result<(), Refusal> {
    let machine = machine_at(state, id)?;
    let Some(standby) = &machine.standby else {
        return Ok(());
    };
    let mut need = place::Need::of_machine(state, machine);
    grows(&mut need);
    if place::check(state, &standby.node, need).is_ok() {
        return Ok(());
    }
    let stands_by = member_at(state, &standby.node).is_ok_and(place::takes_machines);
    let from = Some(standby.from.as_str());
    if stands_by && place::pick(state, need, from, place::MadeFrom::NOTHING).is_err() {
        let why = format!(
            "its standby {} could not take it over like that, and no other worker could",
            standby.node
        );
        return Err(model::NoRoom {
            why: Some(why),
            lacks: Vec::new(),
        }
        .into());
    }
    ends(state, id);
    Ok(())
}

/// The machine has no standby any more.
pub(super) fn ends(state: &mut State, machine: &str) {
    let _ = change_machine(state, machine, |machine| machine.standby = None);
}

/// Whether the standby `over` names may take `id` over from `from`: it is the
/// one the machine has, by the run of its program that was named, and the
/// machine's worker has said that nothing leaves without its yes.
pub(super) fn may_take_over(
    state: &State,
    id: &str,
    from: &str,
    over: proto::Over,
) -> Result<(), &'static str> {
    let standby = machine_at(state, id)
        .ok()
        .and_then(|machine| machine.standby.as_ref())
        .filter(|standby| standby.generation == over.generation && standby.run == over.run)
        .ok_or("the machine does not have that standby any more")?;
    if standby.from != from {
        return Err("the standby is another worker's");
    }
    match standby.stands {
        true => Ok(()),
        false => Err("the machine's worker has not said yet that it waits for its standby"),
    }
}

/// Ends each standby that what was agreed for it is no longer so: its machine
/// is on another worker, or is to be on none; its level or its disks changed;
/// or its program started again, or left. Looks at the machines the change
/// wrote, and at those of the workers it wrote.
pub(super) fn settle(state: &mut State) {
    let machines = state.table::<Machines>();
    if machines.by::<MachineStandby>(..).next().is_none() {
        return;
    }
    let looked_at: BTreeSet<String> = match (written::<Machines>(state), written::<Members>(state))
    {
        (Some(mut written), Some(members)) => {
            for member in &members {
                written.extend(
                    machines
                        .on::<MachineStandby>(member)
                        .map(|machine| machine.id.clone()),
                );
            }
            written
        }
        _ => machines
            .by::<MachineStandby>(..)
            .map(|machine| machine.id.clone())
            .collect(),
    };
    let ended: Vec<String> = looked_at
        .into_iter()
        .filter(|id| {
            machines.get(id).is_some_and(|machine| {
                machine
                    .standby
                    .as_ref()
                    .is_some_and(|standby| !still_holds(state, machine, standby))
            })
        })
        .collect();
    for id in ended {
        ends(state, &id);
    }
}

fn still_holds(state: &State, machine: &proto::Placed, standby: &proto::Standby) -> bool {
    let its_run = member_at(state, &standby.node)
        .is_ok_and(|member| crate::state::is_worker(member) && member.run == Some(standby.run));
    its_run
        && machine.on.as_deref() == Some(standby.from.as_str())
        && machine.wish == standby.wish
        && level(machine) == model::Level::Restart
        && (runs(machine) || matches!(machine.wanted(), Phase::Running | Phase::Paused))
}

#[cfg(test)]
mod tests;
