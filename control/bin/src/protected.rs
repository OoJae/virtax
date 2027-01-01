//! What of a machine outlives its worker, and what is still to be done after
//! one was recovered: from rules 1010. The first is a wish the machine keeps;
//! the second is no part of the state, and is read from it for each answer.

use std::collections::{BTreeMap, BTreeSet};

use tonic::Status;
use virtax_cluster::apply::fabric::{Scope, scope_of};
use virtax_cluster::proto::{NoStandby, Placed, Protect, Recovery, change::Change};
use virtax_cluster::rules;
use virtax_cluster::state::{Fences, Machines, Networks, State, Volumes};
use virtax_machine::proto::{Level, device};

use crate::api::{Agrees, rules_not_agreed};
use crate::failure;

/// The rules a cluster has to apply before a machine can have `level`.
pub fn needs(level: i32) -> u32 {
    match Level::try_from(level) {
        Ok(Level::Restart) => rules::STANDBY,
        Ok(Level::Continue) => rules::CONTINUE,
        _ => rules::OUTLIVE,
    }
}

/// Proposes that `machine` is protected at `level`, or no longer with
/// [`Level::None`]; refused before anything is proposed while the cluster
/// applies older rules than that level needs. The log names the `person` who
/// said so: whoever looks for why a machine was lost with its worker finds who
/// took its level from it.
pub async fn proposed(
    agrees: &impl Agrees,
    controls: &[String],
    person: &str,
    machine: String,
    level: i32,
) -> Result<Placed, Status> {
    let state = agrees.state();
    let needs = needs(level);
    if virtax_cluster::rules_of(&state) < needs {
        return Err(rules_not_agreed(&state, controls, needs));
    }
    let named = Level::try_from(level).map_or("unknown", |level| level.as_str_name());
    let name = machine.escape_debug();
    tracing::info!(machine = %name, level = named, %person, "somebody says what of the machine is to outlive its worker");
    agrees
        .propose(Change::Protect(Protect { machine, level }))
        .await
}

/// Refuses a net of a connected network for a machine at level continue. The
/// cluster would take it, end the machine's standby and give it none as long as
/// it has the net: the machine would keep the name of its level alone. That
/// level is refused to a machine that has such a net, so the net is refused to
/// a machine that has the level, with the way to have it all the same.
pub fn keeps_continue(
    state: &State,
    machine: &str,
    devices: &[device::Kind],
) -> Result<(), Status> {
    let continues = state
        .table::<Machines>()
        .get(&machine.to_owned())
        .and_then(|placed| placed.protection)
        .is_some_and(|protection| protection.level() == Level::Continue);
    let networks = state.table::<Networks>();
    let connected = |device: &device::Kind| match device {
        device::Kind::Net(net) => networks
            .get(&net.network)
            .is_some_and(|network| scope_of(state, network) != Scope::Cluster),
        device::Kind::Block(_) => false,
    };
    if !continues || !devices.iter().any(connected) {
        return Ok(());
    }
    let why = "level continue does not take machines with a net on a connected network: protect it at level restart first to give it this one";
    Err(failure::of_refusal(
        NoStandby {
            machine: machine.to_owned(),
            why: why.to_owned(),
        }
        .into(),
    ))
}

/// Whether every write `machine` was told is safe is in the pool.
pub fn is_safe(machine: &Placed) -> bool {
    machine
        .protection
        .as_ref()
        .is_some_and(|protection| protection.level() != Level::None && protection.safe)
}

/// The worker that takes `machine` over by itself when its own is lost; none
/// while there is none that could.
pub fn standby_of(machine: &Placed) -> Option<&String> {
    let standby = machine.standby.as_ref()?;
    standby.stands.then_some(&standby.node)
}

/// The disks `machine` has as blocks.
pub fn disks_of(machine: &Placed) -> impl Iterator<Item = &String> {
    machine
        .shape
        .iter()
        .flat_map(|shape| &shape.devices)
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Block(block)) => Some(&block.disk),
            Some(device::Kind::Net(_)) | None => None,
        })
}

/// Which workers may still write to a volume that was recovered from them:
/// read once for an answer, however many machines it is of.
pub struct Recoveries(BTreeMap<String, BTreeSet<String>>);

impl Recoveries {
    pub fn of(state: &State) -> Self {
        let mut by_volume: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for fence in state.table::<Fences>().in_order() {
            by_volume
                .entry(fence.volume.clone())
                .or_default()
                .insert(fence.node.clone());
        }
        Self(by_volume)
    }

    /// What is still to be done after `machine` was recovered; none when it
    /// never was, or all of it is done.
    pub fn of_machine(&self, state: &State, machine: &Placed) -> Option<Recovery> {
        let volumes = state.table::<Volumes>();
        let mut recovery = Recovery::default();
        let mut from = BTreeSet::new();
        for disk in disks_of(machine).collect::<BTreeSet<_>>() {
            from.extend(self.0.get(disk).into_iter().flatten().cloned());
            if let Some(volume) = volumes.get(disk).filter(|volume| volume.lost.is_some()) {
                recovery.disks.push(disk.clone());
                recovery.on = recovery.on.or_else(|| volume.held.clone());
            }
        }
        recovery.from = from.into_iter().collect();
        (recovery != Recovery::default()).then_some(recovery)
    }
}

/// How many layers were recovered from each worker that it may still write
/// to.
pub fn fenced(state: &State) -> BTreeMap<String, u64> {
    let mut fenced = BTreeMap::new();
    for fence in state.table::<Fences>().in_order() {
        *fenced.entry(fence.node.clone()).or_default() += 1;
    }
    fenced
}

#[cfg(test)]
#[path = "protected_tests.rs"]
mod tests;
