//! Whose a disk is, from rules 1010.
//!
//! A worker writes to the disks of a machine long before the cluster has
//! agreed a word of it: it starts the machine as soon as it knows that it is
//! to, and pushes what the machine writes. When that worker is lost, all that
//! it pushed has to be found, and nobody else may have written to the same
//! layer by then. So a live layer has one writer, the worker that holds its
//! disk, and the cluster knows which one before the first write:
//!
//! - a machine that is placed on a worker has its disks there from that change
//!   on, and not only once the worker says that it runs ([`settle`]);
//! - only that worker is given places for the disk's live layer ([`has_it`]);
//! - and the disk is its own until it has let go of it with no layer of it
//!   unfinished ([`unfinished`]).

use std::collections::BTreeSet;

use super::{
    Is, Refusal, disk_layer, disks_of, machine_of, open_on, proto, recover::unmade, using, volume,
    volumes_with, whole_layer, written,
};
use crate::state::{Disks, Machines, State, Volumes};

/// What a change leaves on a worker has its disks there.
pub fn settle(state: &mut State) {
    if crate::rules::outlive(state) {
        take_along(state, looked_at(state));
    }
}

/// The cluster was raised to these rules: every machine that was placed before
/// has its disks with it from here on.
pub fn raised(state: &mut State) {
    take_along(state, every_machine(state));
}

/// Each of `machines` that is on a worker has its disks there: every one that
/// nobody has is that worker's from here on. A disk that is still being made is
/// left to the worker that makes it.
fn take_along(state: &mut State, machines: BTreeSet<String>) {
    let mut taken: Vec<(String, String, bool)> = Vec::new();
    for id in machines {
        let Some((machine, on)) =
            machine_of(state, &id).and_then(|machine| machine.on.clone().map(|on| (machine, on)))
        else {
            continue;
        };
        // A disk that is plugged into a running machine again is open on its
        // worker at once, and a word of before that lets it go comes after.
        let is_nobodys = |volume: &proto::Volume| {
            volume.held.is_none() && volume.open.as_ref().is_none_or(|open| *open == on)
        };
        let nobodys = disks_of(machine)
            .into_iter()
            .filter(|disk| volume(state, disk).is_some_and(is_nobodys) && !unmade(state, disk));
        let open = open_on(machine).is_some();
        taken.extend(nobodys.map(|disk| (disk, on.clone(), open)));
    }
    for (disk, on, open) in taken {
        state.update::<Volumes, _>(&disk, |volume| {
            volume.open = open.then(|| on.clone());
            volume.held = Some(on);
        });
    }
}

/// The machines the change being applied may have left on a worker with a disk
/// nobody has: those it wrote, and those of the disks it wrote.
fn looked_at(state: &State) -> BTreeSet<String> {
    let (Some(mut machines), Some(volumes), Some(disks)) = (
        written::<Machines>(state),
        written::<Volumes>(state),
        written::<Disks>(state),
    ) else {
        return every_machine(state);
    };
    machines.extend(volumes.union(&disks).filter_map(|disk| using(state, disk)));
    machines
}

fn every_machine(state: &State) -> BTreeSet<String> {
    state
        .table::<Machines>()
        .in_order()
        .map(|machine| machine.id.clone())
        .collect()
}

/// Whether `by` may be given a place for the disk layer `layer`: a live layer
/// is written by the worker that holds its disk and by nobody else. A layer
/// that takes no more writes is for whoever finishes it to ask for, and one of
/// a disk that is being made for the worker that makes it.
pub fn has_it(state: &State, by: &str, layer: &str) -> Result<(), Refusal> {
    let anothers = volumes_with(state, layer).find(|volume| {
        let live = volume
            .chain
            .last()
            .is_some_and(|top| top.is() == Is::Live && top.layer == layer);
        live && volume.held.as_deref().or(volume.open.as_deref()) != Some(by)
            && !unmade(state, &volume.name)
    });
    match anothers {
        Some(volume) => Err(proto::NotItsVolume {
            volume: volume.name.clone(),
            node: String::from(by),
        }
        .into()),
        None => Ok(()),
    }
}

/// Whether `by` has yet to finish a layer of `disk`: it has places for one that
/// is not whole. Nobody else would finish it, or even read all of it: what of
/// it is not in the pool yet, only `by` has.
pub fn unfinished(state: &State, by: &str, disk: &str) -> bool {
    !unmade(state, disk)
        && volume(state, disk)
            .into_iter()
            .flat_map(|volume| &volume.chain)
            .map(|known| disk_layer(&known.layer))
            .any(|layer| {
                !whole_layer(state, &layer) && state.segments().held_by(by, &layer).next().is_some()
            })
}

#[cfg(test)]
mod tests;
