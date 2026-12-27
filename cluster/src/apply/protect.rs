//! How a machine is protected, from rules 1010.
//!
//! A level is asked for ([`protect`]) and holds only from when it is known to
//! ([`model::Protection::safe`]): a machine that runs may have been told that
//! writes are safe which its worker alone has. Its worker says so once every
//! flush waits for the pool and the pool has everything written before
//! ([`flushes_wait`]). A machine none of whose disks a worker has is safe at
//! once, and stays so when it starts: a worker opens the disks of a protected
//! machine with the level on.

use super::{
    Answer, Applied, change_machine, create_machine, disks_of, machine_at, malformed, model, noted,
    place, proto, standby, volume, written_by_a_worker,
};
use crate::state::{MachineNotSafe, Machines, State};
use model::Level;

/// The protection a machine is given when it is asked for `level`, not known
/// to hold yet: none for no level, and a refusal for a level these rules do
/// not know.
pub fn asked(state: &State, level: i32) -> Result<Option<model::Protection>, super::Refusal> {
    let unknown = || malformed("a level of protection these rules know");
    match Level::try_from(level) {
        Ok(Level::None) => Ok(None),
        Ok(Level::Restart) if !crate::rules::standby(state) => Err(unknown()),
        Ok(Level::Continue) if !crate::rules::continues(state) => Err(unknown()),
        Ok(level @ (Level::Disk | Level::Restart | Level::Continue)) => {
            Ok(Some(model::Protection {
                level: level as i32,
                safe: false,
            }))
        }
        Err(_) => Err(unknown()),
    }
}

/// A machine that has its level from the first write on: its disks may have
/// been written before, by a worker that has them still, so whether the level
/// holds is for its worker to say.
pub fn create(state: &mut State, change: proto::CreateProtected) -> Applied {
    let machine = change
        .machine
        .ok_or_else(|| malformed("the machine that is made"))?;
    let protection = asked(state, change.level)?;
    create_machine(state, machine, protection)
}

/// The machine is protected at the level asked for, or no longer. Asked for
/// the level it has, it stays as it is. Every level has its flushes wait for
/// the pool, so from one to another nothing is new to its worker but the standby,
/// which is another one from then on ([`standby::settle`]).
pub fn protect(state: &mut State, change: &proto::Protect) -> Applied {
    let asked = asked(state, change.level)?;
    let machine = machine_at(state, &change.machine)?;
    let shape = machine.shape.as_ref();
    standby::takes_level(
        &machine.id,
        asked.as_ref(),
        &place::Need::of(shape),
        shape.and_then(|shape| shape.most.as_ref()),
    )?;
    change_machine(state, &change.machine, |machine| {
        let level = |protection: &Option<model::Protection>| {
            protection.as_ref().map(|protection| protection.level)
        };
        match (&mut machine.protection, asked) {
            (Some(now), Some(asked)) => now.level = asked.level,
            (now, asked) if level(now) != level(&asked) => {
                *now = asked;
                machine.wish += 1;
            }
            _ => {}
        }
        Answer::of(&*machine)
    })
}

/// The worker a protected machine is on says that the level holds. A word
/// about a machine that is protected no more, or that has a disk this worker
/// does not have, changes nothing, and neither does one about an earlier wish:
/// flushes may have waited for nothing since.
pub fn flushes_wait(state: &mut State, by: &str, report: &proto::FlushesWait) -> Applied {
    let machine = machine_at(state, &report.machine)?;
    let on = machine.on.as_deref();
    let by = match by.is_empty() {
        true => on,
        false => Some(by),
    };
    let holds = machine.protection.is_some()
        && machine.wish == report.wish
        && by.is_some()
        && on == by
        && disks_of(machine)
            .iter()
            .filter_map(|disk| volume(state, disk))
            .all(|volume| volume.held.as_deref() == by);
    if holds {
        safe(state, &report.machine, true)?;
    }
    noted()
}

/// Whether the level holds for the machine is known, or no longer.
pub fn safe(state: &mut State, machine: &str, safe: bool) -> Result<(), super::Refusal> {
    let unchanged = machine_at(state, machine)?
        .protection
        .as_ref()
        .is_none_or(|protection| protection.safe == safe);
    if unchanged {
        return Ok(());
    }
    change_machine(state, machine, |machine| {
        if let Some(protection) = &mut machine.protection {
            protection.safe = safe;
        }
    })
}

/// A protected machine that is on no worker, and none of whose disks a worker
/// has, is safe: the pool has all of them.
pub fn settle(state: &mut State) {
    let at_rest: Vec<String> = state
        .table::<Machines>()
        .by_in_order::<MachineNotSafe>(..)
        .filter(|machine| {
            machine.on.is_none()
                && !disks_of(machine)
                    .iter()
                    .any(|disk| super::volume(state, disk).is_some_and(written_by_a_worker))
        })
        .map(|machine| machine.id.clone())
        .collect();
    for machine in at_rest {
        let _ = safe(state, &machine, true);
    }
}

#[cfg(test)]
mod tests;
