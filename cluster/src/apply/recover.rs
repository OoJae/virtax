//! What a worker that is gone had, given to another: from rules 1010.
//!
//! A worker can be lost with machines on it. What is left of them is what it
//! had pushed of their disks to the pool, and two agreed changes give that to
//! another worker. [`recover`] is the first: from it on the volumes are the
//! other worker's and lost, nobody opens them, and no word of the worker that
//! had them counts any more. [`recovered`] is the second, the word of the
//! worker that has them now: it has read what the old one left in the pool
//! and closed it. Nothing is changed between the two that would have to be
//! undone, so when the second worker is lost as well, the first change is
//! simply made again for a third.
//!
//! A write the old worker sent before it was lost can reach the pool at any
//! time after. A fence for each layer it was writing ([`Fences`]) keeps the
//! places it had of that layer from being used for anything else, until it
//! says that no such write is under way ([`writes_no_more`]) or is off for
//! good ([`off_for_good`]).
//!
//! The same two changes serve a worker that lost its power and is back, which
//! recovers from itself: its own log may be shorter than what the pool has.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Answer, Applied, Is, Phase, Refusal, chain_layer, change_machine, disk_at, disk_layer,
    disks_of, given, known_layer, left, machine_at, malformed, member_at, memory_layer, model,
    noted, place, pool, proto, settle_drains, settle_points, standby, stored_layer, stored_whole,
    transitioned, using, volume, volumes_with, whole_layer, worker_at, worker_gone,
    written_by_a_worker,
};
use crate::state::{
    ByHidden, Carried, FenceByVolume, Fences, MachineMoving, MachineOn, Machines, Makings, Points,
    Region, Regions, ReportedUpTo, State, Taken, Unready, VolumeByHolder, Volumes,
};
use proto::left_behind::What as Left;
use proto::recover::What;
use proto::reported::Reported;
use proto::stored_layer_name::Name;

fn not_recovered(what: &str, why: impl Into<String>) -> Refusal {
    proto::NotRecovered {
        what: String::from(what),
        why: why.into(),
    }
    .into()
}

/// A volume that is taken from the worker that is gone, with the layers of it
/// that are to be closed.
struct Taking {
    volume: String,
    layers: Vec<proto::lost::Layer>,
}

pub(super) fn recover(state: &mut State, change: &proto::Recover) -> Applied {
    given(&change.from, "the worker it is recovered from")?;
    given(&change.attempt, "the attempt, drawn anew for each recovery")?;
    if let Some(answer) = under_way(state, change) {
        return Ok(answer);
    }
    is_gone(state, change)?;
    match &change.what {
        Some(What::Machine(machine)) => machine_from(state, change, machine),
        Some(What::Disk(disk)) => disk_from(state, change, disk),
        None => Err(malformed("the machine or the disk that is recovered")),
    }
}

/// Refuses what would be taken from a worker that is not known to be gone. A
/// worker that recovers from itself takes nothing from another. A standby need
/// not know: it takes over by what was agreed when it became one. Everybody
/// else says what they had heard when they judged so, and it must be all there
/// is.
fn is_gone(state: &State, change: &proto::Recover) -> Result<(), Refusal> {
    let from = change.from.as_str();
    let machine = match &change.what {
        Some(What::Machine(machine)) => Some(machine),
        Some(What::Disk(_)) | None => None,
    };
    if let Some(over) = change.over {
        let machine = machine.ok_or_else(|| malformed("the machine that is taken over"))?;
        if change.on == from {
            return Err(malformed("another worker than the one it is taken from"));
        }
        return standby::may_take_over(state, machine, from, over)
            .map_err(|why| not_recovered(machine, why));
    }
    if change.on == from {
        return Ok(());
    }
    has_not_spoken(state, from, change.heard)?;
    let standby = machine
        .and_then(|machine| machine_at(state, machine).ok())
        .filter(|machine| machine.on.as_deref() == Some(from))
        .and_then(|machine| machine.standby.as_ref())
        .filter(|standby| standby.stands);
    let why = match (standby, &change.standby) {
        (None, None) => return Ok(()),
        (Some(standby), Some(judged)) if standby.generation == judged.generation => {
            return has_not_spoken(state, &standby.node, judged.heard);
        }
        (Some(standby), None) => format!(
            "{} stands by for the machine, and nothing is said of it",
            standby.node
        ),
        (_, Some(_)) => {
            format!("the standby it was judged with has ended, and {from} may go on alone since")
        }
    };
    Err(not_recovered(machine.map_or(from, String::as_str), why))
}

fn has_not_spoken(state: &State, node: &str, before: Option<proto::Heard>) -> Result<(), Refusal> {
    match spoke_since(state, node, before) {
        true => Err(not_recovered(
            node,
            "it has reported since it was judged gone",
        )),
        false => Ok(()),
    }
}

/// The answer to a recovery that was agreed already and is not over: every
/// volume it names is lost under its attempt. A word that comes twice changes
/// nothing the second time. One of a standby names none: then it is every
/// volume of the machine that is lost under it.
fn under_way(state: &State, change: &proto::Recover) -> Option<Answer> {
    let under_it = |known: &&proto::Volume| {
        known
            .lost
            .as_ref()
            .is_some_and(|lost| lost.attempt == change.attempt)
    };
    let volumes: Vec<&proto::Volume> = match (&change.what, change.over) {
        (Some(What::Machine(id)), Some(_)) => disks_of(machine_at(state, id).ok()?)
            .iter()
            .filter_map(|disk| volume(state, disk))
            .filter(under_it)
            .collect(),
        _ => change
            .taken
            .iter()
            .map(|taken| volume(state, &taken.volume).filter(under_it))
            .collect::<Option<_>>()?,
    };
    Some(Answer::of(&proto::Recovering {
        on: volumes.last()?.held.clone()?,
        volumes: volumes.iter().map(|known| known.name.clone()).collect(),
    }))
}

/// What `state` has heard of `node` last. Whoever judges that a worker is gone
/// reads this first and only then asks around, and names it in what it
/// proposes.
pub fn heard(state: &State, node: &str) -> Option<proto::Heard> {
    let (incarnation, sequence) = state.table::<ReportedUpTo>().told(node)?;
    Some(proto::Heard {
        incarnation,
        sequence,
    })
}

/// The standby that could take `machine` over from `from`, with what `state`
/// has heard of it last: whoever says that `from` is gone says so of both, and
/// names it. None while there is none that could.
pub fn judged_with(
    state: &State,
    machine: &proto::Placed,
    from: &str,
) -> Option<proto::JudgedWith> {
    let standby = machine.standby.as_ref()?;
    (standby.stands && standby.from == from).then(|| proto::JudgedWith {
        generation: standby.generation,
        heard: heard(state, &standby.node),
    })
}

/// Whether `node` has said anything since `heard`. A worker that was off runs
/// nothing before the cluster has agreed a report of its new run, so while it
/// has not, a word that it is gone is still true however late it comes; once
/// it has, the worker may run again what the word would take from it.
fn spoke_since(state: &State, node: &str, before: Option<proto::Heard>) -> bool {
    let said = |heard: Option<proto::Heard>| heard.map(|heard| (heard.incarnation, heard.sequence));
    said(heard(state, node)) > said(before)
}

/// What a recovery of `what` from `from` takes, as `state` has it: what
/// whoever proposes one names in it, so that it is refused when it lands on a
/// state that is another by then.
pub fn takes(state: &State, from: &str, what: &What) -> Vec<proto::recover::Taken> {
    let taken = |volume: &proto::Volume| proto::recover::Taken {
        volume: volume.name.clone(),
        newest: newest(volume),
    };
    match what {
        What::Machine(id) => machine_at(state, id)
            .map(|machine| of_machine(state, from, machine).map(taken).collect())
            .unwrap_or_default(),
        What::Disk(id) => volume(state, id)
            .into_iter()
            .filter(|volume| had(state, from, volume))
            .map(taken)
            .collect(),
    }
}

fn newest(volume: &proto::Volume) -> String {
    volume
        .chain
        .last()
        .map(|top| top.layer.clone())
        .unwrap_or_default()
}

/// The volumes of `machine` that `from` had. Of a machine that is on it, it
/// may have opened any before it said so, but for one that another worker
/// still has.
fn of_machine<'s>(
    state: &'s State,
    from: &str,
    machine: &proto::Placed,
) -> impl Iterator<Item = &'s proto::Volume> {
    let was_there = machine.on.as_deref() == Some(from);
    let disks: BTreeSet<String> = disks_of(machine).into_iter().collect();
    disks
        .into_iter()
        .filter_map(|disk| volume(state, &disk))
        .filter(move |volume| match was_there {
            true => volume
                .held
                .as_deref()
                .or(volume.open.as_deref())
                .is_none_or(|by| by == from),
            false => had(state, from, volume),
        })
}

/// Whether no machine ever had `disk`: it is still being made, or it could
/// not be. What a worker that is gone wrote of it is the beginning of an
/// image and no more: it is never closed as if it were all of it, and the
/// worker that makes disks next begins anew.
pub(super) fn unmade(state: &State, disk: &str) -> bool {
    state.table::<Makings>().get(&String::from(disk)).is_some()
        || disk_at(state, disk).is_ok_and(|disk| !disk.ready && disk.failed.is_some())
}

/// Recovers a machine: with it every volume of it that `from` had. A machine
/// `from` ran, or was to run, is stopped there; one that was wanted running
/// is wanted so on the worker it goes to, and starts there from its disks.
/// Every other one rests stopped: what it had in memory is gone, or is newer
/// than its disks may be. A machine that is on another worker stays there,
/// and what `from` still had of its disks goes to that one.
///
/// A worker that recovers from itself takes back only its disks: it closes
/// them and lets them go as it would have, and a machine that is not on it
/// starts where it was to start.
fn machine_from(state: &mut State, change: &proto::Recover, id: &str) -> Applied {
    let machine = machine_at(state, id)?.clone();
    let from = change.from.as_str();
    let was_there = machine.on.as_deref() == Some(from);
    let elsewhere = machine.on.clone().filter(|_| !was_there);
    cut_of_all(state, &machine, change)?;
    let taking = as_named(state, change, id, of_machine(state, from, &machine))?;
    if taking.is_empty() && !was_there {
        return Err(not_recovered(
            id,
            format!("{from} has nothing of the machine"),
        ));
    }
    let runs = machine.wanted() == Phase::Running;
    let to_itself = change.on == from;
    let on = match (&elsewhere, runs) {
        (Some(_), _) if to_itself => {
            worker_at(state, from)?;
            change.on.clone()
        }
        (Some(there), _) if change.on.is_empty() || change.on == *there => there.clone(),
        (Some(there), _) => {
            return Err(not_recovered(
                id,
                format!("the machine is on {there}, and its disks go there"),
            ));
        }
        (None, true) => goes_to(
            state,
            change,
            place::Need::of_machine(state, &machine),
            place::MadeFrom {
                point: None,
                disks: &disks_of(&machine),
            },
        )?,
        (None, false) if taking.is_empty() => String::new(),
        (None, false) => goes_to(
            state,
            change,
            place::Need::default(),
            place::MadeFrom::NOTHING,
        )?,
    };
    let starts_over = starts_over(state, &machine);
    let volumes = give(state, change, &on, taking);
    if elsewhere.is_none() {
        // The standby's copy of the memory lies on layers of it, which nothing
        // else may name. It says what the machine has as it goes on with it, and
        // so does whoever starts it anew.
        let regions: Vec<Region> = match goes_on(&machine, change) {
            true => {
                let all = state.table::<Regions>().of_machine(id).cloned();
                let numbered = (0u64..).zip(all);
                numbered
                    .map(|(ordinal, region)| Region { ordinal, region })
                    .collect()
            }
            false => Vec::new(),
        };
        transitioned(
            state,
            proto::Transition {
                machine: String::from(id),
                to: Phase::Stopped as i32,
                on: String::new(),
            },
        )?;
        change_machine(state, id, |machine| {
            if !starts_over {
                machine.from = None;
            }
            machine.waiting = None;
            machine.standby = None;
            if runs {
                machine.set_wanted(Phase::Running);
                machine.on = (was_there || !to_itself).then(|| on.clone());
            }
        })?;
        let Ok(()) = state.put_many::<Regions>(regions);
        settle_drains(state);
    }
    Ok(Answer::of(&proto::Recovering { on, volumes }))
}

/// Recovers a disk no machine has.
fn disk_from(state: &mut State, change: &proto::Recover, id: &str) -> Applied {
    disk_at(state, id)?;
    if let Some(machine) = using(state, id) {
        return Err(model::DiskInUse {
            disk: String::from(id),
            machine,
        }
        .into());
    }
    let taking = as_named(
        state,
        change,
        id,
        volume(state, id)
            .into_iter()
            .filter(|volume| had(state, &change.from, volume)),
    )?;
    if taking.is_empty() {
        return Err(not_recovered(
            id,
            format!("{} has nothing of the disk", change.from),
        ));
    }
    let on = goes_to(
        state,
        change,
        place::Need::default(),
        place::MadeFrom::NOTHING,
    )?;
    let volumes = give(state, change, &on, taking);
    Ok(Answer::of(&proto::Recovering { on, volumes }))
}

/// Whether `from` had something of `volume` that is lost with it: it holds
/// it or has it open, or nobody does and `from` was still finishing a layer
/// of it.
fn had(state: &State, from: &str, volume: &proto::Volume) -> bool {
    if unmade(state, &volume.name) {
        return false;
    }
    match written_by_a_worker(volume) {
        true => volume.held.as_deref().or(volume.open.as_deref()) == Some(from),
        false => volume.chain.iter().any(|known| {
            let name = disk_layer(&known.layer);
            !whole_layer(state, &name) && state.segments().held_by(from, &name).next().is_some()
        }),
    }
}

/// `taken`, each with the layers of it to close, when they are the volumes
/// the change names and each is as the change has it.
fn as_named<'s>(
    state: &'s State,
    change: &proto::Recover,
    what: &str,
    taken: impl Iterator<Item = &'s proto::Volume>,
) -> Result<Vec<Taking>, Refusal> {
    let named: BTreeMap<&str, &str> = change
        .taken
        .iter()
        .map(|taken| (taken.volume.as_str(), taken.newest.as_str()))
        .collect();
    let mut taking = Vec::new();
    for volume in taken {
        if change.over.is_none()
            && named.get(volume.name.as_str()).copied() != Some(newest(volume).as_str())
        {
            return Err(not_recovered(
                what,
                format!(
                    "the disk {} is not as it was when {} was found gone",
                    volume.name, change.from
                ),
            ));
        }
        taking.push(Taking {
            volume: volume.name.clone(),
            layers: left_open(state, &change.from, volume, &change.at),
        });
    }
    if change.over.is_some() && named.is_empty() {
        return Ok(taking);
    }
    if named.len() != taking.len() || named.len() != change.taken.len() {
        return Err(not_recovered(
            what,
            format!(
                "{} does not have every disk the recovery takes from it",
                change.from
            ),
        ));
    }
    Ok(taking)
}

/// The worker that gets what is recovered: the one named, when it can take
/// it, or the one the cluster picks; `from` itself when it is named, as it is
/// when it lost its power and is back. A standby has had its room since it
/// became one.
fn goes_to(
    state: &State,
    change: &proto::Recover,
    need: place::Need,
    made: place::MadeFrom<'_>,
) -> Result<String, Refusal> {
    if change.on == change.from {
        worker_at(state, &change.on)?;
        return Ok(change.on.clone());
    }
    if change.over.is_some() && is_its_standby(state, change) {
        return Ok(change.on.clone());
    }
    place::on(state, &change.on, need, Some(&change.from), made)
}

/// Whether the machine goes to the worker that stands by for it.
fn is_its_standby(state: &State, change: &proto::Recover) -> bool {
    let Some(What::Machine(id)) = &change.what else {
        return false;
    };
    machine_at(state, id)
        .ok()
        .and_then(|machine| machine.standby.as_ref())
        .is_some_and(|standby| standby.node == change.on)
}

/// The layers of `volume` that somebody gone was writing, each with who it
/// was. What an earlier recovery found stays as it found it: whoever had the
/// volume since has only read those. One that `at` names is closed where the cut
/// has it.
fn left_open(
    state: &State,
    from: &str,
    volume: &proto::Volume,
    at: &[proto::LogAt],
) -> Vec<proto::lost::Layer> {
    let before: BTreeMap<&str, &proto::lost::Layer> = volume
        .lost
        .iter()
        .flat_map(|lost| &lost.layers)
        .map(|lost| (lost.layer.as_str(), lost))
        .collect();
    let cut = |layer: &str| {
        let at = at.iter().find(|at| at.layer == layer)?;
        Some(proto::lost::End {
            end: at.end,
            sequence: at.sequence,
        })
    };
    volume
        .chain
        .iter()
        .filter_map(|known| match before.get(known.layer.as_str()) {
            Some(lost) => Some((*lost).clone()),
            None => Some(proto::lost::Layer {
                layer: known.layer.clone(),
                by: written_by(state, from, known)?,
                at: cut(&known.layer),
            }),
        })
        .collect()
}

/// Whether the standby that takes `machine` over goes on with its memory.
fn goes_on(machine: &proto::Placed, change: &proto::Recover) -> bool {
    let standby = machine.standby.as_ref();
    change.over.is_some() && standby.is_some_and(|standby| standby.continues.is_some())
}

/// Whether a take-over names the live layer of every disk of `machine` where the
/// standby goes on from a cut of it, and else none: all of them are closed at one
/// cut, or each at its end.
fn cut_of_all(
    state: &State,
    machine: &proto::Placed,
    change: &proto::Recover,
) -> Result<(), Refusal> {
    let live = match goes_on(machine, change) {
        true => standby::lives_of(state, machine),
        false => Vec::new(),
    };
    let live: BTreeSet<&str> = live.iter().map(String::as_str).collect();
    let named: BTreeSet<&str> = change.at.iter().map(|at| at.layer.as_str()).collect();
    match named == live && named.len() == change.at.len() {
        true => Ok(()),
        false => Err(not_recovered(
            &machine.id,
            "the cut it would go on from is not one of its disks as they are",
        )),
    }
}

/// Which worker that is gone was writing `known`. The live layer was
/// `from`'s, and so was one that is not whole and that nobody has a place
/// for: it got no write, or none that left the worker. One that others have
/// places for was somebody's the machine moved away from: none when that one
/// lives, as it will finish it.
fn written_by(state: &State, from: &str, known: &proto::ChainLayer) -> Option<String> {
    if known.is() == Is::Live {
        return Some(String::from(from));
    }
    let name = disk_layer(&known.layer);
    if whole_layer(state, &name) {
        return None;
    }
    let holders: BTreeSet<&str> = state
        .segments()
        .held_for(&name)
        .map(|(_, held)| held.by.as_str())
        .collect();
    if holders.is_empty() || holders.contains(from) {
        return Some(String::from(from));
    }
    holders
        .into_iter()
        .find(|holder| worker_gone(state, Some(holder)))
        .map(String::from)
}

/// Whether `machine` was to start from a point that is ready and has written
/// nothing to its disks since: it never said that it ran, and the pool has
/// no place of the newest layer of any of them. It starts from that point
/// again, with what the point has in memory.
fn starts_over(state: &State, machine: &proto::Placed) -> bool {
    let Some(from) = machine.from.as_ref() else {
        return false;
    };
    let named = state
        .table::<Carried>()
        .on::<ByHidden>(from)
        .map(|carried| carried.point.clone())
        .next()
        .unwrap_or_else(|| from.clone());
    let ready = state
        .table::<Points>()
        .get(&named)
        .is_some_and(|point| point.ready && point.failed.is_none());
    ready
        && machine.phase() == Phase::Stopped
        && disks_of(machine).iter().all(|disk| {
            volume(state, disk)
                .and_then(|volume| volume.chain.last())
                .is_none_or(|top| !pool::has_segments(state, &disk_layer(&top.layer)))
        })
}

/// Gives each volume of `taking` to `on`, lost until that worker has closed
/// it, and fences off its layers from the workers that had them. A node that is
/// no member any more has no place left to write to, and nobody would ever lift
/// a fence of it. Says which there are to close.
fn give(state: &mut State, change: &proto::Recover, on: &str, taking: Vec<Taking>) -> Vec<String> {
    let mut volumes = Vec::new();
    for Taking { volume, layers } in taking {
        let mut fenced = BTreeSet::new();
        for lost in &layers {
            for node in [&lost.by, &change.from] {
                if member_at(state, node).is_ok() {
                    fenced.insert((node.clone(), lost.layer.clone()));
                }
            }
        }
        for (node, layer) in fenced {
            let Ok(_) = state.put::<Fences>(proto::Fence {
                node,
                layer,
                volume: volume.clone(),
            });
        }
        let closes = !layers.is_empty();
        state.update::<Volumes, _>(&volume, |known| {
            known.open = None;
            known.held = closes.then(|| String::from(on));
            known.left = None;
            known.lost = closes.then(|| proto::Lost {
                attempt: change.attempt.clone(),
                layers,
            });
        });
        if closes {
            volumes.push(volume);
        }
    }
    volumes
}

/// A layer a report closes, with the places of it to seal.
struct Closing {
    layer: String,
    places: Vec<u64>,
    /// Whether anything was ever written to it.
    written: bool,
}

/// The worker that holds a lost volume has closed it. Every layer named is
/// whole from here on, made of the places named and no other: what the old
/// worker began in a place of its own and is not named stays that one's. The
/// volume goes on in a new live layer, on top of the old one, or in its place
/// when nothing was written to that. The report is taken as a whole or
/// refused as a whole, and it frees nothing.
pub(super) fn recovered(state: &mut State, by: &str, report: &proto::Recovered) -> Applied {
    given(by, "the worker that closed the volume")?;
    given(&report.volume, "the volume that is closed")?;
    let mut named = BTreeMap::new();
    for layer in &report.layers {
        named.insert(layer.layer.as_str(), pool::places_of_runs(&layer.runs)?);
    }
    let refused = |why| not_recovered(&report.volume, why);
    if named.len() != report.layers.len() {
        return Err(refused("a layer is named twice"));
    }
    let closed = closes(state, by, report, named).map_err(refused)?;
    for closing in &closed {
        if closing.written || !is_top(state, &report.volume, &closing.layer) {
            let name = disk_layer(&closing.layer);
            state.seal_places(&name, &closing.places);
            stored_whole(state, name);
            closed_for_others(state, &report.volume, &closing.layer);
        }
    }
    let written: BTreeSet<&str> = closed
        .iter()
        .filter(|closing| closing.written)
        .map(|closing| closing.layer.as_str())
        .collect();
    state.update::<Volumes, _>(&report.volume, |volume| {
        volume.lost = None;
        let Some(top) = volume.chain.last_mut().filter(|top| top.is() == Is::Live) else {
            return;
        };
        match written.contains(top.layer.as_str()) {
            true => {
                top.set_is(Is::Frozen);
                volume.chain.push(chain_layer(&report.live, Is::Live));
            }
            false => top.layer.clone_from(&report.live),
        }
    });
    if !report.live.is_empty() {
        known_layer(state, disk_layer(&report.live));
    }
    settle_points(state);
    noted()
}

/// Whether `layer` is the live layer of `disk`.
fn is_top(state: &State, disk: &str, layer: &str) -> bool {
    volume(state, disk)
        .and_then(|volume| volume.chain.last())
        .is_some_and(|top| top.is() == Is::Live && top.layer == layer)
}

/// What the report closes, when the state is as it expects it; why not, when
/// it is not.
fn closes(
    state: &State,
    by: &str,
    report: &proto::Recovered,
    mut named: BTreeMap<&str, Vec<(String, u64)>>,
) -> Result<Vec<Closing>, &'static str> {
    let volume = volume(state, &report.volume).ok_or("no such volume")?;
    let lost = volume
        .lost
        .as_ref()
        .ok_or("the volume is not lost, or is closed already")?;
    if volume.held.as_deref() != Some(by) {
        return Err("another worker has the volume now");
    }
    if lost.attempt != report.attempt {
        return Err("the volume was recovered again since");
    }
    let new_live = volume
        .chain
        .last()
        .is_some_and(|top| top.is() == Is::Live)
        .then_some(report.live.as_str());
    match new_live {
        Some("") => return Err("the volume's new live layer is not named"),
        None if !report.live.is_empty() => return Err("the volume has no live layer"),
        Some(live)
            if stored_layer(state, &disk_layer(live)).is_some()
                || volumes_with(state, live).next().is_some()
                || pool::has_segments(state, &disk_layer(live)) =>
        {
            return Err("the volume's new live layer is one the cluster has already");
        }
        Some(_) | None => {}
    }
    let mut closed = Vec::new();
    for lost in &lost.layers {
        let places = named
            .remove(lost.layer.as_str())
            .ok_or("a layer that was lost is not named")?;
        let written = !places.is_empty();
        if !written && somebody_wrote(state, by, &lost.layer) {
            return Err(
                "a layer it says nothing was written to is one another worker has places for",
            );
        }
        let places =
            state
                .segments()
                .makes_up(&disk_layer(&lost.layer), places, &[&lost.by, by])?;
        closed.push(Closing {
            layer: lost.layer.clone(),
            places,
            written,
        });
    }
    match named.is_empty() {
        true => Ok(closed),
        false => Err("a layer is named that was not lost"),
    }
}

/// Whether a worker has a place for the lost `layer` that is neither fenced off
/// from it nor closes it: no recovery knows of what that one wrote. The rules
/// leave no such worker ([`super::holder`]). Should there be one all the same,
/// the layer is not to be taken for an empty one.
fn somebody_wrote(state: &State, by: &str, layer: &str) -> bool {
    state
        .segments()
        .held_for(&disk_layer(layer))
        .map(|(_, held)| held.by.as_str())
        .any(|holder| {
            holder != by && !fenced(state, holder, layer) && !closing(state, holder, layer)
        })
}

/// `layer`, closed for `disk`, is whole for every other volume that lost it
/// too: nobody closes it a second time, which would leave it with two maps.
/// One that has nothing left to close is lost no more.
fn closed_for_others(state: &mut State, disk: &str, layer: &str) {
    let others: Vec<String> = volumes_with(state, layer)
        .filter(|volume| volume.name != disk && loses(volume, layer))
        .map(|volume| volume.name.clone())
        .collect();
    for other in others {
        state.update::<Volumes, _>(&other, |volume| {
            if let Some(lost) = &mut volume.lost {
                lost.layers.retain(|lost| lost.layer != layer);
            }
            volume.lost.take_if(|lost| lost.layers.is_empty());
        });
    }
}

/// Whether `volume` is lost with `layer`.
fn loses(volume: &proto::Volume, layer: &str) -> bool {
    volume
        .lost
        .iter()
        .flat_map(|lost| &lost.layers)
        .any(|lost| lost.layer == layer)
}

/// Whether the places of `layer` are what it is yet to be read from: it is
/// not whole, and some disk that was ready has it.
fn needed(state: &State, layer: &str) -> bool {
    !whole_layer(state, &disk_layer(layer))
        && volumes_with(state, layer).any(|volume| !unmade(state, &volume.name))
}

/// `node`'s fences, by layer.
fn fences_of<'s>(state: &'s State, node: &str) -> impl Iterator<Item = &'s proto::Fence> {
    let node = String::from(node);
    state
        .table::<Fences>()
        .scan((node.clone(), String::new(), String::new())..)
        .take_while(move |fence| fence.node == node)
}

fn fenced(state: &State, node: &str, layer: &str) -> bool {
    let layer = String::from(layer);
    state
        .table::<Fences>()
        .scan((String::from(node), layer.clone(), String::new())..)
        .next()
        .is_some_and(|fence| fence.node == node && fence.layer == layer)
}

/// Whether `node` lost `disk` and may still write to a layer of it.
fn lost_it(state: &State, node: &str, disk: &str) -> bool {
    state
        .table::<Fences>()
        .count::<FenceByVolume>(&(String::from(node), String::from(disk)))
        > 0
}

/// `node` says that no write of its own to these layers is under way and none
/// will be: what it still holds for them is free, and nothing keeps them from
/// others any more. A layer that is yet to be closed is passed over, as the
/// places it holds are what the layer is read from: its fence stays, and the
/// worker says so again once the layer is closed.
pub(super) fn writes_no_more(state: &mut State, by: &str, report: &proto::WritesNoMore) -> Applied {
    given(&report.node, "the worker that writes no more")?;
    if !by.is_empty() && by != report.node {
        return Err(malformed("a worker's word about its own writes"));
    }
    let layers: BTreeSet<&str> = report.layers.iter().map(String::as_str).collect();
    for layer in layers {
        if !fenced(state, &report.node, layer) || needed(state, layer) {
            continue;
        }
        lift(state, &report.node, layer);
        state.let_go_of(&disk_layer(layer), &report.node);
    }
    noted()
}

fn lift(state: &mut State, node: &str, layer: &str) {
    let keys: Vec<(String, String, String)> = fences_of(state, node)
        .filter(|fence| fence.layer == layer)
        .map(|fence| {
            (
                fence.node.clone(),
                fence.layer.clone(),
                fence.volume.clone(),
            )
        })
        .collect();
    for key in keys {
        state.delete::<Fences>(&key);
    }
}

/// `node` leaves, and no word of it counts once it is no member. So it goes
/// only when nobody waits for one, and when nothing it sent can still land
/// where something of another's may be by then: it has no disk, and no place
/// in the pool that it has not given back.
pub(super) fn has_nothing(state: &State, node: &str) -> Result<(), Refusal> {
    let mut writes: BTreeSet<String> = fences_of(state, node)
        .map(|fence| fence.layer.clone())
        .collect();
    if writes.is_empty() {
        has_no_disk(state, node)?;
        for layer in layers_held(state, node) {
            is_waited_for(state, node, layer)?;
            writes.extend(layer.name.as_ref().map(|name| match name {
                Name::Disk(name) | Name::Memory(name) | Name::State(name) => name.clone(),
            }));
        }
    }
    match writes.is_empty() {
        true => Ok(()),
        false => Err(proto::StillWrites {
            node: String::from(node),
            layers: writes.into_iter().collect(),
        }
        .into()),
    }
}

fn has_no_disk(state: &State, node: &str) -> Result<(), Refusal> {
    let held = state
        .table::<Volumes>()
        .on::<VolumeByHolder>(&String::from(node))
        .next();
    match held {
        Some(volume) => Err(model::DiskNotLetGo {
            disk: volume.name.clone(),
            worker: String::from(node),
        }
        .into()),
        None => Ok(()),
    }
}

/// Every layer `node` has a place for, each once.
fn layers_held<'s>(state: &'s State, node: &str) -> Vec<&'s proto::StoredLayerName> {
    let mut layers: Vec<&proto::StoredLayerName> = state
        .segments()
        .held_by_holder(node)
        .filter_map(|(_, segment)| pool::layer_of(segment))
        .collect();
    layers.dedup();
    layers
}

/// Whether somebody waits for `node`, which has places for `layer`: a disk is
/// yet to be read from them, or what the layer is of is still being made.
fn is_waited_for(state: &State, node: &str, layer: &proto::StoredLayerName) -> Result<(), Refusal> {
    let waits = |point: &&model::Point| match &layer.name {
        Some(Name::State(name)) => *name == point.id,
        Some(Name::Memory(_)) => state
            .table::<Taken>()
            .get(&point.id)
            .and_then(|taken| taken.taken.as_ref())
            .into_iter()
            .flat_map(|made| &made.memory)
            .flat_map(|region| &region.layers)
            .any(|known| memory_layer(known) == *layer),
        Some(Name::Disk(_)) | None => false,
    };
    if let Some(Name::Disk(name)) = &layer.name {
        if needed(state, name) {
            return Err(not_whole(state, node, name));
        }
        let made = volumes_with(state, name).find(|volume| unmade(state, &volume.name));
        if let Some(volume) = made {
            let failed = disk_at(state, &volume.name)?.failed.clone();
            return Err(match failed {
                Some(why) => model::NeverReady {
                    disk: volume.name.clone(),
                    why,
                }
                .into(),
                None => being_made(model::not_ready::What::Disk(volume.name.clone())),
            });
        }
    }
    let unready = state.table::<Points>().by::<Unready>(false..=false);
    match unready.into_iter().find(waits) {
        Some(point) => Err(being_made(model::not_ready::What::Point(point.id.clone()))),
        None => Ok(()),
    }
}

fn being_made(what: model::not_ready::What) -> Refusal {
    model::NotReady { what: Some(what) }.into()
}

/// The refusal that names a disk that is yet to be read from the places `node`
/// has for `layer`.
fn not_whole(state: &State, node: &str, layer: &str) -> Refusal {
    model::DiskNotWhole {
        disk: volumes_with(state, layer)
            .map(|volume| volume.name.clone())
            .filter(|disk| !unmade(state, disk))
            .min()
            .unwrap_or_default(),
        worker: Some(String::from(node)),
    }
    .into()
}

/// `node` leaves without a word of its own: whoever asks says that it is off
/// and never comes back. Everything it had must have been recovered from it,
/// or removed: only then does nothing need the places it still has. The
/// change cannot know how long it has been off; whoever proposes it waits
/// until nothing the worker sent can still be on its way to the pool.
pub(super) fn off_for_good(state: &mut State, change: proto::OffForGood) -> Applied {
    let node = change.node;
    if worker_at(state, &node)?.health() != proto::Health::Dead
        || spoke_since(state, &node, change.heard)
    {
        return Err(proto::NotOff { node }.into());
    }
    let machines = state.table::<Machines>();
    if machines.count::<MachineOn>(&node) + machines.count::<MachineMoving>(&node) > 0 {
        return Err(proto::NotDrained { node }.into());
    }
    has_no_disk(state, &node)?;
    let held: Vec<String> = layers_held(state, &node)
        .into_iter()
        .filter_map(|layer| match &layer.name {
            Some(Name::Disk(name)) => Some(name.clone()),
            Some(Name::Memory(_) | Name::State(_)) | None => None,
        })
        .collect();
    if let Some(layer) = held.iter().find(|layer| needed(state, layer)) {
        return Err(not_whole(state, &node, layer));
    }
    let fenced: BTreeSet<String> = fences_of(state, &node)
        .map(|fence| fence.layer.clone())
        .collect();
    for layer in fenced {
        lift(state, &node, &layer);
    }
    for layer in held {
        state.let_go_of(&disk_layer(&layer), &node);
    }
    left(state, proto::LeaveNode { node })
}

/// Why `disk` cannot be removed yet: it is lost, and a layer of it that is
/// being closed is another disk's too, which nobody else closes.
pub(super) fn closes_for_another(state: &State, disk: &str) -> Option<model::DiskNotLetGo> {
    let volume = volume(state, disk)?;
    let lost = volume.lost.as_ref()?;
    let needed = lost.layers.iter().any(|lost| {
        volumes_with(state, &lost.layer)
            .any(|other| other.name != disk && !loses(other, &lost.layer))
    });
    needed.then(|| model::DiskNotLetGo {
        disk: String::from(disk),
        worker: volume.held.clone().unwrap_or_default(),
    })
}

/// A worker's word about what was recovered from it is late, whenever it
/// comes: the machine or the disk is another's, or is being closed. A worker
/// that is cut off goes on with what it had until it hears so, and what it
/// says then would undo the recovery.
pub(super) fn left_behind(state: &State, reported: &proto::Reported) -> Result<(), Refusal> {
    let by = reported.by.as_str();
    let refused = |what: Left| Err(was_recovered(by, what));
    let disk_of = |layer: Option<&proto::StoredLayerName>| match layer?.name.as_ref()? {
        Name::Disk(name) => Some(name.clone()),
        Name::Memory(_) | Name::State(_) => None,
    };
    match &reported.reported {
        Some(Reported::GivenBack(report)) => match disk_of(report.layer.as_ref()) {
            Some(layer) if fenced(state, &report.node, &layer) => refused(Left::Layer(layer)),
            _ => Ok(()),
        },
        Some(Reported::Whole(layer)) => match disk_of(Some(layer)) {
            Some(layer)
                if fenced(state, by, &layer)
                    || volumes_with(state, &layer).any(|volume| loses(volume, &layer)) =>
            {
                refused(Left::Layer(layer))
            }
            _ => Ok(()),
        },
        Some(Reported::Frozen(frozen)) => {
            let Some(volume) = volume(state, &frozen.frozen) else {
                return Ok(());
            };
            let anothers = volume.held.as_deref() != Some(by) && lost_it(state, by, &frozen.frozen);
            let froze_another = !frozen.was.is_empty()
                && !volume.chain.iter().any(|known| known.layer == frozen.live)
                && volume.chain.last().map(|top| &top.layer) != Some(&frozen.was);
            match volume.lost.is_some() || anothers || froze_another {
                true => refused(Left::Volume(frozen.frozen.clone())),
                false => Ok(()),
            }
        }
        Some(
            Reported::Transition(proto::Transition { machine, .. })
            | Reported::Regions(proto::Regions { machine, .. })
            | Reported::Ended(proto::Ended { machine, .. })
            | Reported::Moved(proto::reported::Moved { machine, .. })
            | Reported::Stayed(proto::reported::Stayed { machine, .. })
            | Reported::FlushesWait(proto::FlushesWait { machine, .. })
            | Reported::Stands(proto::Stands { machine, .. }),
        ) => match speaks_for(state, by, machine) {
            true => Ok(()),
            false => refused(Left::Machine(machine.clone())),
        },
        _ => Ok(()),
    }
}

fn was_recovered(node: &str, what: Left) -> Refusal {
    proto::LeftBehind {
        node: String::from(node),
        what: Some(what),
    }
    .into()
}

/// Whether `node` may be given a place for `layer`: one that was recovered from
/// it is written by others now, unless it is the one that closes it.
pub(super) fn may_write(state: &State, node: &str, layer: &str) -> Result<(), Refusal> {
    match fenced(state, node, layer) && !closing(state, node, layer) {
        true => Err(was_recovered(node, Left::Layer(String::from(layer)))),
        false => Ok(()),
    }
}

/// Whether `node` closes a lost volume that has `layer`.
fn closing(state: &State, node: &str, layer: &str) -> bool {
    volumes_with(state, layer)
        .any(|volume| volume.held.as_deref() == Some(node) && loses(volume, layer))
}

/// Whether `node` may say how the machine `id` is: no disk of it is lost, as
/// it runs nowhere then, and when it is on no worker, `node` is not one it
/// was recovered from.
fn speaks_for(state: &State, node: &str, id: &str) -> bool {
    let Ok(machine) = machine_at(state, id) else {
        return true;
    };
    disks_of(machine).iter().all(|disk| {
        let lost = volume(state, disk).is_some_and(|volume| volume.lost.is_some());
        !lost && (machine.on.is_some() || !lost_it(state, node, disk))
    })
}

#[cfg(test)]
mod tests;
