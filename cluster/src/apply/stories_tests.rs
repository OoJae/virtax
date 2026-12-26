//! What the tests of Outlive's rules tell their stories with: every state in
//! them comes from agreed changes, none is built by hand. What is read of a
//! state is put in words, so that a story that goes wrong says how.
#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::recover::{heard, takes};
use super::{
    Is, Outcome, Phase, apply_to, disk_layer, machine_at, model, proto, volume, whole_layer,
};
use crate::rules::OUTLIVE;
use crate::state::runs::PLACE;
use crate::state::{Fences, State};
use prost::Message;
use proto::change::Change;
use proto::recover::What;
use proto::reported::Reported;
use proto::segment::Use;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) fn apply(state: &mut State, change: Change) -> Outcome {
    apply_to(
        state,
        proto::Change {
            change: Some(change),
        },
    )
}

pub(super) fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().expect("the answer reads"),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

/// The type a refusal has, without its package.
pub(super) fn refused(outcome: Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => refusal
            .detail_type
            .rsplit('.')
            .next()
            .unwrap_or_default()
            .to_owned(),
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

/// Why a recovery, or the word that ends one, was refused.
pub(super) fn why(outcome: Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, "virtax.cluster.NotRecovered");
            proto::NotRecovered::decode(refusal.detail.as_slice())
                .expect("the detail reads")
                .why
        }
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

/// `by`'s next report, each later than the last, as a worker's are. A place is
/// asked for past the reports that are on their way: with no name and no number
/// on it.
pub(super) fn report(state: &mut State, by: &str, reported: Reported) -> Outcome {
    static SEQUENCE: AtomicU64 = AtomicU64::new(1);
    let reported = match reported {
        granted @ Reported::Granted(_) => proto::Reported {
            reported: Some(granted),
            ..Default::default()
        },
        reported => proto::Reported {
            reported: Some(reported),
            by: String::from(by),
            incarnation: 1,
            sequence: SEQUENCE.fetch_add(1, Ordering::Relaxed),
            made_of: None,
        },
    };
    apply(state, Change::Reported(reported))
}

/// `node` lost its power and is back: its storage tells what it keeps, the
/// first word of its new run. What it says after in this file's words counts
/// for nothing, as they are its last run's.
pub(super) fn comes_back(state: &mut State, node: &str) {
    done::<proto::Noted>(apply(
        state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Local(proto::reported::Local::default())),
            by: String::from(node),
            incarnation: 2,
            sequence: 1,
            made_of: None,
        }),
    ));
}

/// The change is refused and leaves the state as it was, byte for byte.
pub(super) fn refused_whole(state: &mut State, change: Change) -> Outcome {
    let before = state.encode_to_vec();
    let outcome = apply(state, change);
    assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
    assert_eq!(before, state.encode_to_vec(), "a refusal changed the state");
    outcome
}

/// The report is refused and leaves the state as it was, but for how far its
/// worker has reported.
pub(super) fn report_refused_whole(state: &mut State, by: &str, reported: Reported) -> Outcome {
    let without = |state: &State| {
        let mut state = state.clone();
        for name in ["w1", "w2", "w3"] {
            state.delete::<crate::state::ReportedUpTo>(&String::from(name));
        }
        state.encode_to_vec()
    };
    let before = without(state);
    let outcome = report(state, by, reported);
    assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
    assert_eq!(before, without(state), "a refusal changed the state");
    outcome
}

/// The report is refused before anything of it is noted: the state is as it
/// was, byte for byte.
pub(super) fn refused_whole_report(state: &mut State, by: &str, reported: Reported) -> Outcome {
    let before = state.encode_to_vec();
    let outcome = report(state, by, reported);
    assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
    assert_eq!(before, state.encode_to_vec(), "a refusal changed the state");
    outcome
}

pub(super) fn joins(state: &mut State, name: &str) {
    done::<proto::Member>(apply(
        state,
        Change::Join(proto::JoinNode {
            name: String::from(name),
            at: format!("{name}:1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(virtax_machine::proto::Has {
                architecture: model::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        }),
    ));
}

/// The workers w1, w2 and w3 on Outlive's rules.
pub(super) fn cluster() -> State {
    let mut state = State::default().with_rules(OUTLIVE);
    for name in ["w1", "w2", "w3"] {
        joins(&mut state, name);
    }
    state
}

pub(super) fn found(state: &mut State, node: &str, found: proto::Found) {
    done::<proto::Member>(apply(
        state,
        Change::Health(proto::FoundHealth {
            node: String::from(node),
            found: found as i32,
        }),
    ));
}

/// A disk that is still to be made: `{id}-base` under `{id}-live`.
pub(super) fn unmade_disk(state: &mut State, id: &str) {
    done::<model::Disk>(apply(
        state,
        Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            size: 1 << 30,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
            ..Default::default()
        }),
    ));
}

pub(super) fn ready(state: &mut State, by: &str, id: &str) {
    done::<model::Disk>(report(
        state,
        by,
        Reported::Ready(proto::ReadyDisk {
            disk: String::from(id),
            size: 0,
            says: None,
        }),
    ));
}

pub(super) fn disk(state: &mut State, id: &str) {
    unmade_disk(state, id);
    ready(state, "w3", id);
}

/// The machine `id`, to run on `on` from the first of `disks` with the
/// others besides.
pub(super) fn to_create(id: &str, on: &str, disks: &[&str]) -> proto::CreateMachine {
    let (boot, others) = disks.split_first().expect("a machine boots from a disk");
    proto::CreateMachine {
        id: String::from(id),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                architecture: None,
                disk: String::from(*boot),
                size: Some(model::Size {
                    cpus: 2,
                    memory: 1 << 30,
                    most: None,
                }),
            })),
        }),
        described: None,
        devices: others.iter().map(|disk| block(disk)).collect(),
        on: String::from(on),
    }
}

pub(super) fn created(state: &mut State, id: &str, on: &str, disks: &[&str]) {
    let change = Change::CreateMachine(to_create(id, on, disks));
    done::<proto::Placed>(apply(state, change));
}

pub(super) fn block(disk: &str) -> proto::NewDevice {
    proto::NewDevice {
        kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
            name: String::from(disk),
            disk: String::from(disk),
            mount_at: None,
        })),
    }
}

pub(super) fn becomes(state: &mut State, by: &str, machine: &str, to: Phase) {
    done::<proto::Placed>(report(state, by, transition(by, machine, to)));
}

pub(super) fn transition(by: &str, machine: &str, to: Phase) -> Reported {
    Reported::Transition(proto::Transition {
        machine: String::from(machine),
        to: to as i32,
        on: String::from(by),
    })
}

pub(super) fn grants(by: &str, layer: &str, places: Range<u64>) -> Reported {
    let mut places = places.map(|place| proto::Segment {
        on: String::from("pool"),
        at: place * PLACE,
        r#use: None,
    });
    Reported::Granted(proto::reported::Granted {
        granted: places.next(),
        to: Some(disk_layer(layer)),
        by: String::from(by),
        also: places.collect(),
        runs: Vec::new(),
    })
}

/// `by` has `count` more places, the next ones the pool has.
pub(super) fn writes(state: &mut State, by: &str, layer: &str, count: u64) {
    let next = state.segments().len();
    done::<proto::Noted>(report(state, by, grants(by, layer, next..next + count)));
}

pub(super) fn run(places: Range<u64>) -> Vec<proto::PlaceRun> {
    match places.is_empty() {
        true => Vec::new(),
        false => vec![proto::PlaceRun {
            on: String::from("pool"),
            at: places.start * PLACE,
            length: places.end - places.start,
        }],
    }
}

pub(super) fn gives_back(by: &str, layer: &str, places: Range<u64>) -> Reported {
    Reported::GivenBack(proto::reported::GivenBack {
        layer: Some(disk_layer(layer)),
        segments: Vec::new(),
        node: String::from(by),
        runs: run(places),
    })
}

pub(super) fn freezes(disk: &str, live: &str) -> Reported {
    freezes_layer(disk, "", live)
}

/// `disk` is written to `live` from here on, and to `was` until then.
pub(super) fn freezes_layer(disk: &str, was: &str, live: &str) -> Reported {
    Reported::Frozen(proto::reported::Frozen {
        frozen: String::from(disk),
        live: String::from(live),
        was: String::from(was),
    })
}

pub(super) fn dropped(state: &mut State, by: &str, disks: &[&str]) {
    done::<proto::Noted>(report(
        state,
        by,
        Reported::Dropped(proto::reported::Dropped {
            node: String::from(by),
            volumes: disks.iter().map(|disk| String::from(*disk)).collect(),
        }),
    ));
}

/// The recovery of `what` from `from` as whoever sees `state` proposes it.
pub(super) fn recovery(
    state: &State,
    what: What,
    from: &str,
    on: &str,
    attempt: &str,
) -> proto::Recover {
    proto::Recover {
        from: String::from(from),
        on: String::from(on),
        attempt: String::from(attempt),
        taken: takes(state, from, &what),
        what: Some(what),
        heard: heard(state, from),
        ..Default::default()
    }
}

pub(super) fn machine(id: &str) -> What {
    What::Machine(String::from(id))
}

pub(super) fn lone(id: &str) -> What {
    What::Disk(String::from(id))
}

pub(super) fn recovers(
    state: &mut State,
    what: What,
    from: &str,
    on: &str,
    attempt: &str,
) -> proto::Recovering {
    let change = recovery(state, what, from, on, attempt);
    done(apply(state, Change::Recover(change)))
}

/// What the worker that has the lost `disk` says once it has read what is
/// left of each layer and written the map it found out: the layer is made of
/// every place its writer had for it, and of one more that `by` was granted
/// for the map. A layer nobody had a place for got no write.
pub(super) fn word_that_closes(state: &mut State, disk: &str, live: &str) -> proto::Recovered {
    let volume = volume(state, disk).expect("the volume").clone();
    let lost = volume.lost.expect("the volume is lost");
    let by = volume.held.expect("a worker has it");
    let mut layers = Vec::new();
    for layer in lost.layers {
        let name = disk_layer(&layer.layer);
        if state.segments().held_by(&layer.by, &name).next().is_some() {
            writes(state, &by, &layer.layer, 1);
        }
        let runs = state
            .segments()
            .on_layer(&name)
            .filter(|(_, place)| match &place.r#use {
                Some(Use::Held(held)) => held.by == layer.by || held.by == by,
                Some(Use::Sealed(_)) => true,
                Some(Use::Free(_)) | None => false,
            })
            .flat_map(|(_, place)| run(place.at / PLACE..place.at / PLACE + 1))
            .collect();
        layers.push(proto::recovered::Layer {
            layer: layer.layer,
            runs,
        });
    }
    let has_live = volume.chain.last().is_some_and(|top| top.is() == Is::Live);
    proto::Recovered {
        volume: String::from(disk),
        attempt: lost.attempt,
        layers,
        live: if has_live {
            String::from(live)
        } else {
            String::new()
        },
    }
}

pub(super) fn closes_it(state: &mut State, by: &str, disk: &str, live: &str) {
    let report_it = word_that_closes(state, disk, live);
    done::<proto::Noted>(report(state, by, Reported::Recovered(report_it)));
}

pub(super) fn writes_no_more_to(state: &mut State, by: &str, layers: &[&str]) {
    done::<proto::Noted>(report(
        state,
        by,
        Reported::WritesNoMore(proto::WritesNoMore {
            node: String::from(by),
            layers: layers.iter().map(|layer| String::from(*layer)).collect(),
        }),
    ));
}

/// A volume in words: who has it, and each layer from the oldest on.
pub(super) fn looks(state: &State, disk: &str) -> String {
    let Some(volume) = volume(state, disk) else {
        return String::from("no such disk");
    };
    let has = match (&volume.open, &volume.held) {
        (Some(open), Some(held)) if open == held => format!("open on {open}"),
        (None, Some(held)) => format!("held by {held}"),
        (None, None) => String::from("nobody's"),
        (open, held) => format!("open {open:?} held {held:?}"),
    };
    let layers: Vec<String> = volume
        .chain
        .iter()
        .map(|known| {
            let is = match (known.is(), whole_layer(state, &disk_layer(&known.layer))) {
                (Is::Live, _) => "live",
                (Is::Frozen, true) => "whole",
                (Is::Frozen, false) => "frozen",
            };
            let lost = volume
                .lost
                .iter()
                .flat_map(|lost| &lost.layers)
                .find(|lost| lost.layer == known.layer)
                .map(|lost| format!(", lost by {}", lost.by))
                .unwrap_or_default();
            format!("{} {is}{lost}", known.layer)
        })
        .collect();
    format!("{has}: {}", layers.join("; "))
}

/// Who has each place of `layer`: `w1` holds the first, `=` is sealed.
pub(super) fn places(state: &State, layer: &str) -> String {
    let mut listed: Vec<String> = Vec::new();
    for (_, place) in state.segments().on_layer(&disk_layer(layer)) {
        let who = match &place.r#use {
            Some(Use::Held(held)) => held.by.as_str(),
            Some(Use::Sealed(_)) => "=",
            Some(Use::Free(_)) | None => "free",
        };
        listed.push(format!("{}:{who}", place.at / PLACE));
    }
    listed.join(" ")
}

pub(super) fn fences(state: &State) -> Vec<String> {
    state
        .table::<Fences>()
        .scan(..)
        .map(|fence| format!("{} of {} from {}", fence.layer, fence.volume, fence.node))
        .collect()
}

/// A machine in words.
pub(super) fn stands(state: &State, id: &str) -> String {
    let machine = machine_at(state, id).expect("the machine");
    format!(
        "{:?} on {}, wanted {:?}",
        machine.phase(),
        machine.on.as_deref().unwrap_or("no worker"),
        machine.wanted()
    )
}

/// The machine m1 runs on w1 from the disk `boot` with `data` besides, and
/// has written to both.
pub(super) fn m1_on_w1() -> State {
    let mut state = cluster();
    disk(&mut state, "boot");
    disk(&mut state, "data");
    created(&mut state, "m1", "w1", &["boot", "data"]);
    becomes(&mut state, "w1", "m1", Phase::Running);
    writes(&mut state, "w1", "boot-live", 2);
    writes(&mut state, "w1", "data-live", 3);
    state
}

pub(super) fn pause(id: &str) -> proto::PauseMachine {
    proto::PauseMachine {
        machine: String::from(id),
    }
}

pub(super) fn hibernate(id: &str) -> Change {
    Change::HibernateMachine(proto::HibernateMachine {
        machine: String::from(id),
    })
}

pub(super) fn plug(machine: &str, disk: &str) -> Change {
    Change::PlugDevice(proto::PlugDevice {
        machine: String::from(machine),
        device: Some(block(disk)),
    })
}

pub(super) fn unplugs(state: &mut State, machine: &str, disk: &str) {
    done::<proto::Placed>(apply(
        state,
        Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from(machine),
            name: String::from(disk),
        }),
    ));
}

pub(super) fn stops(state: &mut State, by: &str, id: &str) {
    done::<proto::Wanted>(apply(
        state,
        Change::StopMachine(proto::StopMachine {
            machine: String::from(id),
            force: true,
            grace: 0,
        }),
    ));
    becomes(state, by, id, Phase::Stopped);
}

/// Somebody wants `id` to run, on `on` when it is named.
pub(super) fn starts(state: &mut State, id: &str, on: &str) {
    done::<proto::Wanted>(apply(
        state,
        Change::StartMachine(proto::StartMachine {
            machine: String::from(id),
            on: String::from(on),
        }),
    ));
}

/// `machine` is asked to hold `level`.
pub(super) fn protects(machine: &str, level: model::Level) -> Change {
    Change::Protect(proto::Protect {
        machine: String::from(machine),
        level: level as i32,
    })
}

/// A worker's word that every flush of `machine` waits, for its `wish`th wish.
pub(super) fn waits(machine: &str, wish: u64) -> Reported {
    Reported::FlushesWait(proto::FlushesWait {
        machine: String::from(machine),
        wish,
    })
}

pub(super) fn drain(state: &mut State, node: &str) {
    done::<proto::Member>(apply(
        state,
        Change::Drain(proto::DrainNode {
            node: String::from(node),
        }),
    ));
}

pub(super) fn leaves(node: &str) -> Change {
    Change::Leave(proto::LeaveNode {
        node: String::from(node),
    })
}

pub(super) fn off(state: &State, node: &str) -> Change {
    Change::OffForGood(proto::OffForGood {
        node: String::from(node),
        heard: heard(state, node),
    })
}
