//! When a machine at level disk is known to be safe, told as stories.
#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;
use crate::apply::stories_tests::*;
use proto::change::Change;
use virtax_machine::proto::Phase;

/// The machine's level, and whether it is known to hold.
fn protection(state: &State, machine: &str) -> Option<(Level, bool)> {
    machine_at(state, machine)
        .expect("the machine")
        .protection
        .map(|protection| (protection.level(), protection.safe))
}

/// m1 runs on w1 from the disk `boot`.
fn running() -> State {
    let mut state = cluster();
    disk(&mut state, "boot");
    created(&mut state, "m1", "w1", &["boot"]);
    becomes(&mut state, "w1", "m1", Phase::Running);
    state
}

#[test]
fn a_machine_that_runs_is_safe_once_its_worker_says_that_every_flush_waits() {
    let mut state = running();
    assert_eq!(protection(&state, "m1"), None);
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 0)));
    assert_eq!(protection(&state, "m1"), None, "nobody asked for a level");

    let answer: proto::Placed = done(apply(&mut state, protects("m1", Level::Disk)));
    assert_eq!(
        answer.protection,
        Some(model::Protection {
            level: Level::Disk as i32,
            safe: false,
        })
    );
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, false)));
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 1)));
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, true)));

    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    assert_eq!(
        protection(&state, "m1"),
        Some((Level::Disk, true)),
        "asked for again, it stays as it is"
    );
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::None)));
    assert_eq!(protection(&state, "m1"), None);
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    assert_eq!(
        protection(&state, "m1"),
        Some((Level::Disk, false)),
        "what was told safe meanwhile may be on w1 alone"
    );
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 1)));
    assert_eq!(
        protection(&state, "m1"),
        Some((Level::Disk, false)),
        "a word about the first time is no word about the second"
    );
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 3)));
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, true)));
}

#[test]
fn a_machine_at_rest_is_safe_once_no_worker_has_its_disks_and_stays_so_when_it_starts() {
    let mut state = running();
    stops(&mut state, "w1", "m1");
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    assert_eq!(
        protection(&state, "m1"),
        Some((Level::Disk, false)),
        "w1 has writes the pool may lack"
    );
    dropped(&mut state, "w1", &["boot"]);
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, true)));
    starts(&mut state, "m1", "w2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, true)));

    let mut state = running();
    stops(&mut state, "w1", "m1");
    dropped(&mut state, "w1", &["boot"]);
    let answer: proto::Placed = done(apply(&mut state, protects("m1", Level::Disk)));
    assert_eq!(
        answer.protection.map(|protection| protection.safe),
        Some(false),
        "the answer is what was asked for"
    );
    assert_eq!(
        protection(&state, "m1"),
        Some((Level::Disk, true)),
        "and with the change it is known to hold"
    );
}

#[test]
fn only_the_worker_that_has_every_disk_of_the_machine_says_that_it_is_safe() {
    let mut state = running();
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    for (by, machine, refusal) in [("w2", "m1", "NotItsWorker"), ("w1", "m9", "NoSuchMachine")] {
        assert_eq!(refused(report(&mut state, by, waits(machine, 1))), refusal);
    }
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, false)));

    // m2 rests, safe, until a disk is plugged that w1 has not let go yet.
    for id in ["boot2", "data"] {
        disk(&mut state, id);
    }
    done::<proto::Placed>(apply(&mut state, plug("m1", "data")));
    becomes(&mut state, "w1", "m1", Phase::Running);
    created(&mut state, "m2", "w1", &["boot2"]);
    stops(&mut state, "w1", "m2");
    dropped(&mut state, "w1", &["boot2"]);
    done::<proto::Placed>(apply(&mut state, protects("m2", Level::Disk)));
    assert_eq!(protection(&state, "m2"), Some((Level::Disk, true)));
    unplugs(&mut state, "m1", "data");
    done::<proto::Placed>(apply(&mut state, plug("m2", "data")));
    assert_eq!(
        protection(&state, "m2"),
        Some((Level::Disk, false)),
        "what is on the disk may be on w1 alone"
    );
    starts(&mut state, "m2", "w2");
    done::<proto::Noted>(report(&mut state, "w2", waits("m2", 2)));
    assert_eq!(
        protection(&state, "m2"),
        Some((Level::Disk, false)),
        "w2 does not have the disk yet"
    );
    dropped(&mut state, "w1", &["data"]);
    becomes(&mut state, "w2", "m2", Phase::Running);
    done::<proto::Noted>(report(&mut state, "w2", waits("m2", 1)));
    assert_eq!(
        protection(&state, "m2"),
        Some((Level::Disk, false)),
        "a word from before the disk was plugged says nothing about it"
    );
    done::<proto::Noted>(report(&mut state, "w2", waits("m2", 2)));
    assert_eq!(protection(&state, "m2"), Some((Level::Disk, true)));
}

#[test]
fn a_disk_no_worker_has_is_plugged_into_a_safe_machine_and_leaves_it_safe() {
    let mut state = running();
    disk(&mut state, "data");
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 1)));
    done::<proto::Placed>(apply(&mut state, plug("m1", "data")));
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, true)));
}

#[test]
fn a_machine_is_made_with_its_level_in_one_change() {
    let mut state = cluster();
    disk(&mut state, "boot");
    let create = |level: i32, machine: Option<proto::CreateMachine>| {
        Change::CreateProtected(proto::CreateProtected { machine, level })
    };
    for wrong in [
        create(9, Some(to_create("m1", "w1", &["boot"]))),
        create(Level::Disk as i32, None),
    ] {
        let before = state.encode_to_vec();
        assert_eq!(refused(apply(&mut state, wrong)), "Malformed");
        assert_eq!(before, state.encode_to_vec(), "no machine is left of it");
    }
    let answer: proto::Placed = done(apply(
        &mut state,
        create(Level::Disk as i32, Some(to_create("m1", "w1", &["boot"]))),
    ));
    assert_eq!(answer.on.as_deref(), Some("w1"));
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, false)));

    disk(&mut state, "boot2");
    done::<proto::Placed>(apply(
        &mut state,
        create(Level::None as i32, Some(to_create("m2", "w1", &["boot2"]))),
    ));
    assert_eq!(protection(&state, "m2"), None);
    assert_eq!(
        refused(apply(
            &mut state,
            Change::Protect(proto::Protect {
                machine: String::from("m2"),
                level: 9,
            })
        )),
        "Malformed"
    );
    assert_eq!(
        refused(apply(&mut state, protects("m9", Level::Disk))),
        "NoSuchMachine"
    );
}

#[test]
fn a_safe_machine_that_is_recovered_is_still_safe() {
    let mut state = running();
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 1)));
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    assert_eq!(protection(&state, "m1"), Some((Level::Disk, true)));
}
