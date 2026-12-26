//! Whose a disk is, told as stories.
#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;
use crate::apply::Outcome;
use crate::apply::stories_tests::*;
use crate::state::Fences;
use proto::change::Change;
use proto::reported::Reported;
use virtax_machine::proto::Phase;

/// The machine m1 is on w1 with the disks `boot` and `data`, and w1 has not
/// said a word about it yet.
fn placed() -> State {
    let mut state = cluster();
    disk(&mut state, "boot");
    disk(&mut state, "data");
    created(&mut state, "m1", "w1", &["boot", "data"]);
    state
}

/// Somebody wants `machine` stopped.
fn stop(state: &mut State, machine: &str) {
    done::<proto::Wanted>(apply(
        state,
        Change::StopMachine(proto::StopMachine {
            machine: String::from(machine),
            force: true,
            grace: 0,
        }),
    ));
}

/// The word that `by` has pushed all of `layer`.
fn whole(state: &mut State, by: &str, layer: &str) {
    done::<proto::Noted>(report(state, by, Reported::Whole(disk_layer(layer))));
}

/// The refusal a place for `layer` gets when `by` asks for one, or `given`.
fn a_place(state: &State, by: &str, layer: &str) -> String {
    let mut state = state.clone();
    let next = state.segments().len();
    match report(&mut state, by, grants(by, layer, next..next + 1)) {
        Outcome::Done(_) => String::from("given"),
        refusal @ Outcome::Refused(_) => refused(refusal),
    }
}

#[test]
fn a_machine_that_is_placed_has_its_disks_there_before_its_worker_says_a_word() {
    let mut state = placed();
    for disk in ["boot", "data"] {
        assert_eq!(
            looks(&state, disk),
            format!("held by w1: {disk}-base frozen; {disk}-live live")
        );
    }
    becomes(&mut state, "w1", "m1", Phase::Running);
    assert_eq!(
        looks(&state, "boot"),
        "open on w1: boot-base frozen; boot-live live"
    );
    stops(&mut state, "w1", "m1");
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(
        looks(&state, "boot"),
        "nobody's: boot-base whole; boot-live live"
    );
    starts(&mut state, "m1", "w2");
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base whole; boot-live live"
    );
}

#[test]
fn the_worker_that_makes_a_disk_writes_it_until_it_is_ready_and_finishes_it_after() {
    let mut state = cluster();
    unmade_disk(&mut state, "boot");
    for layer in ["boot-base", "boot-live"] {
        assert_eq!(a_place(&state, "w1", layer), "given", "{layer}");
    }
    writes(&mut state, "w1", "boot-base", 1);
    ready(&mut state, "w1", "boot");
    created(&mut state, "m1", "w2", &["boot"]);
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base frozen; boot-live live"
    );
    assert_eq!(a_place(&state, "w1", "boot-base"), "given");
    assert_eq!(a_place(&state, "w1", "boot-live"), "NotItsVolume");
    stop(&mut state, "m1");
    dropped(&mut state, "w2", &["boot"]);
    assert_eq!(
        looks(&state, "boot"),
        "nobody's: boot-base frozen; boot-live live",
        "the base is w1's to finish, and holds up nobody else"
    );
}

#[test]
fn a_machine_started_and_stopped_before_its_worker_spoke_leaves_its_disks_there() {
    let mut state = placed();
    stop(&mut state, "m1");
    assert_eq!(stands(&state, "m1"), "Stopped on no worker, wanted Stopped");
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen; boot-live live",
        "w1 may have started the machine and written to it"
    );
    starts(&mut state, "m1", "w2");
    assert_eq!(
        stands(&state, "m1"),
        "Stopped on no worker, wanted Running",
        "it waits until w1 lets its disks go"
    );
    for layer in ["boot-live", "data-live"] {
        assert_eq!(a_place(&state, "w1", layer), "given");
        assert_eq!(a_place(&state, "w2", layer), "NotItsVolume");
    }
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(stands(&state, "m1"), "Stopped on w2, wanted Running");
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base whole; boot-live live"
    );
    assert_eq!(a_place(&state, "w1", "boot-live"), "NotItsVolume");
    assert_eq!(a_place(&state, "w2", "boot-live"), "given");
}

#[test]
fn a_disk_is_let_go_once_its_worker_has_finished_every_layer_it_has_places_for() {
    let mut state = m1_on_w1();
    stops(&mut state, "w1", "m1");
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen; boot-live live",
        "nobody else has all that w1 wrote to boot-live"
    );
    done::<proto::Noted>(report(&mut state, "w1", freezes("boot", "boot-2")));
    dropped(&mut state, "w1", &["boot"]);
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen; boot-live frozen; boot-2 live"
    );
    whole(&mut state, "w1", "boot-live");
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen; boot-live whole; boot-2 live",
        "an earlier word does not let it go later"
    );
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(
        looks(&state, "boot"),
        "nobody's: boot-base whole; boot-live whole; boot-2 live"
    );
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base frozen; data-live live",
        "each disk is let go on its own"
    );
}

#[test]
fn a_word_that_lets_a_disk_go_is_late_when_its_machine_is_there_again() {
    let mut state = placed();
    becomes(&mut state, "w1", "m1", Phase::Running);
    stops(&mut state, "w1", "m1");
    starts(&mut state, "m1", "");
    assert_eq!(
        stands(&state, "m1"),
        "Stopped on w1, wanted Running",
        "it starts where its disks are"
    );
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base whole; boot-live live"
    );

    // The same of a disk that is unplugged from a machine that runs, and
    // plugged in again.
    becomes(&mut state, "w1", "m1", Phase::Running);
    unplugs(&mut state, "m1", "data");
    done::<proto::Placed>(apply(&mut state, plug("m1", "data")));
    dropped(&mut state, "w1", &["data"]);
    assert_eq!(
        looks(&state, "data"),
        "open on w1: data-base whole; data-live live"
    );
}

#[test]
fn a_disk_another_worker_still_has_is_not_plugged_into_a_machine_that_is_about_to_run() {
    let mut state = placed();
    disk(&mut state, "boot2");
    created(&mut state, "m2", "w2", &["boot2"]);
    becomes(&mut state, "w1", "m1", Phase::Running);
    unplugs(&mut state, "m1", "data");
    writes(&mut state, "w1", "data-live", 1);
    assert_eq!(stands(&state, "m2"), "Stopped on w2, wanted Running");
    assert_eq!(
        refused(refused_whole(&mut state, plug("m2", "data"))),
        "DiskNotLetGo",
        "w2 says that m2 runs without having heard of the disk"
    );
    becomes(&mut state, "w2", "m2", Phase::Running);
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base frozen; data-live live"
    );

    // A machine that rests may have it, and its next worker hears of both at
    // once: the disk is there when w1 has let go of it.
    stops(&mut state, "w2", "m2");
    done::<proto::Placed>(apply(&mut state, plug("m2", "data")));
    starts(&mut state, "m2", "w2");
    assert_eq!(stands(&state, "m2"), "Stopped on w2, wanted Running");
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base frozen; data-live live"
    );
    let only = places(&state, "data-live");
    let only = only.trim_end_matches(":w1").parse().expect("one place");
    done::<proto::Noted>(report(
        &mut state,
        "w1",
        gives_back("w1", "data-live", only..only + 1),
    ));
    dropped(&mut state, "w1", &["data"]);
    assert_eq!(
        looks(&state, "data"),
        "held by w2: data-base whole; data-live live"
    );

    // One that nobody has is its worker's from the plug on.
    disk(&mut state, "more");
    done::<proto::Placed>(apply(&mut state, plug("m2", "more")));
    assert_eq!(
        looks(&state, "more"),
        "held by w2: more-base frozen; more-live live"
    );
}

#[test]
fn a_late_word_that_a_machine_runs_takes_no_disk_from_the_worker_that_has_it() {
    let mut state = placed();
    disk(&mut state, "boot2");
    created(&mut state, "m2", "w2", &["boot2"]);
    becomes(&mut state, "w1", "m1", Phase::Running);
    unplugs(&mut state, "m1", "data");
    // m2 is stopped before w2 said that it runs, and is given the disk.
    stop(&mut state, "m2");
    done::<proto::Placed>(apply(&mut state, plug("m2", "data")));
    becomes(&mut state, "w2", "m2", Phase::Running);
    assert_eq!(
        looks(&state, "boot2"),
        "open on w2: boot2-base frozen; boot2-live live"
    );
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base frozen; data-live live"
    );
    dropped(&mut state, "w1", &["data"]);
    assert_eq!(
        looks(&state, "data"),
        "open on w2: data-base whole; data-live live",
        "it is where its machine runs once w1 has let go of it"
    );
}

#[test]
fn places_for_a_live_layer_are_only_for_the_worker_that_has_the_disk() {
    let mut state = placed();
    disk(&mut state, "lone");
    for by in ["w1", "w2", "w3"] {
        assert_eq!(
            a_place(&state, by, "lone-live"),
            "NotItsVolume",
            "nobody runs a machine from it"
        );
    }
    assert_eq!(a_place(&state, "w1", "boot-live"), "given");
    assert_eq!(a_place(&state, "w2", "boot-live"), "NotItsVolume");

    // A layer that takes no more writes is finished by whoever has it.
    becomes(&mut state, "w1", "m1", Phase::Running);
    writes(&mut state, "w1", "boot-live", 1);
    done::<proto::Noted>(report(&mut state, "w1", freezes("boot", "boot-2")));
    for (by, layer, given) in [
        ("w1", "boot-live", "given"),
        ("w1", "boot-2", "given"),
        ("w2", "boot-live", "given"),
        ("w2", "boot-2", "NotItsVolume"),
    ] {
        assert_eq!(a_place(&state, by, layer), given, "{layer} for {by}");
    }
}

/// m1 runs on w1 with a place for each disk, and was moved to w2, which has
/// not said yet that it runs there.
fn arriving(state: &mut State) {
    becomes(state, "w1", "m1", Phase::Running);
    writes(state, "w1", "boot-live", 1);
    writes(state, "w1", "data-live", 1);
    done::<proto::Placed>(apply(
        state,
        Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::new(),
        }),
    ));
    let left = |disk: &str| proto::switch::Volume {
        volume: String::from(disk),
        live: format!("{disk}-live"),
        end: 4096,
        sequence: 12,
        held: state
            .segments()
            .held_by("w1", &disk_layer(&format!("{disk}-live")))
            .cloned()
            .collect(),
    };
    let volumes = vec![left("boot"), left("data")];
    done::<proto::Placed>(apply(
        state,
        Change::Switch(proto::Switch {
            machine: String::from("m1"),
            from: String::from("w1"),
            to: String::from("w2"),
            volumes,
            incarnation: 0,
            sequence: 0,
        }),
    ));
}

fn brought_back(state: &mut State) -> Outcome {
    apply(
        state,
        Change::BringBack(proto::BringBack {
            machine: String::from("m1"),
            from: String::from("w1"),
            to: String::from("w2"),
        }),
    )
}

#[test]
fn a_move_is_undone_only_while_nothing_the_machine_wrote_can_have_left_its_new_worker() {
    let mut state = placed();
    arriving(&mut state);
    assert_eq!(
        places(&state, "boot-live"),
        "0:w2",
        "it goes on in this one"
    );
    done::<proto::Placed>(brought_back(&mut state));
    assert_eq!(stands(&state, "m1"), "Running on w1, wanted Running");
    assert_eq!(places(&state, "boot-live"), "0:w1");

    for disk in ["boot", "data"] {
        let mut state = placed();
        arriving(&mut state);
        writes(&mut state, "w2", &format!("{disk}-live"), 1);
        assert_eq!(refused(brought_back(&mut state)), "RunsThere", "{disk}");
        assert_eq!(stands(&state, "m1"), "Running on w2, wanted Running");

        let mut state = placed();
        arriving(&mut state);
        let live = format!("{disk}-2");
        done::<proto::Noted>(report(&mut state, "w2", freezes(disk, &live)));
        assert_eq!(refused(brought_back(&mut state)), "RunsThere", "{disk}");
    }
}

#[test]
fn a_node_that_left_is_fenced_off_from_nothing_it_was_once_said_to_have_written() {
    let mut state = placed();
    becomes(&mut state, "w1", "m1", Phase::Running);
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    found(&mut state, "w1", proto::Found::Dead);
    let judged = off(&state, "w1");
    done::<proto::Left>(apply(&mut state, judged));
    assert!(fences(&state).is_empty(), "nothing of it is in the pool");
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base frozen, lost by w1; boot-live live, lost by w1",
        "and w2 has not read that yet"
    );

    recovers(&mut state, machine("m1"), "w2", "w3", "a2");
    let of_w1 = |state: &State| {
        state
            .table::<Fences>()
            .scan(..)
            .filter(|fence| fence.node == "w1")
            .count()
    };
    assert_eq!(of_w1(&state), 0, "nobody would ever lift one");
    assert_eq!(fences(&state).len(), 4, "w2 may still write");
    closes_it(&mut state, "w3", "boot", "boot-3");
    closes_it(&mut state, "w3", "data", "data-3");
    becomes(&mut state, "w3", "m1", Phase::Running);
    writes_no_more_to(
        &mut state,
        "w2",
        &["boot-base", "boot-live", "data-base", "data-live"],
    );
    assert!(fences(&state).is_empty());
}

#[test]
fn a_layer_another_worker_has_a_place_for_is_not_taken_for_an_empty_one() {
    // Before Outlive's rules a place was given to whoever asked for one.
    let mut state = placed().with_rules(9);
    let stray = state.segments().len();
    writes(&mut state, "w3", "boot-live", 1);
    let mut state = state.with_rules(crate::rules::OUTLIVE);
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    let empty = word_that_closes(&mut state, "boot", "boot-2");
    assert!(empty.layers.iter().all(|layer| layer.runs.is_empty()));
    assert_eq!(
        why(report_refused_whole(
            &mut state,
            "w2",
            Reported::Recovered(empty.clone())
        )),
        "a layer it says nothing was written to is one another worker has places for"
    );
    done::<proto::Noted>(report(
        &mut state,
        "w3",
        gives_back("w3", "boot-live", stray..stray + 1),
    ));
    done::<proto::Noted>(report(&mut state, "w2", Reported::Recovered(empty)));
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base whole; boot-2 live"
    );
}

#[test]
fn a_machine_that_was_placed_before_the_rules_were_raised_has_its_disks_from_the_raise_on() {
    let nobodys = |disk: &str| format!("nobody's: {disk}-base frozen; {disk}-live live");
    let mut state = below(9);
    disk(&mut state, "boot");
    disk(&mut state, "rests");
    created(&mut state, "m1", "w1", &["boot"]);
    created(&mut state, "m2", "w1", &["rests"]);
    stop(&mut state, "m2");
    for disk in ["boot", "rests"] {
        assert_eq!(looks(&state, disk), nobodys(disk));
    }
    for member in 0..3 {
        crate::state::members::edit_member(&mut state, member, |member| {
            member.applies = Some(crate::APPLIES);
        });
    }
    done::<proto::Noted>(apply(
        &mut state,
        Change::RaiseRules(proto::RaiseRules {
            to: crate::rules::OUTLIVE,
        }),
    ));
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen; boot-live live"
    );
    assert_eq!(looks(&state, "rests"), nobodys("rests"));
}

/// The workers w1, w2 and w3 on the rules `rules`.
fn below(rules: u32) -> State {
    let mut state = State::default().with_rules(rules);
    for name in ["w1", "w2", "w3"] {
        joins(&mut state, name);
    }
    state
}

#[test]
fn below_these_rules_a_disk_is_its_workers_only_once_that_one_speaks() {
    for rules in [5, 9] {
        let mut state = below(rules);
        disk(&mut state, "boot");
        disk(&mut state, "data");
        created(&mut state, "m1", "w1", &["boot", "data"]);
        assert_eq!(
            looks(&state, "boot"),
            "nobody's: boot-base frozen; boot-live live",
            "at {rules}"
        );
        assert_eq!(a_place(&state, "w3", "boot-live"), "given", "at {rules}");
        let mut undone = state.clone();
        becomes(&mut state, "w1", "m1", Phase::Running);
        writes(&mut state, "w1", "boot-live", 1);
        stops(&mut state, "w1", "m1");
        dropped(&mut state, "w1", &["boot"]);
        assert_eq!(
            looks(&state, "boot"),
            "nobody's: boot-base whole; boot-live live",
            "at {rules}"
        );

        arriving(&mut undone);
        writes(&mut undone, "w2", "boot-live", 1);
        done::<proto::Placed>(brought_back(&mut undone));
        assert_eq!(stands(&undone, "m1"), "Running on w1, wanted Running");
    }
}
