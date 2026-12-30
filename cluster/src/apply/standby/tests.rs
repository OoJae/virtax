//! How a machine gets its standby, what that one may do, and what ends it,
//! told as stories.
#![allow(deprecated, reason = "tests build and read agreed states whole")]

use crate::apply::place::given_to;
use crate::apply::stories_tests::*;
use crate::apply::{Outcome, Phase, machine_at, model, proto};
use crate::rules::STANDBY;
use crate::state::State;
use model::Level;
use prost::Message;
use proto::change::Change;
use proto::recover::What;
use proto::reported::Reported;

mod continues;
mod room;

/// The run each worker's program is in: w1 in 101, w2 in 102, w3 in 103.
fn begins(state: &mut State, node: &str, run: u64) {
    done::<proto::Noted>(report(state, node, began(node, run)));
}

fn began(node: &str, run: u64) -> Reported {
    Reported::Began(proto::Began {
        node: String::from(node),
        run,
    })
}

/// m1 runs on w1 from the disks `boot` and `data`, at level restart, and
/// each of its flushes waits.
fn waiting() -> State {
    let mut state = m1_on_w1().with_rules(STANDBY);
    for (node, run) in [("w1", 101), ("w2", 102), ("w3", 103)] {
        begins(&mut state, node, run);
    }
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Restart)));
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 1)));
    state
}

/// The same, and w2 stands by for it.
fn stood_by() -> State {
    let mut state = waiting();
    gets(&mut state, "w2");
    says_it_stands(&mut state, 1);
    state
}

fn stand_by(node: &str) -> Change {
    Change::StandBy(proto::StandBy {
        machine: String::from("m1"),
        node: String::from(node),
    })
}

fn gets(state: &mut State, node: &str) {
    done::<proto::Placed>(apply(state, stand_by(node)));
}

fn stand_down(generation: u64) -> Change {
    Change::StandDown(proto::StandDown {
        machine: String::from("m1"),
        generation,
    })
}

fn it_stands(generation: u64) -> Reported {
    Reported::Stands(proto::Stands {
        machine: String::from("m1"),
        generation,
    })
}

fn says_it_stands(state: &mut State, generation: u64) {
    done::<proto::Noted>(report(state, "w1", it_stands(generation)));
}

/// The standby of m1 in words.
fn standby(state: &State) -> String {
    let machine = machine_at(state, "m1").expect("the machine");
    match &machine.standby {
        None => format!("none, {} so far", machine.generation),
        Some(standby) => format!(
            "{} in {} for {}, number {}{}",
            standby.node,
            standby.run,
            standby.from,
            standby.generation,
            if standby.stands { ", stands" } else { "" }
        ),
    }
}

fn takes_over(on: &str, generation: u64, run: u64, attempt: &str) -> Change {
    Change::Recover(proto::Recover {
        from: String::from("w1"),
        on: String::from(on),
        attempt: String::from(attempt),
        what: Some(What::Machine(String::from("m1"))),
        over: Some(proto::Over { generation, run }),
        ..Default::default()
    })
}

/// Why the machine is given no standby.
fn why_none(outcome: Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, "virtax.cluster.NoStandby");
            proto::NoStandby::decode(refusal.detail.as_slice())
                .expect("the detail reads")
                .why
        }
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

#[test]
fn a_standby_starts_the_machine_when_its_worker_falls_silent() {
    let mut state = waiting();
    assert_eq!(standby(&state), "none, 0 so far");
    gets(&mut state, "w2");
    assert_eq!(standby(&state), "w2 in 102 for w1, number 1");
    says_it_stands(&mut state, 1);
    assert_eq!(standby(&state), "w2 in 102 for w1, number 1, stands");

    // w1 has reported a moment ago, and nobody says that it is gone.
    let answer: proto::Recovering = done(apply(&mut state, takes_over("w2", 1, 102, "a1")));
    assert_eq!(answer.on, "w2");
    assert_eq!(answer.volumes, ["boot", "data"]);
    assert_eq!(standby(&state), "none, 1 so far");
    assert_eq!(stands(&state, "m1"), "Stopped on w2, wanted Running");
    assert_eq!(
        looks(&state, "data"),
        "held by w2: data-base frozen, lost by w1; data-live live, lost by w1"
    );
    assert_eq!(
        fences(&state).len(),
        4,
        "w1 may still write to both layers of both disks: {:?}",
        fences(&state)
    );

    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    done::<proto::Noted>(report(&mut state, "w2", waits("m1", 1)));

    // The worker that stood by has the machine now, and gets a standby.
    gets(&mut state, "w3");
    assert_eq!(standby(&state), "w3 in 103 for w2, number 2");
}

#[test]
fn a_take_over_that_is_asked_for_twice_is_answered_as_the_first() {
    let mut state = stood_by();
    let first: proto::Recovering = done(apply(&mut state, takes_over("w2", 1, 102, "a1")));
    let before = state.encode_to_vec();
    let second: proto::Recovering = done(apply(&mut state, takes_over("w2", 1, 102, "a1")));
    assert_eq!(first, second);
    assert_eq!(before, state.encode_to_vec());

    // Once every disk is closed it is over, and a late one takes nothing.
    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    assert_eq!(
        why(refused_whole(&mut state, takes_over("w2", 1, 102, "a1"))),
        "the machine does not have that standby any more"
    );
}

#[test]
fn a_standby_takes_nothing_over_before_the_machines_worker_waits_for_it() {
    let mut state = waiting();
    let none = "the machine does not have that standby any more";
    assert_eq!(
        why(refused_whole(&mut state, takes_over("w2", 0, 102, "a1"))),
        none
    );
    gets(&mut state, "w2");
    assert_eq!(
        why(refused_whole(&mut state, takes_over("w2", 1, 102, "a1"))),
        "the machine's worker has not said yet that it waits for its standby"
    );
    says_it_stands(&mut state, 1);
    for (generation, run) in [(2, 102), (0, 102), (1, 103), (1, 0)] {
        let asked = takes_over("w2", generation, run, "a1");
        assert_eq!(why(refused_whole(&mut state, asked)), none);
    }
    let to_itself = takes_over("w1", 1, 102, "a1");
    assert_eq!(refused(refused_whole(&mut state, to_itself)), "Malformed");
}

#[test]
fn a_standby_that_was_ended_takes_nothing_over_and_its_number_is_not_given_again() {
    let mut state = stood_by();
    done::<proto::Noted>(apply(&mut state, stand_down(1)));
    assert_eq!(standby(&state), "none, 1 so far");
    done::<proto::Noted>(apply(&mut state, stand_down(1)));
    let late = takes_over("w2", 1, 102, "a1");
    why(refused_whole(&mut state, late.clone()));

    // The same worker again, in the same run: the old number is no use.
    gets(&mut state, "w2");
    says_it_stands(&mut state, 1);
    assert_eq!(
        standby(&state),
        "w2 in 102 for w1, number 2",
        "a word about the first one is none about the second"
    );
    says_it_stands(&mut state, 2);
    why(refused_whole(&mut state, late));
    done::<proto::Noted>(apply(&mut state, stand_down(1)));
    assert_eq!(standby(&state), "w2 in 102 for w1, number 2, stands");
}

#[test]
fn what_a_standby_was_made_for_ends_it_when_it_is_no_longer_so() {
    type Does = fn(&mut State);
    let ends: [(&str, Does); 7] = [
        ("the standby's program starts again", |state| {
            begins(state, "w2", 202);
        }),
        ("a disk is plugged that may be on w1 alone", |state| {
            unplugs(state, "m2", "more");
            done::<proto::Placed>(apply(state, plug("m1", "more")));
        }),
        ("no level is wanted", |state| {
            done::<proto::Placed>(apply(state, protects("m1", Level::None)));
        }),
        ("level disk is enough", |state| {
            done::<proto::Placed>(apply(state, protects("m1", Level::Disk)));
        }),
        ("it is stopped", |state| stops(state, "w1", "m1")),
        ("it is recovered on its own worker", |state| {
            recovers(state, machine("m1"), "w1", "w1", "a1");
        }),
        ("the standby leaves", |state| {
            drain(state, "w2");
            done::<proto::Noted>(apply(state, leaves("w2")));
        }),
    ];
    for (what, does) in ends {
        let mut state = stood_by();
        for id in ["boot2", "more"] {
            disk(&mut state, id);
        }
        created(&mut state, "m2", "w1", &["boot2", "more"]);
        becomes(&mut state, "w1", "m2", Phase::Running);
        does(&mut state);
        assert_eq!(standby(&state), "none, 1 so far", "{what}");
        assert_eq!(
            why(refused_whole(&mut state, takes_over("w2", 1, 102, "late"))),
            "the machine does not have that standby any more",
            "{what}"
        );
    }
}

#[test]
fn what_changes_nothing_for_the_standby_leaves_it() {
    type Does = fn(&mut State);
    let keep: [(&str, Does); 9] = [
        ("a disk is plugged that no worker has", |state| {
            disk(state, "more");
            done::<proto::Placed>(apply(state, plug("m1", "more")));
        }),
        ("the machine's program starts again", |state| {
            begins(state, "w1", 201);
        }),
        ("a third worker's program does", |state| {
            begins(state, "w3", 203);
        }),
        ("the standby says its run once more", |state| {
            begins(state, "w2", 102);
        }),
        ("the level it has is asked for", |state| {
            done::<proto::Placed>(apply(state, protects("m1", Level::Restart)));
        }),
        ("the standby is found dead", |state| {
            found(state, "w2", proto::Found::Dead);
        }),
        ("it is given back to the cluster to pick", |state| {
            gets(state, "");
        }),
        ("it is asked for again", |state| gets(state, "w2")),
        ("it is told to stop, and runs yet", |state| {
            done::<proto::Wanted>(apply(
                state,
                Change::StopMachine(proto::StopMachine {
                    machine: String::from("m1"),
                    force: false,
                    grace: 60,
                }),
            ));
        }),
    ];
    for (what, does) in keep {
        let mut state = stood_by();
        does(&mut state);
        assert_eq!(
            standby(&state),
            "w2 in 102 for w1, number 1, stands",
            "{what}"
        );
    }
}

#[test]
fn a_machine_that_was_told_to_stop_ends_stopped_when_it_is_taken_over() {
    let mut state = stood_by();
    done::<proto::Wanted>(apply(
        &mut state,
        Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force: false,
            grace: 60,
        }),
    ));
    let answer: proto::Recovering = done(apply(&mut state, takes_over("w2", 1, 102, "a1")));
    assert_eq!(
        answer.volumes,
        ["boot", "data"],
        "w2 closes them all the same"
    );
    assert_eq!(stands(&state, "m1"), "Stopped on no worker, wanted Stopped");
}

#[test]
fn a_machine_gets_a_standby_only_while_it_runs_safe_at_level_restart() {
    let mut state = m1_on_w1().with_rules(STANDBY);
    begins(&mut state, "w1", 101);
    let refuses = |state: &mut State, says: &str| {
        assert_eq!(why_none(refused_whole(state, stand_by("w2"))), says);
    };
    refuses(
        &mut state,
        "it is not protected at level restart or continue",
    );
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    done::<proto::Noted>(report(&mut state, "w1", waits("m1", 1)));
    refuses(
        &mut state,
        "it is not protected at level restart or continue",
    );

    // From level disk to restart nothing is new to w1: it stays safe.
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Restart)));
    refuses(&mut state, "the program of w2 cannot stand by yet");
    begins(&mut state, "w2", 102);
    assert_eq!(
        why_none(refused_whole(&mut state, stand_by("w1"))),
        "it is on that worker itself"
    );
    assert_eq!(
        refused(refused_whole(&mut state, stand_by("w9"))),
        "NoSuchNode"
    );

    disk(&mut state, "more");
    done::<proto::Placed>(apply(&mut state, plug("m1", "more")));
    gets(&mut state, "w2");
    assert_eq!(
        why_none(refused_whole(&mut state, stand_by("w3"))),
        "it has another one"
    );
    done::<proto::Noted>(apply(&mut state, stand_down(1)));

    stops(&mut state, "w1", "m1");
    refuses(&mut state, "it is on no worker");
    starts(&mut state, "m1", "w1");
    refuses(&mut state, "it does not run");
}

#[test]
fn a_machine_whose_flushes_are_not_known_to_wait_gets_no_standby() {
    let mut state = m1_on_w1().with_rules(STANDBY);
    for (node, run) in [("w1", 101), ("w2", 102)] {
        begins(&mut state, node, run);
    }
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Restart)));
    assert_eq!(
        why_none(refused_whole(&mut state, stand_by("w2"))),
        "not every flush of its disks waits for the pool yet"
    );
}

#[test]
fn the_cluster_picks_a_standby_that_lives_and_has_room_and_counts_the_room() {
    let mut state = waiting();
    found(&mut state, "w2", proto::Found::Dead);
    gets(&mut state, "");
    assert_eq!(standby(&state), "w3 in 103 for w1, number 1");
    assert_eq!(given_to(&state, "w3"), 1 << 30);
    done::<proto::Noted>(apply(&mut state, stand_down(1)));
    assert_eq!(given_to(&state, "w3"), 0);
}

#[test]
fn only_the_machines_own_worker_says_that_it_waits_for_the_standby() {
    let mut state = waiting();
    gets(&mut state, "w2");
    for by in ["w2", "w3"] {
        let outcome = report_refused_whole(&mut state, by, it_stands(1));
        assert_eq!(refused(outcome), "NotItsWorker");
    }
    // And only a worker itself says that its program started.
    let outcome = report_refused_whole(&mut state, "w1", began("w2", 5));
    assert_eq!(refused(outcome), "NoSuchNode");
    assert_eq!(standby(&state), "w2 in 102 for w1, number 1");
}

#[test]
fn an_operator_speaks_for_both_workers_of_a_machine_that_has_a_standby() {
    let mut state = stood_by();
    let mut change = recovery(&state, machine("m1"), "w1", "w3", "a1");
    assert_eq!(
        why(refused_whole(&mut state, Change::Recover(change.clone()))),
        "w2 stands by for the machine, and nothing is said of it"
    );
    change.standby = Some(proto::JudgedWith {
        generation: 1,
        heard: crate::apply::recover::heard(&state, "w2"),
    });
    let before = state.clone();
    done::<proto::Recovering>(apply(&mut state, Change::Recover(change.clone())));
    assert_eq!(standby(&state), "none, 1 so far");
    assert_eq!(stands(&state, "m1"), "Stopped on w3, wanted Running");

    // Whichever of the two is heard meanwhile, the word is worth nothing.
    for node in ["w1", "w2"] {
        let mut state = before.clone();
        begins(&mut state, node, if node == "w1" { 101 } else { 102 });
        why(refused_whole(&mut state, Change::Recover(change.clone())));
    }

    // It holds when w2 alone was off, as w1 is told nothing without it. Once
    // that standby has ended w1 goes on alone, with a new one as well: then
    // it is worth nothing.
    let mut state = before.clone();
    done::<proto::Noted>(apply(&mut state, stand_down(1)));
    for _ in 0..2 {
        assert_eq!(
            why(refused_whole(&mut state, Change::Recover(change.clone()))),
            "the standby it was judged with has ended, and w1 may go on alone since"
        );
        gets(&mut state, "w3");
    }

    // A standby w1 does not wait for yet says nothing that counts.
    let mut state = waiting();
    gets(&mut state, "w2");
    recovers(&mut state, machine("m1"), "w1", "w3", "a1");
    assert_eq!(standby(&state), "none, 1 so far");
}

#[test]
fn a_winner_that_dies_before_it_closed_the_disks_gives_way_to_a_third() {
    let mut state = stood_by();
    done::<proto::Recovering>(apply(&mut state, takes_over("w2", 1, 102, "a1")));
    closes_it(&mut state, "w2", "boot", "boot-2");
    recovers(&mut state, machine("m1"), "w2", "w3", "a2");
    assert_eq!(stands(&state, "m1"), "Stopped on w3, wanted Running");
    why(refused_whole(&mut state, takes_over("w2", 1, 102, "a1")));
}

#[test]
fn nothing_the_old_worker_says_counts_once_the_machine_was_taken_over() {
    let mut state = stood_by();
    done::<proto::Recovering>(apply(&mut state, takes_over("w2", 1, 102, "a1")));
    for word in [
        it_stands(1),
        waits("m1", 1),
        transition("w1", "m1", Phase::Running),
        transition("w1", "m1", Phase::Stopped),
        freezes("data", "data-9"),
    ] {
        report_refused_whole(&mut state, "w1", word);
    }
}

#[test]
fn below_the_rules_that_have_them_every_word_of_a_standby_is_unknown() {
    let mut state = m1_on_w1();
    for change in [
        stand_by("w2"),
        stand_down(1),
        protects("m1", Level::Restart),
    ] {
        assert_eq!(refused(refused_whole(&mut state, change)), "Malformed");
    }
    for word in [began("w1", 101), it_stands(1)] {
        let outcome = report_refused_whole(&mut state, "w1", word);
        assert_eq!(refused(outcome), "Malformed");
    }
}

/// What an answer says of m1's missing standby.
fn said(state: &State) -> Option<String> {
    super::why_none(state, machine_at(state, "m1").expect("the machine"))
}

#[test]
fn an_answer_says_why_a_machine_that_is_to_have_a_standby_has_none() {
    let mut state = waiting();
    assert_eq!(said(&state), None, "w2 is named next");
    gets(&mut state, "w2");
    assert_eq!(said(&state), None);
    done::<proto::Noted>(apply(&mut state, stand_down(1)));

    drain(&mut state, "w2");
    assert_eq!(said(&state), None, "w3 would do");
    drain(&mut state, "w3");
    let before = state.encode_to_vec();
    assert_eq!(
        said(&state).as_deref(),
        Some("no other worker can take it over: w2 is drained, w3 is drained")
    );
    assert_eq!(state.encode_to_vec(), before, "it is only read");
    for node in ["w2", "w3"] {
        done::<proto::Noted>(apply(&mut state, leaves(node)));
    }
    assert_eq!(
        said(&state).as_deref(),
        Some("w1 is the only worker, and a standby is always another one")
    );

    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Disk)));
    assert_eq!(said(&state), None, "level disk has none");
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::None)));
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Restart)));
    assert_eq!(
        said(&state).as_deref(),
        Some("not every flush of its disks waits for the pool yet")
    );
}
