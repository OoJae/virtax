//! What a worker that is gone had, given to another, told as stories.
#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;
use crate::apply::Outcome;
use crate::apply::stories_tests::*;
use crate::state::runs::PLACE;
use crate::state::{Disks, Members};
use prost::Message;
use proto::change::Change;
use std::ops::Range;

#[test]
fn a_machine_of_a_worker_that_is_gone_runs_on_another_from_what_the_pool_has() {
    let mut state = m1_on_w1();
    let answer = recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    assert_eq!(
        answer,
        proto::Recovering {
            on: String::from("w2"),
            volumes: vec![String::from("boot"), String::from("data")],
        }
    );
    assert_eq!(stands(&state, "m1"), "Stopped on w2, wanted Running");
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base frozen, lost by w1; boot-live live, lost by w1"
    );
    assert_eq!(
        fences(&state),
        [
            "boot-base of boot from w1",
            "boot-live of boot from w1",
            "data-base of data from w1",
            "data-live of data from w1",
        ]
    );
    assert_eq!(places(&state, "data-live"), "2:w1 3:w1 4:w1");

    closes_it(&mut state, "w2", "boot", "boot-2");
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base whole; boot-live whole; boot-2 live"
    );
    assert_eq!(places(&state, "boot-live"), "0:= 1:= 5:=");
    assert_eq!(
        looks(&state, "data"),
        "held by w2: data-base frozen, lost by w1; data-live live, lost by w1",
        "each disk is closed by its own word"
    );
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    assert_eq!(stands(&state, "m1"), "Running on w2, wanted Running");
    for disk in ["boot", "data"] {
        assert_eq!(
            looks(&state, disk),
            format!("open on w2: {disk}-base whole; {disk}-live whole; {disk}-2 live")
        );
    }
    writes_no_more_to(
        &mut state,
        "w1",
        &["boot-base", "boot-live", "data-base", "data-live"],
    );
    assert!(fences(&state).is_empty());
}

#[test]
fn the_cluster_picks_another_worker_than_the_one_that_is_gone_when_none_is_named() {
    let mut state = m1_on_w1();
    let answer = recovers(&mut state, machine("m1"), "w1", "", "a1");
    assert_ne!(answer.on, "w1");
    assert_eq!(
        stands(&state, "m1"),
        format!("Stopped on {}, wanted Running", answer.on)
    );
}

#[test]
fn a_recovery_that_comes_twice_is_answered_as_the_first_and_a_late_one_takes_nothing() {
    let mut state = m1_on_w1();
    let first = recovery(&state, machine("m1"), "w1", "w2", "a1");
    let answer: proto::Recovering = done(apply(&mut state, Change::Recover(first.clone())));
    let before = state.encode_to_vec();
    let again: proto::Recovering = done(apply(&mut state, Change::Recover(first.clone())));
    assert_eq!(answer, again);
    assert_eq!(before, state.encode_to_vec(), "the second changed nothing");

    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    assert_eq!(
        why(refused_whole(&mut state, Change::Recover(first.clone()))),
        "w1 does not have every disk the recovery takes from it"
    );
    // The same, by somebody who takes w2 for gone but has not heard that the
    // disks were closed since.
    let of_w2 = heard(&state, "w2");
    assert_eq!(
        why(refused_whole(
            &mut state,
            Change::Recover(proto::Recover {
                from: String::from("w2"),
                attempt: String::from("a2"),
                heard: of_w2,
                ..first
            })
        )),
        "the disk boot is not as it was when w2 was found gone"
    );
}

#[test]
fn a_word_that_a_worker_is_gone_is_worth_nothing_once_the_worker_has_spoken() {
    let mut state = m1_on_w1();
    let judged = recovery(&state, machine("m1"), "w1", "w2", "a1");
    comes_back(&mut state, "w1");
    assert_eq!(
        takes(&state, "w1", &machine("m1")),
        judged.taken,
        "w1 runs the machine again, from the very layers it had"
    );
    let unheard = proto::Recover {
        heard: None,
        ..judged.clone()
    };
    for late in [judged.clone(), unheard] {
        assert_eq!(
            why(refused_whole(&mut state, Change::Recover(late))),
            "it has reported since it was judged gone"
        );
    }
    // One that recovers from itself knows that it does not run the machine.
    let own = proto::Recover {
        on: String::from("w1"),
        heard: None,
        ..judged
    };
    let own: proto::Recovering = done(apply(&mut state, Change::Recover(own)));
    assert_eq!(own.on, "w1");
}

#[test]
fn a_recovery_names_every_disk_the_worker_had_each_once_with_its_newest_layer() {
    let mut state = m1_on_w1();
    disk(&mut state, "other");
    let right = recovery(&state, machine("m1"), "w1", "w2", "a1");
    let taken = |volume: &str, newest: &str| proto::recover::Taken {
        volume: String::from(volume),
        newest: String::from(newest),
    };
    let (boot, data) = (taken("boot", "boot-live"), taken("data", "data-live"));
    assert_eq!(right.taken, [boot.clone(), data.clone()]);
    for wrong in [
        vec![],
        vec![boot.clone()],
        vec![boot.clone(), taken("data", "data-base")],
        vec![boot.clone(), data.clone(), taken("other", "other-live")],
        vec![boot.clone(), data.clone(), data.clone()],
    ] {
        let change = proto::Recover {
            taken: wrong,
            ..right.clone()
        };
        why(refused_whole(&mut state, Change::Recover(change)));
    }
    for wrong in [
        proto::Recover {
            from: String::new(),
            ..right.clone()
        },
        proto::Recover {
            attempt: String::new(),
            ..right.clone()
        },
        proto::Recover {
            what: None,
            ..right.clone()
        },
    ] {
        assert_eq!(
            refused(refused_whole(&mut state, Change::Recover(wrong))),
            "Malformed"
        );
    }
    assert_eq!(
        refused(refused_whole(
            &mut state,
            Change::Recover(proto::Recover {
                on: String::from("w9"),
                ..right.clone()
            })
        )),
        "NoSuchNode"
    );
    let of_none = recovery(&state, machine("m9"), "w1", "w2", "a1");
    assert_eq!(
        refused(refused_whole(&mut state, Change::Recover(of_none))),
        "NoSuchMachine"
    );
    done::<proto::Recovering>(apply(&mut state, Change::Recover(right)));
}

#[test]
fn a_second_worker_lost_before_it_closed_the_disks_gives_way_to_a_third() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    let late = word_that_closes(&mut state, "boot", "boot-2");
    assert_eq!(places(&state, "boot-live"), "0:w1 1:w1 5:w2");

    let answer = recovers(&mut state, machine("m1"), "w2", "w3", "a2");
    assert_eq!(answer.on, "w3");
    assert_eq!(stands(&state, "m1"), "Stopped on w3, wanted Running");
    assert_eq!(
        looks(&state, "boot"),
        "held by w3: boot-base frozen, lost by w1; boot-live live, lost by w1",
        "what is left of the layers is still what w1 wrote"
    );
    assert_eq!(fences(&state).len(), 8, "w2 may still write as w1 may");

    assert_eq!(
        refused(report_refused_whole(
            &mut state,
            "w2",
            Reported::Recovered(late.clone())
        )),
        "NotRecovered"
    );
    let mut as_w3 = late;
    assert_eq!(
        why(report_refused_whole(
            &mut state,
            "w3",
            Reported::Recovered(as_w3.clone())
        )),
        "the volume was recovered again since"
    );
    as_w3.attempt = String::from("a2");
    assert_eq!(
        why(report_refused_whole(
            &mut state,
            "w3",
            Reported::Recovered(as_w3)
        )),
        "a place another worker has for the layer is named",
        "the map w2 began is no part of the layer"
    );
    closes_it(&mut state, "w3", "boot", "boot-3");
    closes_it(&mut state, "w3", "data", "data-3");
    assert_eq!(places(&state, "boot-live"), "0:= 1:= 5:w2 6:=");
    becomes(&mut state, "w3", "m1", Phase::Running);

    writes_no_more_to(&mut state, "w2", &["boot-live"]);
    assert_eq!(
        places(&state, "boot-live"),
        "0:= 1:= 6:=",
        "w2's own place is free, and nothing else"
    );
}

#[test]
fn a_worker_that_lost_its_power_recovers_from_itself() {
    let mut state = m1_on_w1();
    let answer = recovers(&mut state, machine("m1"), "w1", "w1", "a1");
    assert_eq!(answer.on, "w1");
    assert_eq!(stands(&state, "m1"), "Stopped on w1, wanted Running");
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen, lost by w1; boot-live live, lost by w1"
    );
    writes_no_more_to(&mut state, "w1", &["boot-live"]);
    assert_eq!(
        places(&state, "boot-live"),
        "0:w1 1:w1",
        "the layer is read from these places: they stay until it is closed"
    );
    closes_it(&mut state, "w1", "boot", "boot-2");
    closes_it(&mut state, "w1", "data", "data-2");
    becomes(&mut state, "w1", "m1", Phase::Running);
    assert_eq!(fences(&state).len(), 4);
    writes_no_more_to(
        &mut state,
        "w1",
        &["boot-base", "boot-live", "data-base", "data-live"],
    );
    assert!(fences(&state).is_empty());
    assert_eq!(places(&state, "boot-live"), "0:= 1:= 5:=");
    assert_eq!(
        looks(&state, "boot"),
        "open on w1: boot-base whole; boot-live whole; boot-2 live"
    );
}

#[test]
fn a_layer_a_living_worker_is_finishing_is_left_to_it_and_a_dead_ones_is_closed() {
    for dead in [false, true] {
        let mut state = cluster();
        disk(&mut state, "boot");
        created(&mut state, "m1", "w3", &["boot"]);
        becomes(&mut state, "w3", "m1", Phase::Running);
        writes(&mut state, "w3", "boot-live", 2);
        done::<proto::Noted>(report(&mut state, "w3", freezes("boot", "boot-2")));
        done::<proto::Placed>(apply(
            &mut state,
            Change::MoveMachine(proto::MoveMachine {
                machine: String::from("m1"),
                to: String::from("w1"),
                held_still_at_most: None,
                draining: String::new(),
            }),
        ));
        becomes(&mut state, "w1", "m1", Phase::Running);
        writes(&mut state, "w1", "boot-2", 1);
        assert_eq!(
            looks(&state, "boot"),
            "open on w1: boot-base frozen; boot-live frozen; boot-2 live"
        );
        if dead {
            found(&mut state, "w3", proto::Found::Dead);
        }
        recovers(&mut state, machine("m1"), "w1", "w2", "a1");
        assert_eq!(
            looks(&state, "boot"),
            match dead {
                false =>
                    "held by w2: boot-base frozen, lost by w1; boot-live frozen; boot-2 live, lost by w1",
                true =>
                    "held by w2: boot-base frozen, lost by w1; boot-live frozen, lost by w3; boot-2 live, lost by w1",
            }
        );
        assert_eq!(
            fences(&state).contains(&String::from("boot-live of boot from w3")),
            dead
        );
        let whole = report(&mut state, "w3", Reported::Whole(disk_layer("boot-live")));
        match dead {
            false => {
                done::<proto::Noted>(whole);
                assert_eq!(places(&state, "boot-live"), "0:= 1:=");
            }
            true => assert_eq!(
                refused(whole),
                "LeftBehind",
                "a layer has one map: w2 writes it, and w3 is late"
            ),
        }
        closes_it(&mut state, "w2", "boot", "boot-3");
        assert_eq!(
            looks(&state, "boot"),
            "held by w2: boot-base whole; boot-live whole; boot-2 whole; boot-3 live"
        );
    }
}

#[test]
fn a_word_that_closes_a_disk_is_taken_as_a_whole_or_refused_as_a_whole() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    // A third worker's place, for a disk of its own.
    disk(&mut state, "other");
    created(&mut state, "m3", "w3", &["other"]);
    writes(&mut state, "w3", "other-live", 1);
    let right = word_that_closes(&mut state, "boot", "boot-2");
    let layer = |name: &str, runs: Vec<proto::PlaceRun>| proto::recovered::Layer {
        layer: String::from(name),
        runs,
    };
    let with = |layers: Vec<proto::recovered::Layer>| proto::Recovered {
        layers,
        ..right.clone()
    };
    assert_eq!(places(&state, "boot-live"), "0:w1 1:w1 6:w2");
    assert_eq!(places(&state, "other-live"), "5:w3");
    let [base, live] = right.layers.as_slice() else {
        panic!("two layers are lost: {right:?}");
    };
    let named = |places: &[Range<u64>]| {
        with(vec![
            base.clone(),
            layer(
                "boot-live",
                places.iter().cloned().flat_map(run).collect::<Vec<_>>(),
            ),
        ])
    };
    for (wrong, because) in [
        (
            proto::Recovered {
                attempt: String::from("a9"),
                ..right.clone()
            },
            "the volume was recovered again since",
        ),
        (
            proto::Recovered {
                volume: String::from("other"),
                ..right.clone()
            },
            "the volume is not lost, or is closed already",
        ),
        (
            proto::Recovered {
                volume: String::from("none"),
                ..right.clone()
            },
            "no such volume",
        ),
        (
            with(vec![live.clone()]),
            "a layer that was lost is not named",
        ),
        (
            with(vec![base.clone(), live.clone(), layer("data-live", vec![])]),
            "a layer is named that was not lost",
        ),
        (
            with(vec![base.clone(), live.clone(), live.clone()]),
            "a layer is named twice",
        ),
        (named(&[0..2, 0..1, 6..7]), "a place is named twice"),
        (
            named(&[0..2, 9..10]),
            "a place is named that nobody has for the layer",
        ),
        (
            named(&[0..2, 5..6]),
            "a place is named that nobody has for the layer",
        ),
        (
            proto::Recovered {
                live: String::new(),
                ..right.clone()
            },
            "the volume's new live layer is not named",
        ),
        (
            proto::Recovered {
                live: String::from("data-live"),
                ..right.clone()
            },
            "the volume's new live layer is one the cluster has already",
        ),
        (
            proto::Recovered {
                live: String::from("boot-live"),
                ..right.clone()
            },
            "the volume's new live layer is one the cluster has already",
        ),
    ] {
        assert_eq!(
            why(report_refused_whole(
                &mut state,
                "w2",
                Reported::Recovered(wrong)
            )),
            because
        );
    }
    assert_eq!(
        why(report_refused_whole(
            &mut state,
            "w3",
            Reported::Recovered(right.clone())
        )),
        "another worker has the volume now"
    );
    // Nobody but a worker closes a volume: the view a worker has of its own
    // words that are not agreed yet never counts this one.
    let unsaid = apply(
        &mut state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Recovered(right.clone())),
            ..Default::default()
        }),
    );
    assert_eq!(refused(unsaid), "Malformed");

    done::<proto::Noted>(report(&mut state, "w2", Reported::Recovered(right)));
    assert_eq!(
        looks(&state, "boot"),
        "held by w2: boot-base whole; boot-live whole; boot-2 live"
    );
}

#[test]
fn places_the_old_worker_had_and_the_layer_is_not_made_of_stay_its_own() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    let mut report_it = word_that_closes(&mut state, "data", "data-2");
    for layer in &mut report_it.layers {
        // The third place was granted and never written, or holds the
        // beginning of a map of w1's: w2 leaves it out.
        layer.runs.retain(|run| run.at != 4 * PLACE);
    }
    done::<proto::Noted>(report(&mut state, "w2", Reported::Recovered(report_it)));
    assert_eq!(places(&state, "data-live"), "2:= 3:= 4:w1 5:=");
    let taken = report(&mut state, "w2", grants("w2", "data-2", 4..5));
    assert_eq!(refused(taken), "SegmentTaken");
    writes_no_more_to(&mut state, "w1", &["data-live"]);
    assert_eq!(places(&state, "data-live"), "2:= 3:= 5:=");
    done::<proto::Noted>(report(&mut state, "w2", grants("w2", "data-2", 4..5)));
}

#[test]
fn a_live_layer_nothing_was_written_to_is_named_anew_and_adds_no_layer() {
    let mut state = cluster();
    disk(&mut state, "boot");
    created(&mut state, "m1", "w1", &["boot"]);
    becomes(&mut state, "w1", "m1", Phase::Running);
    for (attempt, live) in [("a1", "boot-2"), ("a2", "boot-3")] {
        let (from, on) = match attempt {
            "a1" => ("w1", "w2"),
            _ => ("w2", "w3"),
        };
        recovers(&mut state, machine("m1"), from, on, attempt);
        closes_it(&mut state, on, "boot", live);
        assert_eq!(
            looks(&state, "boot"),
            format!("held by {on}: boot-base whole; {live} live")
        );
    }
    assert!(
        stored_layer(&state, &disk_layer("boot-live")).is_some(),
        "the name is kept while w1 may still write to it"
    );
    writes_no_more_to(&mut state, "w1", &["boot-base", "boot-live"]);
    assert!(stored_layer(&state, &disk_layer("boot-live")).is_none());
}

#[test]
fn a_layer_two_disks_share_is_closed_once() {
    for machine_first in [true, false] {
        let mut state = m1_on_w1();
        done::<model::Disk>(apply(
            &mut state,
            Change::CopyDisk(proto::CopyDisk {
                id: String::from("copy"),
                disk: String::from("data"),
                live: String::from("copy-live"),
                source_live: String::from("data-2"),
                ..Default::default()
            }),
        ));
        assert_eq!(
            looks(&state, "data"),
            "open on w1: data-base frozen; data-live frozen; data-2 live"
        );
        assert_eq!(
            looks(&state, "copy"),
            "nobody's: data-base frozen; data-live frozen; copy-live live"
        );
        recovers(&mut state, machine("m1"), "w1", "w2", "a1");
        recovers(&mut state, lone("copy"), "w1", "w3", "a2");
        assert_eq!(
            looks(&state, "copy"),
            "held by w3: data-base frozen, lost by w1; data-live frozen, lost by w1; copy-live live, lost by w1"
        );
        match machine_first {
            true => {
                closes_it(&mut state, "w2", "data", "data-3");
                assert_eq!(
                    looks(&state, "copy"),
                    "held by w3: data-base whole; data-live whole; copy-live live, lost by w1"
                );
                closes_it(&mut state, "w3", "copy", "copy-2");
            }
            false => {
                closes_it(&mut state, "w3", "copy", "copy-2");
                assert_eq!(
                    looks(&state, "data"),
                    "held by w2: data-base whole; data-live whole; data-2 live, lost by w1"
                );
                closes_it(&mut state, "w2", "data", "data-3");
            }
        }
        assert_eq!(
            looks(&state, "copy"),
            "held by w3: data-base whole; data-live whole; copy-2 live"
        );
        assert_eq!(
            looks(&state, "data"),
            "held by w2: data-base whole; data-live whole; data-3 live"
        );
        let copy = state.table::<Disks>().get(&String::from("copy"));
        assert!(copy.is_some_and(|copy| copy.ready));
    }
}

#[test]
fn a_disk_no_machine_has_is_recovered_on_its_own() {
    let mut state = m1_on_w1();
    let of_m1 = recovery(&state, lone("data"), "w1", "w2", "a1");
    assert_eq!(
        refused(refused_whole(&mut state, Change::Recover(of_m1))),
        "DiskInUse"
    );
    unplugs(&mut state, "m1", "data");
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base frozen; data-live live"
    );
    let from_w3 = recovery(&state, lone("data"), "w3", "w2", "a1");
    assert_eq!(
        why(refused_whole(&mut state, Change::Recover(from_w3))),
        "w3 has nothing of the disk"
    );
    let answer = recovers(&mut state, lone("data"), "w1", "w2", "a1");
    assert_eq!(answer.volumes, ["data"]);
    closes_it(&mut state, "w2", "data", "data-2");
    dropped(&mut state, "w2", &["data"]);
    assert_eq!(
        looks(&state, "data"),
        "nobody's: data-base whole; data-live whole; data-2 live"
    );
}

#[test]
fn a_disk_that_is_still_being_made_is_left_to_the_worker_that_makes_disks() {
    let mut state = cluster();
    unmade_disk(&mut state, "boot");
    writes(&mut state, "w1", "boot-base", 2);
    let half_made = recovery(&state, lone("boot"), "w1", "w2", "a1");
    assert!(half_made.taken.is_empty());
    assert_eq!(
        why(refused_whole(&mut state, Change::Recover(half_made))),
        "w1 has nothing of the disk",
        "the beginning of a disk is not closed as if it were all of it"
    );

    // The worker that makes disks is off for good: what it began holds
    // nothing up, and whoever makes disks next begins with no place.
    found(&mut state, "w1", proto::Found::Dead);
    let judged = off(&state, "w1");
    done::<proto::Left>(apply(&mut state, judged));
    assert_eq!(places(&state, "boot-base"), "");
    assert_eq!(
        looks(&state, "boot"),
        "nobody's: boot-base frozen; boot-live live"
    );
}

#[test]
fn a_machine_that_was_not_to_run_ends_stopped_and_what_it_had_in_memory_is_gone() {
    for (was, to) in [
        (Phase::Paused, Some(Change::PauseMachine(pause("m1")))),
        (Phase::Running, None),
    ] {
        let mut state = m1_on_w1();
        if let Some(change) = to {
            done::<proto::Wanted>(apply(&mut state, change));
            becomes(&mut state, "w1", "m1", was);
        }
        recovers(&mut state, machine("m1"), "w1", "w2", "a1");
        assert_eq!(
            stands(&state, "m1"),
            match was {
                Phase::Running => "Stopped on w2, wanted Running",
                _ => "Stopped on no worker, wanted Stopped",
            }
        );
        assert_eq!(
            looks(&state, "boot"),
            "held by w2: boot-base frozen, lost by w1; boot-live live, lost by w1"
        );
    }
}

#[test]
fn a_machine_whose_worker_is_lost_while_it_hibernates_ends_stopped_with_its_disks() {
    let mut state = m1_on_w1();
    done::<proto::Wanted>(apply(&mut state, hibernate("m1")));
    done::<proto::Noted>(report(
        &mut state,
        "w1",
        Reported::Taken(proto::TakenHere {
            point: String::from("m1.hibernation.1"),
            of: Some(proto::Taken::default()),
            machine: String::from("m1"),
        }),
    ));
    becomes(&mut state, "w1", "m1", Phase::Hibernated);
    assert_eq!(
        stands(&state, "m1"),
        "Hibernated on no worker, wanted Hibernated"
    );
    assert_eq!(
        machine_at(&state, "m1").map(|machine| machine.from.clone()),
        Ok(Some(String::from("m1.hibernation.1")))
    );
    assert_eq!(
        looks(&state, "boot"),
        "held by w1: boot-base frozen; boot-live live",
        "w1 still has writes the pool may lack"
    );
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    assert_eq!(stands(&state, "m1"), "Stopped on no worker, wanted Stopped");
    assert_eq!(
        machine_at(&state, "m1").map(|machine| machine.from.clone()),
        Ok(None),
        "its memory is newer than its disks may be"
    );
}

#[test]
fn a_machine_that_waits_for_the_worker_that_is_gone_to_let_its_disks_go_starts_on_another() {
    let mut state = m1_on_w1();
    stops(&mut state, "w1", "m1");
    starts(&mut state, "m1", "w2");
    assert_eq!(
        stands(&state, "m1"),
        "Stopped on no worker, wanted Running",
        "it waits until w1 lets its disks go"
    );
    let answer = recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    assert_eq!(answer.on, "w2");
    assert_eq!(answer.volumes, ["boot", "data"]);
    assert_eq!(stands(&state, "m1"), "Stopped on w2, wanted Running");
    assert_eq!(
        machine_at(&state, "m1").map(|machine| machine.waiting.clone()),
        Ok(None)
    );
}

#[test]
fn a_machine_that_is_elsewhere_stays_and_the_worker_it_is_on_closes_what_was_left() {
    let mut state = m1_on_w1();
    disk(&mut state, "boot2");
    unplugs(&mut state, "m1", "data");
    created(&mut state, "m2", "w2", &["boot2", "data"]);
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base frozen; data-live live",
        "w2 starts m2 once w1 lets the disk go"
    );
    let to_w3 = recovery(&state, machine("m2"), "w1", "w3", "a1");
    assert_eq!(
        why(refused_whole(&mut state, Change::Recover(to_w3))),
        "the machine is on w2, and its disks go there"
    );
    let from_w3 = recovery(&state, machine("m2"), "w3", "", "a1");
    assert_eq!(
        why(refused_whole(&mut state, Change::Recover(from_w3))),
        "w3 has nothing of the machine"
    );
    let answer = recovers(&mut state, machine("m2"), "w1", "", "a1");
    assert_eq!(answer.on, "w2");
    assert_eq!(answer.volumes, ["data"]);
    assert_eq!(stands(&state, "m2"), "Stopped on w2, wanted Running");
    assert_eq!(
        looks(&state, "boot2"),
        "held by w2: boot2-base frozen; boot2-live live",
        "what w1 never had is not touched"
    );
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m2", Phase::Running);
}

#[test]
fn a_worker_that_recovers_from_itself_takes_its_disks_and_leaves_the_machine_where_it_is_wanted() {
    // m2 is made on w2 with a disk that w1 has not let go of.
    let mut state = m1_on_w1();
    disk(&mut state, "boot2");
    unplugs(&mut state, "m1", "data");
    created(&mut state, "m2", "w2", &["boot2", "data"]);
    let answer = recovers(&mut state, machine("m2"), "w1", "w1", "a1");
    assert_eq!(answer.on, "w1");
    assert_eq!(answer.volumes, ["data"]);
    assert_eq!(stands(&state, "m2"), "Stopped on w2, wanted Running");
    closes_it(&mut state, "w1", "data", "data-2");
    assert_eq!(
        looks(&state, "data"),
        "held by w1: data-base whole; data-live whole; data-2 live"
    );
    dropped(&mut state, "w1", &["data"]);
    becomes(&mut state, "w2", "m2", Phase::Running);

    // m1 waits for w1 to let its disks go: to start where it was asked to, or
    // on whoever has them when nobody was asked.
    for (asked, waits, then) in [("w3", "on no worker", "on w3"), ("", "on w1", "on w1")] {
        let mut state = m1_on_w1();
        stops(&mut state, "w1", "m1");
        starts(&mut state, "m1", asked);
        recovers(&mut state, machine("m1"), "w1", "w1", "a1");
        assert_eq!(
            stands(&state, "m1"),
            format!("Stopped {waits}, wanted Running")
        );
        closes_it(&mut state, "w1", "boot", "boot-2");
        closes_it(&mut state, "w1", "data", "data-2");
        if !asked.is_empty() {
            dropped(&mut state, "w1", &["boot", "data"]);
        }
        assert_eq!(
            stands(&state, "m1"),
            format!("Stopped {then}, wanted Running")
        );
    }
}

/// Every report w1 may still make of m1 and its disks after they were
/// recovered from it, when it was cut off and goes on with what it had.
fn late_words() -> Vec<(&'static str, Reported)> {
    let machine = || String::from("m1");
    vec![
        ("LeftBehind", grants("w1", "boot-live", 90..91)),
        ("LeftBehind", gives_back("w1", "boot-live", 0..1)),
        ("LeftBehind", Reported::Whole(disk_layer("boot-live"))),
        ("LeftBehind", freezes("boot", "boot-9")),
        ("LeftBehind", transition("w1", "m1", Phase::Running)),
        ("LeftBehind", transition("w1", "m1", Phase::Stopped)),
        (
            "LeftBehind",
            Reported::Regions(proto::Regions {
                machine: machine(),
                are: Vec::new(),
                ..Default::default()
            }),
        ),
        (
            "LeftBehind",
            Reported::Ended(proto::Ended {
                machine: machine(),
                how: Some(proto::ended::How::Code(0)),
            }),
        ),
        (
            "LeftBehind",
            Reported::Moved(proto::reported::Moved {
                machine: machine(),
                to: String::from("w1"),
                from: String::from("m1.move.1"),
            }),
        ),
        (
            "LeftBehind",
            Reported::Stayed(proto::reported::Stayed {
                machine: machine(),
                why: String::from("it stays"),
                ..Default::default()
            }),
        ),
        ("LeftBehind", waits("m1", 1)),
    ]
}

#[test]
fn no_word_of_the_old_worker_counts_from_the_recovery_on() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    for (refusal, late) in late_words() {
        assert_eq!(
            refused(report_refused_whole(&mut state, "w1", late.clone())),
            refusal,
            "while the disks are lost: {late:?}"
        );
    }
    let volumes = |state: &State| (looks(state, "boot"), looks(state, "data"));
    let before = volumes(&state);
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(before, volumes(&state), "they are not w1's to let go");

    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    for (_, late) in late_words() {
        let by_kind = refused(report_refused_whole(&mut state, "w1", late.clone()));
        let of_the_machine = !matches!(
            late,
            Reported::Granted(_)
                | Reported::GivenBack(_)
                | Reported::Whole(_)
                | Reported::Frozen(_)
        );
        assert_eq!(
            by_kind,
            match of_the_machine {
                true => "NotItsWorker",
                false => "LeftBehind",
            },
            "once m1 runs on w2: {late:?}"
        );
    }
}

#[test]
fn a_machine_that_rests_after_its_recovery_is_not_started_by_the_worker_it_was_recovered_from() {
    let mut state = m1_on_w1();
    done::<proto::Wanted>(apply(&mut state, Change::PauseMachine(pause("m1"))));
    becomes(&mut state, "w1", "m1", Phase::Paused);
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    dropped(&mut state, "w2", &["boot", "data"]);
    assert_eq!(stands(&state, "m1"), "Stopped on no worker, wanted Stopped");
    assert_eq!(
        looks(&state, "boot"),
        "nobody's: boot-base whole; boot-live whole; boot-2 live"
    );
    for (refusal, late) in late_words() {
        assert_eq!(
            refused(report_refused_whole(&mut state, "w1", late.clone())),
            refusal,
            "{late:?}"
        );
    }
}

/// It was cut off all the while, and what it froze then it froze in a disk that
/// goes on without that since: taken, it would go on from what it had.
#[test]
fn a_disk_that_is_a_workers_again_is_not_frozen_by_what_it_said_before() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    stops(&mut state, "w2", "m1");
    dropped(&mut state, "w2", &["boot", "data"]);
    starts(&mut state, "m1", "w1");
    let again = looks(&state, "boot");
    assert_eq!(
        again,
        "held by w1: boot-base whole; boot-live whole; boot-2 live"
    );

    for late in [
        freezes_layer("boot", "boot-live", "boot-8"),
        freezes_layer("boot", "boot-8", "boot-9"),
    ] {
        let refusal = refused(report_refused_whole(&mut state, "w1", late.clone()));
        assert_eq!(refusal, "LeftBehind", "{late:?}");
    }
    assert_eq!(looks(&state, "boot"), again);

    let now = freezes_layer("boot", "boot-2", "boot-3");
    done::<proto::Noted>(report(&mut state, "w1", now.clone()));
    let frozen = looks(&state, "boot");
    assert_eq!(
        frozen,
        "held by w1: boot-base whole; boot-live whole; boot-2 frozen; boot-3 live"
    );
    done::<proto::Noted>(report(&mut state, "w1", now));
    assert_eq!(looks(&state, "boot"), frozen, "said twice it is one");
}

#[test]
fn the_word_that_no_write_is_under_way_is_only_for_ones_own_and_passes_over_what_is_not_fenced() {
    let mut state = m1_on_w1();
    disk(&mut state, "other");
    created(&mut state, "m2", "w1", &["other"]);
    writes(&mut state, "w1", "other-live", 1);
    writes_no_more_to(&mut state, "w1", &["other-live", "nothing"]);
    assert_eq!(places(&state, "other-live"), "5:w1");

    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    closes_it(&mut state, "w2", "data", "data-2");
    let of_w1 = Reported::WritesNoMore(proto::WritesNoMore {
        node: String::from("w1"),
        layers: vec![String::from("data-live")],
    });
    assert_eq!(
        refused(report_refused_whole(&mut state, "w2", of_w1)),
        "Malformed"
    );
    writes_no_more_to(
        &mut state,
        "w1",
        &["data-live", "data-live", "boot-live", "other-live"],
    );
    assert_eq!(
        fences(&state),
        [
            "boot-base of boot from w1",
            "boot-live of boot from w1",
            "data-base of data from w1",
        ],
        "boot-live is yet to be read, and its fence stays"
    );
    assert_eq!(places(&state, "boot-live"), "0:w1 1:w1");
}

#[test]
fn what_the_old_worker_may_still_write_to_is_used_for_nothing_else_when_the_disk_is_gone() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    unplugs(&mut state, "m1", "data");
    dropped(&mut state, "w2", &["data"]);
    done::<proto::Removed>(apply(
        &mut state,
        Change::RemoveDisk(proto::RemoveDisk {
            disk: String::from("data"),
        }),
    ));
    assert_eq!(looks(&state, "data"), "no such disk");
    assert_eq!(
        places(&state, "data-live"),
        "2:= 3:= 4:= 6:=",
        "a write of w1's can still land there"
    );
    // w1 starts again and tells that its storage keeps nothing of it. That
    // is not its word that none of its writes is under way.
    done::<proto::Noted>(report(
        &mut state,
        "w1",
        Reported::Local(proto::reported::Local {
            incarnation: 9,
            sequence: 9,
            ..Default::default()
        }),
    ));
    assert_eq!(places(&state, "data-live"), "2:= 3:= 4:= 6:=");
    writes_no_more_to(&mut state, "w1", &["data-live", "data-base"]);
    assert_eq!(places(&state, "data-live"), "");
    assert!(stored_layer(&state, &disk_layer("data-live")).is_none());
}

#[test]
fn a_lost_disk_is_nobodys_to_use_until_it_is_closed() {
    let mut state = m1_on_w1();
    unplugs(&mut state, "m1", "data");
    disk(&mut state, "boot2");
    created(&mut state, "m2", "w2", &["boot2"]);
    becomes(&mut state, "w2", "m2", Phase::Running);
    recovers(&mut state, lone("data"), "w1", "w2", "a1");
    let copy = Change::CopyDisk(proto::CopyDisk {
        id: String::from("copy"),
        disk: String::from("data"),
        live: String::from("copy-live"),
        source_live: String::from("data-9"),
        ..Default::default()
    });
    let plug = plug("m2", "data");
    for change in [copy.clone(), plug.clone()] {
        assert_eq!(refused(refused_whole(&mut state, change)), "DiskNotLetGo");
    }
    closes_it(&mut state, "w2", "data", "data-2");
    done::<proto::Placed>(apply(&mut state, plug));

    recovers(&mut state, machine("m1"), "w1", "w3", "a2");
    let capture = Change::CaptureMachine(proto::CaptureMachine {
        machine: String::from("m1"),
        point: String::from("p1"),
        disks: vec![proto::CapturedDisk {
            name: String::from("boot"),
            disk: String::from("p1-boot"),
            live: String::from("boot-9"),
        }],
        ..Default::default()
    });
    assert_eq!(refused(refused_whole(&mut state, capture)), "DiskNotLetGo");
}

#[test]
fn a_lost_disk_is_removed_unless_another_waits_for_a_layer_only_it_closes() {
    let removal = |disk: &str| {
        Change::RemoveDisk(proto::RemoveDisk {
            disk: String::from(disk),
        })
    };
    let mut state = m1_on_w1();
    unplugs(&mut state, "m1", "data");
    recovers(&mut state, lone("data"), "w1", "w2", "a1");
    let late = word_that_closes(&mut state, "data", "data-2");
    done::<proto::Removed>(apply(&mut state, removal("data")));
    assert_eq!(
        why(report_refused_whole(
            &mut state,
            "w2",
            Reported::Recovered(late)
        )),
        "no such volume"
    );
    writes_no_more_to(&mut state, "w1", &["data-live", "data-base"]);
    writes_no_more_to(&mut state, "w2", &["data-live", "data-base"]);
    done::<proto::Noted>(report(
        &mut state,
        "w2",
        gives_back("w2", "data-live", 5..6),
    ));
    assert_eq!(places(&state, "data-live"), "");

    let mut state = m1_on_w1();
    done::<model::Disk>(apply(
        &mut state,
        Change::CopyDisk(proto::CopyDisk {
            id: String::from("copy"),
            disk: String::from("data"),
            live: String::from("copy-live"),
            source_live: String::from("data-2"),
            ..Default::default()
        }),
    ));
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    unplugs(&mut state, "m1", "data");
    assert_eq!(
        refused(refused_whole(&mut state, removal("data"))),
        "DiskNotLetGo",
        "the copy waits for data-live, which w2 closes"
    );
    closes_it(&mut state, "w2", "data", "data-3");
    dropped(&mut state, "w2", &["data"]);
    done::<proto::Removed>(apply(&mut state, removal("data")));
    assert_eq!(
        looks(&state, "copy"),
        "nobody's: data-base whole; data-live whole; copy-live live"
    );
}

/// Why `node`, said to be off for good, is kept.
fn is_kept(state: &mut State, node: &str) -> String {
    let change = off(state, node);
    refused(refused_whole(state, change))
}

#[test]
fn a_worker_leaves_only_once_it_writes_no_more_to_what_it_lost() {
    let mut state = m1_on_w1();
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    drain(&mut state, "w1");
    let refusal = refused_whole(&mut state, leaves("w1"));
    let Outcome::Refused(refusal) = refusal else {
        panic!("w1 left");
    };
    assert_eq!(
        proto::StillWrites::decode(refusal.detail.as_slice()),
        Ok(proto::StillWrites {
            node: String::from("w1"),
            layers: ["boot-base", "boot-live", "data-base", "data-live"]
                .map(String::from)
                .to_vec(),
        })
    );
    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    writes_no_more_to(
        &mut state,
        "w1",
        &["boot-base", "boot-live", "data-base", "data-live"],
    );
    done::<proto::Left>(apply(&mut state, leaves("w1")));
}

/// Why `node`, which nobody says is off, may not leave yet, with what the
/// refusal names.
fn stays(state: &mut State, node: &str) -> String {
    let Outcome::Refused(refusal) = refused_whole(state, leaves(node)) else {
        unreachable!("it was refused");
    };
    let detail = refusal.detail.as_slice();
    match refusal.detail_type.rsplit('.').next() {
        Some("NotDrained") => String::from("NotDrained"),
        Some("DiskNotLetGo") => {
            let of = model::DiskNotLetGo::decode(detail).expect("the detail reads");
            format!("{} has the disk {}", of.worker, of.disk)
        }
        Some("DiskNotWhole") => {
            let of = model::DiskNotWhole::decode(detail).expect("the detail reads");
            format!(
                "{} is not whole without {}",
                of.disk,
                of.worker.unwrap_or_default()
            )
        }
        Some("NotReady") => {
            let of = model::NotReady::decode(detail).expect("the detail reads");
            format!("{:?} is still being made", of.what.expect("it says what"))
        }
        Some("NeverReady") => {
            let of = model::NeverReady::decode(detail).expect("the detail reads");
            format!("{} could not be made: {}", of.disk, of.why)
        }
        Some("StillWrites") => {
            let of = proto::StillWrites::decode(detail).expect("the detail reads");
            format!("{} may write to {}", of.node, of.layers.join(", "))
        }
        other => panic!("{other:?}: {refusal:?}"),
    }
}

fn state_of(point: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::State(String::from(point))),
    }
}

#[test]
fn a_worker_leaves_only_with_no_disk_and_no_place_in_the_pool() {
    let mut state = m1_on_w1();
    unmade_disk(&mut state, "new");
    writes(&mut state, "w1", "new-base", 1);
    drain(&mut state, "w1");
    assert_eq!(stays(&mut state, "w1"), "NotDrained");

    // m1 goes on on w2, and w1 has yet to finish what it froze for that.
    for disk in ["boot", "data"] {
        let frozen = freezes(disk, &format!("{disk}-2"));
        done::<proto::Noted>(report(&mut state, "w1", frozen));
    }
    done::<proto::Placed>(apply(
        &mut state,
        Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            held_still_at_most: None,
            draining: String::from("w1"),
        }),
    ));
    becomes(&mut state, "w2", "m1", Phase::Running);
    assert_eq!(
        looks(&state, "boot"),
        "open on w2: boot-base frozen; boot-live frozen; boot-2 live"
    );
    assert_eq!(stays(&mut state, "w1"), "boot is not whole without w1");
    for layer in ["boot-live", "data-live"] {
        done::<proto::Noted>(report(&mut state, "w1", Reported::Whole(disk_layer(layer))));
    }
    assert_eq!(stays(&mut state, "w1"), "Disk(\"new\") is still being made");
    done::<model::Disk>(report(
        &mut state,
        "w1",
        Reported::Failed(proto::reported::Failed {
            failed: String::from("new"),
            why: String::from("no such image"),
        }),
    ));
    assert_eq!(
        stays(&mut state, "w1"),
        "new could not be made: no such image"
    );
    done::<proto::Noted>(report(&mut state, "w1", gives_back("w1", "new-base", 5..6)));

    // A place it was granted for more of a layer that was whole before it
    // came to write there.
    writes(&mut state, "w1", "data-live", 1);
    assert_eq!(places(&state, "data-live"), "2:= 3:= 4:= 6:w1");
    assert_eq!(stays(&mut state, "w1"), "w1 may write to data-live");
    done::<proto::Noted>(report(
        &mut state,
        "w1",
        gives_back("w1", "data-live", 6..7),
    ));
    done::<proto::Left>(apply(&mut state, leaves("w1")));
}

#[test]
fn a_worker_leaves_only_once_it_has_let_its_last_disk_go() {
    let mut state = m1_on_w1();
    stops(&mut state, "w1", "m1");
    drain(&mut state, "w1");
    assert_eq!(stays(&mut state, "w1"), "w1 has the disk boot");
    dropped(&mut state, "w1", &["boot", "data"]);
    assert_eq!(
        stays(&mut state, "w1"),
        "w1 has the disk boot",
        "what w1 wrote to it is not whole"
    );
    for disk in ["boot", "data"] {
        let layer = format!("{disk}-live");
        let frozen = freezes(disk, &format!("{disk}-2"));
        done::<proto::Noted>(report(&mut state, "w1", frozen));
        done::<proto::Noted>(report(
            &mut state,
            "w1",
            Reported::Whole(disk_layer(&layer)),
        ));
    }
    dropped(&mut state, "w1", &["boot"]);
    assert_eq!(stays(&mut state, "w1"), "w1 has the disk data");
    dropped(&mut state, "w1", &["data"]);
    done::<proto::Left>(apply(&mut state, leaves("w1")));
}

#[test]
fn a_worker_that_finishes_a_point_leaves_once_the_point_is_ready() {
    let (mut state, ready) = p1_of_m1(true);
    assert_eq!(stays(&mut state, "w1"), "Point(\"p1\") is still being made");
    assert!(!ready(&state));
    let outcome = report(&mut state, "w1", Reported::Whole(memory_layer("p1-memory")));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    assert!(ready(&state));
    done::<proto::Left>(apply(&mut state, leaves("w1")));
    assert!(ready(&state));

    // The machine stopped before the point's state was kept: nobody waits
    // for the point, but w1 may still be writing it.
    let (mut state, ready) = p1_of_m1(false);
    assert_eq!(stays(&mut state, "w1"), "w1 may write to p1, p1-memory");
    for (layer, at) in [(state_of("p1"), 5), (memory_layer("p1-memory"), 6)] {
        done::<proto::Noted>(report(
            &mut state,
            "w1",
            Reported::GivenBack(proto::reported::GivenBack {
                layer: Some(layer),
                segments: Vec::new(),
                node: String::from("w1"),
                runs: run(at..at + 1),
            }),
        ));
    }
    done::<proto::Left>(apply(&mut state, leaves("w1")));
    assert!(!ready(&state));
}

/// w1 drained, all of its disks let go, while it still writes the memory of
/// the point p1 it took of m1; with `kept`, the point's state was kept before
/// the machine stopped. And whether the point is ready.
fn p1_of_m1(kept: bool) -> (State, impl Fn(&State) -> bool) {
    let mut state = m1_on_w1();
    let disk_of = |name: &str| proto::CapturedDisk {
        name: String::from(name),
        disk: format!("p1-{name}"),
        live: format!("{name}-2"),
    };
    let boot = proto::CapturedDisk {
        name: String::from(super::super::BOOT_BLOCK),
        ..disk_of("boot")
    };
    done::<model::Point>(apply(
        &mut state,
        Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from("p1"),
            disks: vec![boot, disk_of("data")],
            ..Default::default()
        }),
    ));
    let region = proto::MemoryRegion {
        layers: vec![String::from("p1-memory")],
        ..Default::default()
    };
    done::<proto::Noted>(report(
        &mut state,
        "w1",
        Reported::Taken(proto::TakenHere {
            point: String::from("p1"),
            of: Some(proto::Taken {
                memory: vec![region],
                ..Default::default()
            }),
            machine: String::new(),
        }),
    ));
    let grants_to = |to: proto::StoredLayerName, at: u64| {
        let Reported::Granted(mut granted) = grants("w1", "", at..at + 1) else {
            unreachable!("it is a grant");
        };
        granted.to = Some(to);
        Reported::Granted(granted)
    };
    for (to, at) in [(state_of("p1"), 5), (memory_layer("p1-memory"), 6)] {
        done::<proto::Noted>(report(&mut state, "w1", grants_to(to, at)));
    }
    if kept {
        let outcome = report(&mut state, "w1", Reported::Whole(state_of("p1")));
        assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    }
    stops(&mut state, "w1", "m1");
    drain(&mut state, "w1");
    for layer in ["boot-live", "data-live"] {
        done::<proto::Noted>(report(&mut state, "w1", Reported::Whole(disk_layer(layer))));
    }
    dropped(&mut state, "w1", &["boot", "data"]);
    let ready = |state: &State| {
        state
            .table::<Points>()
            .get(&String::from("p1"))
            .is_some_and(|point| point.ready)
    };
    (state, ready)
}

#[test]
fn a_worker_that_is_no_member_says_nothing_that_counts() {
    let mut state = m1_on_w1();
    disk(&mut state, "other");
    for late in [
        grants("w4", "boot-live", 5..6),
        Reported::Local(proto::reported::Local::default()),
    ] {
        assert_eq!(
            refused(refused_whole_report(&mut state, "w4", late)),
            "NoSuchNode",
            "w4 has not joined yet"
        );
    }
    joins(&mut state, "w4");
    created(&mut state, "m4", "w4", &["other"]);
    writes(&mut state, "w4", "other-live", 1);
    done::<proto::Noted>(report(
        &mut state,
        "w4",
        gives_back("w4", "other-live", 5..6),
    ));
    becomes(&mut state, "w4", "m4", Phase::Running);
    stops(&mut state, "w4", "m4");
    dropped(&mut state, "w4", &["other"]);
    drain(&mut state, "w4");
    done::<proto::Left>(apply(&mut state, leaves("w4")));
    for late in [
        grants("w4", "other-live", 5..6),
        Reported::Whole(disk_layer("boot-live")),
        freezes("other", "other-2"),
    ] {
        assert_eq!(
            refused(refused_whole_report(&mut state, "w4", late.clone())),
            "NoSuchNode",
            "from before it left: {late:?}"
        );
    }
}

#[test]
fn a_place_is_given_only_for_a_layer_a_disk_has() {
    let mut state = m1_on_w1();
    assert_eq!(
        refused(report_refused_whole(
            &mut state,
            "w1",
            grants("w1", "boot-2", 5..6)
        )),
        "NoSuchLayer",
        "the freeze that begins the layer is not agreed yet"
    );
    done::<proto::Noted>(report(&mut state, "w1", freezes("boot", "boot-2")));
    writes(&mut state, "w1", "boot-2", 1);
    assert_eq!(places(&state, "boot-2"), "5:w1");

    unplugs(&mut state, "m1", "data");
    dropped(&mut state, "w1", &["data"]);
    done::<proto::Removed>(apply(
        &mut state,
        Change::RemoveDisk(proto::RemoveDisk {
            disk: String::from("data"),
        }),
    ));
    assert_eq!(
        refused(report_refused_whole(
            &mut state,
            "w1",
            grants("w1", "data-live", 6..7)
        )),
        "NoSuchLayer",
        "the disk is gone"
    );
}

#[test]
fn a_worker_that_is_off_for_good_leaves_once_nothing_needs_what_it_had() {
    let mut state = m1_on_w1();
    disk(&mut state, "lone");
    created(&mut state, "m2", "w1", &["lone"]);
    becomes(&mut state, "w1", "m2", Phase::Running);
    writes(&mut state, "w1", "lone-live", 1);
    assert_eq!(is_kept(&mut state, "w1"), "NotOff");
    assert_eq!(is_kept(&mut state, "w9"), "NoSuchNode");
    found(&mut state, "w1", proto::Found::Dead);
    assert_eq!(is_kept(&mut state, "w1"), "NotDrained");

    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    done::<proto::Wanted>(apply(
        &mut state,
        Change::StopMachine(proto::StopMachine {
            machine: String::from("m2"),
            force: true,
            grace: 0,
        }),
    ));
    done::<proto::Removed>(apply(
        &mut state,
        Change::RemoveMachine(proto::RemoveMachine {
            machine: String::from("m2"),
        }),
    ));
    assert_eq!(
        is_kept(&mut state, "w1"),
        "DiskNotLetGo",
        "the disk m2 left is still w1's"
    );
    recovers(&mut state, lone("lone"), "w1", "w3", "a2");
    assert_eq!(
        is_kept(&mut state, "w1"),
        "DiskNotWhole",
        "what the lost disks are read from is still w1's"
    );
    closes_it(&mut state, "w3", "lone", "lone-2");
    closes_it(&mut state, "w2", "boot", "boot-2");
    let mut report_it = word_that_closes(&mut state, "data", "data-2");
    for layer in &mut report_it.layers {
        layer.runs.retain(|run| run.at != 4 * PLACE);
    }
    done::<proto::Noted>(report(&mut state, "w2", Reported::Recovered(report_it)));
    assert_eq!(fences(&state).len(), 6);
    let judged = off(&state, "w1");
    comes_back(&mut state, "w1");
    assert_eq!(
        refused(refused_whole(&mut state, judged)),
        "NotOff",
        "it has said something since"
    );
    let judged = off(&state, "w1");
    let left: proto::Left = done(apply(&mut state, judged));
    assert_eq!(left.left, "w1");
    assert!(state.table::<Members>().get(&String::from("w1")).is_none());
    assert!(fences(&state).is_empty());
    assert!(
        state.segments().held_by_holder("w1").next().is_none(),
        "every place it had is free"
    );
    assert!(places(&state, "data-live").contains("2:= 3:="));
}

#[test]
fn a_worker_that_drains_is_drained_once_its_last_machine_was_recovered_from_it() {
    let mut state = m1_on_w1();
    drain(&mut state, "w1");
    let membership = |state: &State| {
        state
            .table::<Members>()
            .get(&String::from("w1"))
            .map(proto::Member::membership)
    };
    assert_eq!(membership(&state), Some(proto::Membership::Draining));
    recovers(&mut state, machine("m1"), "w1", "w2", "a1");
    assert_eq!(membership(&state), Some(proto::Membership::Drained));
}

#[test]
fn below_the_rules_that_have_them_every_change_and_report_of_a_recovery_is_refused_as_unknown() {
    for rules in [5, 9] {
        let mut state = State::default().with_rules(rules);
        for name in ["w1", "w2"] {
            joins(&mut state, name);
        }
        disk(&mut state, "boot");
        created(&mut state, "m1", "w1", &["boot"]);
        becomes(&mut state, "w1", "m1", Phase::Running);
        writes(&mut state, "w1", "boot-live", 1);
        let changes = [
            Change::Recover(recovery(&state, machine("m1"), "w1", "w2", "a1")),
            off(&state, "w1"),
            protects("m1", model::Level::Disk),
            Change::CreateProtected(proto::CreateProtected::default()),
        ];
        let unknown = refused_whole(&mut state, Change::Pin(proto::Pin::default()));
        for change in changes {
            let refusal = refused_whole(&mut state, change);
            assert_eq!(
                refused(refusal.clone()),
                "Malformed",
                "at {rules}: {refusal:?}"
            );
            if rules < 9 {
                assert_eq!(refusal, unknown, "as a build that has not heard of it");
            }
        }
        for reported in [
            Reported::Recovered(proto::Recovered::default()),
            Reported::WritesNoMore(proto::WritesNoMore {
                node: String::from("w1"),
                layers: vec![String::from("boot-live")],
            }),
            waits("m1", 1),
        ] {
            assert_eq!(
                refused(report_refused_whole(&mut state, "w1", reported)),
                "Malformed",
                "at {rules}"
            );
        }
        assert_eq!(places(&state, "boot-live"), "0:w1");
        assert_eq!(stands(&state, "m1"), "Running on w1, wanted Running");
        for (by, layer) in [("w1", "nothing"), ("w9", "boot-live")] {
            writes(&mut state, by, layer, 1);
        }
        stops(&mut state, "w1", "m1");
        drain(&mut state, "w1");
        done::<proto::Left>(apply(&mut state, leaves("w1")));
    }
}
