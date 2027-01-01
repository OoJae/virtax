use virtax_cluster::proto::{self, change::Change as Of, reported::Reported};

use super::*;
use crate::lost_world::{
    becomes, begins, closes, dies, disk, done, m1_on_w1, m1_to_have_one, m1_to_have_one_at,
    m1_with_a_standby, machine, reports, safe, safe_at, stands,
};

const fn at(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// The leader looks, and all it proposes is agreed: what that was.
fn looks(care: &mut Care, state: &mut State, now: Duration) -> Vec<Next> {
    let next = care.looks(state, now);
    for next in &next {
        assert!(agrees(state, next), "{next:?} is refused");
    }
    next
}

fn given(node: &str) -> Next {
    Next::Give {
        machine: String::from("m1"),
        node: node.to_owned(),
    }
}

fn ended(generation: u64) -> Next {
    Next::End {
        machine: String::from("m1"),
        generation,
    }
}

/// The worker of m1 hears nothing of its standby.
fn is_given_up(state: &mut State) {
    let generation = machine(state, "m1").generation;
    assert!(agrees(state, &ended(generation)));
}

/// The standby of m1 heard nothing of its worker, and has it now. It has closed
/// the disks, and the machine runs there.
fn is_taken_over(state: &mut State) {
    let standby = machine(state, "m1").standby.expect("a standby");
    let recover = proto::Recover {
        from: standby.from,
        on: standby.node.clone(),
        attempt: String::from("a1"),
        what: Some(proto::recover::What::Machine(String::from("m1"))),
        over: Some(proto::Over {
            generation: standby.generation,
            run: standby.run,
        }),
        ..Default::default()
    };
    done::<proto::Recovering>(state, Of::Recover(recover));
    for disk in ["boot", "data"] {
        closes(state, disk);
    }
    becomes(state, &standby.node, "m1", Phase::Running);
    safe_at(state, "m1", Level::Restart);
}

/// Machine m2 runs on w1 as well, and is to have a standby.
fn m2_on_w1(state: &mut State) {
    disk(state, "boot2");
    let from = virtax_machine::proto::FromEfi {
        architecture: None,
        disk: String::from("boot2"),
        size: Some(virtax_machine::proto::Size {
            cpus: 1,
            memory: 1 << 30,
            most: None,
        }),
    };
    let create = proto::CreateMachine {
        id: String::from("m2"),
        made: None,
        start: Some(virtax_machine::proto::Start {
            from: Some(virtax_machine::proto::start::From::Efi(from)),
        }),
        described: None,
        devices: Vec::new(),
        on: String::from("w1"),
    };
    done::<Placed>(state, Of::CreateMachine(create));
    becomes(state, "w1", "m2", Phase::Running);
    safe_at(state, "m2", Level::Restart);
}

/// A point of m1 is begun.
fn is_captured(state: &mut State, point: &str) {
    let disks = ["boot", "data"].map(|name| proto::CapturedDisk {
        name: name.to_owned(),
        disk: format!("{point}-{name}"),
        live: format!("{name}-{point}"),
    });
    let capture = proto::CaptureMachine {
        machine: String::from("m1"),
        point: point.to_owned(),
        disks: disks.to_vec(),
        ..Default::default()
    };
    done::<virtax_machine::proto::Point>(state, Of::CaptureMachine(capture));
}

fn drains(state: &mut State, node: &str) {
    let drain = proto::DrainNode {
        node: node.to_owned(),
    };
    done::<proto::Member>(state, Of::Drain(drain));
}

#[test]
fn a_machine_at_level_restart_is_given_a_standby_once_it_is_safe_and_runs() {
    let mut care = Care::default();
    let mut state = m1_to_have_one();
    assert_eq!(looks(&mut care, &mut state, at(1)), [given("w2")]);
    assert_eq!(looks(&mut care, &mut state, at(2)), [], "it has one");

    let mut at_level_disk = m1_on_w1().with_rules(rules::STANDBY);
    safe(&mut at_level_disk, "m1");
    assert_eq!(looks(&mut care, &mut at_level_disk, at(3)), []);

    let mut paused = m1_to_have_one();
    becomes(&mut paused, "w1", "m1", Phase::Paused);
    assert_eq!(looks(&mut care, &mut paused, at(4)), []);

    let mut old = m1_to_have_one().with_rules(rules::OUTLIVE);
    assert_eq!(looks(&mut care, &mut old, at(5)), [], "the rules have none");
}

#[test]
fn a_machine_at_level_continue_is_given_a_standby_and_another_one_when_that_ends() {
    let mut care = Care::default();
    let mut state = m1_to_have_one_at(rules::CONTINUE, Level::Continue);
    assert_eq!(looks(&mut care, &mut state, at(1)), [given("w2")]);
    let standby = machine(&state, "m1").standby.expect("it has one");
    assert!(standby.continues.is_some(), "it is given the memory");
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(2)), [given("w3")]);
}

#[test]
fn a_worker_that_was_given_up_is_passed_over_for_longer_each_time() {
    let mut care = Care::default();
    let mut state = m1_to_have_one();
    assert_eq!(looks(&mut care, &mut state, at(0)), [given("w2")]);
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(1)), [given("w3")]);
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(2)), [], "nobody is left");
    assert_eq!(looks(&mut care, &mut state, at(3)), [given("w2")]);
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(4)), [given("w3")]);
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(7)), []);
    assert_eq!(looks(&mut care, &mut state, at(8)), [given("w2")]);
}

#[test]
fn a_worker_that_stood_by_for_long_is_picked_again_as_one_that_never_failed() {
    let mut care = Care::default();
    let mut state = m1_to_have_one();
    let mut now = 0;
    for _ in 0..3 {
        assert_eq!(looks(&mut care, &mut state, at(now)), [given("w2")]);
        is_given_up(&mut state);
        dies(&mut state, "w3");
        assert_eq!(looks(&mut care, &mut state, at(now)), []);
        now += 60;
    }
    assert_eq!(looks(&mut care, &mut state, at(now)), [given("w2")]);
    stands(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(now)), []);
    assert_eq!(looks(&mut care, &mut state, at(now + 60)), []);
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(now + 61)), []);
    assert_eq!(
        looks(&mut care, &mut state, at(now + 63)),
        [given("w2")],
        "after the shortest wait"
    );
}

#[test]
fn a_worker_whose_program_started_again_is_not_passed_over_any_more() {
    let mut care = Care::default();
    let mut state = m1_to_have_one();
    dies(&mut state, "w3");
    for now in [0, 60, 120, 180] {
        assert_eq!(looks(&mut care, &mut state, at(now)), [given("w2")]);
        is_given_up(&mut state);
        assert_eq!(looks(&mut care, &mut state, at(now)), []);
    }
    assert_eq!(looks(&mut care, &mut state, at(181)), [], "16 s this time");
    begins(&mut state, "w2", 20);
    assert_eq!(looks(&mut care, &mut state, at(182)), [given("w2")]);
    // It is counted from the start.
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(183)), []);
    assert_eq!(looks(&mut care, &mut state, at(185)), [given("w2")]);
}

#[test]
fn a_worker_whose_machine_was_taken_over_is_passed_over_until_it_is_back() {
    let mut care = Care::default();
    let mut state = m1_with_a_standby();
    stands(&mut state);
    dies(&mut state, "w3");
    assert_eq!(looks(&mut care, &mut state, at(0)), []);
    is_taken_over(&mut state);
    assert_eq!(machine(&state, "m1").on.as_deref(), Some("w2"));
    // The cluster finds that only after half a minute.
    for seconds in [1, 5, 15, 30] {
        let next = looks(&mut care, &mut state, at(seconds));
        assert_eq!(next, [], "its server is off");
    }
    begins(&mut state, "w1", 10);
    assert_eq!(looks(&mut care, &mut state, at(31)), [given("w1")]);
}

/// Only the machine's vmm ended there, or it was cut off for a moment. That it
/// lives is told before the leader looks, or after.
#[test]
fn a_worker_whose_machine_was_taken_over_is_picked_soon_if_it_lives() {
    for tells_first in [true, false] {
        let mut care = Care::default();
        let mut state = m1_with_a_standby();
        stands(&mut state);
        dies(&mut state, "w3");
        assert_eq!(looks(&mut care, &mut state, at(0)), []);
        is_taken_over(&mut state);
        let run = run_of(&state, "w1").expect("a run");
        if tells_first {
            begins(&mut state, "w1", run);
        }
        assert_eq!(looks(&mut care, &mut state, at(1)), []);
        if !tells_first {
            begins(&mut state, "w1", run);
        }
        assert_eq!(looks(&mut care, &mut state, at(3)), [given("w1")]);
    }
}

/// It speaks to the cluster, and does not answer the machine's worker.
#[test]
fn a_worker_taken_for_off_that_is_given_up_is_passed_over_as_any_other() {
    let mut care = Care::default();
    let mut state = m1_with_a_standby();
    stands(&mut state);
    dies(&mut state, "w3");
    assert_eq!(looks(&mut care, &mut state, at(0)), []);
    is_taken_over(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(1)), []);
    let run = run_of(&state, "w1").expect("a run");
    begins(&mut state, "w1", run);
    assert_eq!(looks(&mut care, &mut state, at(2)), [given("w1")]);
    is_given_up(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(3)), []);
    assert_eq!(looks(&mut care, &mut state, at(4)), []);
    assert_eq!(looks(&mut care, &mut state, at(5)), [given("w1")]);
}

#[test]
fn a_standby_that_ends_with_what_it_was_for_is_not_passed_over() {
    let mut care = Care::default();
    let mut state = m1_to_have_one();
    assert_eq!(looks(&mut care, &mut state, at(0)), [given("w2")]);
    begins(&mut state, "w2", 20);
    assert_eq!(machine(&state, "m1").standby, None);
    assert_eq!(
        looks(&mut care, &mut state, at(1)),
        [given("w2")],
        "its program started again, and answers"
    );
}

/// Every standby of m1 has to be given up, whatever it is. Those of another
/// machine between the same two workers do well, and say nothing about it.
#[test]
fn a_machine_that_loses_its_standbys_waits_for_longer_each_time_though_another_one_keeps_its_own() {
    let mut care = Care::default();
    let mut state = m1_to_have_one();
    m2_on_w1(&mut state);
    dies(&mut state, "w3");
    let first = looks(&mut care, &mut state, at(0));
    assert_eq!(first.len(), 2, "both have one: {first:?}");
    let stands = proto::Stands {
        machine: String::from("m2"),
        generation: machine(&state, "m2").generation,
    };
    reports::<Noted>(&mut state, "w1", Reported::Stands(stands));
    for now in 1..=70 {
        assert_eq!(looks(&mut care, &mut state, at(now)), []);
    }
    let mut given_at = Vec::new();
    for now in 71..=140 {
        if machine(&state, "m1").standby.is_some() {
            is_given_up(&mut state);
        }
        if looks(&mut care, &mut state, at(now)) == [given("w2")] {
            given_at.push(now);
        }
    }
    assert_eq!(given_at, [73, 78, 87, 104, 137]);
    assert!(machine(&state, "m2").standby.is_some());
}

/// At level continue a point of the machine ends its standby, and so does a disk
/// that is plugged in. Nobody gave that up: it is back as soon as it can be.
#[test]
fn a_standby_that_ends_for_what_was_asked_of_the_machine_is_given_again_at_once() {
    let mut care = Care::default();
    let mut state = m1_to_have_one_at(rules::CONTINUE, Level::Continue);
    dies(&mut state, "w3");
    assert_eq!(looks(&mut care, &mut state, at(0)), [given("w2")]);
    stands(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(1)), []);
    is_captured(&mut state, "p1");
    assert_eq!(machine(&state, "m1").standby, None);
    assert_eq!(looks(&mut care, &mut state, at(2)), [], "it is being taken");
    let remove = proto::RemovePoint {
        point: String::from("p1"),
    };
    done::<Noted>(&mut state, Of::RemovePoint(remove));
    assert_eq!(looks(&mut care, &mut state, at(3)), [given("w2")]);
    stands(&mut state);
    assert_eq!(looks(&mut care, &mut state, at(4)), []);

    disk(&mut state, "more");
    let plug = proto::PlugDevice {
        machine: String::from("m1"),
        device: Some(proto::NewDevice {
            kind: Some(proto::new_device::Kind::Block(
                virtax_machine::proto::BlockDevice {
                    name: String::from("more"),
                    disk: String::from("more"),
                    mount_at: None,
                },
            )),
        }),
    };
    done::<Placed>(&mut state, Of::PlugDevice(plug));
    assert_eq!(machine(&state, "m1").standby, None);
    assert_eq!(looks(&mut care, &mut state, at(5)), [given("w2")]);
}

#[test]
fn a_standby_on_a_dead_or_draining_worker_is_replaced_when_another_would_do() {
    type Ends = fn(&mut State, &str);
    for (how, ends) in [("dies", dies as Ends), ("drains", drains)] {
        let mut care = Care::default();
        let mut state = m1_with_a_standby();
        stands(&mut state);
        ends(&mut state, "w2");
        let generation = machine(&state, "m1").generation;
        assert_eq!(
            looks(&mut care, &mut state, at(1)),
            [ended(generation), given("w3")],
            "it {how}"
        );
        ends(&mut state, "w3");
        assert_eq!(
            looks(&mut care, &mut state, at(2)),
            [],
            "nobody else would do"
        );
    }
}

#[test]
fn a_standby_is_kept_while_the_machines_own_worker_is_dead_too() {
    let mut care = Care::default();
    let mut state = m1_with_a_standby();
    stands(&mut state);
    dies(&mut state, "w2");
    dies(&mut state, "w1");
    assert_eq!(looks(&mut care, &mut state, at(1)), []);
}
