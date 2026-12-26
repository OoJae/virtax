//! The room a standby keeps for its machine, as the machine moves and grows.

use super::*;
use crate::apply::fabric_tests::{built, connected, endpoint, net_named};
use crate::apply::held;
use crate::apply::place::given_to_walked;

const GIB: u64 = 1 << 30;

/// `node` has `memory`, and no more than that is given away of it.
fn has(state: &mut State, node: &str, memory: u64) {
    let change = Change::Capacity(proto::Capacity {
        node: String::from(node),
        cpus: 16,
        memory_total: memory,
        overcommit: Some(proto::Overcommit {
            most: Some(proto::overcommit::Most::Times(1.0)),
        }),
        ..Default::default()
    });
    done::<proto::Member>(apply(state, change));
}

/// [`stood_by`], with a machine of 1 GiB that may grow to 4.
fn may_grow() -> State {
    let mut state = stood_by();
    held::change_of(&mut state, "m1", |machine| {
        let shape = machine.shape.as_mut().expect("its shape");
        shape.most = Some(model::Most {
            cpus: 16,
            memory: 4 * GIB,
        });
    });
    state
}

fn resize(memory: u64) -> Change {
    Change::ResizeMachine(proto::ResizeMachine {
        machine: String::from("m1"),
        cpus: None,
        memory: Some(memory),
    })
}

fn given(state: &State, node: &str) -> u64 {
    assert_eq!(given_to(state, node), given_to_walked(state, node));
    given_to(state, node)
}

/// Why there is no room.
fn no_room(outcome: Outcome) -> Option<String> {
    match outcome {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, "virtax.machine.NoRoom");
            model::NoRoom::decode(refusal.detail.as_slice())
                .expect("the detail reads")
                .why
        }
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

#[test]
fn a_machine_moves_to_its_standby_into_the_room_that_is_kept_for_it_there() {
    let mut state = stood_by();
    has(&mut state, "w2", GIB);
    assert_eq!(given(&state, "w2"), GIB);
    let moves = proto::MoveMachine {
        machine: String::from("m1"),
        to: String::from("w2"),
        ..Default::default()
    };
    done::<proto::Placed>(apply(&mut state, Change::MoveMachine(moves)));
    assert_eq!(given(&state, "w2"), GIB, "it is given the room once");
}

/// What another machine has there is not its own.
#[test]
fn a_machine_moves_to_no_standby_that_has_less_room_than_it_needs() {
    let mut state = stood_by();
    has(&mut state, "w2", GIB - 1);
    let moves = proto::MoveMachine {
        machine: String::from("m1"),
        to: String::from("w2"),
        ..Default::default()
    };
    no_room(refused_whole(&mut state, Change::MoveMachine(moves)));
}

#[test]
fn a_machine_grows_with_its_standby_while_that_has_the_room() {
    let mut state = may_grow();
    has(&mut state, "w2", 2 * GIB);
    done::<proto::Placed>(apply(&mut state, resize(2 * GIB)));
    assert_eq!(standby(&state), "w2 in 102 for w1, number 1, stands");
    assert_eq!(given(&state, "w2"), 2 * GIB);
}

#[test]
fn a_machine_that_grows_out_of_its_standby_gets_another_one() {
    let mut state = may_grow();
    has(&mut state, "w2", 2 * GIB - 1);
    done::<proto::Placed>(apply(&mut state, resize(2 * GIB)));
    assert_eq!(standby(&state), "none, 1 so far");
    assert_eq!(given(&state, "w2"), 0);
    gets(&mut state, "");
    assert_eq!(standby(&state), "w3 in 103 for w1, number 2");
}

/// Nobody loses a standby by a word that says nothing of it.
#[test]
fn a_machine_does_not_grow_out_of_the_only_standby_it_can_have() {
    let mut state = may_grow();
    has(&mut state, "w2", GIB);
    has(&mut state, "w3", GIB);
    assert_eq!(
        no_room(refused_whole(&mut state, resize(2 * GIB))).as_deref(),
        Some("its standby w2 could not take it over like that, and no other worker could")
    );
    assert_eq!(standby(&state), "w2 in 102 for w1, number 1, stands");
}

#[test]
fn a_standby_that_takes_no_machines_any_more_keeps_none_from_growing() {
    let mut state = may_grow();
    has(&mut state, "w2", GIB);
    has(&mut state, "w3", GIB);
    found(&mut state, "w2", proto::Found::Dead);
    done::<proto::Placed>(apply(&mut state, resize(2 * GIB)));
    assert_eq!(standby(&state), "none, 1 so far");
}

#[test]
fn a_machine_that_shrinks_keeps_its_standby_whatever_room_that_has() {
    let mut state = may_grow();
    done::<proto::Placed>(apply(&mut state, resize(2 * GIB)));
    has(&mut state, "w2", GIB / 2);
    has(&mut state, "w3", GIB / 2);
    done::<proto::Placed>(apply(&mut state, resize(GIB)));
    assert_eq!(standby(&state), "w2 in 102 for w1, number 1, stands");
}

/// A net of a connected network works only on a worker with a session.
#[test]
fn a_machine_is_given_a_connected_net_only_with_a_standby_that_carries_it() {
    let mut state = stood_by();
    done::<model::Network>(connected(&mut state, "far", Some("172.16.4.0/24"), 10042));
    for node in ["w1", "w2", "w3"] {
        built(&mut state, node, STANDBY);
    }
    done::<proto::Noted>(endpoint(&mut state, "w1", true));
    let plug = Change::PlugDevice(proto::PlugDevice {
        machine: String::from("m1"),
        device: Some(net_named("eth0", "far")),
    });
    assert_eq!(
        no_room(refused_whole(&mut state, plug.clone())).as_deref(),
        Some("its standby w2 could not take it over like that, and no other worker could")
    );
    done::<proto::Noted>(endpoint(&mut state, "w3", true));
    done::<proto::Placed>(apply(&mut state, plug));
    gets(&mut state, "");
    assert_eq!(standby(&state), "w3 in 103 for w1, number 2");
}
