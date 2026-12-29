use std::collections::BTreeMap;

use super::*;
use crate::lost_world::{m1_on_w1, m1_with_a_standby, stands};

/// The number of each node's server, and who of them can lead.
struct Known(BTreeMap<&'static str, u64>, Vec<&'static str>);

impl Servers for Known {
    fn server_of(&self, node: &str) -> Option<u64> {
        self.0.get(node).copied()
    }

    fn can_lead_next(&self) -> Vec<String> {
        self.1.iter().map(ToString::to_string).collect()
    }
}

/// m1 is on w1 and has its standby on w2. Each server has a control node, and
/// one has nothing else.
fn known() -> Known {
    let servers = [
        ("w1", 1),
        ("c1", 1),
        ("w2", 2),
        ("c2", 2),
        ("w3", 3),
        ("c3", 3),
        ("c4", 4),
    ];
    Known(servers.into(), vec!["c2", "c3", "c4"])
}

fn protected() -> State {
    let mut state = m1_with_a_standby();
    stands(&mut state);
    state
}

#[test]
fn a_leader_beside_a_protected_machine_or_its_standby_hands_over_to_one_that_is_alone() {
    let state = protected();
    let servers = known();
    assert_eq!(next(&state, "c1", &servers), Some(String::from("c4")));
    let from_c2 = Known(servers.0.clone(), vec!["c1", "c3"]);
    assert_eq!(next(&state, "c2", &from_c2), Some(String::from("c3")));
}

#[test]
fn a_leader_elsewhere_keeps_the_lead() {
    let state = protected();
    for own in ["c3", "c4"] {
        assert_eq!(next(&state, own, &known()), None, "{own}");
    }
}

#[test]
fn nobody_is_handed_the_lead_who_is_no_better_off_or_cannot_take_it() {
    let state = protected();
    let servers = known();
    for can in [vec![], vec!["c2"]] {
        let known = Known(servers.0.clone(), can);
        assert_eq!(next(&state, "c1", &known), None, "{:?}", known.1);
    }
}

#[test]
fn a_server_without_a_number_may_be_any_of_them() {
    let state = protected();
    for unknown in ["c1", "w1", "w2"] {
        let mut servers = known();
        servers.0.remove(unknown);
        assert_eq!(next(&state, "c1", &servers), None, "{unknown}");
    }
    let mut servers = known();
    servers.0.remove("c4");
    assert_eq!(next(&state, "c1", &servers), Some(String::from("c3")));
}

#[test]
fn a_machine_that_nobody_takes_over_holds_no_lead_back() {
    assert_eq!(next(&m1_on_w1(), "c1", &known()), None);
}

#[test]
fn the_lead_is_handed_over_after_three_looks_that_agree_and_then_not_soon_again() {
    let mut mind = Mind::default();
    let c4 = || Some(String::from("c4"));
    let at = Duration::from_secs;
    assert_eq!(mind.finds(c4(), at(1)), None);
    assert_eq!(mind.finds(None, at(2)), None);
    assert_eq!(mind.finds(c4(), at(3)), None);
    assert_eq!(mind.finds(c4(), at(4)), None);
    assert_eq!(mind.finds(c4(), at(5)), c4());
    let again: Vec<u64> = (6..200)
        .filter(|now| mind.finds(c4(), at(*now)).is_some())
        .collect();
    assert_eq!(again, [35, 95]);
}
