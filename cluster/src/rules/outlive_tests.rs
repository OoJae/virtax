//! Outlive's rules stand far above virtax's, and the numbers between are
//! virtax's to give out: no node of this build ever promises one of them, and
//! no leader takes a cluster across the gap by itself.

use super::*;
use crate::state::State;
use crate::state::members::with_members;

const VIRTAX: Applies = Applies { from: 5, to: 9 };

fn at(rules: u32, says: &[Applies]) -> State {
    let members: Vec<proto::Member> = says
        .iter()
        .enumerate()
        .map(|(number, applies)| proto::Member {
            node: Some(proto::Learner {
                kind: Some(proto::learner::Kind::Worker(proto::Worker {
                    name: format!("w{number}"),
                    ..Default::default()
                })),
            }),
            applies: Some(*applies),
            ..Default::default()
        })
        .collect();
    with_members(
        proto::State {
            rules,
            ..Default::default()
        },
        members,
    )
}

#[test]
fn a_build_knows_the_rules_of_its_range_but_those_virtax_has_yet_to_give_out() {
    let known: Vec<u32> = (0..2_000)
        .filter(|rules| knows(crate::APPLIES, *rules))
        .collect();
    assert_eq!(known, [5, 6, 7, 8, 9, OUTLIVE, STANDBY, CONTINUE]);
    let virtax: Vec<u32> = (0..2_000).filter(|rules| knows(VIRTAX, *rules)).collect();
    assert_eq!(virtax, [5, 6, 7, 8, 9]);
    assert!(!can(None, 9), "a node that said nothing");
}

#[test]
fn below_outlive_s_rules_a_node_says_what_virtax_s_own_build_says() {
    for agreed in 5..=9 {
        let said = told(agreed);
        assert_eq!(said, VIRTAX, "at {agreed}");
        assert!(
            (said.from..=said.to).all(|rules| knows(crate::APPLIES, rules)),
            "every number it promises is one it can follow"
        );
    }
    assert_eq!(told(OUTLIVE), crate::APPLIES);
    assert_eq!(told(STANDBY), crate::APPLIES);
    assert_eq!(told(CONTINUE), crate::APPLIES);
    for (applies, agreed, cut) in [
        (crate::APPLIES, 9, VIRTAX),
        (crate::APPLIES, OUTLIVE, crate::APPLIES),
        (VIRTAX, 9, VIRTAX),
        (VIRTAX, OUTLIVE, VIRTAX),
        (Applies { from: 5, to: 7 }, 5, Applies { from: 5, to: 7 }),
        (
            Applies { from: 5, to: 1012 },
            OUTLIVE,
            Applies { from: 5, to: 1012 },
        ),
    ] {
        assert_eq!(told_of(applies, agreed), cut, "{applies:?} at {agreed}");
    }
}

#[test]
fn what_a_node_that_has_not_joined_yet_applies_stands_in_its_build_s_id() {
    assert_eq!(
        meant(told(0), crate::BUILD),
        crate::APPLIES,
        "a worker without a state joins a cluster on Outlive's rules"
    );
    let newer = "outlive-1012-0123456789abcdef";
    for (applies, build, meant_by_it) in [
        (VIRTAX, "0123456789abcdef", VIRTAX),
        (VIRTAX, "", VIRTAX),
        (VIRTAX, "outlive-", VIRTAX),
        (VIRTAX, "outlive-by-hand", VIRTAX),
        (VIRTAX, newer, Applies { from: 5, to: 1012 }),
        (
            Applies { from: 2, to: 3 },
            crate::BUILD,
            Applies { from: 2, to: 3 },
        ),
        (crate::APPLIES, newer, crate::APPLIES),
    ] {
        assert_eq!(meant(applies, build), meant_by_it, "{applies:?} of {build}");
    }
}

#[test]
fn no_leader_takes_a_cluster_from_virtax_s_rules_to_outlive_s() {
    for says in [crate::APPLIES, VIRTAX] {
        let state = at(8, &[says, crate::APPLIES]);
        assert_eq!(raisable(&state, &[]), Some(9));
        assert_eq!(raise(&state, &[]), None, "no node holds the ninth back");
        let state = at(9, &[says, crate::APPLIES]);
        assert_eq!(raisable(&state, &[]), None);
        assert_eq!(raise(&state, &[]), None);
    }
    let older = Applies { from: 5, to: 8 };
    let state = at(8, &[older, crate::APPLIES]);
    assert_eq!(raisable(&state, &[]), None);
    assert_eq!(
        raise(&state, &[]).map(|raise| raise.to),
        Some(9),
        "what is held back are virtax's next rules, not Outlive's"
    );
}

#[test]
fn from_outlive_s_rules_on_newer_ones_are_raised_to_as_virtax_s_are() {
    let newer = Applies {
        from: 5,
        to: CONTINUE + 1,
    };
    let state = at(CONTINUE, &[newer, crate::APPLIES]);
    assert_eq!(
        raise(&state, &[]),
        Some(Raise {
            to: CONTINUE + 1,
            waits_for: vec![Waiting {
                node: String::from("w1"),
                applies: Some(crate::APPLIES),
            }],
        })
    );
    assert_eq!(raisable(&state, &[]), None);

    // From the first of them to the newest a leader goes by itself, once
    // every node can.
    let first = Applies {
        from: 5,
        to: OUTLIVE,
    };
    let state = at(OUTLIVE, &[first, crate::APPLIES]);
    assert_eq!(raisable(&state, &[]), None);
    assert_eq!(raise(&state, &[]).map(|raise| raise.to), Some(CONTINUE));
    let state = at(OUTLIVE, &[crate::APPLIES, crate::APPLIES]);
    assert_eq!(raisable(&state, &[]), Some(CONTINUE));
}

#[test]
fn what_a_build_applies_is_told_in_words_without_the_numbers_it_does_not_know() {
    for (applies, words) in [
        (VIRTAX, "5 to 9"),
        (crate::APPLIES, "5 to 9 and 1010 to 1012"),
        (
            Applies {
                from: 5,
                to: OUTLIVE,
            },
            "5 to 9 and 1010",
        ),
        (Applies { from: 5, to: 1012 }, "5 to 9 and 1010 to 1012"),
        (
            Applies {
                from: 1010,
                to: 1012,
            },
            "1010 to 1012",
        ),
    ] {
        assert_eq!(in_words(applies), words);
    }
}
