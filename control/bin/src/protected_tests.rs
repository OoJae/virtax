use virtax_cluster::proto::Recovery;

use super::*;
use crate::api::lagging::Lagging;
use crate::failure;
use crate::lost_world::{closes, m1_on_w1, machine, recovers, writes_no_more};

const LAYERS: [&str; 4] = ["boot-base", "boot-live", "data-base", "data-live"];

fn recovery_of(state: &State) -> Option<Recovery> {
    Recoveries::of(state).of_machine(state, &machine(state, "m1"))
}

#[tokio::test]
async fn a_machine_is_protected_only_on_outlive_s_rules_and_nothing_is_proposed_before() {
    let old = m1_on_w1().with_rules(rules::NINTH);
    let node = Lagging::level(old);
    let before = node.leader.lock().expect("leader").clone();
    let refused = proposed(&node, &[], String::from("m1"), Level::Disk as i32)
        .await
        .expect_err("refused");
    assert_eq!(
        failure::detail_name(&refused).as_deref(),
        Some("virtax.control.machine.RulesNotAgreed")
    );
    assert!(*node.leader.lock().expect("leader") == before);

    let node = Lagging::level(m1_on_w1());
    let level = |placed: &Placed| placed.protection.map(|held| (held.level(), held.safe));
    let protected = proposed(&node, &[], String::from("m1"), Level::Disk as i32)
        .await
        .expect("protected");
    assert_eq!(level(&protected), Some((Level::Disk, false)));
    assert!(!is_safe(&protected));
    let not = proposed(&node, &[], String::from("m1"), Level::None as i32)
        .await
        .expect("protected no longer");
    assert_eq!(level(&not), None);
}

#[tokio::test]
async fn a_level_with_a_standby_needs_the_rules_that_know_it() {
    for (level, before, from) in [
        (Level::Restart, rules::OUTLIVE, rules::STANDBY),
        (Level::Continue, rules::STANDBY, rules::CONTINUE),
    ] {
        let protects = |rules| async move {
            let node = Lagging::level(m1_on_w1().with_rules(rules));
            proposed(&node, &[], String::from("m1"), level as i32).await
        };
        let refused = protects(before).await.expect_err("older rules");
        assert_eq!(
            failure::detail_name(&refused).as_deref(),
            Some("virtax.control.machine.RulesNotAgreed")
        );
        let protected = protects(from).await.expect("protected");
        let has = protected.protection.map(|protection| protection.level());
        assert_eq!(has, Some(level));
    }
}

#[test]
fn an_answer_says_what_is_still_to_be_done_after_a_recovery() {
    let mut state = m1_on_w1();
    assert_eq!(recovery_of(&state), None);
    assert!(fenced(&state).is_empty());

    recovers(&mut state, "w1", "w2", "a1");
    let mut left = Recovery {
        from: vec![String::from("w1")],
        on: Some(String::from("w2")),
        disks: vec![String::from("boot"), String::from("data")],
    };
    assert_eq!(recovery_of(&state), Some(left.clone()));
    assert_eq!(fenced(&state), BTreeMap::from([(String::from("w1"), 4)]));

    closes(&mut state, "boot");
    left.disks.remove(0);
    assert_eq!(recovery_of(&state), Some(left.clone()));

    closes(&mut state, "data");
    left.disks.clear();
    left.on = None;
    assert_eq!(
        recovery_of(&state),
        Some(left),
        "w1 has not said yet that it writes no more"
    );

    writes_no_more(&mut state, "w1", &LAYERS);
    assert_eq!(recovery_of(&state), None);
    assert!(fenced(&state).is_empty());
}
