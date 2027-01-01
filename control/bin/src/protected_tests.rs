use virtax_cluster::proto::{CreateNetwork, Recovery};
use virtax_machine::proto as model;

use super::*;
use crate::api::lagging::Lagging;
use crate::failure;
use crate::lost_world::{
    closes, done, m1_on_w1, m1_with_all_of_it_at_w2, machine, recovers, safe_at, writes_no_more,
};

const PERSON: &str = "per_1";
const LAYERS: [&str; 4] = ["boot-base", "boot-live", "data-base", "data-live"];

fn recovery_of(state: &State) -> Option<Recovery> {
    Recoveries::of(state).of_machine(state, &machine(state, "m1"))
}

#[tokio::test]
async fn a_machine_is_protected_only_on_outlive_s_rules_and_nothing_is_proposed_before() {
    let old = m1_on_w1().with_rules(rules::NINTH);
    let node = Lagging::level(old);
    let before = node.leader.lock().expect("leader").clone();
    let refused = proposed(&node, &[], PERSON, String::from("m1"), Level::Disk as i32)
        .await
        .expect_err("refused");
    assert_eq!(
        failure::detail_name(&refused).as_deref(),
        Some("virtax.control.machine.RulesNotAgreed")
    );
    assert!(*node.leader.lock().expect("leader") == before);

    let node = Lagging::level(m1_on_w1());
    let level = |placed: &Placed| placed.protection.map(|held| (held.level(), held.safe));
    let protected = proposed(&node, &[], PERSON, String::from("m1"), Level::Disk as i32)
        .await
        .expect("protected");
    assert_eq!(level(&protected), Some((Level::Disk, false)));
    assert!(!is_safe(&protected));
    let not = proposed(&node, &[], PERSON, String::from("m1"), Level::None as i32)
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
            proposed(&node, &[], PERSON, String::from("m1"), level as i32).await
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

/// A network of the cluster's own, and one that is connected to a fabric.
fn two_networks(state: &mut State) {
    let evpn = model::extern_::Kind::Evpn(model::Evpn {
        vni: 10_042,
        import: vec![String::from("65000:1")],
        export: vec![String::from("65000:1")],
    });
    let connected = model::Extern { kind: Some(evpn) };
    for (id, range, connected) in [
        ("own", None, None),
        ("far", Some("172.16.4.0/24"), Some(connected)),
    ] {
        let create = CreateNetwork {
            id: id.to_owned(),
            range: range.map(String::from),
            extern_: connected,
            own: Some(String::from("10.64.0.0/16")),
            ..Default::default()
        };
        done::<model::Network>(state, Change::CreateNetwork(create));
    }
}

#[test]
fn a_net_that_would_end_level_continue_for_good_is_refused_with_the_way_to_have_it() {
    let net = |network: &str| {
        [device::Kind::Net(model::NetDevice {
            name: String::from("eth1"),
            network: network.to_owned(),
            ..Default::default()
        })]
    };
    let mut state = m1_with_all_of_it_at_w2();
    two_networks(&mut state);
    let refused = keeps_continue(&state, "m1", &net("far")).expect_err("it would end it");
    assert_eq!(
        failure::detail_of::<NoStandby>(&refused).map(|no| (no.machine, no.why)),
        Some((
            String::from("m1"),
            String::from(
                "level continue does not take machines with a net on a connected network: protect it at level restart first to give it this one"
            )
        ))
    );
    let disk = device::Kind::Block(model::BlockDevice::default());
    for taken in [&net("own"), &net("none"), &[disk]] {
        keeps_continue(&state, "m1", taken).expect("it does not end it");
    }
    keeps_continue(&state, "m9", &net("far")).expect("the cluster says that there is none");
    safe_at(&mut state, "m1", Level::Restart);
    keeps_continue(&state, "m1", &net("far")).expect("level restart takes it");
}
