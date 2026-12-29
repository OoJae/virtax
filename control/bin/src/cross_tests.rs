use virtax_cluster::proto::{self, change::Change as Of};
use virtax_cluster::state::State;

use super::*;
use crate::api::lagging::Lagging;
use crate::failure;
use crate::lost_world::{cluster, dies, done};

/// Three workers and a control node, founded by virtax: each runs `build`.
fn founded_by_virtax(build: &str) -> State {
    let mut state = cluster(rules::NINTH);
    let applies = Some(rules::told(rules::NINTH));
    for node in ["c1", "w1", "w2", "w3"] {
        let built = proto::Built {
            node: node.to_owned(),
            build: build.to_owned(),
            applies,
            size: None,
        };
        done::<Noted>(&mut state, Of::Built(built));
    }
    state
}

async fn asked(node: &Lagging, for_good: bool) -> Result<RaiseAnswer, Status> {
    raised(node, &[String::from("c1")], "per_1", for_good).await
}

fn rules_agreed(node: &Lagging) -> u32 {
    virtax_cluster::rules_of(&node.leader.lock().expect("leader"))
}

#[tokio::test]
async fn a_cluster_of_virtax_s_goes_to_outlive_s_rules_once_somebody_says_it_is_for_good() {
    let node = Lagging::level(founded_by_virtax(virtax_cluster::BUILD));
    let refused = asked(&node, false).await.expect_err("not said");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(rules_agreed(&node), rules::NINTH);

    let newest = virtax_cluster::APPLIES.to;
    let across = RaiseAnswer {
        from: rules::NINTH,
        to: newest,
    };
    assert_eq!(asked(&node, true).await.expect("across"), across);
    assert_eq!(rules_agreed(&node), newest);
}

#[tokio::test]
async fn it_waits_for_each_node_that_runs_another_build_or_is_down() {
    let node = Lagging::level(founded_by_virtax("0123456789abcdef"));
    let refused = asked(&node, true).await.expect_err("virtax's own build");
    let name = "virtax.control.cluster.OtherBuilds";
    assert_eq!(failure::detail_name(&refused).as_deref(), Some(name));
    assert!(
        refused.message().contains("c1, w1, w2, w3 do not"),
        "{refused}"
    );

    let mut state = founded_by_virtax(virtax_cluster::BUILD);
    dies(&mut state, "w2");
    let node = Lagging::level(state);
    let refused = asked(&node, true).await.expect_err("w2 is down");
    assert!(refused.message().contains("w2 does not"), "{refused}");
    assert_eq!(rules_agreed(&node), rules::NINTH);
}

#[tokio::test]
async fn one_that_is_there_already_is_left_as_it_is() {
    let node = Lagging::level(cluster(rules::CONTINUE));
    let there = RaiseAnswer {
        from: rules::CONTINUE,
        to: rules::CONTINUE,
    };
    assert_eq!(asked(&node, false).await.expect("nothing to do"), there);
}
