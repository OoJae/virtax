//! Takes a cluster that virtax founded to Outlive's rules.
//!
//! A leader raises its cluster to newer rules by itself, but never over this
//! step: a node of virtax's own build can follow no change after it, and there
//! is no way back. So an operator says it, and it is agreed only while every
//! node runs one and the same build (`virtax_cluster::rules::crosses`).

use tonic::{Code, Status};
use virtax_cluster::proto::{Noted, RaiseRules, change::Change};
use virtax_cluster::rules;
use virtax_control_api::cluster::{OtherBuilds, RaiseAnswer};

use crate::api::Agrees;
use crate::failure::failure;

pub(crate) async fn raised(
    agrees: &impl Agrees,
    controls: &[String],
    person: &str,
    for_good: bool,
) -> Result<RaiseAnswer, Status> {
    let state = agrees.state();
    let from = virtax_cluster::rules_of(&state);
    let to = virtax_cluster::APPLIES.to;
    if rules::outlive_number(from) {
        // What is newer among them its leader raises it to by itself.
        return Ok(RaiseAnswer { from, to: from });
    }
    if !rules::crossed_from(from) {
        return Err(Status::failed_precondition(format!(
            "the cluster is on rules {from}: it goes to Outlive's from rules {} only, to which its leader raises it once every node can apply them",
            rules::NINTH
        )));
    }
    let build = virtax_cluster::BUILD;
    let nodes = rules::hold_back(&state, controls, build);
    if !nodes.is_empty() {
        return Err(failure(
            Code::FailedPrecondition,
            &format!(
                "every node has to run this build first, and be alive: {} not",
                match nodes.as_slice() {
                    [one] => format!("{one} does"),
                    more => format!("{} do", more.join(", ")),
                }
            ),
            "virtax.control.cluster.OtherBuilds",
            &OtherBuilds {
                nodes,
                build: build.to_owned(),
            },
        ));
    }
    if !for_good {
        return Err(Status::failed_precondition(
            "nothing leads back from Outlive's rules, and no node can run virtax's own build after: say that it is for good",
        ));
    }
    tracing::warn!(%person, from, to, "somebody takes the cluster to Outlive's rules, for good");
    let _: Noted = agrees
        .propose(Change::RaiseRules(RaiseRules { to }))
        .await?;
    Ok(RaiseAnswer { from, to })
}

#[cfg(test)]
#[path = "cross_tests.rs"]
mod tests;
