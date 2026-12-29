//! Leads the cluster from a server whose loss no protected machine feels.
//!
//! When a server dies, its machines go on elsewhere after one agreed change.
//! If the leading control node died with it, one has to be elected first, and
//! that takes seconds. So a leader hands over to a control node on a server
//! that no such machine is on and none has its standby on, if there is one.
//!
//! No safety rests on this. A handover is an election like any other, without
//! the wait before it.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use virtax_cluster::state::{Machines, Members, State, member_name, takes_machines};
use virtax_cluster::{Cluster, NodeName, rules};
use virtax_machine::proto::Level;

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(1);
/// How many looks in a row must find the same before the lead is handed over:
/// a machine that is on its way is with two servers for a moment.
const LOOKS: u32 = 3;
/// How long this node leads on after a handover that did not come about, the
/// first time. Twice as long after each further one, and never longer than the
/// second.
const AGAIN_AFTER: Duration = Duration::from_secs(30);
const AGAIN_AT_MOST: Duration = Duration::from_secs(600);

/// What the leader knows of the servers its nodes run on.
trait Servers {
    fn server_of(&self, node: &str) -> Option<u64>;
    /// The other control nodes that can lead at once.
    fn can_lead_next(&self) -> Vec<String>;
}

impl Servers for Cluster {
    fn server_of(&self, node: &str) -> Option<u64> {
        self.server_of(&NodeName::from(node.to_owned()))
    }

    fn can_lead_next(&self) -> Vec<String> {
        let controls = self.controls().iter().map(|control| &control.name);
        controls
            .filter(|name| self.can_lead_next(name))
            .map(ToString::to_string)
            .collect()
    }
}

/// The control node that is to lead instead of `own`: none while no protected
/// machine is on the server of `own`, and none if each of the others is no
/// better off. A server that nobody knows the number of may be any of them.
fn next(state: &State, own: &str, servers: &impl Servers) -> Option<String> {
    let felt = felt(state)
        .into_iter()
        .map(|worker| servers.server_of(worker))
        .collect::<Option<BTreeSet<u64>>>()?;
    if !felt.contains(&servers.server_of(own)?) {
        return None;
    }
    let may_get_some: BTreeSet<u64> = state
        .taken_order::<Members>()
        .filter(|member| takes_machines(member))
        .filter_map(|member| servers.server_of(member_name(member)?))
        .collect();
    servers
        .can_lead_next()
        .into_iter()
        .filter_map(|name| Some((servers.server_of(&name)?, name)))
        .filter(|(server, _)| !felt.contains(server))
        .min_by_key(|(server, _)| may_get_some.contains(server))
        .map(|(_, name)| name)
}

/// The workers whose loss a machine that goes on by itself would feel: the one
/// it is on, and its standby's.
fn felt(state: &State) -> BTreeSet<&str> {
    let goes_on = |level| matches!(level, Level::Restart | Level::Continue);
    state
        .taken_order::<Machines>()
        .filter(|machine| {
            let protection = machine.protection.as_ref();
            protection.is_some_and(|protection| goes_on(protection.level()))
        })
        .flat_map(|machine| {
            let standby = machine.standby.as_ref();
            let standby = standby.map(|standby| standby.node.as_str());
            [machine.on.as_deref(), standby]
        })
        .flatten()
        .collect()
}

/// Which node it would hand over to, for how many looks, and since when it has
/// waited for one that did not take it.
#[derive(Default)]
struct Mind {
    to: Option<String>,
    looks: u32,
    tried: u32,
    not_before: Option<Duration>,
}

impl Mind {
    /// Takes in what one look found, and says whom to hand over to now.
    fn finds(&mut self, to: Option<String>, now: Duration) -> Option<String> {
        self.looks = match to.is_some() && to == self.to {
            true => self.looks + 1,
            false => 1,
        };
        self.to = to;
        if self.looks < LOOKS || self.not_before.is_some_and(|until| now < until) {
            return None;
        }
        let to = self.to.clone()?;
        let longer = 2_u32.saturating_pow(self.tried);
        self.not_before = Some(now + AGAIN_AFTER.saturating_mul(longer).min(AGAIN_AT_MOST));
        self.tried += 1;
        self.looks = 0;
        Some(to)
    }
}

pub async fn keep(api: Api, stop: CancellationToken) {
    let began = Instant::now();
    let mut mind = Mind::default();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        if !api.cluster.is_leader() {
            // Who gave the lead away has forgotten its tries when it leads again.
            mind = Mind::default();
            continue;
        }
        let state = api.state();
        if !rules::standby(&state) {
            continue;
        }
        let own = api.cluster.node().name();
        let to = next(&state, own.as_str(), api.cluster.as_ref());
        let Some(to) = mind.finds(to, began.elapsed()) else {
            continue;
        };
        tracing::info!(
            to,
            "protected machines run on this server or stand by on it: another control node is to lead"
        );
        if let Err(why) = api.cluster.hands_over_to(&NodeName::from(to.clone())).await {
            tracing::warn!(to, %why, "the lead was not handed over");
        }
    }
}

#[cfg(test)]
#[path = "lead_tests.rs"]
mod tests;
