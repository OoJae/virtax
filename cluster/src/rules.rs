//! Which rules the cluster applies changes by, and how far they can be
//! raised: the spec's upgrade.

use crate::proto::{self, Applies};
use crate::state::{ControlApplies, ControlBuilds, Members, State, member_name};

/// A node that holds a raise back, with what its build applies when it has
/// said; one that is down has not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    pub node: String,
    pub applies: Option<Applies>,
}

/// A raise some node's build is ready for and others hold back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raise {
    pub to: u32,
    pub waits_for: Vec<Waiting>,
}

/// Whether `state` is a new cluster's, before the change that raises it to
/// the newest rules its first leader's build applies: it names no rules, as
/// no state a build of numbered rules keeps does. Nothing but that raise is
/// agreed while it is.
pub fn founding(state: &crate::state::State) -> bool {
    state.rules() == 0
}

/// Whether `state` applies changes by the fifth rules or newer: the one
/// question every part of the fifth rules asks ([`fifth`]).
pub fn fifth(state: &crate::state::State) -> bool {
    fifth_number(crate::rules_of(state))
}

/// [`fifth`] for a number of rules that no state taken in holds yet (a
/// log's, a header's, a rest's not taken in), 0 read as the first rules.
pub fn fifth_number(rules: u32) -> bool {
    rules.max(1) >= fifth::RULES
}

/// The number of the sixth rules: the cluster's id, its license, and the
/// size of every node.
pub const SIXTH: u32 = 6;

/// Whether `state` applies changes by the sixth rules or newer: the cluster
/// keeps its id, its license and the sizes of its control and ingress nodes
/// only from them on.
pub fn sixth(state: &crate::state::State) -> bool {
    sixth_number(crate::rules_of(state))
}

/// [`sixth`] for a number of rules that no state holds yet (a log made for
/// those rules).
pub fn sixth_number(rules: u32) -> bool {
    rules >= SIXTH
}

/// The number of the seventh rules: networks connected to a fabric, a
/// worker's endpoint, and addresses that are one net's within a scope.
pub const SEVENTH: u32 = 7;

/// Whether `state` applies changes by the seventh rules or newer.
pub fn seventh(state: &crate::state::State) -> bool {
    seventh_number(crate::rules_of(state))
}

/// [`seventh`] for a number of rules that no state holds yet.
pub fn seventh_number(rules: u32) -> bool {
    rules >= SEVENTH
}

/// The number of the eighth rules: hosts of more than one architecture, what
/// a node's host has and what a machine needs of a worker. It is the gate
/// for what else must wait for one raise before the rules are released:
/// whatever joins it asks [`eighth`] as these do, and says so here.
pub const EIGHTH: u32 = 8;

/// Whether `state` applies changes by the eighth rules or newer: only then
/// does the cluster keep what a node's host has, what a machine needs, and
/// a disk's architecture, and place a machine only on a worker that covers
/// it.
pub fn eighth(state: &crate::state::State) -> bool {
    eighth_number(crate::rules_of(state))
}

/// [`eighth`] for a number of rules that no state holds yet.
pub fn eighth_number(rules: u32) -> bool {
    rules >= EIGHTH
}

/// The number of the ninth rules: a disk or a point pinned, kept whole on
/// every worker of its architecture.
pub const NINTH: u32 = 9;

/// Whether `state` applies changes by the ninth rules or newer: only then
/// can a disk or a point be pinned.
pub fn ninth(state: &crate::state::State) -> bool {
    ninth_number(crate::rules_of(state))
}

/// [`ninth`] for a number of rules that no state holds yet.
pub fn ninth_number(rules: u32) -> bool {
    rules >= NINTH
}

/// The number of the first rules of Outlive: a machine is protected, a volume
/// is recovered from a worker that is gone, and what that worker may still
/// write to is kept from everybody else. They come after the ninth. Virtax
/// goes on from there with its own, so these start far above them.
pub const OUTLIVE: u32 = 1010;

/// Whether `state` applies changes by the first rules of Outlive or newer.
pub fn outlive(state: &crate::state::State) -> bool {
    outlive_number(crate::rules_of(state))
}

/// [`outlive`] for a number of rules that no state holds yet.
pub fn outlive_number(rules: u32) -> bool {
    rules >= OUTLIVE
}

/// The number of the second rules of Outlive: a machine has a standby, which
/// starts it by itself when its worker is lost.
pub const STANDBY: u32 = 1011;

/// Whether `state` applies changes by the second rules of Outlive or newer.
pub fn standby(state: &crate::state::State) -> bool {
    crate::rules_of(state) >= STANDBY
}

/// The number of the third rules of Outlive: a machine's standby has its memory
/// and goes on with it from its last cut.
pub const CONTINUE: u32 = 1012;
const _: () = assert!(crate::APPLIES.to == CONTINUE);

/// Whether `state` applies changes by the third rules of Outlive or newer.
pub fn continues(state: &crate::state::State) -> bool {
    crate::rules_of(state) >= CONTINUE
}

/// The numbers between virtax's newest rules this build knows and Outlive's
/// first: virtax's to give out, and none this build can apply.
const NOT_GIVEN_OUT: std::ops::Range<u32> = NINTH + 1..OUTLIVE;

/// Whether a build that applies `applies` knows `rules`: they are in the
/// range and are no number virtax has yet to give out.
pub fn knows(applies: Applies, rules: u32) -> bool {
    applies.from <= rules && rules <= applies.to && !NOT_GIVEN_OUT.contains(&rules)
}

/// The rules a build that applies `applies` knows, in words.
pub fn in_words(applies: Applies) -> String {
    let Applies { from, to } = applies;
    match (from <= NINTH, to) {
        (true, OUTLIVE) => format!("{from} to {NINTH} and {OUTLIVE}"),
        (true, OUTLIVE..) => format!("{from} to {NINTH} and {OUTLIVE} to {to}"),
        _ => format!("{from} to {to}"),
    }
}

/// What a node of this build says it applies in a cluster at `agreed`
/// ([`told_of`]).
pub fn told(agreed: u32) -> Applies {
    told_of(crate::APPLIES, agreed)
}

/// What is said and kept in a cluster at `agreed` of a node that applies
/// `applies`. A range promises every number in it, and virtax's nodes read it
/// so: the whole range of a build of Outlive's would promise the rules virtax
/// has yet to give out, and a cluster raised to them would leave that node
/// behind. Below Outlive's rules it is therefore cut to what virtax's own
/// build of its release applies; from them on no node of virtax's is left in
/// the cluster to misread it.
pub fn told_of(applies: Applies, agreed: u32) -> Applies {
    Applies {
        to: reaches(applies, agreed),
        ..applies
    }
}

/// The newest rules a cluster at `agreed` is raised to for a node that
/// applies `applies`: Outlive's only once it is on them. The step from
/// virtax's rules to Outlive's cannot be taken back and shuts out virtax's
/// own nodes, so no leader takes it by itself.
fn reaches(applies: Applies, agreed: u32) -> u32 {
    match outlive_number(applies.to) && !outlive_number(agreed) {
        true => NINTH,
        false => applies.to,
    }
}

/// What a node of the build `build` applies that says `applies`. One that has
/// not joined yet has no state to read the agreed rules from, so one of
/// Outlive's says no more than it would below them ([`told`]): what else it
/// applies stands in its build's id, `outlive-1012-…`.
pub fn meant(applies: Applies, build: &str) -> Applies {
    let named = build
        .strip_prefix("outlive-")
        .and_then(|rest| rest.split('-').next())
        .and_then(|to| to.parse().ok());
    match named {
        Some(to) if applies.to == NINTH => Applies { to, ..applies },
        _ => applies,
    }
}

/// Whether a node whose build said `applies` can apply `rules`: one that
/// said nothing cannot.
pub fn can(applies: Option<Applies>, rules: u32) -> bool {
    applies.is_some_and(|applies| knows(applies, rules))
}

/// What every node has said its build applies, by name, as the state has
/// it: each control node that has said its build, and each member, which
/// holds a raise back while it is down as one that has said nothing does.
/// The leader judges a raise by it, and every node judges the raise again by
/// it as it applies it, so that the two can never disagree.
fn said(state: &State) -> Vec<(String, Option<Applies>)> {
    let members = state.table::<Members>().in_order().filter_map(|member| {
        let name = String::from(member_name(member)?);
        let alive = member.health() == proto::Health::Alive;
        Some((name, member.applies.filter(|_| alive)))
    });
    let applies = state.table::<ControlApplies>();
    state
        .table::<ControlBuilds>()
        .in_order()
        .map(|known| {
            (
                known.node.clone(),
                applies.get(&known.node).map(|said| *said.applies()),
            )
        })
        .chain(members)
        .collect()
}

/// What every node has said, with each configured control node that has not
/// said its build yet, as one that has said nothing.
fn said_by_all(state: &State, controls: &[String]) -> Vec<(String, Option<Applies>)> {
    let mut nodes = said(state);
    for name in controls {
        if !nodes.iter().any(|(known, _)| known == name) {
            nodes.push((name.clone(), None));
        }
    }
    nodes
}

/// The newest rules some node's build applies, when they are newer than the
/// agreed ones and some node holds a raise to them back: none when no node
/// applies newer rules, or every node can follow. `controls` are the control
/// nodes the configuration names.
pub fn raise(state: &State, controls: &[String]) -> Option<Raise> {
    let nodes = said_by_all(state, controls);
    let agreed = crate::rules_of(state);
    let to = nodes
        .iter()
        .filter_map(|(_, applies)| applies.map(|applies| reaches(applies, agreed)))
        .max()?;
    if to <= agreed {
        return None;
    }
    let waits_for: Vec<Waiting> = nodes
        .into_iter()
        .filter(|(_, applies)| !can(*applies, to))
        .map(|(node, applies)| Waiting { node, applies })
        .collect();
    (!waits_for.is_empty()).then_some(Raise { to, waits_for })
}

/// The newest rules every node can apply, when they are newer than the
/// agreed ones: what the leader raises the cluster's rules to. It asks what
/// every node applies as the raise's own apply judges it (`all_can`), and
/// more: every control node the configuration names must have said it, so
/// that the leader never proposes a raise the apply would refuse, nor one
/// past a control node that has not said its build yet. Never past what
/// this build applies, whatever the nodes said: a leader does not propose
/// rules it would be held at.
pub fn raisable(state: &State, controls: &[String]) -> Option<u32> {
    let agreed = crate::rules_of(state);
    let nodes = said_by_all(state, controls);
    let newest = nodes
        .iter()
        .map(|(_, applies)| applies.map(|applies| reaches(applies, agreed)))
        .min()??
        .min(reaches(crate::APPLIES, agreed));
    (newest > agreed
        && nodes.iter().all(|(_, applies)| can(*applies, newest))
        && all_can(state, newest))
    .then_some(newest)
}

/// Whether every node the state knows can apply `rules`, judged from the
/// state alone, as each node does when it applies a raise and as the leader
/// does before it proposes one.
pub fn all_can(state: &State, rules: u32) -> bool {
    said(state).iter().all(|(_, applies)| can(*applies, rules))
}

/// The nodes that keep a cluster on virtax's rules from going to `to`, the
/// newest of Outlive's: each that is not of the build `build`, is not alive or
/// has not said its build. None when the cluster can go.
///
/// That step is an operator's, and nothing leads back. Below Outlive's rules a
/// node says no more than virtax's own would ([`told_of`]), so it is judged by
/// the builds: only one build in all of the cluster, which knows `to`. Then no
/// two nodes can judge the same change differently, whatever another build of
/// Outlive's makes of it. Of a control node this is the build it said last,
/// also while it is down. The build before this one, 0.1.19-outlive.0, does
/// not know this step and would refuse it: no node of it may join a cluster
/// that has taken it.
pub fn hold_back(state: &State, controls: &[String], build: &str) -> Vec<String> {
    let mut others: Vec<String> = builds(state)
        .into_iter()
        .filter(|(_, theirs)| theirs.as_deref() != Some(build))
        .map(|(node, _)| node)
        .collect();
    let has_said = state.table::<ControlBuilds>();
    others.extend(
        controls
            .iter()
            .filter(|name| has_said.get(name).is_none())
            .cloned(),
    );
    others.sort();
    others
}

/// Whether a cluster on `rules` can go to Outlive's: from the newest of
/// virtax's own that this build knows.
pub fn crossed_from(rules: u32) -> bool {
    rules == NINTH
}

/// Whether the change that takes a cluster from the ninth rules to `to` of
/// Outlive's is one that every node there can follow.
pub fn crosses(state: &State, to: u32) -> bool {
    let builds = builds(state);
    let Some(build) = builds.first().and_then(|(_, build)| build.clone()) else {
        return false;
    };
    let ninth = Applies {
        from: NINTH,
        to: NINTH,
    };
    crate::rules_of(state) == NINTH
        && outlive_number(to)
        && meant(ninth, &build).to >= to
        && hold_back(state, &[], &build).is_empty()
}

/// The build of every node the state knows: none of a member that is not
/// alive, since nobody knows what it comes back as.
fn builds(state: &State) -> Vec<(String, Option<String>)> {
    let members = state.table::<Members>().in_order().filter_map(|member| {
        let name = String::from(member_name(member)?);
        let alive = member.health() == proto::Health::Alive;
        Some((name, member.build.clone().filter(|_| alive)))
    });
    let controls = state.table::<ControlBuilds>();
    controls
        .in_order()
        .map(|known| (known.node.clone(), Some(known.build.clone())))
        .chain(members)
        .collect()
}

pub mod fifth;

#[cfg(test)]
mod outlive_tests;
#[cfg(test)]
mod tests;
