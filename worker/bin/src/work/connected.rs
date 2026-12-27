//! The connections of a machine that its standby goes on with (level continue).
//!
//! What a connection is made of lies in the machine's memory and at the other
//! end. Only one thing is this worker's own: the ingress node that each came
//! through, by which the machine's answers go back. The standby is told of that
//! before it says yes to a cut. The first packet of a connection is noted here
//! before the machine sees it, and the machine's answer waits for the next cut,
//! so no connection that anybody knows of is missing there. The machine can then
//! speak first, and is not taken for a machine that opens something to the
//! outside.

use std::collections::HashMap;
use std::net::Ipv4Addr;

use anyhow::{Context, anyhow};
use virtax_network::{Connections, Flow, PublicFlow, Scope};

use super::{Arc, Cluster, LEFT_BEHIND, Processes, Shared, blocking, lock, redirect::Toward};
use crate::names::MachineId;
use crate::proto as wire;

/// How many connections go in one chunk of a cut.
const IN_ONE: usize = 4096;

/// Connections to one machine, by what each is known by.
pub(super) type Connected = HashMap<Flow, PublicFlow>;

/// The chunks that tell of what is in `all` and not in `known`, or in another way.
pub(super) fn chunks(all: &Connected, known: &Connected) -> Vec<wire::CutChunk> {
    let is_new = |public: &&PublicFlow| known.get(&public.flow) != Some(*public);
    let new: Vec<_> = all.values().filter(is_new).collect();
    let chunk = |some: &[&PublicFlow]| wire::CutChunk {
        connections: some
            .iter()
            .map(|public| crate::peers::public_to_wire(public))
            .collect(),
        ..Default::default()
    };
    new.chunks(IN_ONE).map(chunk).collect()
}

/// The addresses among `nets` whose connections survive their worker: a
/// connected network has its own ways to them.
pub(super) fn addresses(nets: &[(String, Ipv4Addr, Scope)]) -> Vec<Ipv4Addr> {
    nets.iter()
        .filter(|(_, _, scope)| *scope == Scope::Cluster)
        .map(|(_, address, _)| *address)
        .collect()
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// The connections to the machine at `addresses`, as this worker has them, and
    /// what to ask with the next time: none when nothing came to any machine here
    /// `since`.
    pub(super) async fn connected(
        self: &Arc<Self>,
        addresses: Vec<Ipv4Addr>,
        since: Option<u64>,
    ) -> anyhow::Result<Option<(Option<u64>, Connected)>> {
        #[cfg(test)]
        let told = stand_in::at(&self.node(), &addresses);
        #[cfg(not(test))]
        let told = Vec::new();
        let shared = Arc::clone(self);
        let found = blocking(move || {
            let Some(network) = &shared.parts.network else {
                return Ok(Some((None, told)));
            };
            let mut network = network.lock().expect("the network is not poisoned");
            let found = network.public_since(&addresses, since)?;
            Ok::<_, virtax_network::Error>(found.map(|(moved, mut found)| {
                found.extend(told);
                (Some(moved), found)
            }))
        });
        let found = found
            .await
            .context("its connections are not read from this worker's network")?;
        Ok(found.map(|(moved, found)| {
            let found = found.into_iter().map(|public| (public.flow, public));
            (moved, found.collect())
        }))
    }

    /// Has this worker, the standby of `id`, know of its connections `new` too.
    pub(super) fn knows_connections(
        &self,
        id: &MachineId,
        new: Vec<PublicFlow>,
    ) -> anyhow::Result<()> {
        if new.is_empty() {
            return Ok(());
        }
        let (nets, is_first) = lock(&self.expecting)
            .get(id)
            .map(|expected| (expected.nets.clone(), expected.carried.is_none()))
            .ok_or_else(|| anyhow!("no machine {id} is expected here"))?;
        let own = addresses(&nets);
        let is_its_own = |public: &PublicFlow| own.contains(&public.flow.machine);
        if let Some(other) = new.iter().find(|public| !is_its_own(public)) {
            return Err(anyhow!(
                "a connection to {} is none of machine {id}",
                other.flow.machine
            ));
        }
        #[cfg(test)]
        for public in &new {
            stand_in::adds(&self.node(), *public);
        }
        let Some(network) = &self.parts.network else {
            return Ok(());
        };
        let mut network = network.lock().expect("the network is not poisoned");
        if !is_first {
            network.carry_public(&new)?;
            return Ok(());
        }
        // Undone with all that comes after it, if the machine is not to go on here.
        let connections = Connections {
            public: new,
            outside: Vec::new(),
        };
        let carried = network.carry_for(&own, &connections, LEFT_BEHIND)?;
        drop(network);
        self.carried(id, carried);
        Ok(())
    }

    /// Has the packets of `id`, which goes on here, come to its taps from now on.
    /// What has come for it so far was sent on to the worker that is lost.
    pub(super) fn comes_here(&self, id: &MachineId) {
        let nets = lock(&self.expecting)
            .get(id)
            .map(|expected| expected.nets.clone());
        for (tap, address, scope) in nets.unwrap_or_default() {
            if let Err(why) = self.point(id, scope, address, &Toward::Tap(tap)) {
                tracing::warn!(%id, %address, "its packets come here only with the next pass: {why:#}");
            }
        }
    }
}

/// The connections that the workers of the tests have, which have no network.
#[cfg(test)]
pub(super) mod stand_in {
    use std::net::Ipv4Addr;
    use std::sync::Mutex;

    use virtax_network::PublicFlow;

    use crate::names::NodeName;

    static ALL: Mutex<Vec<(NodeName, PublicFlow)>> = Mutex::new(Vec::new());

    pub fn adds(node: &NodeName, public: PublicFlow) {
        super::lock(&ALL).push((node.clone(), public));
    }

    pub fn at(node: &NodeName, addresses: &[Ipv4Addr]) -> Vec<PublicFlow> {
        let all = super::lock(&ALL);
        let is_there = |(on, public): &&(NodeName, PublicFlow)| {
            on == node && addresses.contains(&public.flow.machine)
        };
        all.iter()
            .filter(is_there)
            .map(|(_, public)| *public)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use virtax_network::Transport;

    use super::*;

    fn public(other_port: u16, ingress: u8) -> PublicFlow {
        PublicFlow {
            flow: Flow {
                machine: Ipv4Addr::new(10, 1, 0, 2),
                machine_port: 80,
                other: Ipv4Addr::new(192, 0, 2, 1),
                other_port,
                transport: Transport::Tcp,
            },
            ingress: Ipv4Addr::new(10, 0, 0, ingress),
            answers: None,
        }
    }

    fn told(chunks: &[wire::CutChunk]) -> Vec<PublicFlow> {
        let all = chunks.iter().flat_map(|chunk| &chunk.connections);
        let mut told: Vec<_> = all
            .map(|public| crate::peers::public_of(public).expect("it is read as it was written"))
            .collect();
        told.sort_by_key(|public| public.flow.other_port);
        told
    }

    #[test]
    fn a_standby_is_told_only_of_the_connections_it_does_not_know_as_they_are() {
        let of = |all: &[PublicFlow]| -> Connected {
            all.iter().map(|public| (public.flow, *public)).collect()
        };
        let known = of(&[public(1, 1), public(2, 1)]);
        assert_eq!(chunks(&known, &known), []);
        let now = of(&[public(1, 1), public(2, 9), public(3, 1)]);
        assert_eq!(told(&chunks(&now, &known)), [public(2, 9), public(3, 1)]);
        assert_eq!(told(&chunks(&now, &Connected::new())).len(), 3);

        let many: Vec<_> = (0..=u16::try_from(2 * IN_ONE).unwrap())
            .map(|port| public(port, 1))
            .collect();
        let chunks = chunks(&of(&many), &Connected::new());
        assert_eq!(chunks.len(), 3);
        assert_eq!(told(&chunks), many);
    }
}
