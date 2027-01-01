//! A machine at level continue that runs virtual machines of its own. Their state
//! is in no cut of it: its standby would go on with a machine whose hypervisor
//! finds them gone. So nothing of it is copied for a standby while it runs any,
//! and its `waiting` says why it has none.

use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax_pair::Pair;

use super::{Cluster, Processes, Shared, vmm};
use crate::names::MachineId;
use crate::waiting::{self, Source};

const LOOKED_AT_EVERY: Duration = Duration::from_secs(10);
/// How long a vmm may take to answer. One that does not say that its machine runs
/// some is taken to run none: the first cut finds out.
const ANSWERS_WITHIN: Duration = Duration::from_secs(1);
const RUNS_MACHINES: &str = "virtax.vmm.RunsMachines";

/// What the machine's `waiting` says for as long as this is kept.
struct Says<'a>(&'a MachineId);

impl<'a> Says<'a> {
    fn why(id: &'a MachineId) -> Self {
        let why = "it runs virtual machines of its own, and no standby can go on with those: until they have ended it has no standby, and if this worker is lost it starts again from its disks";
        tracing::warn!(%id, "{why}");
        waiting::says(id, Source::OwnMachines, why);
        Self(id)
    }
}

impl Drop for Says<'_> {
    fn drop(&mut self) {
        waiting::over(self.0, Source::OwnMachines);
    }
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Waits until machine `id`, which is in the vmm at `orders`, runs no virtual
    /// machines of its own.
    pub(super) async fn has_no_machines(
        &self,
        id: &MachineId,
        pair: Pair,
        orders: &mut crate::vmm::Orders,
    ) {
        let mut says = None;
        while self.has_machines(id, pair, orders).await {
            says.get_or_insert_with(|| Says::why(id));
            tokio::time::sleep(LOOKED_AT_EVERY).await;
        }
    }

    async fn has_machines(
        &self,
        id: &MachineId,
        pair: Pair,
        orders: &mut crate::vmm::Orders,
    ) -> bool {
        // The machine stands still for a moment, and whoever holds it still for
        // another reason is not to see it go on.
        let uncut = self.uncut(id);
        let _uncut = uncut.lock().await;
        let (asks, asked) = mpsc::channel(1);
        let take = vmm::cut_request::Order::Take(vmm::CutTake {
            generation: pair.generation,
            run: pair.run,
            number: 0,
        });
        let _ = asks.send(vmm::CutRequest { order: Some(take) }).await;
        let answer = async {
            let mut answers = orders.cut(ReceiverStream::new(asked)).await?.into_inner();
            answers.message().await
        };
        let Ok(Err(status)) = tokio::time::timeout(ANSWERS_WITHIN, answer).await else {
            return false;
        };
        virtax_program::failure_detail::<vmm::RunsMachines>(&status, RUNS_MACHINES).is_some()
    }
}
