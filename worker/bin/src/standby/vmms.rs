//! What the vmm of each machine here was told of the machine's standby, and
//! what it answered.
//!
//! Once a vmm knows of a standby, nothing its machine sends leaves without a
//! yes of that one ([`virtax_vmm::outlet`]). It is told before it takes the
//! machine when the cluster may count on the standby already, and else beside
//! the machine's start: a standby counts only once the vmm has answered with it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use virtax_pair::Pair;
use virtax_pair::silence::BEATS_EVERY;
use virtax_storage as wire;

use super::{ASKED_AGAIN, ASKED_AT_MOST, says_the_same};
use crate::names::MachineId;

/// How many vmms are spoken to at once: a program that starts again finds all
/// of its worker's.
const AT_ONCE: usize = 32;

/// What a vmm says to a word about a standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// The standby without whose yes nothing leaves, if that is so by now.
    Stands(Option<Pair>),
    /// It is from before there were standbys, and holds nothing for one.
    Older,
    Failed,
}

#[derive(Default)]
pub struct Vmms(BTreeMap<String, Vmm>);

struct Vmm {
    socket: PathBuf,
    /// Whether it has the machine. Not yet while the machine is started in it.
    has_it: bool,
    /// The last word it answered, if it is known.
    told: Option<wire::Gate>,
    stands: Option<Pair>,
    is_older: bool,
    is_spoken_to: bool,
    next: Duration,
}

impl Vmm {
    fn new(socket: &Path, has_it: bool) -> Self {
        Self {
            socket: socket.to_owned(),
            has_it,
            told: None,
            stands: None,
            is_older: false,
            is_spoken_to: false,
            next: Duration::ZERO,
        }
    }
}

impl Vmms {
    /// The machines here run in the vmms at `sockets`, by the worker's list.
    pub fn run_in(&mut self, sockets: &BTreeMap<MachineId, PathBuf>) {
        self.0
            .retain(|id, vmm| !vmm.has_it || sockets.contains_key(&MachineId(id.clone())));
        for (id, socket) in sockets {
            match self.0.get_mut(&id.0) {
                Some(vmm) if vmm.socket == *socket => vmm.has_it = true,
                // The list still has the last one.
                Some(vmm) if !vmm.has_it => {}
                Some(_) | None => {
                    self.0.insert(id.0.clone(), Vmm::new(socket, true));
                }
            }
        }
    }

    /// Forgets the vmms whose machine is none any more by `is_known`.
    pub fn keep(&mut self, is_known: impl Fn(&String) -> bool) {
        self.0.retain(|id, vmm| vmm.has_it || is_known(id));
    }

    /// Machine `id` is about to be started in the new vmm at `socket`, so what
    /// the last one said counts no more. Whether that vmm is to be told `word`
    /// before: when the cluster may count on the standby. One that is new has
    /// an outlet that is open.
    pub fn begins(&mut self, id: &str, socket: &Path, word: Option<&wire::Gate>) -> bool {
        let mut vmm = Vmm::new(socket, false);
        let standby = word.map(|word| word.standby.as_ref());
        let is_first = matches!(standby, Some(Some(standby)) if standby.counts);
        if let Some(None) = standby {
            vmm.told = word.cloned();
        }
        vmm.is_spoken_to = is_first;
        self.0.insert(id.to_owned(), vmm);
        is_first
    }

    /// Whether machine `id` runs in a vmm here.
    pub fn has(&self, id: &str) -> bool {
        self.0.get(id).is_some_and(|vmm| vmm.has_it)
    }

    pub fn machines(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// Whether there may be something to say to the vmm of `id`, whose standby
    /// is `standby`, so that it is worth to make the word.
    pub fn may_lack(&self, id: &str, standby: Option<Pair>) -> bool {
        self.0.get(id).is_some_and(|vmm| {
            let last = vmm.told.as_ref().map(|told| &told.standby);
            vmm.has_it && !vmm.is_older && (standby.is_some() || !matches!(last, Some(None)))
        })
    }

    /// Where `word` is to be said now, if the vmm of `id` does not have it yet
    /// or does not hold what its machine sends for `standby` yet.
    pub fn tells(
        &mut self,
        id: &str,
        word: &wire::Gate,
        standby: Option<Pair>,
        now: Duration,
    ) -> Option<PathBuf> {
        let is_free = self.0.values().filter(|vmm| vmm.is_spoken_to).count() < AT_ONCE;
        let vmm = self.0.get_mut(id)?;
        let has_it = vmm
            .told
            .as_ref()
            .is_some_and(|told| says_the_same(told, word));
        let is_settled = has_it && (standby.is_none() || vmm.stands == standby);
        if !is_free || is_settled || vmm.is_spoken_to || now < vmm.next {
            return None;
        }
        vmm.is_spoken_to = true;
        Some(vmm.socket.clone())
    }

    /// The vmm at `socket` answered `word`, or did not.
    pub fn answers(
        &mut self,
        id: &str,
        socket: &Path,
        word: wire::Gate,
        answer: Answer,
        now: Duration,
    ) {
        let Some(vmm) = self.0.get_mut(id).filter(|vmm| vmm.socket == socket) else {
            return;
        };
        vmm.is_spoken_to = false;
        match answer {
            Answer::Stands(stands) => {
                vmm.told = Some(word);
                vmm.stands = stands;
                // Asked again soon while its standby has not said its first yes.
                vmm.next = now + BEATS_EVERY;
            }
            Answer::Older => {
                if word.standby.is_some() {
                    tracing::warn!(machine = %id, "the machine's vmm is from before there were standbys and cannot wait for one: the machine gets none before it is started in a new one");
                }
                vmm.is_older = true;
            }
            Answer::Failed => {
                // It may have heard the word, and may not.
                vmm.told = None;
                vmm.next = now + ASKED_AGAIN;
            }
        }
    }

    /// Whether nothing machine `id` sends leaves without a yes of `standby`.
    pub fn wait_for(&self, id: &str, standby: Pair) -> bool {
        self.0
            .get(id)
            .is_some_and(|vmm| vmm.has_it && vmm.stands == Some(standby))
    }

    /// Whether one of them does not have its last word yet.
    pub fn is_behind(&self) -> bool {
        self.0.values().any(|vmm| {
            let holds = |told: &wire::Gate| told.standby.is_some();
            vmm.has_it && !vmm.is_older && vmm.told.as_ref().is_none_or(holds)
        })
    }
}

/// Says `word` to the vmm at `socket`.
///
/// `continues`: the standby goes on from cuts of the machine, so nothing the
/// machine sends leaves before that one has a later cut.
pub async fn says(socket: &Path, word: &wire::Gate, continues: bool) -> Answer {
    let mut orders = crate::vmm::orders(socket);
    let request = virtax_vmm::StandByRequest {
        gate: Some(word.clone()),
        cuts: continues,
    };
    match tokio::time::timeout(ASKED_AT_MOST, orders.stand_by(request)).await {
        Ok(Ok(answer)) => Answer::Stands(answer.into_inner().stands.map(|stands| Pair {
            generation: stands.generation,
            run: stands.run,
        })),
        Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => Answer::Older,
        Ok(Err(status)) => {
            tracing::warn!(machine = word.machine, socket = %socket.display(), %status, "a vmm did not take who stands by for its machine");
            Answer::Failed
        }
        Err(_) => {
            tracing::warn!(machine = word.machine, socket = %socket.display(), "a vmm did not say in time that it knows who stands by for its machine");
            Answer::Failed
        }
    }
}

#[cfg(test)]
#[path = "vmms_tests.rs"]
mod tests;
