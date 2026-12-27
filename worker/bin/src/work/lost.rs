//! The disks of machines recovered from a worker that is gone, on both sides.
//!
//! On the worker that has such a disk now: it is lost until this worker has
//! closed it, from what the other left in the pool, and nobody opens it
//! before. Its machine starts from it afterwards as from any disk; a disk no
//! machine here needs is let go of.
//!
//! On the worker it was recovered from, once that is back: its old copy of the
//! machine is ended, and what it has of the disk is let go of as it is. A drop
//! would freeze it and push what nobody may read any more. The places it could
//! still write to stay its own until it says that no write of it is on its way.
//!
//! The two are one worker after a power cut: what is here of a disk may then
//! lack writes that were answered, and it recovers the disk from itself.
//!
//! All of it is decided from the agreed state alone, never from what this
//! worker has reported and the cluster has not agreed.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;

use super::{Arc, Cluster, LettingGo, Processes, Refused, Shared, Worker, give_back_held, lock};
use crate::cluster::Recovers;
use crate::link::{Link, LogAt, Order};
use crate::names::{LayerName, MachineId, NodeName, VolumeName};
use crate::standby::LeftBehind;
use crate::state::{AnyLayer, Change, State};
use crate::waiting::{self, Source};

/// How many disks are closed at once: each reads a whole log from the pool.
const CLOSING_AT_ONCE: usize = 4;
/// How long the storage server is waited for before it is looked whether the
/// disk is still to be closed.
const CLOSING_LOOKED_AT: Duration = Duration::from_secs(60);
/// How long after a first try that failed the next one is made, twice as long
/// after each one more, and at most. The machine waits for it.
#[cfg(not(test))]
const TRIED_AGAIN: Duration = Duration::from_secs(1);
#[cfg(test)]
const TRIED_AGAIN: Duration = Duration::from_millis(200);
/// How long after an order or a word the same is given again, when what it was
/// for has not come.
#[cfg(not(test))]
const AGAIN: Duration = Duration::from_secs(10);
#[cfg(test)]
const AGAIN: Duration = Duration::from_millis(200);
const AGAIN_AT_MOST: Duration = Duration::from_secs(60);
/// How long no connection to the pool was lost or made before a write that
/// was sent on one that broke has surely ended: twice the longest a pool's
/// connection waits for the other end.
const QUIET_FOR: Duration = Duration::from_secs(60);
/// How often a disk nobody needs here is let go of again.
const LET_GO_EVERY: Duration = Duration::from_secs(60);
/// How often places left over of a try that failed are looked for: one seen at
/// two looks is on its way to nobody.
const LEFT_OVER_EVERY: Duration = Duration::from_secs(60);
/// How often it is said that the pool cannot tell how old its connections are.
const CANNOT_TELL_EVERY: Duration = Duration::from_secs(3600);

/// Whether what is here of a machine is from before it was recovered from this
/// worker, or may be, for as long as `cluster` is there to ask.
pub(super) fn is_left_behind<C: Cluster>(cluster: &Arc<C>, link: &Link) -> LeftBehind {
    let (cluster, link) = (Arc::downgrade(cluster), link.clone());
    Arc::new(move |id| {
        let Some(cluster) = cluster.upgrade() else {
            return false;
        };
        let fences = cluster.fences_here();
        let owed = |volume: &VolumeName| link.heard.read(|heard| heard.owed(&fences, volume));
        left_behind(&cluster.agreed(), id, cluster.node(), owed) != Left::No
    })
}

/// Whose a machine is of which something is here, as the agreed state has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Left {
    /// This worker's, or on its way from or to it.
    No,
    /// A disk of it was recovered and is not closed yet: it runs nowhere.
    Lost,
    /// It was recovered from this worker, which still has something of a disk
    /// of it from before.
    Owed,
    /// Another worker's, or nobody's, with no move of it under way.
    Elsewhere,
    /// Not known yet: the storage server has still to say what it let go of.
    Unknown,
}

impl Left {
    /// Whether what is here of the machine is ended, and never runs again.
    pub(super) fn ends(self) -> bool {
        matches!(self, Self::Lost | Self::Owed | Self::Elsewhere)
    }
}

/// Whose `id` is, from `agreed`. `owed` says which layers of a disk this
/// worker lost and still has something of, when that is known.
///
/// A machine without a disk leaves nothing owed, so its place alone tells; and
/// one placed here again after it was recovered is told from what is owed.
pub(super) fn left_behind(
    agreed: &State,
    id: &MachineId,
    me: &NodeName,
    owed: impl Fn(&VolumeName) -> Option<BTreeSet<LayerName>>,
) -> Left {
    let Some(machine) = agreed.machines.get(id).filter(|_| agreed.outlive) else {
        return Left::No;
    };
    if has_lost_disk(agreed, id) {
        return Left::Lost;
    }
    let owed: Vec<Option<BTreeSet<LayerName>>> = machine
        .disks
        .iter()
        .map(|disk| owed(&disk.volume))
        .collect();
    if owed.iter().flatten().any(|owed| !owed.is_empty()) {
        return Left::Owed;
    }
    if owed.iter().any(Option::is_none) {
        return Left::Unknown;
    }
    let is_me = |node: &Option<NodeName>| node.as_ref() == Some(me);
    if is_me(&machine.on) || is_me(&machine.moving) || is_me(&machine.arriving) {
        return Left::No;
    }
    // On its way through a point: the worker it is placed on starts it from
    // there, and this one keeps it held still until it runs.
    if machine.on.is_some() && machine.moving == machine.on {
        return Left::No;
    }
    Left::Elsewhere
}

/// Whether a disk of `id` was recovered and is not closed yet.
pub(super) fn has_lost_disk(agreed: &State, id: &MachineId) -> bool {
    !agreed.lost.is_empty()
        && agreed.machines.get(id).is_some_and(|machine| {
            machine
                .disks
                .iter()
                .any(|disk| agreed.lost.contains_key(&disk.volume))
        })
}

/// The machine `volume` is a disk of.
fn machine_with<'s>(agreed: &'s State, volume: &VolumeName) -> Option<&'s MachineId> {
    agreed.machines.iter().find_map(|(id, machine)| {
        let has = machine.disks.iter().any(|disk| disk.volume == *volume);
        has.then_some(id)
    })
}

/// Something tried until it is done.
struct Trying {
    task: Option<JoinHandle<Result<(), String>>>,
    failed: u32,
    next: Instant,
    /// Why it failed last.
    why: Option<String>,
}

impl Trying {
    fn new() -> Self {
        Self {
            task: None,
            failed: 0,
            next: Instant::now(),
            why: None,
        }
    }

    fn is_due(&self) -> bool {
        self.task.is_none() && Instant::now() >= self.next
    }

    /// What the task came to, once it has ended.
    async fn ended(&mut self) -> Option<Result<(), String>> {
        if !self.task.as_ref()?.is_finished() {
            return None;
        }
        let ended = self.task.take()?.await;
        Some(ended.unwrap_or_else(|error| Err(format!("its work ended early: {error}"))))
    }

    /// Keeps why it failed, and has `wake` told when it is due again.
    fn failed(&mut self, why: String, wake: &tokio::sync::mpsc::UnboundedSender<()>) {
        let pause = TRIED_AGAIN.saturating_mul(2_u32.saturating_pow(self.failed.min(8)));
        self.failed = self.failed.saturating_add(1);
        self.next = Instant::now() + pause.min(AGAIN_AT_MOST);
        self.why = Some(why);
        let (wake, next) = (wake.clone(), self.next);
        tokio::spawn(async move {
            tokio::time::sleep_until(next.into()).await;
            let _ = wake.send(());
        });
    }
}

impl Drop for Trying {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

/// What this worker does about lost disks, from pass to pass.
#[derive(Default)]
pub(super) struct Lost {
    /// The disks closed here, each for the recovery it is lost by.
    closing: BTreeMap<VolumeName, (String, Trying)>,
    /// What is recovered from this worker to itself.
    recovering: BTreeMap<Recovers, Trying>,
    /// How many recoveries this run of the program proposed.
    proposed: u64,
    /// The word that no write is on its way, while it is being agreed.
    lifting: Option<JoinHandle<()>>,
    /// When each lost disk was last ordered let go of as it is.
    forgets: BTreeMap<VolumeName, Instant>,
    /// When each disk nobody needs here was last let go of.
    let_go: BTreeMap<VolumeName, Instant>,
    /// The whole layers this worker had places of at the last look for
    /// leftovers, those it had at two of them, and when it last looked.
    held_whole: BTreeSet<LayerName>,
    left_over: BTreeSet<LayerName>,
    looked: Option<Instant>,
    /// When it was last said that the pool cannot tell.
    cannot_tell: Option<Instant>,
    /// Whether it was said that the storage server cannot do this.
    cannot: bool,
    /// The machines that say what they wait for.
    told: BTreeSet<MachineId>,
    /// For which wish each machine's flushes were last said to wait, and when.
    flushes_said: BTreeMap<MachineId, (u64, Instant)>,
    /// Waits for the storage server's word on flushes, to look again then.
    flushes: Option<JoinHandle<()>>,
    /// When what is done at each tick was last done.
    ticked: Option<Instant>,
}

impl Lost {
    /// Whether what is done at each tick is due. In a cluster in which
    /// something changes all the time every change wakes the work loop before
    /// its tick comes, so the time since the last one counts as well.
    pub(super) fn is_due(&mut self, ticked: bool) -> bool {
        let due = ticked
            || self
                .ticked
                .is_none_or(|ticked| ticked.elapsed() >= super::TICK);
        if due {
            self.ticked = Some(Instant::now());
        }
        due
    }
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// The layers this worker lost with `volume` that its storage server has
    /// not said it let go of; none while that is not known.
    pub(super) fn owed(&self, volume: &VolumeName) -> Option<BTreeSet<LayerName>> {
        let fences = self.parts.cluster.fences_here();
        self.parts
            .link
            .heard
            .read(|heard| heard.owed(&fences, volume))
    }

    /// Whose `id` is, as the agreed state has it now.
    pub(super) fn left(&self, id: &MachineId) -> Left {
        let agreed = self.parts.cluster.agreed();
        left_behind(&agreed, id, &self.node(), |volume| self.owed(volume))
    }

    /// Whether something of a move of `id` to this worker is still here, or of
    /// what it stood by with. Not what it goes on from: that waits for the disks
    /// to be closed at its last cut.
    fn is_coming(&self, id: &MachineId) -> bool {
        if lock(&self.arriving).contains(id) {
            return true;
        }
        if let Some(expected) = lock(&self.expecting).get(id) {
            return !expected.is_taken_over();
        }
        self.receiving
            .try_lock()
            .map_or(true, |receiving| receiving.contains_key(id))
    }

    /// Has the storage server close `volume`, lost by recovery `attempt`, and
    /// the cluster agree what it closed. Ends without an error, too, once the
    /// volume is not lost by that recovery any more.
    async fn close(
        &self,
        volume: VolumeName,
        attempt: String,
        at: Vec<LogAt>,
    ) -> Result<(), String> {
        let heard = &self.parts.link.heard;
        let is_it = |order: &Order| matches!(order, Order::CloseLost { volume: of, attempt: by, .. } if *of == volume && *by == attempt);
        while heard.failure(&is_it).is_some() {}
        let closed = loop {
            if heard.unanswered(&is_it).is_empty() {
                self.parts.link.order(Order::CloseLost {
                    volume: volume.clone(),
                    attempt: attempt.clone(),
                    at: at.clone(),
                });
            }
            let told = self
                .until_heard(
                    CLOSING_LOOKED_AT,
                    "a lost disk to be closed",
                    is_it,
                    |heard| {
                        let closed = heard.closed.get(&volume);
                        closed.is_some_and(|closed| closed.attempt == attempt)
                    },
                )
                .await;
            let closed = heard.read(|heard| heard.closed.get(&volume).cloned());
            if let Some(closed) = closed.filter(|closed| closed.attempt == attempt) {
                break closed;
            }
            let agreed = self.parts.cluster.agreed();
            if !is_lost_by(&agreed, &volume, &attempt) {
                return Ok(());
            }
            if let Err(error) = told
                && error.is::<Refused>()
            {
                return Err(format!("{error:#}"));
            }
        };
        // Before it is agreed: the machine may start at once then.
        self.closed_for_its_cut(&volume, &attempt, closed.live.as_ref());
        tracing::info!(%volume, attempt, layers = closed.layers.len(), "a lost disk is closed: the cluster is told what it is made of");
        self.parts
            .cluster
            .decide(Change::Recovered {
                volume,
                attempt,
                layers: closed.layers,
                live: closed.live,
            })
            .await
    }
}

/// Whether `volume` is lost by recovery `attempt`.
fn is_lost_by(agreed: &State, volume: &VolumeName, attempt: &str) -> bool {
    agreed
        .lost
        .get(volume)
        .is_some_and(|lost| lost.attempt == attempt)
}

impl<C: Cluster, P: Processes> Worker<C, P> {
    /// The machines of which a vmm or a disk is here and that are not this
    /// worker's any more, as the agreed state has them: they are ended here,
    /// whatever was asked of them meanwhile. Cuts the work for each that was
    /// recovered from this worker, and keeps in `left` those answered, and
    /// those for which nothing may be done yet.
    pub(super) fn find_left_behind(&mut self) -> BTreeSet<MachineId> {
        self.left.clear();
        let mut leaves = BTreeSet::new();
        let cluster = &self.shared.parts.cluster;
        let agreed = cluster.agreed();
        if !agreed.outlive {
            return leaves;
        }
        let node = self.shared.node();
        let fences = cluster.fences_here();
        let heard = &self.shared.parts.link.heard;
        let (behind, cannot_forget) = heard.read(|heard| {
            let behind: BTreeSet<VolumeName> = heard.behind.keys().cloned().collect();
            (behind, heard.sized && !heard.forgets_lost)
        });
        let held: BTreeMap<MachineId, Vec<VolumeName>> = lock(&self.shared.held)
            .0
            .iter()
            .map(|(id, held)| (id.clone(), held.volumes.clone()))
            .collect();
        let here = agreed.here(&node).map(|(id, _)| id);
        let ids: BTreeSet<&MachineId> = self.slots.keys().chain(held.keys()).chain(here).collect();
        for id in ids {
            let left = left_behind(&agreed, id, &node, |volume| {
                heard.read(|heard| heard.owed(&fences, volume))
            });
            let slot = self.slots.get(id);
            if matches!(left, Left::Lost | Left::Owed)
                && let Some(slot) = slot.filter(|slot| slot.busy.is_some())
                && !slot.stopping.is_cancelled()
            {
                tracing::warn!(%id, "a machine was recovered from this worker while it was worked on here: that work is cut");
                slot.stopping.cancel();
            }
            // What stays held here for good is not let go of again and again.
            let lets_go = held.get(id).is_some_and(|volumes| match left {
                Left::Elsewhere => !volumes.iter().any(|volume| behind.contains(volume)),
                _ => !cannot_forget,
            });
            let ends = left.ends() && (lets_go || slot.is_some_and(|slot| slot.seen.is_some()));
            if ends {
                leaves.insert(id.clone());
            }
            if ends || matches!(left, Left::Owed | Left::Unknown) {
                self.left.insert(id.clone());
            }
        }
        for id in &leaves {
            self.send_again.remove(id);
        }
        leaves
    }

    /// Does what is to be done about lost disks, and answers the machines for
    /// which nothing else is done meanwhile.
    pub(super) async fn look_at_the_lost(&mut self, ticked: bool) -> BTreeSet<MachineId> {
        self.end_tries().await;
        let agreed = self.shared.parts.cluster.agreed();
        if !agreed.outlive {
            return BTreeSet::new();
        }
        let fences = self.shared.parts.cluster.fences_here();
        let left = self.left_to_standbys(&agreed).into_iter();
        let mut waits: BTreeMap<MachineId, String> = left
            .map(|id| {
                let why = "what it had in its memory is at its standby alone: that one goes on with it, or is ended first";
                (id, why.to_owned())
            })
            .collect();
        self.recover_cut(&agreed, &mut waits);
        self.close_lost(&agreed, &mut waits);
        self.forget_lost(&agreed, &fences);
        self.have_flushes_wait(&agreed);
        if self.lost.is_due(ticked) {
            self.let_go_unneeded(&agreed);
            self.lift_fences(&agreed, &fences);
        }
        for id in self.lost.told.iter().filter(|id| !waits.contains_key(*id)) {
            waiting::over(id, Source::Recovery);
        }
        let waits: BTreeSet<MachineId> = waits
            .into_iter()
            .map(|(id, why)| {
                waiting::says(&id, Source::Recovery, why);
                id
            })
            .collect();
        self.lost.told.clone_from(&waits);
        waits
    }

    /// Takes back what has ended since the last look. What became of it is
    /// read from the agreed state after, whatever the cluster answered: a word
    /// it took before is answered as done, whether it took it then or not.
    async fn end_tries(&mut self) {
        let mut closed = Vec::new();
        for (volume, (attempt, trying)) in &mut self.lost.closing {
            if let Some(ended) = trying.ended().await {
                closed.push((volume.clone(), attempt.clone(), ended));
            }
        }
        let mut recovered = Vec::new();
        for (what, trying) in &mut self.lost.recovering {
            if let Some(ended) = trying.ended().await {
                recovered.push((what.clone(), ended));
            }
        }
        if closed.is_empty() && recovered.is_empty() {
            return;
        }
        let agreed = self.shared.parts.cluster.agreed();
        for (volume, attempt, ended) in closed {
            if !is_lost_by(&agreed, &volume, &attempt) {
                continue;
            }
            let why = ended.err().unwrap_or_else(|| {
                String::from("the cluster still has it as lost after it was told that it is closed")
            });
            tracing::warn!(%volume, attempt, "a lost disk is not closed yet, and is tried again: {why}");
            if let Some((_, trying)) = self.lost.closing.get_mut(&volume) {
                trying.failed(why, &self.shared.wake);
            }
        }
        for (what, ended) in recovered {
            let Some(trying) = self.lost.recovering.get_mut(&what) else {
                continue;
            };
            match ended {
                Ok(()) => trying.next = Instant::now() + AGAIN,
                Err(why) => {
                    tracing::warn!(%what, "it is not recovered from this worker yet, and is tried again: {why}");
                    trying.failed(why, &self.shared.wake);
                }
            }
        }
    }

    /// Recovers from this worker to itself each disk whose writes that were
    /// answered are in the pool and may not all be here: its storage server
    /// has only what was here before a power cut, or a store that is new to
    /// it, and does not serve it. Of a disk that is neither, the only copy may
    /// be the one that is gone, and it stays held as before. Not while its
    /// machine arrives from another worker and the disk was followed for it:
    /// it is taken over from the pool, whatever is here of it.
    fn recover_cut(&mut self, agreed: &Arc<State>, waits: &mut BTreeMap<MachineId, String>) {
        let node = self.shared.node();
        let (behind, cut) = self
            .shared
            .parts
            .link
            .heard
            .read(|heard| (heard.behind.clone(), heard.cut.clone()));
        let coming = |volume: &VolumeName| {
            self.shared
                .parts
                .link
                .heard
                .read(|heard| heard.followed.contains_key(volume))
        };
        let mut wanted = BTreeSet::new();
        for volume in behind.keys() {
            let held = agreed
                .volumes
                .get(volume)
                .is_some_and(|found| found.held.as_ref() == Some(&node));
            let nothing_owed = self.shared.owed(volume).is_some_and(|owed| owed.is_empty());
            if !held || !nothing_owed || agreed.lost.contains_key(volume) {
                continue;
            }
            let machine = machine_with(agreed, volume);
            let arrives = machine
                .and_then(|id| agreed.machines.get(id))
                .is_some_and(|machine| machine.arriving.is_some());
            if arrives && coming(volume) {
                continue;
            }
            // To recover it would end the standby that is to go on with it.
            if machine.is_some_and(|id| waits.contains_key(id)) {
                continue;
            }
            let safe = machine
                .and_then(|id| agreed.protection.get(id))
                .is_some_and(|protection| protection.safe);
            if safe || cut.contains(volume) {
                wanted.insert(match machine {
                    Some(id) => Recovers::Machine(id.clone()),
                    None => Recovers::Disk(volume.clone()),
                });
            }
        }
        self.lost
            .recovering
            .retain(|what, trying| wanted.contains(what) || trying.task.is_some());
        for what in wanted {
            let trying = self
                .lost
                .recovering
                .entry(what.clone())
                .or_insert_with(Trying::new);
            if let Recovers::Machine(id) = &what
                && agreed
                    .machines
                    .get(id)
                    .is_some_and(|machine| machine.on.as_ref() == Some(&node))
            {
                let failed = trying.why.as_ref();
                let failed = failed.map_or(String::new(), |why| format!("; last failed: {why}"));
                waits.insert(
                    id.clone(),
                    format!(
                        "what this worker has of its disks may lack writes that are in the pool: they are recovered from there{failed}"
                    ),
                );
            }
            if !trying.is_due() {
                continue;
            }
            self.lost.proposed += 1;
            let attempt = format!(
                "{node}-{:x}-{}",
                self.shared.parts.cluster.agreed_reports().0,
                self.lost.proposed
            );
            tracing::warn!(%what, attempt, "it is recovered from this worker to this worker: the pool has every write of it that was answered, and what is here may lack some");
            let shared = Arc::clone(&self.shared);
            trying.task = Some(tokio::spawn(async move {
                let recovered = shared.parts.cluster.recover_here(&what, &attempt).await;
                let _ = shared.wake.send(());
                recovered
            }));
        }
    }

    /// Closes each disk that is lost and that this worker has now.
    fn close_lost(&mut self, agreed: &Arc<State>, waits: &mut BTreeMap<MachineId, String>) {
        let over: Vec<VolumeName> = self
            .lost
            .closing
            .iter()
            .filter(|(volume, (attempt, _))| !is_lost_by(agreed, volume, attempt))
            .map(|(volume, _)| volume.clone())
            .collect();
        for volume in over {
            self.lost.closing.remove(&volume);
            if let Some(id) = machine_with(agreed, &volume)
                && !agreed.lost.contains_key(&volume)
            {
                tracing::info!(%id, %volume, "a disk that was lost is closed here");
                lock(&self.shared.try_now).insert(id.clone());
            }
        }
        if agreed.lost.is_empty() {
            return;
        }
        self.shared.goes_on_with(agreed);
        let node = self.shared.node();
        let in_use = self.in_use(agreed);
        let heard = &self.shared.parts.link.heard;
        let (closes, says_so, waits_for_store, busy_with) = heard.read(|heard| {
            let mut busy: BTreeSet<VolumeName> =
                heard.warm.difference(&heard.dropped).cloned().collect();
            busy.extend(heard.released.keys().cloned());
            busy.extend(heard.held.iter().cloned());
            busy.extend(heard.followed.keys().cloned());
            (heard.closes_lost, heard.sized, heard.warms_wait(), busy)
        });
        if says_so && !closes && !std::mem::replace(&mut self.lost.cannot, true) {
            tracing::error!(disks = ?agreed.lost.keys(), "the storage server on this worker is of a build before and cannot close a lost disk: the machines that have one wait until it is a newer one");
        }
        for (volume, lost) in &agreed.lost {
            if agreed
                .volumes
                .get(volume)
                .and_then(|found| found.held.as_ref())
                != Some(&node)
            {
                continue;
            }
            let machine = machine_with(agreed, volume);
            let closing = self
                .lost
                .closing
                .entry(volume.clone())
                .or_insert_with(|| (lost.attempt.clone(), Trying::new()));
            if let Some(id) = machine
                && agreed.machines[id].on.as_ref() == Some(&node)
            {
                let by: BTreeSet<&str> = lost.layers.iter().map(|(_, by)| by.0.as_str()).collect();
                let by: Vec<&str> = by.into_iter().collect();
                let by = match by.is_empty() {
                    true => String::from("the worker it was on"),
                    false => by.join(" and "),
                };
                let failed = closing.1.why.as_ref();
                let failed = failed.map_or(String::new(), |why| format!("; last failed: {why}"));
                waits.entry(id.clone()).or_insert_with(|| {
                    format!(
                        "its disk {volume} is closed from what {by} left of it in the pool{failed}"
                    )
                });
            }
            if !closing.1.is_due() {
                continue;
            }
            let ready = closes
                && !waits_for_store
                && !busy_with.contains(volume)
                && !in_use.contains(volume)
                && self.shared.owed(volume).is_some_and(|owed| owed.is_empty())
                && machine.is_none_or(|id| !self.shared.is_coming(id))
                && heard
                    .unanswered(&|order| {
                        order.volume() == Some(volume) && !matches!(order, Order::CloseLost { .. })
                    })
                    .is_empty();
            let layers: BTreeSet<&LayerName> = lost.layers.iter().map(|(layer, _)| layer).collect();
            let running: Vec<&VolumeName> = self
                .lost
                .closing
                .iter()
                .filter(|(_, (_, trying))| trying.task.is_some())
                .map(|(volume, _)| volume)
                .collect();
            // Two disks may have lost a layer together: whoever closes it first
            // does so for both.
            let shares = running.iter().any(|other| {
                agreed.lost.get(*other).is_some_and(|other| {
                    other.layers.iter().any(|(layer, _)| layers.contains(layer))
                })
            });
            if !ready || shares || running.len() >= CLOSING_AT_ONCE {
                continue;
            }
            tracing::info!(%volume, attempt = lost.attempt, layers = lost.layers.len(), "a lost disk is closed from what was left of it in the pool");
            let shared = Arc::clone(&self.shared);
            let (of, attempt) = (volume.clone(), lost.attempt.clone());
            let at = lost.at.iter().cloned().map(LogAt::from).collect();
            let task = tokio::spawn(async move {
                let closed = shared.close(of, attempt, at).await;
                let _ = shared.wake.send(());
                closed
            });
            if let Some((_, trying)) = self.lost.closing.get_mut(volume) {
                trying.task = Some(task);
            }
        }
    }

    /// Has the storage server let go, as it is, of what it has of each volume
    /// that was recovered from this worker and that nothing here uses: those a
    /// machine's leaving does not reach.
    fn forget_lost(&mut self, agreed: &Arc<State>, fences: &[(LayerName, VolumeName)]) {
        let volumes: BTreeSet<&VolumeName> = fences.iter().map(|(_, volume)| volume).collect();
        self.lost
            .forgets
            .retain(|volume, _| volumes.contains(volume));
        if volumes.is_empty() {
            return;
        }
        let in_use = self.in_use(agreed);
        let heard = &self.shared.parts.link.heard;
        if !heard.read(|heard| heard.forgets_lost) {
            return;
        }
        for volume in volumes {
            let owed = heard.read(|heard| heard.owed(fences, volume));
            let Some(owed) = owed.filter(|owed| !owed.is_empty()) else {
                continue;
            };
            let ordered = !heard
                .unanswered(
                    &|order| matches!(order, Order::ForgetLost { volume: of, .. } if of == volume),
                )
                .is_empty();
            let lately = self.lost.forgets.get(volume);
            let lately = lately.is_some_and(|ordered| ordered.elapsed() < AGAIN);
            if in_use.contains(volume) || ordered || lately {
                continue;
            }
            self.lost.forgets.insert(volume.clone(), Instant::now());
            self.shared.parts.link.order(Order::ForgetLost {
                volume: volume.clone(),
                layers: owed,
            });
        }
    }

    /// Lets go of each disk that the cluster has as this worker's, that is not
    /// open here, and that no machine here needs: one closed here for a machine
    /// that runs elsewhere or not at all, and one whose letting go the cluster
    /// passed over because a layer of it was not whole yet. Nobody else may
    /// open it before.
    fn let_go_unneeded(&mut self, agreed: &Arc<State>) {
        let node = self.shared.node();
        let is_me = |on: &Option<NodeName>| on.as_ref() == Some(&node);
        let mut needed = self.in_use(agreed);
        needed.extend(
            agreed
                .machines
                .values()
                .filter(|machine| is_me(&machine.on) || is_me(&machine.moving))
                .flat_map(|machine| machine.disks.iter().map(|disk| disk.volume.clone())),
        );
        needed.extend(
            lock(&self.shared.held)
                .0
                .values()
                .flat_map(|held| held.volumes.iter().cloned()),
        );
        needed.extend(lock(&self.shared.coming_disks).keys().cloned());
        needed.extend(lock(&self.making).keys().cloned());
        let heard = &self.shared.parts.link.heard;
        let (known, warm) = heard.read(|heard| {
            let known = heard.server_holds.is_some() && !heard.warms_wait();
            (known, heard.warm.clone())
        });
        let unneeded: Vec<(VolumeName, bool)> = agreed
            .volumes
            .iter()
            .filter(|(volume, found)| {
                is_me(&found.held)
                    && !agreed.lost.contains_key(*volume)
                    && !agreed.making.contains_key(*volume)
                    && !needed.contains(*volume)
                    && !warm.contains(*volume)
            })
            .map(|(volume, found)| (volume.clone(), found.live.is_some()))
            .collect();
        self.lost
            .let_go
            .retain(|volume, _| unneeded.iter().any(|(of, _)| of == volume));
        if !known {
            return;
        }
        for (volume, has_live) in unneeded {
            let lately = self.lost.let_go.get(&volume);
            let lately = lately.is_some_and(|ordered| ordered.elapsed() < LET_GO_EVERY);
            let ordered = !heard
                .unanswered(&|order| order.volume() == Some(&volume))
                .is_empty();
            if lately || ordered {
                continue;
            }
            // One without a live layer, as a point's, is never open anywhere:
            // there is nothing of it to order.
            let order = match has_live {
                true => match self.shared.letting_go(&volume, false) {
                    LettingGo::By(order) => Some(order),
                    _ => continue,
                },
                false => None,
            };
            tracing::info!(%volume, "the cluster has a disk as this worker's that is not open here and no machine here needs: it is let go of");
            self.lost.let_go.insert(volume.clone(), Instant::now());
            match order {
                Some(order) => self.shared.parts.link.order(order),
                None => self.shared.parts.cluster.register(Change::Dropped {
                    volumes: vec![volume],
                    by: node.clone(),
                }),
            }
        }
    }

    /// Says to the cluster of each layer this worker lost that no write of it
    /// is on its way any more, once that is so: its storage server let go of
    /// the volume, writes nothing of it, and has had the same connections for
    /// longer than a write on a broken one can last. Asked anew at each tick,
    /// and said again while the cluster still keeps the places: it passes over
    /// a layer that is not closed yet. Places this worker still has of a layer
    /// that is whole, from a closing that failed, are given back the same way.
    fn lift_fences(&mut self, agreed: &Arc<State>, fences: &[(LayerName, VolumeName)]) {
        if self
            .lost
            .lifting
            .as_ref()
            .is_some_and(|lifting| !lifting.is_finished())
        {
            return;
        }
        self.lost.lifting = None;
        self.look_for_left_over(agreed, fences);
        let cluster = &self.shared.parts.cluster;
        let heard = &self.shared.parts.link.heard;
        let mut due: BTreeSet<LayerName> = BTreeSet::new();
        let mut not_yet: BTreeSet<LayerName> = BTreeSet::new();
        for (layer, volume) in fences {
            let forgotten = heard
                .read(|heard| heard.owed(fences, volume))
                .is_some_and(|owed| owed.is_empty());
            let needed = agreed.closes(layer) || agreed.is_yet_to_be_read(layer);
            let granting = cluster.is_granting(&AnyLayer::Disk(layer.clone()));
            match forgotten && !needed && !granting {
                true => due.insert(layer.clone()),
                false => not_yet.insert(layer.clone()),
            };
        }
        let due: BTreeSet<LayerName> = due.difference(&not_yet).cloned().collect();
        let left_over = self.lost.left_over.clone();
        let (said, answers) = heard.read(|heard| (heard.quiet.clone(), heard.forgets_lost));
        if let Some(said) = said {
            match said.unchanged_for {
                Some(unchanged) if unchanged >= QUIET_FOR => {
                    let is_quiet = |layer: &&LayerName| {
                        said.layers.contains(*layer) && !said.writing.contains(*layer)
                    };
                    let lifts: Vec<LayerName> = due.iter().filter(is_quiet).cloned().collect();
                    let gives: Vec<LayerName> =
                        left_over.iter().filter(is_quiet).cloned().collect();
                    if !lifts.is_empty() || !gives.is_empty() {
                        self.lost.lifting = Some(self.lift(lifts, gives));
                        return;
                    }
                }
                Some(_) => {}
                None => {
                    let lately = self.lost.cannot_tell;
                    if lately.is_none_or(|said| said.elapsed() >= CANNOT_TELL_EVERY) {
                        self.lost.cannot_tell = Some(Instant::now());
                        tracing::warn!(layers = ?due, "the pool cannot tell how long its connections are the same: the places of what was recovered from this worker stay its own until it is taken out of the cluster");
                    }
                }
            }
        }
        let asks: BTreeSet<LayerName> = due.union(&left_over).cloned().collect();
        if answers && !asks.is_empty() {
            self.shared.parts.link.order(Order::Quiet(asks));
        }
    }

    /// Has the cluster agree that no write of `lifts` is on its way, and gives
    /// back this worker's places of `gives`.
    fn lift(&self, lifts: Vec<LayerName>, gives: Vec<LayerName>) -> JoinHandle<()> {
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            let cluster = shared.parts.cluster.as_ref();
            if !lifts.is_empty() {
                tracing::info!(layers = ?lifts, "no write of what was recovered from this worker is on its way to the pool any more: the cluster is told");
                let word = Change::WritesNoMore {
                    layers: lifts,
                    by: shared.node(),
                };
                if let Err(why) = cluster.decide(word).await {
                    tracing::warn!(
                        "that no write is on its way was not taken, and is said again: {why}"
                    );
                }
            }
            for layer in gives {
                let layer = AnyLayer::Disk(layer);
                give_back_held(cluster, &layer, "a closing of a lost disk that failed").await;
            }
            let _ = shared.wake.send(());
        })
    }

    /// Looks, now and then, for whole layers this worker still has places of
    /// that it did not lose: seen at two looks, nothing is about to seal them
    /// or give them back.
    fn look_for_left_over(&mut self, agreed: &Arc<State>, fences: &[(LayerName, VolumeName)]) {
        let node = self.shared.node();
        let lately = self.lost.looked;
        if lately.is_some_and(|looked| looked.elapsed() < LEFT_OVER_EVERY) {
            return;
        }
        self.lost.looked = Some(Instant::now());
        let held: BTreeSet<LayerName> = agreed
            .layers
            .iter()
            .filter(|(name, layer)| {
                layer.is_whole()
                    && layer.segments.iter().any(|placed| placed.by == node)
                    && !fences.iter().any(|(fenced, _)| fenced == *name)
            })
            .map(|(name, _)| name.clone())
            .collect();
        self.lost.left_over = held.intersection(&self.lost.held_whole).cloned().collect();
        self.lost.held_whole = held;
    }

    /// Has every flush of each protected machine's disks here wait for the
    /// pool, and those of every other not, and tells the cluster once it is so.
    /// Ordered on each conversation with the storage server anew: how it had a
    /// disk before is not asked, and it answers at once when nothing changes.
    fn have_flushes_wait(&mut self, agreed: &Arc<State>) {
        let link = &self.shared.parts.link;
        let (can, warm, ordered) = link.heard.read(|heard| {
            (
                heard.flushes_wait,
                heard.warm.clone(),
                heard.flushes.clone(),
            )
        });
        if !can {
            return;
        }
        let node = self.shared.node();
        let mut asked = false;
        let mut said = Vec::new();
        for (id, slot) in &self.slots {
            let Some(machine) = agreed
                .machines
                .get(id)
                .filter(|machine| machine.on.as_ref() == Some(&node))
            else {
                continue;
            };
            if slot.busy.is_some() || slot.seen.is_none() || self.left.contains(id) {
                continue;
            }
            let protection = agreed.protection.get(id);
            let (wait, wish) = protection.map_or((false, 0), |protection| (true, protection.wish));
            let mut all = true;
            for volume in machine.disks.iter().map(|disk| &disk.volume) {
                let held = agreed
                    .volumes
                    .get(volume)
                    .is_some_and(|found| found.held.as_ref() == Some(&node));
                if !held || !warm.contains(volume) {
                    all = false;
                    continue;
                }
                match ordered.get(volume) {
                    Some(ordered) if (ordered.wait, ordered.wish) == (wait, wish) => {
                        all &= ordered.answered == Some(wait);
                    }
                    _ => {
                        all = false;
                        asked = true;
                        link.order_flushes(volume, wait, wish);
                    }
                }
            }
            if protection.is_some_and(|protection| !protection.safe) && all {
                said.push((id.clone(), wish));
            }
        }
        self.lost
            .flushes_said
            .retain(|id, _| agreed.protection.contains_key(id));
        for (id, wish) in said {
            let before = self.lost.flushes_said.get(&id);
            if before.is_some_and(|(of, at)| *of == wish && at.elapsed() < AGAIN) {
                continue;
            }
            tracing::info!(%id, wish, "every flush of the machine's disks waits for the pool: the cluster is told");
            self.lost
                .flushes_said
                .insert(id.clone(), (wish, Instant::now()));
            self.shared
                .parts
                .cluster
                .register(Change::FlushesWait { machine: id, wish });
        }
        if asked {
            self.wake_once_flushes_wait();
        }
    }

    /// Looks again once the storage server has answered every order about
    /// flushes, and not only at the next tick.
    fn wake_once_flushes_wait(&mut self) {
        if let Some(waiting) = self.lost.flushes.take() {
            waiting.abort();
        }
        let shared = Arc::clone(&self.shared);
        self.lost.flushes = Some(tokio::spawn(async move {
            let mut changes = shared.parts.link.heard.changes();
            loop {
                changes.mark_unchanged();
                let all = shared.parts.link.heard.read(|heard| {
                    heard
                        .flushes
                        .values()
                        .all(|ordered| ordered.answered.is_some())
                });
                if all || changes.changed().await.is_err() {
                    break;
                }
            }
            let _ = shared.wake.send(());
        }));
    }
}
