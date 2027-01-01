//! The cuts of a machine that its standby goes on with (level continue), on
//! both workers.
//!
//! On the worker the machine runs on, one task for each such standby. It has
//! the other worker make the machine ready as for a live move, sends it all of
//! the machine's memory while the machine runs, and then cuts the machine again
//! and again: the machine stands still while its vmm tells its state, the
//! storage server how far the logs of its disks go, and the host module the
//! pages written since the last cut, which are copied. The machine goes on, and
//! all of that is sent, with the connections that are new (`connected`). What
//! the machine sent before the cut leaves once the standby has it and the pool
//! has the disks up to there.
//!
//! On the standby, a cut is kept apart until it is whole. Then it is laid over
//! the last one, unless the standby has begun to take the machine over: which cut
//! it goes on from was fixed then.
//!
//! A cut that fails leaves its pages to the next one. When none succeeds for a
//! while, the standby is ended by agreement: the machine goes on without one, and
//! gets another with all of its memory sent anew. While it is the machine's own
//! disks that wait for the pool, that would help nobody, and takes much longer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use virtax_pair::Pair;

use super::{
    ASKING, Arc, CHUNK_BOUND, Cluster, EXPECTING, Expected, NO_ASSETS, Processes, Saved, Shared,
    Worker, blocking, connected, fresh, lacking, laying, lock, memory_name, module_calls, straight,
    unsure_whole, vmm,
};
use crate::link::{DisksCut, LogAt, Order};
use crate::names::{LayerName, MachineId, VolumeName};
use crate::proto as wire;
use crate::standby::{self, Standbys};
use crate::state::{Continues, Disk, Machine, Shape, State};

/// The rounds of the first copy end once this little is left to send with the
/// first cut, or after so many.
const LEFT_AT_MOST: u64 = 16 << 20;
const MOST_ROUNDS: u32 = 8;
/// What is left then takes no longer than this to send, at the pace of the best
/// of these rounds. A machine of which more is left changes its memory faster
/// than it goes over: each of its cuts would be larger than the one before, and
/// what it sends would wait for one that never ends.
const LEFT_TAKES_AT_MOST: Duration = Duration::from_secs(2);
/// How long the first cut waits for the other worker to have built the vmm
/// ahead. It may be that it never does: then the machine is taken from its last
/// cut by another vmm.
const BUILT_WITHIN: Duration = Duration::from_secs(10);
const BUILT_LOOKED_AT: Duration = Duration::from_millis(100);
/// How long a vmm and a storage server may take to answer while the machine
/// stands still for them. The vmm lets it go on by itself after a while more.
const ANSWERS_WITHIN: Duration = Duration::from_secs(1);
/// How long no cut may succeed before the standby is given up: nothing of what
/// the machine sends leaves meanwhile.
const GIVEN_UP_AFTER: Duration = Duration::from_secs(2);
/// The same while it is the machine's own disks that wait, for the pool or for
/// room in it: without a standby they would wait as long. It is longer than a
/// standby takes to find that this worker alone has lost the pool, and to take
/// the machine over for that.
const WAITS_AT_MOST: Duration = Duration::from_secs(40);
/// How long a standby has, once it was asked to go on with a machine whose vmm
/// ended, before the machine starts from its disks where it was.
///
/// Until then this worker does not ask for its end, which may be agreed first:
/// what the machine had in its memory would be gone. It is longer than the
/// control nodes take to agree on another one that leads.
const HANDED_FOR: Duration = Duration::from_secs(10);
/// How long it is asked while it does not answer. Every question makes a new
/// connection, whose first packet may be lost.
const ASKED_FOR: Duration = Duration::from_secs(3);
const ASKED_AGAIN_AFTER: Duration = Duration::from_millis(200);
/// The same where this server lost its power, and only the standby has what the
/// machine had in its memory: as long as that one says that it goes on with it,
/// it waits for the cluster alone. That may take a while, as the leading control
/// node may have been on this server too.
const LEFT_FOR: Duration = Duration::from_secs(60);
/// How long the standby may be out of reach then, from its last word on. It may
/// be off as well.
const REACHED_WITHIN: Duration = Duration::from_secs(15);
/// How long this worker may take to hear that the cluster counts on a standby.
/// One that it does not count on takes nothing over, whatever it says.
const COUNTED_WITHIN: Duration = Duration::from_secs(5);
const ASKED_TO_GO_ON_EVERY: Duration = Duration::from_secs(1);
/// Between two cuts the machine runs for as long as it stood still for the last
/// one, and for a time between these two. After that the next cut begins once
/// something that the machine sent waits for it, and its processors are at rest.
const RUNS_AT_LEAST: Duration = Duration::from_millis(1);
const RUNS_AT_MOST: Duration = Duration::from_millis(100);
/// While nothing waits a machine is cut less often: after this long at first, and
/// then each time after twice as long as the time before, up to the most here.
/// Nobody is told of what it does meanwhile, so nobody can tell how far it goes
/// back, and its worker has the time for others.
const QUIET_FOR: Duration = Duration::from_secs(1);
const QUIET_AT_MOST: Duration = Duration::from_secs(4);
/// That is so if it stands still for no more than one part in so many. If it is
/// more, much may be to copy each time, and the next answer would wait for all
/// that was written since the last cut: then the time stays as it is. It is never
/// made less for that. A worker with too much to do has its machines stand still
/// for longer too, and more cuts would leave it even less time.
const QUIET_PARTS: u32 = 20;
/// How long the processors may take to come to rest once something waits: this
/// many times as long as the machine stood still for the last cut, and a time
/// between these two. A machine that is always busy pays with that for each of its
/// answers. But it may be the cuts that keep it busy: after each it pays anew for
/// every page it writes. Where a cut takes long that does too, and a machine that
/// is cut before it is done with it never gets anywhere.
const RESTS_FOR: u32 = 40;
const RESTS_AT_LEAST: Duration = Duration::from_millis(100);
const RESTS_AT_MOST: Duration = Duration::from_secs(1);
/// How long after a cut that failed the next one is tried.
const TRIES_AGAIN_AFTER: Duration = Duration::from_millis(25);
/// How often what the cuts of a machine cost is written to the log.
const TOLD_EVERY: Duration = Duration::from_secs(60);

/// The numbers of the orders for cuts: each is used once.
static ORDERED: AtomicU64 = AtomicU64::new(1);

/// The machines here that have such a standby.
#[derive(Default)]
pub(super) struct Cuts {
    has_looked: bool,
    /// The standbys there were already when this program looked first: the
    /// program before it may have asked for pages that it never sent.
    found: BTreeSet<(MachineId, u64)>,
    tasks: BTreeMap<MachineId, Cutting>,
}

struct Cutting {
    pair: Pair,
    /// Nothing of the machine is here: it is not cut, and its standby is to go
    /// on with it.
    is_left: bool,
    stops: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Cutting {
    fn drop(&mut self) {
        self.stops.cancel();
    }
}

impl<C: Cluster, P: Processes> Worker<C, P> {
    /// The machines that ran here before this program started, and of which only
    /// their standby has the memory now. That one goes on with them, or is ended
    /// first: until then they do not start here, and nothing is done to their
    /// disks.
    pub(super) fn left_to_standbys(&self, state: &State) -> Vec<MachineId> {
        let is_gone = |id: &MachineId| {
            let slot = self.slots.get(id);
            slot.is_none_or(|slot| slot.running.is_none())
        };
        let found = self.cuts.found.iter();
        found
            .filter(|(id, generation)| {
                let its = state.continues.get(id);
                its.is_some_and(|its| its.generation == *generation) && is_gone(id)
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Begins to cut each machine here that has a new standby to go on with it,
    /// and ends it for every one that has it no more.
    pub(super) fn keep_cuts(&mut self) {
        let shared = &self.shared;
        shared.forget_uncuts(|id| self.slots.contains_key(id));
        let Some(standbys) = shared.parts.cluster.standbys() else {
            return;
        };
        let state = shared.parts.cluster.agreed();
        let node = shared.node();
        let cuts = &mut self.cuts;
        let is_here = |id: &MachineId, generation: u64| {
            state
                .continues
                .get(id)
                .is_some_and(|its| its.from == node && its.generation == generation)
        };
        let ended = |id: &MachineId, cutting: &mut Cutting| !is_here(id, cutting.pair.generation);
        for (id, _) in cuts.tasks.extract_if(.., ended) {
            // Its vmm may have ended before, and it was not to start from its
            // disks while the standby might go on with it.
            if let Some(slot) = self.slots.get_mut(&id)
                && slot.running.as_ref().is_none_or(|running| running.is_lost)
            {
                slot.failing = None;
            }
        }
        cuts.found
            .retain(|(id, generation)| is_here(id, *generation));
        let is_first = !std::mem::replace(&mut cuts.has_looked, true);
        for (id, its) in &state.continues {
            if its.from != node {
                continue;
            }
            if let Some(cutting) = cuts.tasks.get(id) {
                // It has said so itself, or it panicked. Nobody cuts the machine
                // any more, and nothing of it leaves until its standby is ended.
                if cutting.task.is_finished() {
                    standbys.gives_up(id, cutting.pair);
                }
                continue;
            }
            let named = (id.clone(), its.generation);
            let is_new = is_first && cuts.found.insert(named.clone());
            let is_found = cuts.found.contains(&named);
            let runs_here = self
                .slots
                .get(id)
                .is_some_and(|slot| slot.running.is_some());
            if is_found && runs_here {
                if is_new {
                    tracing::info!(%id, generation = its.generation, "the machine's standby is from before this program started, and may lack pages: it is ended, and the machine gets another");
                }
                standbys.gives_up(id, its.pair());
                continue;
            }
            // A vmm that does not say yet what it holds may hold this one.
            if is_found && !self.unanswered.is_empty() {
                continue;
            }
            let stops = CancellationToken::new();
            let (shared, stopped) = (Arc::clone(shared), stops.clone());
            let task = if is_found {
                tokio::spawn(shared.is_left(id.clone(), its.clone(), stopped))
            } else {
                tokio::spawn(shared.cuts_while_agreed(id.clone(), its.clone(), stopped))
            };
            let cutting = Cutting {
                pair: its.pair(),
                is_left: is_found,
                stops,
                task,
            };
            cuts.tasks.insert(id.clone(), cutting);
        }
    }

    /// Ends all of it as this program stops. The cluster is asked to end the
    /// standbys, as far as there is time for that: a machine that nobody cuts is
    /// mute. Where there is not, its standby takes it over once this program is
    /// gone for a while, and a program that starts again sooner ends it.
    pub(super) fn end_cuts(&mut self) {
        if let Some(standbys) = self.shared.parts.cluster.standbys() {
            for (id, cutting) in &self.cuts.tasks {
                if !cutting.is_left {
                    standbys.gives_up(id, cutting.pair);
                }
            }
        }
        self.cuts.tasks.clear();
    }
}

/// Why a cut did not come to be the last one its standby has.
enum Uncut {
    /// The next one can carry what this one did.
    Void(anyhow::Error),
    /// The same, and what it lacked was the machine's disks: they are at rest
    /// only once the pool has answered all that they were asked.
    Waits(anyhow::Error),
    /// None can: what was written is not known any more.
    Never(anyhow::Error),
}

fn void(why: impl Into<anyhow::Error>) -> Uncut {
    Uncut::Void(why.into())
}

/// One order for a cut, forgotten when this is let go.
struct Ordered<C, P> {
    shared: Arc<Shared<C, P>>,
    number: u64,
}

impl<C: Cluster, P: Processes> Ordered<C, P> {
    fn new(shared: &Arc<Shared<C, P>>, pair: Pair, volumes: Vec<VolumeName>) -> Self {
        let number = ORDERED.fetch_add(1, Ordering::Relaxed);
        let link = &shared.parts.link;
        link.heard.cut_asked(number);
        link.order(Order::Cut {
            number,
            generation: pair.generation,
            volumes,
        });
        let shared = Arc::clone(shared);
        Self { shared, number }
    }

    /// The storage server's word about it, once `is_it` holds of that.
    async fn says(&self, is_it: impl Fn(&DisksCut) -> bool) -> anyhow::Result<DisksCut> {
        let heard = &self.shared.parts.link.heard;
        let mut changes = heard.changes();
        loop {
            changes.mark_unchanged();
            match heard.read(|heard| heard.cuts.get(&self.number).cloned()) {
                Some(Some(cut)) if is_it(&cut) => return Ok(cut),
                Some(_) => {}
                None => bail!("the storage server started again"),
            }
            changes.changed().await?;
        }
    }
}

impl<C, P> Drop for Ordered<C, P> {
    fn drop(&mut self) {
        self.shared.parts.link.heard.cut_over(self.number);
    }
}

/// The steps of a cut, each named for what is done once it is over: the machine
/// stands still and its state is taken, the module has named the pages written
/// and the storage server how far the disks go, the pages are copied, the
/// machine runs again, all is on its way to the standby, the pool has the disks
/// up to the cut, and the standby goes on from it if it has to.
#[derive(Clone, Copy)]
enum Step {
    Taken,
    Named,
    Copied,
    WentOn,
    Sent,
    Kept,
    Held,
}

const STEPS: usize = Step::Held as usize + 1;

/// What the cuts of a machine cost since that was last told.
#[derive(Default)]
struct Cost {
    cuts: u32,
    failed: u32,
    waited: u32,
    rested: u32,
    bytes: u64,
    stood: Vec<Duration>,
    held: Vec<Duration>,
    /// How long after it began each step of a cut was over.
    steps: [Vec<Duration>; STEPS],
    began: Option<Instant>,
}

impl Cost {
    fn is_over(&mut self, step: Step) {
        let took = self.began.map_or(Duration::ZERO, |began| began.elapsed());
        self.steps[step as usize].push(took);
    }

    fn tells(&mut self, id: &MachineId) {
        let median = |times: &mut Vec<Duration>| {
            times.sort_unstable();
            times.get(times.len() / 2).copied().unwrap_or_default()
        };
        tracing::info!(
            %id,
            cuts = self.cuts,
            failed = self.failed,
            waited = self.waited,
            rested = self.rested,
            bytes = self.bytes,
            stood_us = median(&mut self.stood).as_micros(),
            stood_most_us = self.stood.last().map_or(0, Duration::as_micros),
            held_us = median(&mut self.held).as_micros(),
            held_most_us = self.held.last().map_or(0, Duration::as_micros),
            steps_us = ?self.steps.each_mut().map(|times| median(times).as_micros()),
            "the machine is cut for its standby"
        );
        *self = Self::default();
    }
}

/// One machine and its standby, once the standby has all of its memory but
/// what `left` names.
struct Cutter<'s, C, P> {
    shared: &'s Arc<Shared<C, P>>,
    id: &'s MachineId,
    pair: Pair,
    orders: crate::vmm::Orders,
    peer: crate::peers::Client,
    /// How the other worker knows what is sent as part of this.
    attempt: String,
    disks: Vec<VolumeName>,
    /// Where it is reached, and the connections to it that the standby knows.
    addresses: Vec<std::net::Ipv4Addr>,
    connected: connected::Connected,
    /// What this worker's network said when it was last asked for them.
    asked: Option<u64>,
    regions: Vec<module_calls::Placed>,
    reader: module_calls::Reader,
    number: u64,
    /// What was written and is in no cut that the standby has.
    left: Vec<straight::Run>,
    /// What the standby has of the pages sent last.
    known: lacking::Known,
    /// How long the machine stood still for the last cut, and when it ran again.
    stood: Duration,
    went_on: Instant,
    /// Whether something waited for that cut, and how long it would have been
    /// left alone if nothing had.
    waited: bool,
    quiet: Duration,
    cost: Cost,
}

impl<C, P> Drop for Cutter<'_, C, P> {
    fn drop(&mut self) {
        if self.cost.cuts > 0 {
            self.cost.tells(self.id);
        }
    }
}

/// Whether a standby goes on with a machine that is no more where it ran.
enum GoesOn {
    Yes,
    No(String),
    /// It does not say.
    Silent(String),
}

/// A cut that the machine went on after.
struct Taken {
    state: Vec<u8>,
    disks: Vec<(VolumeName, LogAt)>,
    /// The pages written since the last cut, each piece with where it lies.
    pages: Vec<(u64, bytes::Bytes)>,
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// What cuts of machine `id` are taken under, and all else that is done to
    /// it.
    pub(super) fn uncut(&self, id: &MachineId) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(lock(&self.uncuts).entry(id.clone()).or_default())
    }

    fn forget_uncuts(&self, is_here: impl Fn(&MachineId) -> bool) {
        lock(&self.uncuts).retain(|id, uncut| is_here(id) || Arc::strong_count(uncut) > 1);
        lock(&self.handed).retain(|id, _| is_here(id));
    }

    /// Asks the standby of `id`, whose vmm ended here, to go on with it now, and
    /// says whether that one will, for as long as it has time to. Which of the
    /// two goes on is agreed by the cluster, whatever this one hears.
    ///
    /// It counts as asked before it has answered: it goes on from the moment in
    /// which it hears this, and its answer may be late or lost. Nothing here asks
    /// for its end meanwhile.
    pub(super) async fn hands_over(&self, id: &MachineId, its: &Continues) -> bool {
        let pair = its.pair();
        let asked = lock(&self.handed).get(id).copied();
        if let Some((_, since)) = asked.filter(|(standby, _)| *standby == pair) {
            return since.elapsed() < HANDED_FOR;
        }
        let is_left = || lock(&self.handed).insert(id.clone(), (pair, Instant::now()));
        is_left();
        let standbys = self.parts.cluster.standbys();
        if let Some(standbys) = standbys {
            standbys.is_left_to(id, pair);
        }
        let began = Instant::now();
        let why = loop {
            match self.asks_to_go_on(id, its).await {
                GoesOn::Yes => {
                    tracing::warn!(%id, generation = pair.generation, on = %its.on, "the machine's vmm ended: its standby goes on with it from its last cut");
                    is_left();
                    return true;
                }
                GoesOn::No(why) => break why,
                GoesOn::Silent(why) if began.elapsed() >= ASKED_FOR => break why,
                GoesOn::Silent(_) => {}
            }
            // It has the machine by now, or is none of it any more.
            if standbys.is_some_and(|standbys| !standbys.is_agreed(id, pair)) {
                return true;
            }
            tokio::time::sleep(ASKED_AGAIN_AFTER).await;
        };
        tracing::warn!(%id, generation = pair.generation, on = %its.on, "the machine's vmm ended, and its standby does not go on with it: {why}");
        lock(&self.handed).remove(id);
        false
    }

    /// Whether the standby `pair` of `id`, whose vmm ended here, still has time to
    /// go on with it.
    fn is_handed(&self, id: &MachineId, pair: Pair) -> bool {
        let handed = lock(&self.handed);
        let asked = handed.get(id).filter(|(standby, _)| *standby == pair);
        asked.is_some_and(|(_, since)| since.elapsed() < HANDED_FOR)
    }

    async fn asks_to_go_on(&self, id: &MachineId, its: &Continues) -> GoesOn {
        let Some(mut peer) = self.parts.cluster.peer(&its.on) else {
            return GoesOn::Silent(format!("{} is not known here", its.on));
        };
        let goes_on = peer.go_on(wire::GoOnRequest {
            machine: id.0.clone(),
            standby: Some(its.pair().into()),
        });
        match tokio::time::timeout(ANSWERS_WITHIN, goes_on).await {
            Ok(Ok(_)) => GoesOn::Yes,
            // Its own word, and nothing that the connection came to.
            Ok(Err(status)) if status.code() == tonic::Code::FailedPrecondition => {
                GoesOn::No(status.message().to_owned())
            }
            Ok(Err(status)) => GoesOn::Silent(status.message().to_owned()),
            Err(_) => GoesOn::Silent(format!("no answer within {ANSWERS_WITHIN:?}")),
        }
    }

    /// Leaves machine `id`, of which nothing was here when this program started,
    /// to its standby from before, and ends once that one is to be given up: it
    /// says that it does not go on with it, or cannot be reached, or the cluster
    /// does not agree for long. This server lost its power then, or all that ran
    /// the machine here ended at once, and what it had in its memory is nowhere
    /// but there.
    async fn is_left(self: Arc<Self>, id: MachineId, its: Continues, stops: CancellationToken) {
        let (began, generation) = (Instant::now(), its.pair().generation);
        let counts = || {
            let standbys = self.parts.cluster.standbys();
            standbys.is_some_and(|standbys| standbys.may_take_over(&id, its.pair()))
        };
        let (mut is_said, mut reached) = (false, began);
        loop {
            let goes_on = tokio::select! {
                () = stops.cancelled() => return,
                goes_on = self.asks_to_go_on(&id, &its) => goes_on,
            };
            if matches!(goes_on, GoesOn::Yes) {
                reached = Instant::now();
            }
            let since = match goes_on {
                GoesOn::Silent(_) => reached,
                _ => began,
            };
            let (why, at_most) = match goes_on {
                GoesOn::Yes if !counts() => (
                    String::from("the cluster did not know yet that the machine waits for it"),
                    COUNTED_WITHIN,
                ),
                GoesOn::Yes => {
                    if !std::mem::replace(&mut is_said, true) {
                        tracing::warn!(%id, generation, on = %its.on, "nothing of the machine is here since this program started: its standby goes on with it from its last cut");
                    }
                    (String::from("the cluster did not agree to it"), LEFT_FOR)
                }
                GoesOn::Silent(why) => (why, REACHED_WITHIN),
                GoesOn::No(why) => (why, Duration::ZERO),
            };
            if since.elapsed() >= at_most {
                tracing::warn!(%id, generation, on = %its.on, "nothing of the machine is here since this program started, and its standby does not go on with it: that one is ended, and the machine starts from its disks: {why}");
                return;
            }
            tokio::select! {
                () = stops.cancelled() => return,
                () = tokio::time::sleep(ASKED_TO_GO_ON_EVERY) => {}
            }
        }
    }

    async fn cuts_while_agreed(
        self: Arc<Self>,
        id: MachineId,
        its: Continues,
        stops: CancellationToken,
    ) {
        let Some(standbys) = self.parts.cluster.standbys().cloned() else {
            return;
        };
        let pair = its.pair();
        tracing::info!(%id, generation = pair.generation, on = %its.on, "the machine's standby is to go on with it: it gets the machine's memory");
        let failed = tokio::select! {
            () = stops.cancelled() => None,
            ended = self.cuts(&id, &its, &standbys) => ended.err(),
        };
        // Most likely its vmm ended, and then the standby has its time first.
        while failed.is_some() && standbys.is_agreed(&id, pair) && self.is_handed(&id, pair) {
            tokio::select! {
                () = stops.cancelled() => return,
                () = tokio::time::sleep(BUILT_LOOKED_AT) => {}
            }
        }
        if let Some(why) = failed.filter(|_| standbys.is_agreed(&id, pair)) {
            tracing::warn!(%id, generation = pair.generation, on = %its.on, "the machine's standby is given up, and the machine goes on without one: {why:#}");
            standbys.gives_up(&id, pair);
        }
    }

    /// Cuts the machine for as long as its standby is agreed, and says why it
    /// cannot any more.
    async fn cuts(
        self: &Arc<Self>,
        id: &MachineId,
        its: &Continues,
        standbys: &Standbys,
    ) -> anyhow::Result<()> {
        let mut cutter = self.copied(id, its).await?;
        // When a cut was the last one that the standby has, and when it was not
        // the standby that kept one from it.
        let (mut held, mut waited) = (Instant::now(), Instant::now());
        let mut told = Instant::now();
        while standbys.is_agreed(id, cutter.pair) {
            let again = match cutter.cut().await {
                Ok(()) => {
                    if cutter.number == 1 {
                        cutter.cost.tells(id);
                    }
                    None
                }
                Err(Uncut::Void(why)) if waited.elapsed() < GIVEN_UP_AFTER => {
                    cutter.cost.failed += 1;
                    tracing::info!(%id, number = cutter.number, "a cut of the machine failed, and the next one carries what it did: {why:#}");
                    Some(TRIES_AGAIN_AFTER)
                }
                Err(Uncut::Waits(why)) if held.elapsed() < WAITS_AT_MOST => {
                    if cutter.cost.waited == 0 {
                        tracing::warn!(%id, number = cutter.number, "the machine's disks wait, and so does all that it sends: {why:#}");
                    }
                    cutter.cost.waited += 1;
                    waited = Instant::now();
                    Some(RUNS_AT_MOST)
                }
                Err(Uncut::Void(why) | Uncut::Waits(why) | Uncut::Never(why)) => return Err(why),
            };
            if told.elapsed() >= TOLD_EVERY {
                told = Instant::now();
                cutter.cost.tells(id);
                // No packet of them passes the standby, so its own newer ones
                // push them out of its kernel's table: it is told of all again.
                cutter.connected.clear();
                cutter.asked = None;
            }
            match again {
                Some(after) => tokio::time::sleep(after).await,
                None => {
                    cutter.runs().await;
                    // Nothing waited until now.
                    (held, waited) = (Instant::now(), Instant::now());
                }
            }
        }
        Ok(())
    }

    /// Has the standby make the machine ready, and sends it all of the machine's
    /// memory while the machine runs.
    async fn copied<'s>(
        self: &'s Arc<Self>,
        id: &'s MachineId,
        its: &Continues,
    ) -> anyhow::Result<Cutter<'s, C, P>> {
        let pair = its.pair();
        let (to, began) = (&its.on, Instant::now());
        let socket = loop {
            let sockets = self.parts.sockets.read();
            let socket = sockets
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(id)
                .cloned();
            match socket {
                Some(socket) => break socket,
                None if began.elapsed() < EXPECTING => {
                    tokio::time::sleep(BUILT_LOOKED_AT).await;
                }
                None => bail!("no vmm here has it"),
            }
        };
        if !self.parts.link.heard.read(|heard| heard.takes_cuts) {
            bail!("the storage server here is of a build before, and takes no orders for cuts");
        }
        let mut orders = crate::vmm::connect(&socket).await?;
        self.has_no_machines(id, pair, &mut orders).await;
        let began = Instant::now();
        let built = as_built(&mut orders).await;
        let shows = match built.as_ref().and_then(|built| built.assets.as_ref()) {
            Some(_) => self.shows_assets(&mut orders).await?,
            None => None,
        };
        let peer = self.parts.cluster.peer(to);
        let mut peer = peer.ok_or_else(|| anyhow!("no client reaches {to}"))?;
        let attempt = fresh(&id.0);
        let expects = peer.expect(wire::ExpectRequest {
            machine: id.0.clone(),
            from: self.node().0,
            built,
            attempt: attempt.clone(),
            assets: shows.is_some(),
            position: self.parts.cluster.position(),
            regions: Vec::new(),
            standby: Some(pair.into()),
        });
        let expects = tokio::time::timeout(EXPECTING, expects)
            .await
            .map_err(|_| anyhow!("{to} did not say in time that it is ready for the machine"))?
            .map_err(|status| {
                let why = super::cannot_run_there(&status);
                let why = why.unwrap_or_else(|| status.message().to_owned());
                anyhow!("{to} does not take the machine: {why}")
            })?
            .into_inner();

        let state = self.parts.cluster.state();
        let machine = state.machines.get(id);
        let machine = machine.ok_or_else(|| anyhow!("the cluster does not know the machine"))?;
        let disks = machine.disks.iter().map(|disk| disk.volume.clone());
        let disks = disks.collect::<Vec<_>>();
        let addresses = connected::addresses(&self.nets_of(id, machine));
        let memory = &self.parts.memory;
        let uncut = self.uncut(id);
        let (regions, over, mut left) = {
            let _uncut = uncut.lock().await;
            let held = lock(&self.held).0.get(id).cloned();
            let held = held.ok_or_else(|| anyhow!("it has no memory on this worker"))?;
            let regions = placed(&held.regions);
            // From here on what is written is told, however it is read.
            module_calls::written(memory, regions.clone()).await?;
            let mut over = Vec::new();
            let mut layers = Vec::new();
            for region in &held.regions {
                layers.push((region.own.clone(), region.at));
                for layer in &region.under {
                    if state.memory.get(layer).is_some_and(|found| found.whole) {
                        continue;
                    }
                    over.push(layer.0.clone());
                    layers.push((layer.clone(), region.at));
                }
            }
            let mut left = module_calls::holding(memory, layers).await?;
            left.extend(unsure_whole(id, &held.regions));
            (regions, over.join(","), left)
        };
        let reader = module_calls::reading(
            memory,
            memory_name(id),
            regions.clone(),
            module_calls::For::Rounds,
        )
        .await
        .context("the machine's memory cannot be read to be sent")?;
        let peers = self.move_clients(peer.clone(), to);
        let (mut bytes, mut pace) = (0, 0);
        for round in 0.. {
            let units = straight::units(&left);
            let began_round = Instant::now();
            let sent = straight::send_round(
                &peers,
                reader.share(),
                units,
                &id.0,
                round,
                &over,
                expects.runs,
                &attempt,
                0,
            )
            .await
            .with_context(|| format!("the machine's memory did not reach {to}"))?;
            bytes += sent.data;
            pace = pace.max(pace_of(sent.data, began_round.elapsed()));
            left = {
                let _uncut = uncut.lock().await;
                module_calls::written(memory, regions.clone()).await?
            };
            let size = left.iter().map(|run| run.len).sum::<u64>();
            let is_little = size <= LEFT_AT_MOST;
            let is_built = sent.prepared || began.elapsed() >= BUILT_WITHIN;
            if (is_little || round >= MOST_ROUNDS) && is_built {
                if !is_little && is_too_much(size, pace) {
                    bail!(
                        "it changes its memory faster than that goes to {to}: after {} rounds {} MiB are still to be sent, and {} MiB go over in a second",
                        round + 1,
                        size >> 20,
                        pace >> 20
                    );
                }
                tracing::info!(%id, %to, rounds = round + 1, bytes, is_built = sent.prepared, took_ms = began.elapsed().as_millis(), "the machine's standby has its memory: it is cut from now on");
                break;
            }
            if is_little || round >= MOST_ROUNDS {
                tokio::time::sleep(BUILT_LOOKED_AT).await;
            }
        }
        // Only what is built ahead asks for them.
        drop(shows);
        Ok(Cutter {
            shared: self,
            id,
            pair,
            orders,
            peer,
            attempt,
            disks,
            addresses,
            connected: connected::Connected::new(),
            asked: None,
            regions,
            reader,
            number: 0,
            left,
            known: lacking::Known::default(),
            stood: Duration::ZERO,
            went_on: Instant::now(),
            waited: true,
            quiet: QUIET_FOR,
            cost: Cost::default(),
        })
    }

    /// Shows other workers the assets that the machine in the vmm at `orders`
    /// sees, for as long as what this gives is kept.
    async fn shows_assets(
        &self,
        orders: &mut crate::vmm::Orders,
    ) -> anyhow::Result<Option<crate::peers::Shows>> {
        let seen = match orders.seen(vmm::SeenRequest {}).await {
            Ok(seen) => seen.into_inner(),
            Err(status)
                if virtax_program::failure_detail::<vmm::NoAssets>(&status, NO_ASSETS)
                    .is_some() =>
            {
                return Ok(None);
            }
            Err(status) => bail!(
                "its vmm does not say what assets it sees: {}",
                status.message()
            ),
        };
        let name: virtax_vmm::assets::SeenName = seen.assets.parse()?;
        let kept = virtax_vmm::assets::seen::kept(&self.parts.processes.assets(), &name);
        let is_kept = std::path::Path::new(&seen.file) == kept;
        Ok(is_kept.then(|| self.showing.show(name.as_str(), kept)))
    }
}

/// How many bytes go over in a second where `bytes` took `took`. Zero for a round
/// so small that it is over before the connections are at their pace.
fn pace_of(bytes: u64, took: Duration) -> u64 {
    let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX).max(1);
    match bytes >= LEFT_AT_MOST {
        true => bytes.saturating_mul(1_000_000) / micros,
        false => 0,
    }
}

/// Whether `left` bytes take too long to send at `pace` bytes a second, as far
/// as any is known.
fn is_too_much(left: u64, pace: u64) -> bool {
    pace > 0 && left / pace >= LEFT_TAKES_AT_MOST.as_secs()
}

/// What this worker keeps of a machine it stands by for, to go on with it from
/// its last cut when the worker it runs on is lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StandsBy {
    pair: Pair,
    /// How the machine is made up, and so what is built ahead for it.
    shape: Shape,
    disks: Vec<Disk>,
    /// Once the cluster has agreed that this worker goes on with it: the live
    /// layer of each of its disks that this worker closed at the last cut.
    closed: Option<BTreeMap<VolumeName, LayerName>>,
}

impl StandsBy {
    pub(super) fn of(pair: Pair, machine: &Machine) -> Self {
        Self {
            pair,
            shape: machine.shape.clone(),
            disks: machine.disks.clone(),
            closed: None,
        }
    }

    /// Why the machine, as `state` has it and as it is `wanted`, does not go on
    /// from the cut that is here: what of it was in no cut would be mixed with
    /// what was.
    fn is_past(&self, state: &State, wanted: &Machine) -> Option<String> {
        let Some(closed) = &self.closed else {
            return Some(String::from(
                "the cluster has not agreed that this worker goes on with it",
            ));
        };
        if self.shape != wanted.shape || self.disks != wanted.disks {
            return Some(String::from("it is made up in another way by now"));
        }
        let is_as_closed = |disk: &&Disk| {
            let live = state.volumes.get(&disk.volume);
            let live = live.and_then(|volume| volume.live.as_ref());
            live.is_some() && live == closed.get(&disk.volume)
        };
        let other = self.disks.iter().find(|disk| !is_as_closed(disk))?;
        Some(format!(
            "its disk {} is not as this worker closed it at that cut",
            other.volume
        ))
    }
}

impl Expected {
    /// The cluster agreed that this worker goes on with the machine it stood by
    /// for.
    pub(super) fn is_taken_over(&self) -> bool {
        self.standby
            .as_ref()
            .is_some_and(|standby| standby.closed.is_some())
    }

    /// It is on its way here, and not only stood by for.
    pub(super) fn comes(&self) -> bool {
        self.standby.is_none() || self.is_taken_over()
    }
}

fn placed(regions: &[super::HeldRegion]) -> Vec<module_calls::Placed> {
    regions
        .iter()
        .map(|region| (region.name.clone(), region.at, region.size))
        .collect()
}

async fn as_built(orders: &mut crate::vmm::Orders) -> Option<vmm::AsBuilt> {
    let asked = orders.holding(vmm::HoldingRequest { msrs: true });
    match tokio::time::timeout(ASKING, asked).await {
        Ok(Ok(answer)) => match answer.into_inner().holding {
            Some(vmm::holding_answer::Holding::Busy(busy)) => busy.built.map(|built| *built),
            Some(vmm::holding_answer::Holding::Spare(_)) | None => None,
        },
        Ok(Err(_)) | Err(_) => None,
    }
}

/// How long a machine that has said nothing for `quiet` is left alone after the
/// cut it got then, for which it stood still for `stood`.
fn quieter(quiet: Duration, stood: Duration) -> Duration {
    match stood * QUIET_PARTS <= quiet {
        true => (quiet * 2).min(QUIET_AT_MOST),
        false => quiet,
    }
}

/// How long the processors of a machine that stood still for `stood` may take to
/// come to rest before its next cut.
fn rests_within(stood: Duration) -> Duration {
    (stood * RESTS_FOR).clamp(RESTS_AT_LEAST, RESTS_AT_MOST)
}

impl<C: Cluster, P: Processes> Cutter<'_, C, P> {
    /// Lets the machine run until its next cut is due: since the last one it has
    /// run for long enough, and something waits and it is at rest, or it was
    /// quiet for a while.
    async fn runs(&mut self) {
        let runs = self.stood.clamp(RUNS_AT_LEAST, RUNS_AT_MOST);
        tokio::time::sleep(runs.saturating_sub(self.went_on.elapsed())).await;
        self.quiet = match self.waited {
            true => QUIET_FOR,
            false => quieter(self.quiet, self.stood),
        };
        let at_most = self.quiet.saturating_sub(self.went_on.elapsed());
        let within = rests_within(self.stood);
        let millis = |time: Duration| u32::try_from(time.as_millis()).unwrap_or(u32::MAX);
        let asked = self.orders.waiting(vmm::WaitingRequest {
            generation: self.pair.generation,
            run: self.pair.run,
            at_most_ms: millis(at_most),
            rests_within_ms: millis(within),
        });
        let answers_within = at_most + within + ANSWERS_WITHIN;
        match tokio::time::timeout(answers_within, asked).await {
            Ok(Ok(answer)) => {
                let answer = answer.into_inner();
                self.waited = answer.waits;
                self.cost.rested += u32::from(answer.rests);
            }
            // A vmm that does not say so is asked for the next cut, and that
            // fails for a reason.
            Ok(Err(_)) | Err(_) => tokio::time::sleep(TRIES_AGAIN_AFTER).await,
        }
    }

    /// Cuts the machine once: its standby goes on from this cut if it has to.
    async fn cut(&mut self) -> Result<(), Uncut> {
        self.number += 1;
        let (shared, volumes) = (self.shared, self.disks.clone());
        let uncut = shared.uncut(self.id);
        // Whoever has it may wait for the pool with it, and the machine is mute
        // until then: without its standby it is not.
        let uncut = tokio::time::timeout(GIVEN_UP_AFTER, uncut.lock())
            .await
            .map_err(|_| void(anyhow!("something else is done to the machine")))?;
        let began = Instant::now();
        self.cost.began = Some(began);
        let (taken, ordered) = self.takes(volumes).await?;
        drop(uncut);
        let stood = began.elapsed();
        self.cost.stood.push(stood);
        (self.stood, self.went_on) = (stood, Instant::now());

        let (disks, before) = (taken.disks.clone(), self.cost.bytes);
        let sent = self.sends(taken, &ordered);
        tokio::time::timeout(2 * GIVEN_UP_AFTER, sent)
            .await
            .map_err(|_| void(anyhow!("the standby did not have it in time")))??;
        self.left.clear();
        for (volume, at) in disks {
            shared.parts.link.order(Order::CheckpointsTo {
                volume,
                live: at.layer,
                end: at.end,
            });
        }
        let held = self.orders.held(vmm::HeldRequest {
            generation: self.pair.generation,
            run: self.pair.run,
            number: self.number,
        });
        tokio::time::timeout(ANSWERS_WITHIN, held)
            .await
            .map_err(void)?
            .map_err(void)?;
        let held = began.elapsed();
        self.cost.cuts += 1;
        self.cost.held.push(held);
        crate::metered::cut(stood, held, self.cost.bytes - before);
        Ok(())
    }

    /// Has the machine stand still, takes all that makes up the cut, and has it
    /// go on: also on every way out, as its vmm then hears nothing more.
    async fn takes(&mut self, volumes: Vec<VolumeName>) -> Result<(Taken, Ordered<C, P>), Uncut> {
        let shared = self.shared;
        let held = lock(&shared.held).0.get(self.id).cloned();
        if held.is_none_or(|held| placed(&held.regions) != self.regions) {
            return Err(Uncut::Never(anyhow!(
                "its memory is made up of other regions than its standby was given"
            )));
        }
        let (asks, asked) = mpsc::channel(2);
        let says = |order| vmm::CutRequest { order: Some(order) };
        let take = vmm::cut_request::Order::Take(vmm::CutTake {
            generation: self.pair.generation,
            run: self.pair.run,
            number: self.number,
        });
        let _ = asks.send(says(take)).await;
        let mut answers =
            tokio::time::timeout(ANSWERS_WITHIN, self.orders.cut(ReceiverStream::new(asked)))
                .await
                .map_err(void)?
                .map_err(void)?
                .into_inner();
        let taken = tokio::time::timeout(ANSWERS_WITHIN, said(&mut answers));
        let taken = taken.await.map_err(|_| {
            Uncut::Waits(anyhow!("they were not at rest within {ANSWERS_WITHIN:?}"))
        })?;
        let state = match taken.map_err(Uncut::Void)? {
            vmm::cut_answer::Said::Taken(taken) => taken.state,
            vmm::cut_answer::Said::WentOn(_) => {
                return Err(void(anyhow!("its vmm did not cut it")));
            }
        };
        self.cost.is_over(Step::Taken);
        let ordered = Ordered::new(shared, self.pair, volumes);
        let (written, disks) = tokio::join!(
            module_calls::written_apart(&shared.parts.memory, self.regions.clone()),
            tokio::time::timeout(ANSWERS_WITHIN, ordered.says(|_| true)),
        );
        // What the module told is told once: whatever becomes of this cut, its
        // pages are to be sent.
        self.left.extend(written.map_err(Uncut::Never)?);
        self.left = straight::units(&self.left);
        // It may be gone, and its disks with it: the machine is no better off
        // without a standby then, which finds that out and has the disks.
        let disks = disks.map_err(|_| {
            Uncut::Waits(anyhow!(
                "the storage server did not say in time how far the disks go"
            ))
        })?;
        let disks = disks.map_err(Uncut::Void)?.disks;
        if disks.len() != self.disks.len() {
            return Err(void(anyhow!(
                "not all of its disks are open and take writes: {disks:?}"
            )));
        }
        self.cost.is_over(Step::Named);
        let (reader, units) = (self.reader.share(), self.left.clone());
        let pages = blocking(move || straight::copied(&*reader, &units));
        let pages = pages.await.map_err(Uncut::Void)?;
        self.cost.is_over(Step::Copied);
        let go_on = vmm::cut_request::Order::GoOn(vmm::CutGoOn {});
        let _ = asks.send(says(go_on)).await;
        let went = tokio::time::timeout(ANSWERS_WITHIN, said(&mut answers)).await;
        let went = went.map_err(|_| void(anyhow!("its vmm did not answer in time")))?;
        match went.map_err(Uncut::Void)? {
            vmm::cut_answer::Said::WentOn(went) if !went.by_itself => {}
            _ => {
                return Err(void(anyhow!(
                    "it went on by itself before all of it was read"
                )));
            }
        }
        self.cost.is_over(Step::WentOn);
        let taken = Taken {
            state,
            disks,
            pages,
        };
        Ok((taken, ordered))
    }

    /// Sends a cut, and says once the standby goes on from it if it has to.
    async fn sends(&mut self, taken: Taken, ordered: &Ordered<C, P>) -> Result<(), Uncut> {
        let of = wire::CutOf {
            machine: self.id.0.clone(),
            standby: Some(self.pair.into()),
            number: self.number,
            attempt: self.attempt.clone(),
            state: taken.state,
            logs: taken.disks.into_iter().map(|(_, at)| at.into()).collect(),
        };
        let (chunks, sent) = mpsc::channel(8);
        // Until the standby says that it has this cut, it is not known what it has.
        let mut known_pages = std::mem::take(&mut self.known);
        let lacking = blocking(move || {
            let chunks = known_pages.lacking(&taken.pages);
            anyhow::Ok((known_pages, chunks))
        });
        let (known_pages, pages) = lacking.await.map_err(Uncut::Void)?;
        let cost = &mut self.cost;
        let known = &self.connected;
        // All that the machine knew of at the cut were here before it.
        let all = self.shared.connected(self.addresses.clone(), self.asked);
        let sends = async move {
            // One that is not taken any more ends the call, which says why.
            let first = wire::CutChunk {
                of: Some(of),
                ..Default::default()
            };
            if chunks.send(first).await.is_err() {
                return Ok(None);
            }
            for pages in pages {
                cost.bytes += pages.data.len() as u64;
                let chunk = wire::CutChunk {
                    at: pages.at,
                    data: pages.data,
                    zeros: pages.zeros,
                    runs: pages.runs,
                    ..Default::default()
                };
                if chunks.send(chunk).await.is_err() {
                    return Ok(None);
                }
            }
            cost.is_over(Step::Sent);
            let kept = tokio::time::timeout(GIVEN_UP_AFTER, ordered.says(|cut| cut.kept));
            let (kept, all) = tokio::join!(kept, all);
            let all = all.map_err(Uncut::Void)?;
            let new = all.as_ref().map(|(_, all)| connected::chunks(all, known));
            for chunk in new.into_iter().flatten() {
                if chunks.send(chunk).await.is_err() {
                    return Ok(all);
                }
            }
            kept.map_err(|_| {
                Uncut::Waits(anyhow!(
                    "the pool did not have them up to the cut within {GIVEN_UP_AFTER:?}"
                ))
            })?
            .map_err(Uncut::Void)?;
            let last = wire::CutChunk {
                whole: true,
                ..Default::default()
            };
            let _ = chunks.send(last).await;
            cost.is_over(Step::Kept);
            Ok::<_, Uncut>(all)
        };
        let (held, sent) = tokio::join!(self.peer.cut(ReceiverStream::new(sent)), sends);
        let all = sent?;
        match held {
            Ok(held) if held.get_ref().held => {
                if held.get_ref().takes_parts {
                    self.known = known_pages;
                }
                if let Some((asked, all)) = all {
                    (self.asked, self.connected) = (asked, all);
                }
                self.cost.is_over(Step::Held);
                Ok(())
            }
            Ok(_) => Err(void(anyhow!(
                "the standby has begun to take the machine over"
            ))),
            Err(status) => Err(void(anyhow!(
                "the standby did not take it: {}",
                status.message()
            ))),
        }
    }
}

/// The vmm's next word about a cut.
async fn said(
    answers: &mut tonic::Streaming<vmm::CutAnswer>,
) -> anyhow::Result<vmm::cut_answer::Said> {
    answers
        .message()
        .await?
        .and_then(|answer| answer.said)
        .ok_or_else(|| anyhow!("its vmm ended the cut"))
}

impl From<LogAt> for wire::LogEnd {
    fn from(at: LogAt) -> Self {
        Self {
            layer: at.layer.0,
            end: at.end,
            sequence: at.sequence,
        }
    }
}

// On the standby.
impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Whether this worker is the standby `pair` of machine `id`, to go on with
    /// it from its last cut.
    pub(super) fn stands_by(&self, state: &State, id: &MachineId, pair: Pair) -> bool {
        let node = self.node();
        state
            .continues
            .get(id)
            .is_some_and(|its| its.on == node && its.pair() == pair)
    }

    /// Whether what is here of `id`, which this worker stood by for, is of no
    /// use any more.
    pub(super) fn stands_by_no_more(
        &self,
        state: &State,
        id: &MachineId,
        expected: &Expected,
    ) -> bool {
        let Some(StandsBy { pair, .. }) = expected.standby else {
            return false;
        };
        if !expected.is_taken_over() {
            return !self.stands_by(state, id, pair);
        }
        let node = self.node();
        let machine = state.machines.get(id);
        machine.is_none_or(|machine| {
            let attempt = standby::attempt_of(&id.0, pair.generation);
            let is_lost_anew = machine.disks.iter().any(|disk| {
                let lost = state.lost.get(&disk.volume);
                lost.is_some_and(|lost| lost.attempt != attempt)
            });
            machine.on.as_ref() != Some(&node) || is_lost_anew
        })
    }

    /// Notes which of the machines expected here this worker has taken over, by
    /// the agreed state `agreed`: their disks are closed where their last cut has
    /// them. Of a machine that was recovered in any other way the disks are
    /// newer than what is here of its memory.
    ///
    /// Looked at before any disk is closed, so that none is missed: this worker
    /// closes them.
    pub(super) fn goes_on_with(&self, agreed: &State) {
        if agreed.lost.is_empty() {
            return;
        }
        let node = self.node();
        for (id, expected) in lock(&self.expecting).iter_mut() {
            let (Some(standby), Some(machine)) = (&mut expected.standby, agreed.machines.get(id))
            else {
                continue;
            };
            let pair = standby.pair;
            let attempt = standby::attempt_of(&id.0, pair.generation);
            let is_by_it = machine.disks.iter().any(|disk| {
                let lost = agreed.lost.get(&disk.volume);
                lost.is_some_and(|lost| lost.attempt == attempt)
            });
            if is_by_it && machine.on.as_ref() == Some(&node) && standby.closed.is_none() {
                tracing::info!(%id, generation = pair.generation, "the machine is taken over: it goes on from its last cut once its disks are closed there");
                standby.closed = Some(BTreeMap::new());
            }
        }
    }

    /// Notes that this worker closed `volume`, lost by recovery `attempt`, and
    /// what it is written to from there on.
    pub(super) fn closed_for_its_cut(
        &self,
        volume: &VolumeName,
        attempt: &str,
        live: Option<&LayerName>,
    ) {
        let Some(live) = live else {
            return;
        };
        for (id, expected) in lock(&self.expecting).iter_mut() {
            if let Some(StandsBy {
                pair,
                closed: Some(closed),
                ..
            }) = &mut expected.standby
                && standby::attempt_of(&id.0, pair.generation) == attempt
            {
                closed.insert(volume.clone(), live.clone());
            }
        }
    }

    /// Lets go of the memory that is here of `id`, which this worker starts now,
    /// if the machine is not to go on with it: it starts from its disks then.
    pub(super) async fn goes_on_or_starts(self: &Arc<Self>, id: &MachineId, wanted: &Machine) {
        let expected = lock(&self.expecting)
            .get(id)
            .and_then(|expected| expected.standby.clone());
        // The state it is started by may be from before its disks were closed.
        let Some(standby) = expected else {
            return;
        };
        let state = self.parts.cluster.state();
        if let Some(why) = standby.is_past(&state, wanted) {
            tracing::warn!(%id, "the machine does not go on from its last cut, and starts from its disks: {why}");
            self.stop_receiving(id).await;
        } else {
            self.comes_here(id);
        }
    }

    /// Takes a cut of a machine this worker stands by for, and answers it.
    pub(super) async fn takes_cut(self: &Arc<Self>, cut: crate::peers::Cut) {
        let crate::peers::Cut {
            of,
            standby,
            mut rest,
            held,
        } = cut;
        let id = MachineId::from(of.machine.as_str());
        let number = of.number;
        let refuses = |why: anyhow::Error| Err(format!("{why:#}"));
        let (pages, connections) = match self.gathers(&id, &of, standby, &mut rest).await {
            Ok(all) => all,
            Err(why) => {
                let _ = held.send(refuses(why));
                return;
            }
        };
        // Whoever starts the machine from here waits until it is laid.
        let receives = self.receive_lock(&id);
        let _receives = receives.lock().await;
        let attempt = of.attempt.clone();
        let is_held = match self.is_for_it(&id, &attempt, standby) {
            Ok(()) => self.knows_connections(&id, connections),
            Err(why) => Err(why),
        };
        let is_held = match is_held {
            Ok(()) => self.goes_on_from(&id, of, standby).await,
            Err(why) => Err(why),
        };
        let is_new = matches!(is_held, Ok(true));
        let answer = is_held.map(|held| wire::CutHeld {
            held,
            takes_parts: self.parts.memory.writes_parts(),
        });
        let _ = held.send(answer.or_else(refuses));
        if !is_new {
            return;
        }
        if let Err(why) = self.lays(&id, attempt, pages).await {
            // It starts from its disks if it comes to that, as they are at this
            // cut: what left with it had to be on them, or was of the memory only.
            tracing::error!(%id, number, "a cut of the machine is not laid into its memory here, all of which is of no use any more: {why:#}");
            self.drop_received(&id).await;
        }
    }

    fn is_for_it(&self, id: &MachineId, attempt: &str, standby: Pair) -> anyhow::Result<()> {
        let expecting = lock(&self.expecting);
        match expecting.get(id) {
            Some(expected)
                if expected.attempt == attempt
                    && expected
                        .standby
                        .as_ref()
                        .is_some_and(|its| its.pair == standby && its.closed.is_none()) =>
            {
                Ok(())
            }
            Some(_) | None => bail!("this worker takes no such cut of machine {id}"),
        }
    }

    /// All the pages of a cut, and the connections it is the first to name, once
    /// it is whole.
    async fn gathers(
        &self,
        id: &MachineId,
        of: &wire::CutOf,
        standby: Pair,
        rest: &mut tonic::Streaming<wire::CutChunk>,
    ) -> anyhow::Result<(Vec<laying::Chunk>, Vec<virtax_network::PublicFlow>)> {
        self.is_for_it(id, &of.attempt, standby)?;
        let most = {
            let receiving = self.receiving.lock().await;
            let received = receiving.get(id);
            let received = received.ok_or_else(|| {
                anyhow!("the memory of machine {id} that its cuts are laid into is not here")
            })?;
            received
                .regions
                .iter()
                .map(|region| region.size)
                .sum::<u64>()
        };
        if of.state.is_empty() {
            bail!("a cut of machine {id} has no state");
        }
        let (mut pages, mut connections) = (Vec::new(), Vec::new());
        let mut bytes = 0;
        loop {
            let chunk = tokio::time::timeout(CHUNK_BOUND, rest.message())
                .await
                .map_err(|_| anyhow!("nothing more came of a cut of machine {id}"))??
                .ok_or_else(|| anyhow!("a cut of machine {id} ended before it was whole"))?;
            if chunk.whole {
                return Ok((pages, connections));
            }
            if !chunk.connections.is_empty() {
                connections.extend(chunk.connections.iter().filter_map(crate::peers::public_of));
                continue;
            }
            bytes += chunk.data.len() as u64;
            if bytes > most {
                bail!("a cut of machine {id} has more pages than the machine");
            }
            pages.push(laying::Chunk {
                at: chunk.at,
                data: chunk.data,
                zeros: chunk.zeros,
                runs: chunk.runs,
            });
        }
    }

    /// Has this worker go on from the cut `of` from now on, if it has to, and
    /// says whether it does.
    async fn goes_on_from(
        &self,
        id: &MachineId,
        of: wire::CutOf,
        standby: Pair,
    ) -> anyhow::Result<bool> {
        self.is_for_it(id, &of.attempt, standby)?;
        let mut receiving = self.receiving.lock().await;
        let received = receiving
            .get_mut(id)
            .ok_or_else(|| anyhow!("the memory of machine {id} is not here any more"))?;
        let standbys = self.parts.cluster.standbys();
        let standbys = standbys.ok_or_else(|| anyhow!("this worker stands by for nobody"))?;
        let logs = of.logs.into_iter().map(|at| virtax_cluster::proto::LogAt {
            layer: at.layer,
            end: at.end,
            sequence: at.sequence,
        });
        let holds = standbys.holds(id, standby, of.number, logs.collect());
        if holds {
            received.state = Some(Saved(of.state));
        }
        Ok(holds)
    }

    async fn lays(
        &self,
        id: &MachineId,
        attempt: String,
        pages: Vec<laying::Chunk>,
    ) -> anyhow::Result<()> {
        let mut laying = laying::Laying::start(
            Arc::clone(&self.parts.memory),
            memory_name(id),
            self.attempt_of(id),
            attempt,
            0,
        );
        for chunk in pages {
            laying.lay(chunk).await?;
        }
        laying.done().await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "cuts_tests.rs"]
mod tests;
