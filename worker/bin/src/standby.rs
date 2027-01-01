//! The standbys of this worker's machines, and the machines this worker is
//! the standby of (level restart, from rules 1011, and level continue, from
//! rules 1012).
//!
//! On the worker that has such a machine: tells the storage server who stands
//! by for whom, so that the flushes of the machine's disks wait for a yes of
//! that one, and tells the machine's vmm, so that all the machine sends does;
//! tells the cluster once every disk and the vmm wait ([`Change::Stands`]),
//! which lets the standby take the machine over from then on; and asks the
//! cluster to end a standby that does not answer.
//!
//! On the standby: says yes for as long as it has not begun to take the
//! machine over, and begins to when it hears nothing of the machine's worker
//! any more, or when that one says that it does not reach the pool and this one
//! does, or, at level continue, that the machine's vmm has ended.
//!
//! At level continue the vmm waits for no yes: what the machine sends leaves
//! once the standby has a later cut of it. The cuts are taken, sent and laid by
//! the worker's own work (`work::cuts`). Here it is decided which one the standby
//! goes on from: the last one it said it has, before it begins to take over.
//!
//! What is right to say comes from the worker's own copy of the agreed state
//! and from [`virtax_pair`] alone. Time decides only when something is asked
//! for. All of it is one task and one thread beside the worker's own passes,
//! which may take long.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use virtax_cluster::proto as cluster;
use virtax_cluster::state::{
    MachineDisk, MachineOn, MachineStandby, Machines, Members, State as Agreed, Volumes,
};
use virtax_machine::proto::Phase;
use virtax_pair::silence::{AILS_AFTER, BEATS_EVERY, CONTINUES, NO_PROGRAM_AFTER, RESTARTS};
use virtax_pair::witness::Named;
use virtax_pair::{Key, Message, Pair, Question, Silence, Vouched, Witness};
use virtax_storage as wire;

use crate::link::Order;
use crate::names::{MachineId, VolumeName};
use crate::resolved::{At, Resolved};
use crate::state::Change;
use crate::work::Sockets;

mod vmms;

use vmms::{Answer, Vmms};

/// How long after the cluster was asked for something it is asked again, when
/// this worker's copy does not show it.
const ASKED_AGAIN: Duration = Duration::from_millis(500);
/// How long one such question may take.
const ASKED_AT_MOST: Duration = Duration::from_secs(2);
/// How long after a word to the cluster the same is said again. It is not lost
/// on the way: this is for one the cluster refused.
const SAID_AGAIN: Duration = Duration::from_secs(10);
/// How long after its last cut a machine is taken over by its standby, though
/// its worker lives: that one cuts it every few seconds at least, and has the
/// cluster end a standby it cannot send any to for less long than this. So one
/// that does neither is stuck, and the machine is mute. It is well above what
/// the worker waits for a pool that nobody reaches (`work::cuts`), counted from
/// its last cut and with the last try: nothing moves for that.
const NO_CUT_AFTER: Duration = Duration::from_secs(60);
/// How long the storage server of a worker may say nothing while that worker's
/// own program speaks, before the worker is taken for one that does not reach
/// the pool. It says so itself, but not if it is gone: then every disk there
/// hangs, and it may never start again. One that is only started again speaks
/// sooner than this.
const NO_BEAT_FOR: Duration = Duration::from_secs(20);
/// How long a standby that has a machine's memory may be silent while the
/// machine does not run here. This server was off, then, and came back, or the
/// machine's vmm ended: the standby is silent because it takes the machine over,
/// and only waits until the cluster agrees. Without it the machine starts again
/// here, and what it had in its memory is gone. So its silence says nothing: it
/// is asked whether it goes on (see `work::cuts`), and given up by its answer.
/// This is longer than all that takes, for what nobody asks about.
const GOES_ON_WITHIN: Duration = Duration::from_secs(75);
/// How often it is looked whether the cluster knows this run of the program.
const RUN_SAID_AGAIN: Duration = Duration::from_secs(1);
/// How often this worker's pools are asked whether they are reached, while
/// another worker does not reach them.
const POOLS_ASKED_EVERY: Duration = Duration::from_secs(1);
/// How long they may take to answer. With no answer they are not reached.
const POOLS_ANSWER_WITHIN: Duration = Duration::from_secs(3);
/// How often the thread that hears looks whether it is to stop.
const LOOKS_UP_EVERY: Duration = Duration::from_millis(200);
/// How long a datagram may wait for room to leave. Then it is lost, as any
/// may be.
const LEAVES_WITHIN: Duration = Duration::from_millis(1);

/// What the cluster is asked beside a worker's reports.
pub trait Agrees: crate::cluster::Cluster {
    /// Asks the cluster to agree `change`, and says why it did not.
    fn asks_for(
        &self,
        change: cluster::change::Change,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// The copy of the agreed state, and how far it goes.
type Copy = (u64, Arc<Agreed>);

/// How an order reaches the storage server.
type Orders = Arc<dyn Fn(Order) + Send + Sync>;

/// Whether what is here of a machine is from before the machine was recovered
/// from this worker, by the newest copy, or may be.
pub type LeftBehind = Arc<dyn Fn(&MachineId) -> bool + Send + Sync>;

pub struct Standbys {
    run: u64,
    began: Instant,
    copy: Box<dyn Fn() -> Copy + Send + Sync>,
    core: Mutex<Core>,
    orders: Mutex<Option<Orders>>,
    /// The vmm that has each machine here.
    sockets: Mutex<Option<Sockets>>,
    left_behind: Mutex<Option<LeftBehind>>,
    woken: tokio::sync::Notify,
    names: Arc<Resolved>,
    /// What the datagrams of this cluster are marked with.
    key: Key,
}

/// What is to be done, in this order.
#[derive(Debug, Clone, PartialEq)]
enum Does {
    Sends(SocketAddr, Message),
    Orders(Order),
    /// Said to the vmm of a machine.
    Tells {
        machine: String,
        vmm: PathBuf,
        word: wire::Gate,
        /// The standby goes on from cuts of the machine.
        continues: bool,
    },
    /// Reported in order with what else this worker reports.
    Says(Change),
    AsksFor(cluster::change::Change),
}

/// All of it but the clock and what leads out of the program.
struct Core {
    node: String,
    key: Key,
    witness: Witness,
    copy: Option<Copy>,
    /// Whether a copy had this run of the program: what the cluster agreed
    /// before the run began is in that one.
    is_current: bool,
    /// Of the questions this program itself asks, to see whether a standby
    /// lives.
    asker: u64,
    /// The machines here that have or had a standby.
    here: BTreeMap<String, Here>,
    vouched: BTreeMap<String, Vouched>,
    storage: Storage,
    vmms: Vmms,
    /// The workers whose machines this one stands by for.
    partners: BTreeMap<String, Partner>,
    pools: Pools,
    beats_at: Duration,
    /// When the cluster is asked again about a machine's standby.
    asked: BTreeMap<(String, u64), Duration>,
    /// The standbys of machines here that this worker wants no more: the
    /// cluster is asked to end each until it has.
    given_up: BTreeSet<(String, u64)>,
    /// The standbys that said that they go on with a machine whose vmm ended here.
    left_to: BTreeSet<(String, u64)>,
    /// The machines whose vmm has ended on their worker, by the generation in
    /// which this one is to go on with each.
    handed: BTreeSet<(String, u64)>,
    /// For each machine this one goes on with from its last cut: how far the
    /// logs of its disks go in that one, and when it was here.
    cuts: BTreeMap<String, (Vec<cluster::LogAt>, Duration)>,
}

struct Here {
    disks: Vec<VolumeName>,
    standby: Option<Beside>,
}

/// The standby of a machine here.
struct Beside {
    pair: Pair,
    /// The address of its worker, or a name.
    at: String,
    stands: bool,
    /// It goes on from cuts of the machine.
    continues: bool,
    silence: Silence,
    was_heard: bool,
    questions: u64,
    /// When the cluster was last told that it stands.
    said: Option<Duration>,
}

/// A worker whose machines this one stands by for.
struct Partner {
    /// For its machines at level restart.
    silence: Silence,
    /// For those at level continue, which wait less.
    soon: Silence,
    /// Since when its storage server says that the pool keeps flushes waiting.
    ails: Option<Duration>,
    /// When that one said anything last. None before it did, and while no disk
    /// there has a gate for this worker: it speaks to nobody else.
    beat: Option<Duration>,
    /// Since when that one says that the worker's own program is gone.
    no_program: Option<Duration>,
}

impl Partner {
    fn heard(&mut self, now: Duration) {
        self.silence.heard(now);
        self.soon.heard(now);
    }

    /// Since when its disks are of no use to its machines at `now`, as far as
    /// is known here.
    fn ails(&self, now: Duration) -> Option<Duration> {
        let is_mute = self.beat.map(|beat| beat + NO_BEAT_FOR);
        self.ails.or(is_mute.filter(|since| now >= *since))
    }
}

/// Whether this worker reaches its pools, asked only while a partner does not.
#[derive(Default)]
struct Pools {
    /// The last question, and when it left if it is not answered yet.
    number: u64,
    asked: Option<Duration>,
    asked_next: Duration,
    /// Since when every answer was that they are reached, and came in time.
    since: Option<Duration>,
}

/// What this worker and the storage server have said to each other about
/// gates, in this conversation.
#[derive(Default)]
struct Storage {
    /// Whether the storage server takes such a word.
    takes: bool,
    told: BTreeMap<VolumeName, wire::Gate>,
    /// The gates that are shut and had their yes: of which machine, for which
    /// standby.
    stand: BTreeMap<VolumeName, (String, Pair)>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn disks_of(machine: &cluster::Placed) -> Vec<VolumeName> {
    use virtax_machine::proto::device::Kind;
    let devices = machine.shape.iter().flat_map(|shape| &shape.devices);
    let disk = |device: &virtax_machine::proto::Device| match &device.kind {
        Some(Kind::Block(block)) => Some(VolumeName::from(block.disk.as_str())),
        _ => None,
    };
    devices.filter_map(disk).collect()
}

/// The address of worker `node`, or its name, as the cluster has it.
fn address_of<'s>(agreed: &'s Agreed, node: &String) -> Option<&'s str> {
    let member = agreed.table::<Members>().get(node)?;
    match member.node.as_ref()?.kind.as_ref()? {
        cluster::learner::Kind::Worker(worker) => Some(&worker.at),
        cluster::learner::Kind::Ingress(_) => None,
    }
}

fn is_lost(agreed: &Agreed, disks: &[VolumeName]) -> bool {
    let volumes = agreed.table::<Volumes>();
    disks.iter().any(|disk| {
        volumes
            .get(&disk.0)
            .is_some_and(|volume| volume.lost.is_some())
    })
}

/// Whether both say the same, however far the copies went that they are from.
fn says_the_same(one: &wire::Gate, other: &wire::Gate) -> bool {
    let without = |gate: &wire::Gate| wire::Gate {
        agreed_to: 0,
        ..gate.clone()
    };
    without(one) == without(other)
}

impl Core {
    fn new(node: &str, key: Key, run: u64, asker: u64) -> Self {
        Self {
            node: node.to_owned(),
            key,
            witness: Witness::new(run),
            copy: None,
            is_current: false,
            asker,
            here: BTreeMap::new(),
            vouched: BTreeMap::new(),
            storage: Storage::default(),
            vmms: Vmms::default(),
            partners: BTreeMap::new(),
            pools: Pools::default(),
            beats_at: Duration::ZERO,
            asked: BTreeMap::new(),
            given_up: BTreeSet::new(),
            left_to: BTreeSet::new(),
            handed: BTreeSet::new(),
            cuts: BTreeMap::new(),
        }
    }

    /// Goes by `copy` from now on, if it goes further than the last one.
    fn takes(&mut self, copy: Copy, now: Duration) {
        let (at, agreed) = &copy;
        if self.copy.as_ref().is_some_and(|(known, _)| known >= at) {
            return;
        }
        let members = agreed.table::<Members>();
        let machines = agreed.table::<Machines>();
        let me = members.get(&self.node);
        let is_first = !self.is_current;
        self.is_current |= me.is_some_and(|me| me.run == Some(self.witness.run()));
        let is_first = is_first && self.is_current;

        let mut before = std::mem::take(&mut self.here);
        let mut vouched = BTreeMap::new();
        for machine in machines.on::<MachineOn>(&self.node) {
            if machine.generation == 0 {
                continue;
            }
            let id = machine.id.clone();
            // It is on its way to sleep. Who takes it over then would have it
            // stopped, and nobody would start it: without a standby it starts
            // again from its disks once its worker is back.
            if let Some(standby) = &machine.standby
                && machine.wanted() == Phase::Hibernated
            {
                self.given_up.insert((id.clone(), standby.generation));
            }
            if self.is_current {
                let new = match is_first {
                    true => Vouched::when_it_began(machine.generation),
                    false => Vouched::default(),
                };
                let known = self.vouched.get(&id).copied();
                vouched.insert(id.clone(), known.unwrap_or(new));
            }
            let disks = disks_of(machine);
            if is_lost(agreed, &disks) {
                continue;
            }
            let known = before.remove(&id).and_then(|here| here.standby);
            let standby = machine.standby.as_ref().map(|standby| {
                let pair = Pair {
                    generation: standby.generation,
                    run: standby.run,
                };
                let at = address_of(agreed, &standby.node).unwrap_or_default();
                let at = at.to_owned();
                match known.filter(|known| known.pair == pair) {
                    Some(known) => Beside {
                        at,
                        stands: standby.stands,
                        ..known
                    },
                    None => Beside {
                        pair,
                        at,
                        stands: standby.stands,
                        continues: standby.continues.is_some(),
                        silence: Silence::from(now),
                        was_heard: false,
                        questions: 0,
                        said: None,
                    },
                }
            });
            self.here.insert(id, Here { disks, standby });
        }
        self.vouched = vouched;
        self.vmms.keep(|id| machines.get(id).is_some());

        let run = self.witness.run();
        let mut partners = std::mem::take(&mut self.partners);
        let mut named = Vec::new();
        // The workers whose storage server has a gate for this one.
        let mut beats = BTreeSet::new();
        for machine in machines.on::<MachineStandby>(&self.node) {
            let Some(standby) = machine
                .standby
                .as_ref()
                .filter(|standby| standby.run == run)
            else {
                continue;
            };
            let known = partners.remove(&standby.from);
            self.partners
                .entry(standby.from.clone())
                .or_insert_with(|| {
                    known.unwrap_or_else(|| Partner {
                        silence: Silence::from(now),
                        soon: Silence::from(now),
                        ails: None,
                        beat: None,
                        no_program: None,
                    })
                });
            if standby.stands && !disks_of(machine).is_empty() {
                beats.insert(standby.from.clone());
            }
            named.push(Named {
                machine: machine.id.clone(),
                pair: Pair {
                    generation: standby.generation,
                    run: standby.run,
                },
                stands: standby.stands,
            });
        }
        for (node, partner) in &mut self.partners {
            partner.beat = partner.beat.filter(|_| beats.contains(node));
        }
        self.witness.agreed(named);
        let witness = &self.witness;
        self.cuts.retain(|id, _| witness.has_cut(id).is_some());
        let stands_by = |id: &String, generation: u64| {
            machines.get(id).is_some_and(|machine| {
                let standby = machine.standby.as_ref();
                standby.is_some_and(|standby| standby.generation == generation)
            })
        };
        self.asked
            .retain(|(id, generation), _| stands_by(id, *generation));
        self.given_up
            .retain(|(id, generation)| stands_by(id, *generation));
        self.left_to
            .retain(|(id, generation)| stands_by(id, *generation));
        self.handed
            .retain(|(id, generation)| stands_by(id, *generation));
        self.copy = Some(copy);
    }

    /// What the storage server is to know of who stands by for the machine
    /// that has `volume`: none when no machine here has it, or when it is still
    /// to be closed. Its gate, if it has one, stays as it is then: the machine
    /// may run elsewhere by now.
    fn word(&self, volume: &VolumeName, at: &At_<'_>) -> Option<wire::Gate> {
        let (_, agreed) = self.copy.as_ref()?;
        let machine = agreed
            .table::<Machines>()
            .on::<MachineDisk>(&volume.0)
            .find(|machine| machine.on.as_ref() == Some(&self.node))?;
        self.word_of(machine, at)
    }

    /// What the vmm of machine `id` is to know of who stands by for it, and
    /// whether that one goes on from cuts of the machine: none as with
    /// [`Core::word`].
    fn word_to_vmm(&self, id: &String, at: &At_<'_>) -> Option<(wire::Gate, bool)> {
        let (_, agreed) = self.copy.as_ref()?;
        let machine = agreed
            .table::<Machines>()
            .get(id)
            .filter(|machine| machine.on.as_ref() == Some(&self.node))?;
        let continues = machine
            .standby
            .as_ref()
            .is_some_and(|standby| standby.continues.is_some());
        Some((self.word_of(machine, at)?, continues))
    }

    fn word_of(&self, machine: &cluster::Placed, at: &At_<'_>) -> Option<wire::Gate> {
        let (agreed_to, agreed) = self.copy.as_ref()?;
        if is_lost(agreed, &disks_of(machine)) {
            return None;
        }
        let vouched = self.vouched.get(&machine.id).copied().unwrap_or_default();
        let standby = machine.standby.as_ref().map(|standby| {
            let is_at = address_of(agreed, &standby.node).and_then(at);
            wire::gate::StandsBy {
                run: standby.run,
                at: is_at.unwrap_or(NOWHERE).to_string(),
                // Before a copy has this run of the program, what an earlier
                // run said may be on its way for any of them.
                counts: !self.is_current || vouched.counts(standby.generation, standby.stands),
                goes_on: standby.continues.is_some(),
                key: self.key.to_bytes(),
            }
        });
        Some(wire::Gate {
            machine: machine.id.clone(),
            generation: machine.generation,
            standby,
            agreed_to: *agreed_to,
        })
    }

    /// The storage server is about to open `volume`, or may be: the word it is
    /// answered with. The disk's gate is made anew then, so what was told of
    /// the last one counts no more.
    fn opens(&mut self, volume: &VolumeName, at: &At_<'_>) -> Option<wire::Gate> {
        self.storage.stand.remove(volume);
        self.storage.told.remove(volume);
        self.word(volume, at)
    }

    /// Everything that is due now.
    fn turn(&mut self, now: Duration, at: &At_<'_>) -> Vec<Does> {
        let mut does = Vec::new();
        self.tells_storage(at, &mut does);
        self.tells_vmms(now, at, &mut does);
        self.vouches(now, &mut does);
        self.looks_at_standbys(now, at, &mut does);
        self.looks_at_pools(now, &mut does);
        self.looks_at_partners(now, &mut does);
        if now >= self.beats_at {
            self.beats_at = now + BEATS_EVERY;
        }
        does
    }

    /// The word about each volume the storage server does not have yet.
    fn tells_storage(&mut self, at: &At_<'_>, does: &mut Vec<Does>) {
        if !self.storage.takes || !self.is_current {
            return;
        }
        // What has no standby and was never told of one has nothing to hear.
        let of_machines = self
            .here
            .values()
            .filter(|here| here.standby.is_some())
            .flat_map(|here| &here.disks);
        let volumes: BTreeSet<VolumeName> = of_machines
            .chain(self.storage.stand.keys())
            .chain(self.storage.told.keys())
            .cloned()
            .collect();
        for volume in volumes {
            let Some(word) = self.word(&volume, at) else {
                self.storage.told.remove(&volume);
                continue;
            };
            let is_known = match self.storage.told.get(&volume) {
                Some(told) => says_the_same(told, &word),
                // What was never told, and has no gate that is shut, is open.
                None => word.standby.is_none() && !self.storage.stand.contains_key(&volume),
            };
            if !is_known {
                self.storage.told.insert(volume.clone(), word.clone());
                does.push(Does::Orders(Order::Gate { volume, word }));
            }
        }
    }

    /// The word about each machine here that its vmm does not have yet.
    fn tells_vmms(&mut self, now: Duration, at: &At_<'_>, does: &mut Vec<Does>) {
        if !self.is_current {
            return;
        }
        let standby_of = |id: &String| {
            let here = self.here.get(id)?;
            here.standby.as_ref().map(|beside| beside.pair)
        };
        let looked_at: Vec<_> = self
            .vmms
            .machines()
            .map(|id| (id.clone(), standby_of(id)))
            .filter(|(id, standby)| self.vmms.may_lack(id, *standby))
            .collect();
        for (machine, standby) in looked_at {
            if let Some((word, continues)) = self.word_to_vmm(&machine, at)
                && let Some(vmm) = self.vmms.tells(&machine, &word, standby, now)
            {
                does.push(Does::Tells {
                    machine,
                    vmm,
                    word,
                    continues,
                });
            }
        }
    }

    /// Tells the cluster of each standby without which nothing leaves any more:
    /// every disk of its machine has a gate that is shut for it and had its yes,
    /// and so does the outlet of the machine's vmm.
    fn vouches(&mut self, now: Duration, does: &mut Vec<Does>) {
        if !self.is_current {
            return;
        }
        for (id, here) in &mut self.here {
            let Some(beside) = here.standby.as_mut().filter(|beside| !beside.stands) else {
                continue;
            };
            let stands = |disk: &VolumeName| {
                let gate = self.storage.stand.get(disk);
                gate.is_some_and(|(machine, pair)| machine == id && *pair == beside.pair)
            };
            let is_said = beside.said.is_some_and(|said| now < said + SAID_AGAIN);
            let waits = here.disks.iter().all(stands) && self.vmms.wait_for(id, beside.pair);
            if is_said || !beside.was_heard || !waits {
                continue;
            }
            // From here on the cluster may think that it counts, whenever the
            // word arrives.
            let generation = beside.pair.generation;
            self.vouched
                .entry(id.clone())
                .or_default()
                .gives(generation);
            beside.said = Some(now);
            tracing::info!(machine = %id, generation, "nothing the machine is told is safe and nothing it sends leaves without a yes of its standby any more: the cluster is told");
            does.push(Does::Says(Change::Stands {
                machine: MachineId::from(id.as_str()),
                generation,
            }));
        }
    }

    /// Asks each standby whether it still says yes, by which it also hears that
    /// this worker lives, and has the cluster end one that is silent or that
    /// was given up.
    fn looks_at_standbys(&mut self, now: Duration, at: &At_<'_>, does: &mut Vec<Does>) {
        let beats = now >= self.beats_at;
        for (id, here) in &mut self.here {
            let Some(beside) = &mut here.standby else {
                continue;
            };
            if beats && let Some(to) = at(&beside.at) {
                beside.questions += 1;
                does.push(Does::Sends(
                    to,
                    Message::Asks {
                        machine: id.clone(),
                        asker: self.asker,
                        question: Question {
                            pair: beside.pair,
                            number: beside.questions,
                        },
                        lives: true,
                    },
                ));
            }
            // One that never answered holds nothing up yet, and its own copy
            // may be behind.
            let has_its_memory = beside.continues && beside.stands;
            let generation = beside.pair.generation;
            let is_left = !self.vmms.has(id) || self.left_to.contains(&(id.clone(), generation));
            let long = match (beside.was_heard, beside.continues) {
                _ if has_its_memory && is_left => GOES_ON_WITHIN,
                (true, true) => CONTINUES.worker,
                (true, false) => RESTARTS.worker,
                (false, _) => RESTARTS.standby,
            };
            let is_silent = beside.silence.is_silent(now, long);
            let is_given_up = self.given_up.contains(&(id.clone(), generation));
            if !(is_silent || is_given_up) || !is_due(&mut self.asked, (id, generation), now) {
                continue;
            }
            if is_silent {
                let longest = beside.silence.longest();
                tracing::warn!(machine = %id, generation, at = beside.at, ?longest, "the machine's standby does not answer, and before was never silent for longer than this: the cluster is asked to end it, so that the machine goes on without one");
            }
            does.push(Does::AsksFor(cluster::change::Change::StandDown(
                cluster::StandDown {
                    machine: id.clone(),
                    generation,
                },
            )));
        }
    }

    /// Asks the storage server whether it reaches the pools, for as long as a
    /// partner does not, as far as is known here. One question at a time: with
    /// pools that do nothing at all there is no answer.
    fn looks_at_pools(&mut self, now: Duration, does: &mut Vec<Does>) {
        let pools = &mut self.pools;
        if !self.storage.takes || self.partners.values().all(|its| its.ails(now).is_none()) {
            pools.since = None;
            return;
        }
        match pools.asked {
            Some(asked) if now >= asked + POOLS_ANSWER_WITHIN => pools.since = None,
            None if now >= pools.asked_next => {
                pools.number += 1;
                pools.asked = Some(now);
                pools.asked_next = now + POOLS_ASKED_EVERY;
                does.push(Does::Orders(Order::Reach(pools.number)));
            }
            Some(_) | None => {}
        }
    }

    /// The storage server answers whether it reaches the pools.
    fn pools_answer(&mut self, number: u64, reached: bool, now: Duration) {
        let pools = &mut self.pools;
        if number != pools.number {
            return;
        }
        let Some(asked) = pools.asked.take() else {
            return;
        };
        let is_in_time = now < asked + POOLS_ANSWER_WITHIN;
        pools.since = pools
            .since
            .or(Some(asked))
            .filter(|_| reached && is_in_time);
    }

    /// The conversation with the storage server begins anew.
    fn talks_anew(&mut self) {
        self.storage = Storage::default();
        // What was asked there is answered nowhere.
        self.pools.asked = None;
        self.pools.since = None;
    }

    /// Begins to take over the machines of each worker that is silent, or has
    /// not reached the pool for long while this one does, and
    /// goes on with those it has begun: it says yes for none of them any more,
    /// so only the cluster can say what comes of them.
    fn looks_at_partners(&mut self, now: Duration, does: &mut Vec<Does>) {
        let long = |since: Option<Duration>| since.is_some_and(|since| now >= since + AILS_AFTER);
        // Pools that nobody reached for a while are reached by all again at
        // about the same time: only one that stays behind for long is worse off.
        let reaches = long(self.pools.since);
        // Why each is gone for the machines of each level, if it is, and how
        // long it was silent before while it lived.
        type Why = Option<&'static str>;
        let gone: BTreeMap<&String, (Why, Why, Duration)> = self
            .partners
            .iter_mut()
            .map(|(node, partner)| {
                let ails = reaches && long(partner.ails(now));
                let ails = ails.then_some("its worker does not reach the pool, and this one does");
                let silent = "its worker is silent";
                let restarts = partner.silence.is_silent(now, RESTARTS.standby);
                let restarts = restarts.then_some(silent).or(ails);
                let continues = partner.soon.is_silent(now, CONTINUES.standby);
                let nobody_cuts = partner
                    .no_program
                    .filter(|since| now >= *since + NO_PROGRAM_AFTER)
                    .map(|_| "the program of its worker is gone, and nobody cuts it");
                let continues = continues.then_some(silent).or(ails).or(nobody_cuts);
                (node, (restarts, continues, partner.silence.longest()))
            })
            .collect();
        let Some((_, agreed)) = &self.copy else {
            return;
        };
        let machines = agreed.table::<Machines>();
        let guarded: Vec<String> = self
            .witness
            .machines()
            .map(|(id, _)| id.to_owned())
            .collect();
        for id in guarded {
            let Some(standby) = machines
                .get(&id)
                .and_then(|machine| machine.standby.as_ref())
            else {
                continue;
            };
            let from = &standby.from;
            let has_begun = self.witness.has_begun(&id);
            let is_handed = self.handed.contains(&(id.clone(), standby.generation));
            let (restarts, continues, longest) = gone.get(from).copied().unwrap_or_default();
            let cut = self.cuts.get(&id).cloned();
            let is_stuck = |(_, since): &&(_, Duration)| now >= *since + NO_CUT_AFTER;
            let stuck = || cut.as_ref().filter(is_stuck);
            let why = match standby.continues.is_some() {
                _ if is_handed => Some("its vmm has ended, or it is rehearsed"),
                true => {
                    continues.or_else(|| stuck().map(|_| "its worker lives and cuts it no more"))
                }
                false => restarts,
            };
            if !has_begun && why.is_none() {
                continue;
            }
            // Of one that goes on from a cut the last is named, and it has one
            // before the machine's worker can say that it waits for it.
            let at = cut.map(|(at, _)| at);
            if standby.continues.is_some() && at.is_none() {
                continue;
            }
            // None before the machine's worker has said that it waits for this
            // one: the cluster gives it up by itself then.
            let Some(pair) = self.witness.takes_over(&id) else {
                continue;
            };
            if !has_begun {
                let why = why.unwrap_or_default();
                tracing::warn!(machine = %id, %from, generation = pair.generation, why, ?longest, "this worker, the machine's standby, takes it over; the longest silence of the other one before is named too");
            }
            if !is_due(&mut self.asked, (&id, pair.generation), now) {
                continue;
            }
            does.push(Does::AsksFor(cluster::change::Change::Recover(
                cluster::Recover {
                    from: from.clone(),
                    on: self.node.clone(),
                    attempt: attempt_of(&id, pair.generation),
                    what: Some(cluster::recover::What::Machine(id)),
                    over: Some(cluster::Over {
                        generation: pair.generation,
                        run: pair.run,
                    }),
                    at: at.unwrap_or_default(),
                    ..Default::default()
                },
            )));
        }
    }

    /// Somebody says to `pair` that `id` is to go on at its standby: its worker,
    /// where its vmm has ended, or a control node, for a rehearsal. Whether this
    /// one is that standby, and takes the machine over with the next turn. If it
    /// has not heard yet that all of the machine waits for it, it does so with
    /// the first turn after that: the worker, which says it, may hear a moment
    /// earlier that it is agreed (see `Witness::takes_over`).
    fn is_handed(&mut self, id: &String, pair: Pair) -> bool {
        let Some((_, agreed)) = &self.copy else {
            return false;
        };
        let machine = agreed.table::<Machines>().get(id);
        let standby = machine.and_then(|machine| machine.standby.as_ref());
        let is_its_own = standby.is_some_and(|its| {
            let named = (&its.node, its.generation, its.run);
            named == (&self.node, pair.generation, self.witness.run())
        });
        let goes_on = is_its_own && pair.run == self.witness.run() && self.cuts.contains_key(id);
        if goes_on {
            self.handed.insert((id.clone(), pair.generation));
        }
        goes_on
    }

    /// A datagram came: what goes back.
    fn hears(&mut self, message: Message, now: Duration) -> Option<Message> {
        match message {
            Message::Asks {
                machine,
                asker,
                question,
                lives,
            } => {
                if lives {
                    self.hears_from(&machine, question.pair, now);
                }
                let yes = self.witness.says_yes(&machine, question);
                yes.then_some(Message::Yes {
                    machine,
                    asker,
                    question,
                })
            }
            Message::Yes {
                machine,
                asker,
                question,
            } => {
                let beside = self
                    .here
                    .get_mut(&machine)
                    .and_then(|here| here.standby.as_mut())
                    .filter(|beside| asker == self.asker && beside.pair == question.pair)?;
                beside.silence.heard(now);
                beside.was_heard = true;
                None
            }
            Message::Lives { node, beat } => {
                if let Some(partner) = self.partners.get_mut(&node) {
                    partner.heard(now);
                    partner.beat = Some(now);
                    partner.ails = (!beat.is_well()).then(|| partner.ails.unwrap_or(now));
                    partner.no_program = beat.no_program.then(|| partner.no_program.unwrap_or(now));
                }
                None
            }
        }
    }

    /// Who asks for the machine's standby speaks for its worker, which lives.
    fn hears_from(&mut self, machine: &String, pair: Pair, now: Duration) {
        let Some((_, agreed)) = &self.copy else {
            return;
        };
        let known = agreed.table::<Machines>().get(machine);
        let known = known.and_then(|machine| machine.standby.as_ref());
        let known =
            known.filter(|known| (known.generation, known.run) == (pair.generation, pair.run));
        if let Some(standby) = known
            && let Some(partner) = self.partners.get_mut(&standby.from)
        {
            partner.heard(now);
        }
    }

    /// Whether anything here has to be looked at every few milliseconds.
    fn is_busy(&self) -> bool {
        !self.partners.is_empty()
            || self.here.values().any(|here| here.standby.is_some())
            || (self.is_current && self.vmms.is_behind())
    }
}

/// Which recovery it is when the standby of `machine` takes it over: the disks
/// lost under it are those that are closed where that one goes on.
pub fn attempt_of(machine: &str, generation: u64) -> String {
    format!("standby-{machine}-{generation}")
}

/// Where a worker takes questions, by what the agreed state has as its
/// address: none while a name is not looked up yet.
type At_<'a> = dyn Fn(&str) -> Option<SocketAddr> + 'a;

/// An address nobody answers at.
const NOWHERE: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);

/// Whether the cluster is to be asked now about the machine and its standby.
/// It is not asked again before `ASKED_AGAIN`.
fn is_due(
    asked: &mut BTreeMap<(String, u64), Duration>,
    (id, generation): (&String, u64),
    now: Duration,
) -> bool {
    let next = asked.entry((id.clone(), generation)).or_default();
    let is_due = now >= *next;
    if is_due {
        *next = now + ASKED_AGAIN;
    }
    is_due
}

fn drawn() -> io::Result<u64> {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(u64::from_ne_bytes(bytes))
}

impl Standbys {
    /// Those of worker `node`, which goes by what `copy` gives.
    pub fn new(
        node: &str,
        key: Key,
        copy: impl Fn() -> Copy + Send + Sync + 'static,
    ) -> io::Result<Arc<Self>> {
        let run = drawn()?;
        Ok(Arc::new(Self {
            run,
            began: Instant::now(),
            copy: Box::new(copy),
            core: Mutex::new(Core::new(node, key, run, drawn()?)),
            orders: Mutex::default(),
            sockets: Mutex::default(),
            left_behind: Mutex::default(),
            woken: tokio::sync::Notify::new(),
            names: Arc::default(),
            key,
        }))
    }

    /// The number this run of the program drew.
    pub fn run(&self) -> u64 {
        self.run
    }

    fn now(&self) -> Duration {
        self.began.elapsed()
    }

    fn at(&self, node: &str) -> Option<SocketAddr> {
        let address = match At::of(node) {
            At::Address(address) => address,
            At::Name(name) => IpAddr::V4(self.names.first_of(name)?),
        };
        Some(SocketAddr::new(address, virtax_cluster::ports::STANDBYS))
    }

    /// Goes by the newest copy.
    fn looks(&self, core: &mut Core) {
        core.takes((self.copy)(), self.now());
    }

    /// How an order reaches the storage server.
    pub fn orders_with(&self, orders: impl Fn(Order) + Send + Sync + 'static) {
        *lock(&self.orders) = Some(Arc::new(orders));
    }

    /// Which vmm has each machine here, by the worker's list.
    pub fn machines_run_in(&self, sockets: Sockets) {
        *lock(&self.sockets) = Some(sockets);
    }

    /// How it is known which machines were recovered from this worker.
    pub fn machines_left_behind(&self, left_behind: LeftBehind) {
        *lock(&self.left_behind) = Some(left_behind);
    }

    /// Whether the vmm that has machine `id` here must hear nothing more of who
    /// stands by. The machine was recovered from this worker, and may be placed
    /// here again already: what the old vmm still holds back is of a time that
    /// never was, and it is ended before the machine starts here anew. That the
    /// machine has no standby would let it leave, and so would another standby
    /// that nothing waits for yet.
    fn is_left_behind(&self, id: &str) -> bool {
        let left_behind = lock(&self.left_behind).clone();
        left_behind.is_some_and(|left_behind| left_behind(&MachineId::from(id)))
    }

    /// Machine `id` is about to be started in the new vmm at `socket`: tells it
    /// who stands by, when the cluster may count on that one already, so that
    /// nothing leaves before a yes of it. The machine must not be started there
    /// when this fails.
    pub async fn begins(&self, id: &MachineId, socket: &Path) -> Result<(), Untold> {
        let word = {
            let mut core = lock(&self.core);
            self.looks(&mut core);
            let word = core.word_to_vmm(&id.0, &|node| self.at(node));
            let gate = word.as_ref().map(|(gate, _)| gate);
            let is_first = core.vmms.begins(&id.0, socket, gate);
            word.filter(|_| is_first)
        };
        let Some((word, continues)) = word else {
            return Ok(());
        };
        let answer = vmms::says(socket, &word, continues).await;
        self.vmm_answers(&id.0, socket, word, answer);
        match answer {
            Answer::Stands(_) => Ok(()),
            Answer::Older | Answer::Failed => Err(Untold(id.clone())),
        }
    }

    /// Whether `pair` is still agreed as the standby of machine `id`, which
    /// runs here, by the newest copy.
    pub fn is_agreed(&self, id: &MachineId, pair: Pair) -> bool {
        let mut core = lock(&self.core);
        self.looks(&mut core);
        core.here
            .get(&id.0)
            .and_then(|here| here.standby.as_ref())
            .is_some_and(|beside| beside.pair == pair)
    }

    /// The same of one that may take the machine over, as the cluster knows that
    /// the machine waits for it.
    pub fn may_take_over(&self, id: &MachineId, pair: Pair) -> bool {
        let mut core = lock(&self.core);
        self.looks(&mut core);
        let beside = core.here.get(&id.0).and_then(|here| here.standby.as_ref());
        beside.is_some_and(|beside| beside.pair == pair && beside.stands)
    }

    /// The standby `pair` of machine `id`, which runs here, is of no use any
    /// more: the cluster is asked to end it, until it has.
    pub fn gives_up(&self, id: &MachineId, pair: Pair) {
        let mut core = lock(&self.core);
        core.given_up.insert((id.0.clone(), pair.generation));
        drop(core);
        self.woken.notify_one();
    }

    /// The vmm of machine `id` ended here, and its standby `pair` said that it goes
    /// on with the machine. It answers nothing from then on, and that is no reason
    /// to end it: whoever asked it gives it up, if the cluster does not agree for
    /// long.
    pub fn is_left_to(&self, id: &MachineId, pair: Pair) {
        let mut core = lock(&self.core);
        core.left_to.insert((id.0.clone(), pair.generation));
    }

    /// This worker has all of cut `number` of machine `id`, whose standby it is
    /// as `pair`, and the pool has the machine's disks up to it, whose logs end
    /// at `at` in it. Whether it goes on from that one from now on, if it has
    /// to, and may say so: not once it has begun to take the machine over.
    pub fn holds(&self, id: &MachineId, pair: Pair, number: u64, at: Vec<cluster::LogAt>) -> bool {
        let mut core = lock(&self.core);
        self.looks(&mut core);
        let holds = core.witness.holds(&id.0, pair, number);
        if holds {
            core.cuts.insert(id.0.clone(), (at, self.now()));
        }
        holds
    }

    /// Somebody says that `id` is to go on at its standby, mostly as its vmm has
    /// ended on its worker: whether this one, that standby `pair`, does so now.
    pub fn is_handed(&self, id: &MachineId, pair: Pair) -> bool {
        let mut core = lock(&self.core);
        self.looks(&mut core);
        let goes_on = core.is_handed(&id.0, pair);
        drop(core);
        self.woken.notify_one();
        goes_on
    }

    fn vmm_answers(&self, id: &str, socket: &Path, word: wire::Gate, answer: Answer) {
        let mut core = lock(&self.core);
        core.vmms.answers(id, socket, word, answer, self.now());
        drop(core);
        self.woken.notify_one();
    }

    /// A conversation with a storage server begins, maybe with one that has
    /// just started: what the last one said and was told is forgotten, before
    /// anything of the new one is heard or answered.
    pub fn talks_anew(&self) {
        lock(&self.core).talks_anew();
    }

    /// Whether the storage server takes words about gates.
    pub fn storage_takes(&self, takes: bool) {
        lock(&self.core).storage.takes = takes;
        self.woken.notify_one();
    }

    /// The storage server says that no flush of `volume` is answered any more
    /// without a yes of that standby.
    pub fn stands(&self, volume: VolumeName, machine: String, pair: Pair) {
        lock(&self.core)
            .storage
            .stand
            .insert(volume, (machine, pair));
        self.woken.notify_one();
    }

    /// The storage server's answer to an [`Order::Reach`].
    pub fn pools_answer(&self, number: u64, reached: bool) {
        lock(&self.core).pools_answer(number, reached, self.now());
    }

    /// What the storage server is told of `volume` as it asks for its record.
    pub fn answers(&self, volume: &VolumeName) -> Option<wire::Gate> {
        let word = {
            let mut core = lock(&self.core);
            self.looks(&mut core);
            core.opens(volume, &|node| self.at(node))
        };
        self.woken.notify_one();
        word
    }

    fn turn(&self) -> (Vec<Does>, bool) {
        let mut core = lock(&self.core);
        self.looks(&mut core);
        let names: Vec<&str> = core
            .here
            .values()
            .filter_map(|here| here.standby.as_ref())
            .map(|beside| beside.at.as_str())
            .filter(|at| matches!(At::of(at), At::Name(_)))
            .collect();
        self.names.addresses(names);
        if let Some(sockets) = &*lock(&self.sockets) {
            let sockets = sockets.read().unwrap_or_else(PoisonError::into_inner);
            core.vmms.run_in(&sockets);
        }
        let does = core.turn(self.now(), &|node| self.at(node));
        (does, core.is_busy())
    }

    /// Whether the agreed state is at the rules that have standbys and does not
    /// know this run of the program.
    fn is_unknown(&self) -> bool {
        let (_, agreed) = (self.copy)();
        virtax_cluster::rules::standby(&agreed) && !lock(&self.core).is_current
    }

    fn hears(&self, message: Message) -> Option<Message> {
        lock(&self.core).hears(message, self.now())
    }
}

/// The machine's vmm does not know of the standby whose yes the machine has to
/// wait for.
#[derive(Debug, thiserror::Error)]
#[error(
    "the vmm does not take who stands by for the machine {0}, which sends nothing without that one's yes"
)]
pub struct Untold(MachineId);

/// Where the standbys of other workers' machines and this worker ask and
/// answer each other: bound before the program says that it is there.
pub struct Voice {
    socket: UdpSocket,
    /// For tests: nothing that comes is heard while this is set.
    #[cfg(test)]
    pub is_deaf: Arc<AtomicBool>,
}

impl Voice {
    pub fn at(listen: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(listen)?;
        socket.set_read_timeout(Some(LOOKS_UP_EVERY))?;
        socket.set_write_timeout(Some(LEAVES_WITHIN))?;
        Ok(Self {
            socket,
            #[cfg(test)]
            is_deaf: Arc::default(),
        })
    }

    fn sends(&self, to: SocketAddr, message: &Message, key: Key) {
        // Lost is lost: everything here is said again.
        if let Some(bytes) = key.seals(message) {
            let _ = self.socket.send_to(&bytes, to);
        }
    }

    /// Hears until `is_over`, and answers at once.
    fn hears(&self, standbys: &Standbys, is_over: &AtomicBool) {
        // One byte more than the longest: a longer one is seen to be none.
        let mut bytes = [0; Key::LONGEST + 1];
        while !is_over.load(Ordering::SeqCst) {
            let heard = self.socket.recv_from(&mut bytes);
            #[cfg(test)]
            if self.is_deaf.load(Ordering::SeqCst) {
                continue;
            }
            match heard {
                Ok((long, from)) => {
                    let message = standbys.key.opens(&bytes[..long]);
                    if let Some(answer) = message.and_then(|message| standbys.hears(message)) {
                        self.sends(from, &answer, standbys.key);
                    }
                }
                Err(error) => match error.kind() {
                    io::ErrorKind::WouldBlock
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::Interrupted
                    | io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::ConnectionReset => {}
                    _ => std::thread::sleep(LOOKS_UP_EVERY),
                },
            }
        }
    }
}

/// The thread that hears: it ends with this, also when that is dropped with
/// all else that runs.
struct Hearing {
    is_over: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Hearing {
    fn begin(voice: &Arc<Voice>, standbys: &Arc<Standbys>) -> io::Result<Self> {
        let is_over = Arc::new(AtomicBool::new(false));
        let (voice, standbys) = (Arc::clone(voice), Arc::clone(standbys));
        let over = Arc::clone(&is_over);
        let thread = std::thread::Builder::new()
            .name(String::from("standbys"))
            .spawn(move || voice.hears(&standbys, &over))?;
        Ok(Self {
            is_over,
            thread: Some(thread),
        })
    }

    async fn ends(mut self) {
        self.is_over.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = tokio::task::spawn_blocking(move || thread.join()).await;
        }
    }
}

impl Drop for Hearing {
    fn drop(&mut self) {
        self.is_over.store(true, Ordering::SeqCst);
    }
}

/// Does what there is to do about standbys until `stop`.
pub async fn keep<C: Agrees>(
    cluster: Arc<C>,
    standbys: Arc<Standbys>,
    voice: Voice,
    stop: CancellationToken,
) -> io::Result<()> {
    let voice = Arc::new(voice);
    let hearing = Hearing::begin(&voice, &standbys)?;
    {
        let (names, woken) = (Arc::clone(&standbys.names), Arc::clone(&standbys));
        let renews = names.keep(
            crate::resolved::resolve,
            crate::resolved::EVERY,
            crate::resolved::AT_MOST,
            move || woken.woken.notify_one(),
        );
        let stop = stop.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = renews => {}
                () = stop.cancelled() => {}
            }
        });
    }
    let mut changes = cluster.changes();
    let mut run_said: Option<Instant> = None;
    while !stop.is_cancelled() {
        let turned = tokio::time::Instant::now();
        let (does, is_busy) = standbys.turn();
        for one in does {
            match one {
                Does::Sends(to, message) => voice.sends(to, &message, standbys.key),
                Does::Orders(order) => {
                    let orders = lock(&standbys.orders).clone();
                    if let Some(orders) = orders {
                        orders(order);
                    }
                }
                Does::Tells {
                    machine,
                    vmm,
                    word,
                    continues,
                } => {
                    let standbys = Arc::clone(&standbys);
                    drop(tokio::spawn(async move {
                        let answer = match standbys.is_left_behind(&machine) {
                            true => Answer::Failed,
                            false => vmms::says(&vmm, &word, continues).await,
                        };
                        standbys.vmm_answers(&machine, &vmm, word, answer);
                    }));
                }
                Does::Says(change) => cluster.register(change),
                Does::AsksFor(change) => drop(tokio::spawn(asks_for(Arc::clone(&cluster), change))),
            }
        }
        // The cluster may be raised to the rules that have standbys while this
        // program runs.
        if run_said.is_none_or(|said| said.elapsed() >= RUN_SAID_AGAIN) && standbys.is_unknown() {
            run_said = Some(Instant::now());
            cluster.first_word();
        }
        let next = async {
            if !is_busy {
                let _ = tokio::time::timeout(RUN_SAID_AGAIN, changes.changed()).await;
            }
            tokio::time::sleep_until(turned + BEATS_EVERY).await;
        };
        tokio::select! {
            () = stop.cancelled() => {}
            () = standbys.woken.notified() => {}
            () = next => {}
        }
    }
    hearing.ends().await;
    Ok(())
}

async fn asks_for<C: Agrees>(cluster: Arc<C>, change: cluster::change::Change) {
    let shown = format!("{change:?}");
    match tokio::time::timeout(ASKED_AT_MOST, cluster.asks_for(change)).await {
        Ok(Ok(())) => tracing::info!(change = shown, "the cluster agreed about a standby"),
        Ok(Err(why)) => tracing::warn!(change = shown, why, "the cluster did not agree"),
        Err(_) => tracing::warn!(change = shown, "the cluster did not answer in time"),
    }
}

#[cfg(test)]
#[path = "standby_tests.rs"]
mod tests;
