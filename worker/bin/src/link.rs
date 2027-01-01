use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use virtax_storage as wire;
use virtax_storage::storage_link_client::StorageLinkClient;

use crate::cluster::Cluster;
use crate::names::*;
use crate::state::{AnyLayer, Change, Saved, segment, wire_layer};

const AGAIN: Duration = Duration::from_millis(500);
pub(crate) const KNOWING: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum LocalLayer {
    Disk(LayerName),
    Memory(MemoryLayerName),
}

impl From<LocalLayer> for wire::AnyLayer {
    fn from(layer: LocalLayer) -> Self {
        Self {
            kind: Some(match layer {
                LocalLayer::Disk(name) => wire::any_layer::Kind::Disk(name.0),
                LocalLayer::Memory(name) => wire::any_layer::Kind::Memory(name.0),
            }),
        }
    }
}

impl TryFrom<wire::AnyLayer> for LocalLayer {
    type Error = ();

    fn try_from(layer: wire::AnyLayer) -> Result<Self, ()> {
        match layer.kind.ok_or(())? {
            wire::any_layer::Kind::Disk(name) => Ok(LocalLayer::Disk(name.into())),
            wire::any_layer::Kind::Memory(name) => Ok(LocalLayer::Memory(name.into())),
            wire::any_layer::Kind::State(_) => Err(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Order {
    Warm(VolumeName),
    /// Warm for a machine on its way here that has not run here: a live
    /// layer this opens is held until the volume is resumed.
    WarmHeld(VolumeName),
    Freeze {
        volume: VolumeName,
        live: LayerName,
    },
    Save(MemoryLayerName),
    Bring(Vec<MemoryLayerName>),
    Keep {
        point: PointId,
        state: Saved,
        seen: Option<SeenFile>,
    },
    Fetch {
        point: PointId,
        seen: bool,
    },
    /// Lets a volume go: `removed` when its machine is removed, which alone
    /// lets go a disk the storage server does not serve.
    Drop {
        volume: VolumeName,
        removed: bool,
    },
    /// Lets a volume go as it is, for a moving machine's switch.
    Release(VolumeName),
    /// Takes a released volume back, as its switch did not happen.
    Resume(VolumeName),
    /// Gives up a released volume another worker has now.
    GiveUp(VolumeName),
    /// Lets go of a volume served here whose record is gone: of `layers`,
    /// those of its layers no other user in the record has, nothing is
    /// frozen, pushed or kept, and it is told let go once nothing of them is
    /// on its way to the pool.
    LetGo {
        volume: VolumeName,
        layers: Vec<LayerName>,
    },
    /// Gets a volume open on another worker ready to be opened here, read as
    /// far as the pool has it, or up to `through`; with `held`, the places
    /// the worker that writes it said its log holds, read before this
    /// worker's view has their grants.
    Follow {
        volume: VolumeName,
        through: Option<u64>,
        held: Vec<(PoolVolumeName, u64)>,
    },
    /// Opens a followed volume here from where the worker it leaves let it
    /// go.
    TakeOver {
        volume: VolumeName,
        live: LayerName,
        end: u64,
        sequence: u64,
        newest: Option<(u32, u64)>,
    },
    /// Stops following a volume.
    Unfollow(VolumeName),
    /// Keeps a volume's log from `from` on, not given back, for the worker
    /// it moves to, which has read its live layer `live` up to there.
    KeepLog {
        volume: VolumeName,
        live: LayerName,
        from: u64,
    },
    Grow {
        volume: VolumeName,
        size: u64,
    },
    Forget(Vec<LocalLayer>),
    /// Keep these layers and points' states whole on this worker's own disk,
    /// whatever its room; only to a server that said it keeps pins.
    Pin {
        layers: Vec<LocalLayer>,
        states: Vec<PointId>,
    },
    /// Keep these as anything in the pool again: while there is room.
    Unpin {
        layers: Vec<LocalLayer>,
        states: Vec<PointId>,
    },
    Local,
    /// The storage server's store, new to it, is known, once each of
    /// `volumes` (those open here) is looked at against it.
    KnownStore {
        store: String,
        volumes: Vec<VolumeName>,
    },
    /// Lets go of the bytes of segments this worker gave back that no
    /// worker reads any more, in pool volumes that said they do; each with
    /// the layer the cluster freed it of, where no give-back of this worker's
    /// freed it, for the storage server to delete what it wrote for it.
    Delete(Vec<(PoolVolumeName, u64, Option<AnyLayer>)>),
    /// Closes a volume recovered from a worker that is gone, for recovery
    /// `attempt`, from what that worker left in the pool.
    CloseLost {
        volume: VolumeName,
        attempt: String,
        /// Where a cut of its machine has the logs of its layers, if the
        /// machine goes on from one: they are closed there.
        at: Vec<LogAt>,
    },
    /// Lets go of what is here of a volume recovered from this worker:
    /// `layers`, and each other layer of it that is not whole. Nothing of it
    /// goes into the pool any more.
    ForgetLost {
        volume: VolumeName,
        layers: BTreeSet<LayerName>,
    },
    /// Says whether a write of one of these disk layers may be on its way to
    /// the pool, and since when the connections there are the same.
    Quiet(BTreeSet<LayerName>),
    /// Has the flushes of a volume open here wait for the pool, or no longer;
    /// the answer names `number`.
    FlushesWait {
        volume: VolumeName,
        wait: bool,
        number: u64,
    },
    /// Who stands by for the machine that has a volume: see [`crate::standby`].
    Gate {
        volume: VolumeName,
        word: wire::Gate,
    },
    /// Whether this worker reaches its pools.
    Reach(u64),
    /// How far the logs of these volumes go now, while their machine stands
    /// still for a cut: heard as [`Heard::cuts`] has it.
    ///
    /// It is for the machine's standby of that generation.
    Cut {
        number: u64,
        generation: u64,
        volumes: Vec<VolumeName>,
    },
    /// The standby of the machine has a cut with this volume's log up to `end`:
    /// checkpoints may reach as far.
    CheckpointsTo {
        volume: VolumeName,
        live: LayerName,
        end: u64,
    },
}

/// How far the log of a live layer goes: its end, and the sequence of what is
/// written after that.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogAt {
    pub layer: LayerName,
    pub end: u64,
    pub sequence: u64,
}

impl From<crate::state::LiveLeft> for LogAt {
    fn from(at: crate::state::LiveLeft) -> Self {
        Self {
            layer: at.layer,
            end: at.end,
            sequence: at.sequence,
        }
    }
}

impl From<LogAt> for wire::LogAt {
    fn from(at: LogAt) -> Self {
        Self {
            layer: at.layer.0,
            end: at.end,
            sequence: at.sequence,
        }
    }
}

impl From<wire::LogAt> for LogAt {
    fn from(at: wire::LogAt) -> Self {
        Self {
            layer: at.layer.into(),
            end: at.end,
            sequence: at.sequence,
        }
    }
}

/// What the storage server answered to an [`Order::Cut`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisksCut {
    /// Those of the volumes that are open here and take writes.
    pub disks: Vec<(VolumeName, LogAt)>,
    /// Whether the pool has all of it by now.
    pub kept: bool,
}

impl From<Order> for wire::Ordered {
    fn from(order: Order) -> Self {
        ordered_wire(order, None)
    }
}

fn ordered_wire(order: Order, trace: Option<virtax_program::TraceContext>) -> wire::Ordered {
    use wire::ordered::Order as O;
    let trace = match &order {
        Order::Local => None,
        _ => trace.map(|tc| wire::TraceContext {
            traceparent: tc.traceparent,
            tracestate: tc.tracestate,
        }),
    };
    wire::Ordered {
        order: Some(match order {
            Order::Warm(volume) => O::Warm(wire::OrderWarm {
                volume: volume.0,
                until_resumed: false,
            }),
            Order::WarmHeld(volume) => O::Warm(wire::OrderWarm {
                volume: volume.0,
                until_resumed: true,
            }),
            Order::Freeze { volume, live } => O::Freeze(wire::OrderFreeze {
                volume: volume.0,
                live: live.0,
            }),
            Order::Save(layer) => O::Save(wire::OrderSave { layer: layer.0 }),
            Order::Bring(layers) => O::Bring(wire::OrderBring {
                layers: layers.into_iter().map(|layer| layer.0).collect(),
            }),
            Order::Keep { point, state, seen } => O::Keep(wire::OrderKeep {
                point: point.0,
                state: state.0,
                seen: seen.map(|seen| wire::Seen {
                    assets: seen.assets,
                    file: seen.file.display().to_string(),
                }),
            }),
            Order::Fetch { point, seen } => O::Fetch(wire::OrderFetch {
                point: point.0,
                seen,
            }),
            Order::Drop { volume, removed } => O::Drop(wire::OrderDrop {
                volume: volume.0,
                removed,
            }),
            Order::Release(volume) => O::Release(wire::OrderRelease { volume: volume.0 }),
            Order::Resume(volume) => O::Resume(wire::OrderResume { volume: volume.0 }),
            Order::GiveUp(volume) => O::GiveUp(wire::OrderGiveUp { volume: volume.0 }),
            Order::LetGo { volume, layers } => O::LetGo(wire::OrderLetGo {
                volume: volume.0,
                layers: layers.into_iter().map(|layer| layer.0).collect(),
            }),
            Order::Follow {
                volume,
                through: None,
                ..
            } => O::Follow(wire::OrderFollow { volume: volume.0 }),
            Order::Follow {
                volume,
                through: Some(through),
                held,
            } => O::FollowTo(wire::OrderFollowTo {
                volume: volume.0,
                through,
                held: held
                    .into_iter()
                    .map(|(on, at)| wire::Segment {
                        on: on.0,
                        at,
                        r#use: None,
                    })
                    .collect(),
            }),
            Order::TakeOver {
                volume,
                live,
                end,
                sequence,
                newest,
            } => O::TakeOver(wire::OrderTakeOver {
                volume: volume.0,
                live: live.0,
                end,
                sequence,
                newest_slot: newest.map(|(slot, _)| slot),
                newest_at: newest.map(|(_, at)| at),
                until_resumed: true,
            }),
            Order::Unfollow(volume) => O::Unfollow(wire::OrderUnfollow { volume: volume.0 }),
            Order::KeepLog { volume, live, from } => O::KeepLog(wire::OrderKeepLog {
                volume: volume.0,
                live: live.0,
                from,
            }),
            Order::Delete(segments) => O::Delete(wire::OrderDelete {
                segments: segments
                    .into_iter()
                    .map(|(on, at, freed)| wire::Segment {
                        on: on.0,
                        at,
                        r#use: freed.map(|layer| {
                            wire::segment::Use::Sealed(wire::Sealed {
                                layer: Some(wire_layer(&layer)),
                            })
                        }),
                    })
                    .collect(),
            }),
            Order::Grow { volume, size } => O::Grow(wire::OrderGrow {
                volume: volume.0,
                size,
            }),
            Order::KnownStore { store, volumes } => O::KnownStore(wire::OrderKnownStore {
                store,
                volumes: volumes.into_iter().map(|volume| volume.0).collect(),
            }),
            Order::Forget(layers) => O::Forget(wire::OrderForget {
                layers: layers.into_iter().map(Into::into).collect(),
            }),
            Order::Local => O::Local(wire::OrderLocal {}),
            Order::Pin { layers, states } => O::Pin(wire::OrderPin {
                layers: layers.into_iter().map(Into::into).collect(),
                states: states.into_iter().map(|point| point.0).collect(),
            }),
            Order::Unpin { layers, states } => O::Unpin(wire::OrderUnpin {
                layers: layers.into_iter().map(Into::into).collect(),
                states: states.into_iter().map(|point| point.0).collect(),
            }),
            Order::CloseLost {
                volume,
                attempt,
                at,
            } => O::CloseLost(wire::OrderCloseLost {
                volume: volume.0,
                attempt,
                at: at.into_iter().map(Into::into).collect(),
            }),
            Order::ForgetLost { volume, layers } => O::ForgetLost(wire::OrderForgetLost {
                volume: volume.0,
                layers: layers.into_iter().map(|layer| layer.0).collect(),
            }),
            Order::Quiet(layers) => O::Quiet(wire::OrderQuiet {
                layers: layers.into_iter().map(|layer| layer.0).collect(),
            }),
            Order::FlushesWait {
                volume,
                wait,
                number,
            } => O::FlushesWait(wire::OrderFlushesWait {
                volume: volume.0,
                wait,
                number,
            }),
            Order::Gate { volume, word } => O::Gate(wire::OrderGate {
                volume: volume.0,
                gate: Some(word),
            }),
            Order::Reach(number) => O::Reach(wire::OrderReach { number }),
            Order::Cut {
                number,
                generation,
                volumes,
            } => O::Cut(wire::OrderCut {
                number,
                generation,
                volumes: volumes.into_iter().map(|volume| volume.0).collect(),
            }),
            Order::CheckpointsTo { volume, live, end } => {
                O::CheckpointsTo(wire::OrderCheckpointsTo {
                    volume: volume.0,
                    live: live.0,
                    end,
                })
            }
        }),
        trace,
    }
}

fn local_layers(layers: Vec<wire::AnyLayer>) -> Result<Vec<LocalLayer>, ()> {
    layers.into_iter().map(LocalLayer::try_from).collect()
}

impl TryFrom<wire::Ordered> for Order {
    type Error = ();

    fn try_from(ordered: wire::Ordered) -> Result<Self, ()> {
        use wire::ordered::Order as O;
        Ok(match ordered.order.ok_or(())? {
            O::Warm(warm) if warm.until_resumed => Order::WarmHeld(warm.volume.into()),
            O::Warm(warm) => Order::Warm(warm.volume.into()),
            O::Freeze(freeze) => Order::Freeze {
                volume: freeze.volume.into(),
                live: freeze.live.into(),
            },
            O::Save(save) => Order::Save(save.layer.into()),
            O::Bring(bring) => Order::Bring(bring.layers.into_iter().map(Into::into).collect()),
            O::Keep(keep) => Order::Keep {
                point: keep.point.into(),
                state: Saved(keep.state),
                seen: keep.seen.map(SeenFile::from),
            },
            O::Fetch(fetch) => Order::Fetch {
                point: fetch.point.into(),
                seen: fetch.seen,
            },
            O::Drop(drop) => Order::Drop {
                volume: drop.volume.into(),
                removed: drop.removed,
            },
            O::Release(release) => Order::Release(release.volume.into()),
            O::Resume(resume) => Order::Resume(resume.volume.into()),
            O::GiveUp(give_up) => Order::GiveUp(give_up.volume.into()),
            O::LetGo(let_go) => Order::LetGo {
                volume: let_go.volume.into(),
                layers: let_go.layers.into_iter().map(LayerName::from).collect(),
            },
            O::Follow(follow) => Order::Follow {
                volume: follow.volume.into(),
                through: None,
                held: Vec::new(),
            },
            O::FollowTo(follow) => Order::Follow {
                volume: follow.volume.into(),
                through: Some(follow.through),
                held: follow
                    .held
                    .into_iter()
                    .map(|segment| (segment.on.into(), segment.at))
                    .collect(),
            },
            O::TakeOver(take) => Order::TakeOver {
                volume: take.volume.into(),
                live: take.live.into(),
                end: take.end,
                sequence: take.sequence,
                newest: take.newest_slot.zip(take.newest_at),
            },
            O::Unfollow(unfollow) => Order::Unfollow(unfollow.volume.into()),
            O::KeepLog(keep) => Order::KeepLog {
                volume: keep.volume.into(),
                live: LayerName::from(keep.live.as_str()),
                from: keep.from,
            },
            O::Forget(forget) => Order::Forget(
                forget
                    .layers
                    .into_iter()
                    .map(LocalLayer::try_from)
                    .collect::<Result<_, _>>()?,
            ),
            O::Local(wire::OrderLocal {}) => Order::Local,
            O::Grow(grow) => Order::Grow {
                volume: grow.volume.into(),
                size: grow.size,
            },
            O::KnownStore(known) => Order::KnownStore {
                store: known.store,
                volumes: known.volumes.into_iter().map(VolumeName::from).collect(),
            },
            O::Pin(pin) => Order::Pin {
                layers: local_layers(pin.layers)?,
                states: pin.states.into_iter().map(PointId::from).collect(),
            },
            O::Unpin(unpin) => Order::Unpin {
                layers: local_layers(unpin.layers)?,
                states: unpin.states.into_iter().map(PointId::from).collect(),
            },
            O::Delete(delete) => Order::Delete(
                delete
                    .segments
                    .into_iter()
                    .map(|segment| {
                        let freed = match segment.r#use {
                            Some(wire::segment::Use::Sealed(sealed)) => layer(sealed.layer),
                            _ => None,
                        };
                        (PoolVolumeName::from(segment.on), segment.at, freed)
                    })
                    .collect(),
            ),
            O::CloseLost(close) => Order::CloseLost {
                volume: close.volume.into(),
                attempt: close.attempt,
                at: close.at.into_iter().map(Into::into).collect(),
            },
            O::ForgetLost(forget) => Order::ForgetLost {
                volume: forget.volume.into(),
                layers: forget.layers.into_iter().map(LayerName::from).collect(),
            },
            O::Quiet(quiet) => {
                Order::Quiet(quiet.layers.into_iter().map(LayerName::from).collect())
            }
            O::FlushesWait(flushes) => Order::FlushesWait {
                volume: flushes.volume.into(),
                wait: flushes.wait,
                number: flushes.number,
            },
            O::Gate(gate) => Order::Gate {
                volume: gate.volume.into(),
                word: gate.gate.unwrap_or_default(),
            },
            O::Reach(reach) => Order::Reach(reach.number),
            O::Cut(cut) => Order::Cut {
                number: cut.number,
                generation: cut.generation,
                volumes: cut.volumes.into_iter().map(VolumeName::from).collect(),
            },
            O::CheckpointsTo(to) => Order::CheckpointsTo {
                volume: to.volume.into(),
                live: to.live.into(),
                end: to.end,
            },
        })
    }
}

/// An oci machine's assets exactly as it saw them, as one file on this
/// worker, with their name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenFile {
    pub assets: String,
    pub file: PathBuf,
}

impl From<wire::Seen> for SeenFile {
    fn from(seen: wire::Seen) -> Self {
        Self {
            assets: seen.assets,
            file: seen.file.into(),
        }
    }
}

/// A lost volume as the storage server closed it: every place each of its lost
/// layers is made of, and its new live layer, when it has one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Closed {
    pub attempt: String,
    pub layers: Vec<(LayerName, Vec<(PoolVolumeName, u64)>)>,
    pub live: Option<LayerName>,
}

/// What the storage server last said of the writes of the disk layers it was
/// asked about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quiet {
    pub layers: BTreeSet<LayerName>,
    /// Those a write of which may be on its way to the pool.
    pub writing: BTreeSet<LayerName>,
    /// Since when no connection to a pool volume was lost or made; none when
    /// one of them cannot say.
    pub unchanged_for: Option<Duration>,
}

/// The last order about the flushes of a volume on this link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushesOrdered {
    pub number: u64,
    pub wait: bool,
    /// The machine's wish it was given for.
    pub wish: u64,
    /// Whether they wait, once the storage server said so.
    pub answered: Option<bool>,
}

/// `saved` of the `of` bytes of a layer of memory are in the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Saving {
    pub saved: u64,
    pub of: u64,
}

#[derive(Debug, Default)]
pub struct Heard {
    pub failed: Vec<(Order, String)>,
    pub warm: BTreeSet<VolumeName>,
    pub dropped: BTreeSet<VolumeName>,
    /// The volumes let go as they are, each as the storage server left it.
    pub released: BTreeMap<VolumeName, crate::state::Released>,
    /// The storage server does not know the order to let a volume go as it
    /// is: it is older than this worker.
    pub release_unknown: bool,
    /// Whether the storage server said it takes KeepLog orders: one of a
    /// build before would refuse one as an order of no kind, taken for a
    /// release it does not know.
    pub keeps_logs: bool,
    /// Whether the storage server said it takes Pin and Unpin: one of a build
    /// before would refuse either as an order of no kind.
    pub keeps_pins: bool,
    /// Whether the storage server said it takes LetGo: one of a build before
    /// would refuse it as an order of no kind.
    pub lets_go: bool,
    /// How far each layer or point's state ordered pinned is on this worker's
    /// own disk, as the storage server last told it on this link.
    pub pinned: BTreeMap<crate::state::AnyLayer, PinnedHere>,
    /// The pool volumes the storage server said let go of a given-back
    /// segment's bytes when ordered: none from a server of a build before.
    pub deletes_given_back: BTreeSet<PoolVolumeName>,
    /// The released volumes taken back since they were last ordered.
    pub resumed: BTreeSet<VolumeName>,
    /// The volumes taken over here that the storage server holds released
    /// until they are resumed: their live layers take no write yet.
    pub held: BTreeSet<VolumeName>,
    /// The volumes given up as they were taken over, not warm here since:
    /// the storage server said so.
    pub given_up: BTreeSet<VolumeName>,
    /// The volumes ordered given up whose answer has not come.
    pub giving_up: BTreeSet<VolumeName>,
    /// The volumes told warm while a GiveUp of them was waiting: a TakeOver
    /// that landed ahead of it, which the GiveUp then gave up.
    pub landed_while_giving_up: BTreeSet<VolumeName>,
    /// Whether the storage server holds a volume taken over until it is
    /// resumed, as it said on this link: one of a build before does not, and
    /// never sees a GiveUp for a volume it was not told held. None until this
    /// link's word of it.
    pub server_holds: Option<bool>,
    /// The volumes whose GiveUp the storage server refused because their live
    /// layer takes writes here (resumed meanwhile): let go by a Drop. Any
    /// other failure of a GiveUp is retried as a GiveUp.
    pub give_up_refused: BTreeSet<VolumeName>,
    /// How far each volume open on another worker is followed here.
    pub followed: BTreeMap<VolumeName, crate::state::Followed>,
    /// How far each disk layer of this worker is in the pool, and the end of
    /// its log then.
    pub pushed: BTreeMap<LayerName, (u64, u64)>,
    pub fetched: BTreeMap<PointId, Saved>,
    /// How far each save of a layer of memory this worker's storage server
    /// is making has come, until the layer is whole.
    pub saving: BTreeMap<MemoryLayerName, Saving>,
    pub seen: BTreeMap<PointId, SeenFile>,
    pub frozen: BTreeMap<VolumeName, LayerName>,
    /// The layer each warm volume's writes went to when its storage server
    /// last said it was warm; a freeze since is in `frozen`, which a warm
    /// that names its layer clears, so the storage server's last word wins.
    pub lives: BTreeMap<VolumeName, LayerName>,
    pub local: Option<Vec<LocalLayer>>,
    pub kept: BTreeSet<PointId>,
    pub saved: BTreeSet<MemoryLayerName>,
    /// The volumes the storage server does not serve, each with its live
    /// layer: not in its store, which is new to it. Until they are dropped,
    /// or open here again.
    pub behind: BTreeMap<VolumeName, LayerName>,
    /// Those of `behind` a layer of which is here only as it was before the
    /// kernel last started: the pool may have more of it, writes a flush was
    /// answered for, so the volume is recovered from there.
    pub cut: BTreeSet<VolumeName>,
    /// Whether the storage server said it closes volumes recovered from a
    /// worker that is gone.
    pub closes_lost: bool,
    /// Whether the storage server said it lets go of what was recovered from
    /// this worker, and says how quiet its writes are.
    pub forgets_lost: bool,
    /// Whether the storage server said it has flushes wait for the pool.
    pub flushes_wait: bool,
    /// The volumes closed here, until they are open.
    pub closed: BTreeMap<VolumeName, Closed>,
    /// Every layer of each volume the storage server ever said it let go of as
    /// recovered from this worker. It stays true, on whatever link.
    pub forgot_lost: BTreeMap<VolumeName, BTreeSet<LayerName>>,
    pub quiet: Option<Quiet>,
    pub flushes: BTreeMap<VolumeName, FlushesOrdered>,
    /// Whether the storage server said it takes orders for cuts.
    pub takes_cuts: bool,
    /// The cuts it was asked for on this link that nobody took yet, by number.
    pub cuts: BTreeMap<u64, Option<DisksCut>>,
    /// The storage server's store as it said on this link.
    pub store: Option<Store>,
    /// Whether the storage server has told its Sizes on this conversation:
    /// until it has, what it says of its store is not known.
    pub sized: bool,
}

/// A storage server's local store, by its identity, and whether it is new to
/// the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Store {
    pub id: String,
    pub fresh: bool,
    /// The server tells its Sizes again once a KnownStore makes its store
    /// known, and has not said its store is known on this conversation yet.
    pub unknown: bool,
    /// How many KnownStores of it failed in a row, and when the next may be
    /// ordered: a KnownStore that keeps failing is ordered again after a
    /// pause that grows, not at every look.
    pub failed: u32,
    pub again_at: Option<Instant>,
}

/// The pause before a failed KnownStore is ordered again, after the first
/// failure; it doubles with each failure in a row, up to the most.
const KNOWN_AGAIN_FIRST: Duration = Duration::from_secs(1);
const KNOWN_AGAIN_MOST: Duration = Duration::from_secs(60);

impl Store {
    /// The pause before the next KnownStore, `failed` having failed in a row.
    fn pause(failed: u32) -> Duration {
        KNOWN_AGAIN_FIRST
            .saturating_mul(1u32 << failed.saturating_sub(1).min(16))
            .min(KNOWN_AGAIN_MOST)
    }
}

impl Heard {
    /// Whether the storage server has said, on this link or an earlier one of
    /// this worker's program, which layer it writes `volume`'s writes to: the
    /// layer of its last freeze, or the one it named with the volume warm, or
    /// that it has the volume warm and names no layer (a build before, which
    /// does not say). A release and a resume take the volume out of `warm`
    /// but leave what it writes known. After the storage server starts again
    /// this may be the earlier link's word until the volume is told warm
    /// again; that does no harm, since it opens the same live layer again.
    pub fn says_what_it_writes(&self, volume: &VolumeName) -> bool {
        self.frozen.contains_key(volume)
            || self.lives.contains_key(volume)
            || self.warm.contains(volume)
    }

    /// Forgets what the storage server said on the link before: a new
    /// conversation may be with a server of another build, which says again
    /// what it holds and whether it keeps logs, Sizes last of all.
    /// Whether a warm waits: the storage server has not told its Sizes on
    /// this conversation, or its store is new and the KnownStore that makes
    /// it known is not answered yet. A first open on a new store is refused,
    /// so a disk plugged or made while the worker's KnownStore is on its way
    /// would be refused for good.
    pub fn warms_wait(&self) -> bool {
        !self.sized || self.store.as_ref().is_some_and(|store| store.unknown)
    }

    fn forget_what_the_link_said(&mut self) {
        self.sized = false;
        self.held.clear();
        self.behind.clear();
        self.cut.clear();
        self.closes_lost = false;
        self.forgets_lost = false;
        self.flushes_wait = false;
        self.closed.clear();
        self.quiet = None;
        self.flushes.clear();
        self.takes_cuts = false;
        self.cuts.clear();
        self.store = None;
        self.server_holds = None;
        self.keeps_logs = false;
        self.keeps_pins = false;
        self.lets_go = false;
        self.pinned.clear();
        self.deletes_given_back.clear();
    }

    /// The layers of `volume` this worker lost with it, as `fences` has them,
    /// that the storage server has not said yet that it let go of: while there
    /// is one, what is here of the volume is from before it was recovered. None
    /// while that is not known: on each new link the storage server says first
    /// what it let go of, and only then what it holds.
    pub fn owed(
        &self,
        fences: &[(LayerName, VolumeName)],
        volume: &VolumeName,
    ) -> Option<BTreeSet<LayerName>> {
        let forgot = self.forgot_lost.get(volume);
        let owed: BTreeSet<LayerName> = fences
            .iter()
            .filter(|(layer, of)| {
                of == volume && !forgot.is_some_and(|forgot| forgot.contains(layer))
            })
            .map(|(layer, _)| layer.clone())
            .collect();
        (owed.is_empty() || self.server_holds.is_some()).then_some(owed)
    }

    /// The storage server let go of `layers` of `volume`, all it ever did, as
    /// recovered from this worker. What it said of the volume before the last
    /// of them went is of what is gone.
    fn forgot(&mut self, volume: VolumeName, layers: BTreeSet<LayerName>) {
        let known = self.forgot_lost.entry(volume.clone()).or_default();
        if layers.is_subset(known) {
            return;
        }
        for layer in &layers {
            self.pushed.remove(layer);
        }
        known.extend(layers);
        self.warm.remove(&volume);
        self.released.remove(&volume);
        self.resumed.remove(&volume);
        self.held.remove(&volume);
        self.given_up.remove(&volume);
        self.giving_up.remove(&volume);
        self.landed_while_giving_up.remove(&volume);
        self.give_up_refused.remove(&volume);
        self.followed.remove(&volume);
        self.frozen.remove(&volume);
        self.lives.remove(&volume);
        self.behind.remove(&volume);
        self.cut.remove(&volume);
        self.flushes.remove(&volume);
    }
}

/// How far something ordered pinned is on this worker's own disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinnedHere {
    Whole,
    /// Not all of it yet: being fetched, or short of this much room.
    Lacking {
        room: u64,
    },
}

pub struct Hearing {
    heard: Mutex<Heard>,
    changed: watch::Sender<u64>,
    unanswered: Mutex<Vec<Order>>,
    last_heard: Mutex<Instant>,
    disk: Mutex<Option<Disk>>,
    left: Mutex<BTreeMap<VolumeName, crate::state::LiveLeft>>,
    /// The storage server's volume questions not answered yet, and since
    /// when: each waits for this worker's view to catch up.
    volume_questions: Mutex<BTreeMap<u64, Instant>>,
    /// What the storage server told whole or kept of layers and points'
    /// states the cluster has no record of any more, for it to forget, so
    /// that it never tells them again.
    forgets: Mutex<Vec<AnyLayer>>,
    /// Whether this link has said that its storage server cannot forget a
    /// point's state yet.
    cannot_forget_said: std::sync::atomic::AtomicBool,
    /// How many conversations with the storage server have begun.
    conversations: std::sync::atomic::AtomicU64,
    /// The number of the last order about a volume's flushes.
    flushes_ordered: std::sync::atomic::AtomicU64,
    /// The layers this worker's program writes to the pool itself (a make):
    /// told as kept with what the storage server keeps, so that no place of
    /// one is taken as written by no one. One whose writes may still reach
    /// the pool stays until the program starts again.
    written_here: Mutex<BTreeMap<AnyLayer, usize>>,
    /// What the storage server last told it keeps, the layers this program
    /// writes with it, and on which conversation.
    last_local: Mutex<Option<(u64, BTreeSet<AnyLayer>)>>,
    /// The segments the storage server told given back in pool volumes that
    /// let go of their bytes, for this worker to delete once no worker reads
    /// them.
    given_back: Mutex<Vec<(PoolVolumeName, u64)>>,
    /// The segments of orders to delete whose deletes the storage server
    /// told ended: none of their requests can land after it.
    deleted: Mutex<Vec<(PoolVolumeName, u64)>>,
    /// The places held for deletes, shared with this worker's deletes and
    /// its grants: what the storage server tells it is still deleting goes
    /// in at once, before any question of its is answered.
    held_for_deletes: Arc<Mutex<crate::state::Places>>,
    /// The segments the storage server told it is still deleting, for this
    /// worker's deletes to hold until each is told deleted.
    deleting: Mutex<Vec<(PoolVolumeName, u64)>>,
}

/// The worker's own disk for local data, as the storage server last told it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Disk {
    pub size: u64,
    pub used: u64,
    pub unpushed: u64,
    pub cached: u64,
}

impl Default for Hearing {
    fn default() -> Self {
        Self {
            heard: Mutex::default(),
            changed: watch::Sender::default(),
            unanswered: Mutex::default(),
            last_heard: Mutex::new(Instant::now()),
            volume_questions: Mutex::default(),
            disk: Mutex::new(None),
            left: Mutex::default(),
            forgets: Mutex::default(),
            cannot_forget_said: std::sync::atomic::AtomicBool::new(false),
            conversations: std::sync::atomic::AtomicU64::new(0),
            flushes_ordered: std::sync::atomic::AtomicU64::new(0),
            given_back: Mutex::default(),
            deleted: Mutex::default(),
            held_for_deletes: Arc::default(),
            deleting: Mutex::default(),
            written_here: Mutex::default(),
            last_local: Mutex::default(),
        }
    }
}

/// Why a Drop is failed that the storage server told dropped although it
/// does not serve the volume and the Drop was not for a removal.
pub const DROPPED_NOT_SERVED: &str = "told dropped a disk the storage server does not serve, whose machine is not removed: the disk stays held here, and nothing of the drop is taken";

/// Why an order is failed that the storage server was given on a
/// conversation that ended before it answered.
pub const STARTED_AGAIN: &str =
    "the storage server started again before it answered: the order is given again on the next try";

impl Order {
    /// Whether the storage server answers the order, by telling what it
    /// did or that it failed.
    fn is_answered(&self) -> bool {
        match self {
            Order::Warm(_)
            | Order::WarmHeld(_)
            | Order::Freeze { .. }
            | Order::Save(_)
            | Order::Bring(_)
            | Order::Keep { .. }
            | Order::Fetch { .. }
            | Order::Drop { .. }
            | Order::Release(_)
            | Order::Resume(_)
            | Order::GiveUp(_)
            | Order::LetGo { .. }
            | Order::Follow { .. }
            | Order::TakeOver { .. }
            | Order::CloseLost { .. }
            | Order::ForgetLost { .. } => true,
            Order::Quiet(_)
            | Order::FlushesWait { .. }
            | Order::Gate { .. }
            | Order::Reach(_)
            | Order::Cut { .. }
            | Order::CheckpointsTo { .. }
            | Order::Grow { .. }
            | Order::KnownStore { .. }
            | Order::Forget(_)
            | Order::Pin { .. }
            | Order::Unpin { .. }
            | Order::Local
            | Order::Unfollow(_)
            | Order::KeepLog { .. }
            | Order::Delete(_) => false,
        }
    }

    /// Whether the order may be given again while the storage server may
    /// still be carrying it out: what it does a second time changes nothing.
    /// A save or a bring writes a layer of memory again, and a freeze makes
    /// another layer, so those are given once only.
    pub fn is_repeatable(&self) -> bool {
        match self {
            Order::Warm(_)
            | Order::WarmHeld(_)
            | Order::Keep { .. }
            | Order::Fetch { .. }
            | Order::Drop { .. }
            | Order::Release(_)
            | Order::Resume(_)
            | Order::GiveUp(_)
            | Order::LetGo { .. }
            | Order::Follow { .. }
            | Order::TakeOver { .. }
            | Order::Unfollow(_)
            | Order::Pin { .. }
            | Order::Unpin { .. }
            | Order::KeepLog { .. }
            | Order::Delete(_)
            | Order::CloseLost { .. }
            | Order::ForgetLost { .. }
            | Order::Quiet(_)
            | Order::FlushesWait { .. }
            | Order::Gate { .. }
            | Order::Reach(_)
            | Order::CheckpointsTo { .. } => true,
            Order::Freeze { .. }
            | Order::Save(_)
            | Order::Bring(_)
            | Order::Grow { .. }
            | Order::KnownStore { .. }
            | Order::Forget(_)
            | Order::Cut { .. }
            | Order::Local => false,
        }
    }

    /// Whether the order is given again on a new conversation with the
    /// storage server, when it went unanswered on the one before: a
    /// repeatable order, and a save or a bring, which the server that
    /// started again is not carrying out, and which skips a layer whole or
    /// held already.
    fn is_given_again(&self) -> bool {
        self.is_repeatable() || matches!(self, Order::Save(_) | Order::Bring(_))
    }

    /// The volume the order is about, when it is about one.
    pub fn volume(&self) -> Option<&VolumeName> {
        match self {
            Order::Warm(volume)
            | Order::WarmHeld(volume)
            | Order::Freeze { volume, .. }
            | Order::Drop { volume, .. }
            | Order::Release(volume)
            | Order::Resume(volume)
            | Order::GiveUp(volume)
            | Order::LetGo { volume, .. }
            | Order::Follow { volume, .. }
            | Order::Unfollow(volume)
            | Order::TakeOver { volume, .. }
            | Order::KeepLog { volume, .. }
            | Order::Grow { volume, .. }
            | Order::CloseLost { volume, .. }
            | Order::ForgetLost { volume, .. }
            | Order::FlushesWait { volume, .. }
            | Order::Gate { volume, .. }
            | Order::CheckpointsTo { volume, .. } => Some(volume),
            Order::Save(_)
            | Order::Bring(_)
            | Order::Keep { .. }
            | Order::Fetch { .. }
            | Order::KnownStore { .. }
            | Order::Forget(_)
            | Order::Pin { .. }
            | Order::Unpin { .. }
            | Order::Local
            | Order::Delete(_)
            | Order::Quiet(_)
            | Order::Cut { .. }
            | Order::Reach(_) => None,
        }
    }

    /// Whether `other` is the same order, for the same thing.
    fn same(&self, other: &Order) -> bool {
        match (self, other) {
            (Order::Keep { point, .. }, Order::Keep { point: other, .. }) => point == other,
            _ => self == other,
        }
    }
}

impl Hearing {
    /// `layer` is written to the pool by one more make of this worker's
    /// program from now on.
    pub fn writes(&self, layer: AnyLayer) {
        *self
            .written_here
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(layer)
            .or_default() += 1;
    }

    /// Nothing of one make's writes of `layer` is on its way to the pool:
    /// it is written here no more once no other make writes it.
    pub fn wrote(&self, layer: &AnyLayer) {
        let mut written = self
            .written_here
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(makes) = written.get_mut(layer) {
            *makes -= 1;
            if *makes == 0 {
                written.remove(layer);
            }
        }
    }

    /// Whether the storage server has said on its present conversation what
    /// it keeps and writes, and `layer` was not of it: nothing of `layer`
    /// was on its way to the pool then.
    pub fn told_not_written(&self, layer: &AnyLayer) -> bool {
        self.last_local
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(|(conversation, kept)| {
                *conversation == self.conversations() && !kept.contains(layer)
            })
    }

    /// The layers this program writes to the pool itself.
    pub fn written_here(&self) -> BTreeSet<AnyLayer> {
        self.written_here
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    /// Keeps `layer` for the storage server to forget what it told of it.
    fn forget_told(&self, layer: AnyLayer) {
        self.forgets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(layer);
    }

    /// Whether this is the first time on this link that something is said
    /// once per link.
    fn say_once_per_link(&self) -> bool {
        !self
            .cannot_forget_said
            .swap(true, std::sync::atomic::Ordering::Relaxed)
    }

    /// The segments told given back in pool volumes that let go of their
    /// bytes, since this was last asked.
    pub fn take_given_back(&self) -> Vec<(PoolVolumeName, u64)> {
        std::mem::take(
            &mut *self
                .given_back
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// A hearing that puts what the storage server says it is still
    /// deleting in `held_for_deletes`.
    #[cfg(test)]
    pub fn holding(held_for_deletes: Arc<Mutex<crate::state::Places>>) -> Self {
        Self {
            held_for_deletes,
            ..Self::default()
        }
    }

    /// The segments the storage server told it is still deleting and this
    /// worker's deletes have not taken yet, left where they are: what a
    /// publish of the places held for deletes adds, so as not to wipe them.
    pub fn deleting_untaken(&self) -> Vec<(PoolVolumeName, u64)> {
        self.deleting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The segments the storage server told it is still deleting since this
    /// was last asked.
    pub fn take_deleting(&self) -> Vec<(PoolVolumeName, u64)> {
        std::mem::take(
            &mut *self
                .deleting
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// The segments told deleted since this was last asked.
    pub fn take_deleted(&self) -> Vec<(PoolVolumeName, u64)> {
        std::mem::take(
            &mut *self
                .deleted
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Keeps the segments of `segments` in pool volumes that let go of
    /// their bytes, to be deleted once no worker reads them.
    fn given_back_told(&self, segments: &[(PoolVolumeName, u64)]) {
        let deleting = self.read(|heard| {
            segments
                .iter()
                .filter(|(on, _)| heard.deletes_given_back.contains(on))
                .cloned()
                .collect::<Vec<_>>()
        });
        if deleting.is_empty() {
            return;
        }
        self.given_back
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(deleting);
    }

    /// What the storage server is to forget, taken: each is ordered once.
    pub fn take_forgets(&self) -> Vec<AnyLayer> {
        std::mem::take(
            &mut *self
                .forgets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Where this worker let each of its disks go at a switch whose machine
    /// it still holds: told to the storage server for a disk the cluster no
    /// longer says it of, so that it opens none from a pool short of it.
    pub fn keep_left(&self, left: BTreeMap<VolumeName, crate::state::LiveLeft>) {
        *self
            .left
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = left;
    }

    /// `answered`, made from what `cluster` knows, with what this worker alone
    /// knows of a volume: whether the storage server has to let go first of
    /// what it had of it, and where this worker let it go. A volume that is
    /// lost, or to be let go of first, is said not to be there to a storage
    /// server that would look at neither and open it.
    fn with_own<C: Cluster>(&self, cluster: &C, mut answered: wire::Answered) -> wire::Answered {
        let Some(wire::answered::To::Volume(wire::VolumeAnswer {
            volume: Some(volume),
            ..
        })) = &mut answered.to
        else {
            return answered;
        };
        let name = VolumeName::from(volume.name.as_str());
        let fences = cluster.fences_here();
        let (owed, knows_lost, knows_first) = self.read(|heard| {
            (
                heard.owed(&fences, &name),
                !heard.sized || heard.closes_lost,
                !heard.sized || heard.forgets_lost,
            )
        });
        volume.forget_first = owed.is_none_or(|owed| !owed.is_empty());
        if (volume.lost.is_some() && !knows_lost) || (volume.forget_first && !knows_first) {
            tracing::error!(%name, "a volume that was recovered is asked for by a storage server of a build before, which cannot tell: it is answered that there is none");
            answered.to = Some(wire::answered::To::Missing(wire::NoSuchVolume {
                volume: name.0,
            }));
            return answered;
        }
        self.with_own_left(answered)
    }

    /// `answered` with this worker's own release point for a volume whose
    /// record says none, when it is of the volume's live layer. A lost volume
    /// has none: its log goes on to where the worker it was lost with stopped.
    fn with_own_left(&self, mut answered: wire::Answered) -> wire::Answered {
        let Some(wire::answered::To::Volume(wire::VolumeAnswer {
            volume: Some(volume),
            ..
        })) = &mut answered.to
        else {
            return answered;
        };
        if volume.left.is_some() || volume.lost.is_some() {
            return answered;
        }
        let own = self
            .left
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&VolumeName::from(volume.name.as_str()))
            .cloned();
        let live = volume
            .chain
            .iter()
            .find(|layer| layer.is == i32::from(wire::layer::Is::Live))
            .map(|layer| layer.layer.as_str());
        if let Some(own) = own
            && live == Some(own.layer.0.as_str())
        {
            tracing::info!(volume = volume.name, layer = %own.layer, end = own.end, sequence = own.sequence, "a volume this worker let go at a switch, and has again, is answered with where it let it go");
            volume.left = Some(wire::LiveLeft {
                layer: own.layer.0,
                end: own.end,
                sequence: own.sequence,
            });
        }
        answered
    }

    pub fn disk(&self) -> Option<Disk> {
        *self
            .disk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn told_disk(&self, disk: Disk) {
        *self
            .disk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(disk);
    }

    fn change(&self, change: impl FnOnce(&mut Heard)) {
        change(&mut self.heard.lock().expect("what was heard is not poisoned"));
        self.changed.send_modify(|generation| *generation += 1);
    }

    /// The answers to [`Order::Cut`] `number` are kept from now on.
    pub fn cut_asked(&self, number: u64) {
        let mut heard = self.heard.lock().expect("what was heard is not poisoned");
        heard.cuts.insert(number, None);
    }

    /// Nobody waits for the answers to [`Order::Cut`] `number` any more.
    pub fn cut_over(&self, number: u64) {
        let mut heard = self.heard.lock().expect("what was heard is not poisoned");
        heard.cuts.remove(&number);
    }

    /// Which conversation with the storage server this is: it grows each time
    /// the two start to talk again.
    pub fn conversation(&self) -> u64 {
        self.conversations
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn read<T>(&self, look: impl FnOnce(&Heard) -> T) -> T {
        look(&self.heard.lock().expect("what was heard is not poisoned"))
    }

    pub fn failure(&self, of: &dyn Fn(&Order) -> bool) -> Option<(Order, String)> {
        let mut heard = self.heard.lock().expect("what was heard is not poisoned");
        let at = heard.failed.iter().position(|(order, _)| of(order))?;
        Some(heard.failed.remove(at))
    }

    pub fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Whether a Dropped told for `volume` leaves it held: the storage server
    /// does not serve it, and no Drop for a removal of its machine waits for
    /// an answer. The worker, not the server, knows the machine is not
    /// removed.
    fn keeps_held(&self, volume: &VolumeName) -> bool {
        self.read(|heard| heard.behind.contains_key(volume))
            && self
                .unanswered(&|order| {
                    matches!(order, Order::Drop { volume: of, removed: true } if of == volume)
                })
                .is_empty()
    }

    /// The orders the storage server has not answered yet that `of` picks.
    pub fn unanswered(&self, of: &dyn Fn(&Order) -> bool) -> Vec<Order> {
        self.unanswered
            .lock()
            .expect("the unanswered orders are not poisoned")
            .iter()
            .filter(|order| of(order))
            .cloned()
            .collect()
    }

    /// The storage server's store, when it said on this link that the store
    /// is new to it and no KnownStore was ordered on this link since: taken,
    /// so that it is ordered once a link.
    pub fn take_fresh_store(&self) -> Option<String> {
        let due = |store: &Store| {
            store.fresh
                && store
                    .again_at
                    .is_none_or(|again_at| Instant::now() >= again_at)
        };
        if !self.read(|heard| heard.store.as_ref().is_some_and(due)) {
            return None;
        }
        let mut found = None;
        self.change(|heard| {
            if let Some(store) = heard.store.as_mut().filter(|store| due(store)) {
                store.fresh = false;
                found = Some(store.id.clone());
            }
        });
        found
    }

    /// How long the storage server has said nothing at all.
    /// How long the oldest volume question of the storage server has waited
    /// for its answer, none when no such question waits.
    pub fn volume_question_waits(&self) -> Option<Duration> {
        self.volume_questions
            .lock()
            .expect("the volume questions are not poisoned")
            .values()
            .min()
            .map(Instant::elapsed)
    }

    fn volume_question(&self, question: u64, waits: bool) {
        let mut questions = self
            .volume_questions
            .lock()
            .expect("the volume questions are not poisoned");
        match waits {
            true => questions.insert(question, Instant::now()),
            false => questions.remove(&question),
        };
    }

    pub fn silent_for(&self) -> Duration {
        self.last_heard
            .lock()
            .expect("the last word is not poisoned")
            .elapsed()
    }

    fn heard_from(&self) {
        *self
            .last_heard
            .lock()
            .expect("the last word is not poisoned") = Instant::now();
    }

    fn ordered(&self, order: &Order) {
        if !order.is_answered() {
            return;
        }
        let mut unanswered = self
            .unanswered
            .lock()
            .expect("the unanswered orders are not poisoned");
        unanswered.retain(|waiting| !waiting.same(order));
        unanswered.push(order.clone());
    }

    fn answered(&self, answered: impl Fn(&mut Order) -> bool) {
        self.unanswered
            .lock()
            .expect("the unanswered orders are not poisoned")
            .retain_mut(|order| !answered(order));
    }

    /// How many conversations with the storage server have begun: what a
    /// worker gave it that is not followed by an answer, such as a disk's
    /// size, is given again once this grows.
    pub fn conversations(&self) -> u64 {
        self.conversations
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Fails to their waiters, at once, the orders of `sent` not answered
    /// that are not given again on a new conversation: the storage server
    /// that took them started again, and what it did of them is not known.
    fn fail_cut(&self, sent: &[(Order, Option<virtax_program::TraceContext>)]) {
        let cut: Vec<Order> = self
            .still_unanswered(sent)
            .into_iter()
            .map(|(order, _)| order)
            .filter(|order| !order.is_given_again())
            .collect();
        if cut.is_empty() {
            return;
        }
        tracing::warn!(orders = ?cut, "{STARTED_AGAIN}");
        self.change(|heard| {
            for order in &cut {
                heard.failed.push((order.clone(), STARTED_AGAIN.to_owned()));
            }
        });
        self.answered(|waiting| cut.iter().any(|order| waiting.same(order)));
    }

    /// The orders of `sent` that are not answered yet.
    fn still_unanswered(
        &self,
        sent: &[(Order, Option<virtax_program::TraceContext>)],
    ) -> Vec<(Order, Option<virtax_program::TraceContext>)> {
        let unanswered = self
            .unanswered
            .lock()
            .expect("the unanswered orders are not poisoned");
        sent.iter()
            .filter(|(order, _)| unanswered.iter().any(|waiting| waiting.same(order)))
            .cloned()
            .collect()
    }

    pub fn take_local(&self) -> Option<Vec<LocalLayer>> {
        self.heard
            .lock()
            .expect("what was heard is not poisoned")
            .local
            .take()
    }
}

#[derive(Clone)]
pub struct Link {
    orders: mpsc::UnboundedSender<(Order, Option<virtax_program::TraceContext>)>,
    pub heard: Arc<Hearing>,
}

impl Link {
    #[cfg(test)]
    pub fn open<C: Cluster>(at: PathBuf, cluster: Arc<C>) -> Self {
        Self::open_holding(at, cluster, Arc::default())
    }

    /// As [`Self::open`], what the storage server says it is still deleting
    /// put in `held_for_deletes` (this worker's places held for deletes) as
    /// it is heard, before any of its questions is answered.
    pub fn open_holding<C: Cluster>(
        at: PathBuf,
        cluster: Arc<C>,
        held_for_deletes: Arc<Mutex<crate::state::Places>>,
    ) -> Self {
        let (orders, waiting) = mpsc::unbounded_channel();
        let heard = Arc::new(Hearing {
            held_for_deletes,
            ..Hearing::default()
        });
        let link = Self {
            orders,
            heard: heard.clone(),
        };
        if let Some(standbys) = cluster.standbys() {
            let link = link.clone();
            standbys.orders_with(move |order| link.order(order));
        }
        tokio::spawn(talk(at, cluster, waiting, heard));
        link
    }

    pub fn order(&self, order: Order) {
        match &order {
            Order::Warm(volume)
            | Order::WarmHeld(volume)
            | Order::Drop { volume, .. }
            | Order::Release(volume)
            | Order::GiveUp(volume)
            | Order::LetGo { volume, .. }
            | Order::TakeOver { volume, .. } => {
                let giving_up = matches!(order, Order::GiveUp(_));
                let taking_over = matches!(order, Order::TakeOver { .. });
                self.heard.change(|heard| {
                    if taking_over {
                        heard.followed.remove(volume);
                    }
                    heard.warm.remove(volume);
                    heard.dropped.remove(volume);
                    heard.released.remove(volume);
                    heard.resumed.remove(volume);
                    if giving_up {
                        heard.giving_up.insert(volume.clone());
                        heard.landed_while_giving_up.remove(volume);
                    }
                });
            }
            Order::Resume(volume) => self.heard.change(|heard| {
                heard.resumed.remove(volume);
            }),
            Order::Unfollow(volume) => self.heard.change(|heard| {
                heard.followed.remove(volume);
            }),
            Order::Follow { volume, .. } => self.heard.change(|heard| {
                heard.followed.remove(volume);
            }),
            Order::Fetch { point, .. } => self.heard.change(|heard| {
                heard.fetched.remove(point);
                heard.seen.remove(point);
            }),
            Order::CloseLost { volume, .. } => self.heard.change(|heard| {
                heard.closed.remove(volume);
            }),
            Order::Quiet(_) => self.heard.change(|heard| heard.quiet = None),
            Order::Freeze { .. }
            | Order::Save(_)
            | Order::Bring(_)
            | Order::Keep { .. }
            | Order::Grow { .. }
            | Order::KnownStore { .. }
            | Order::Forget(_)
            | Order::Pin { .. }
            | Order::Unpin { .. }
            | Order::Local
            | Order::KeepLog { .. }
            | Order::Delete(_)
            | Order::ForgetLost { .. }
            | Order::FlushesWait { .. }
            | Order::Gate { .. }
            | Order::CheckpointsTo { .. }
            | Order::Cut { .. }
            | Order::Reach(_) => {}
        }
        match &order {
            Order::Quiet(layers) => {
                tracing::debug!(?layers, "asking how quiet a volume's writes are")
            }
            Order::Cut { .. } | Order::CheckpointsTo { .. } => {
                tracing::debug!(?order, "ordering the storage server for a cut")
            }
            Order::Keep { point, state, seen } => {
                tracing::info!(%point, bytes = state.0.len(), assets = ?seen.as_ref().map(|seen| &seen.assets), "ordering the storage server to keep a point's state");
            }
            order => tracing::info!(?order, "ordering the storage server"),
        }
        let trace = match &order {
            Order::Local => None,
            _ => virtax_program::telemetry::propagate::current_trace_context(),
        };
        self.heard.ordered(&order);
        if self.orders.send((order, trace)).is_err() {
            tracing::error!("the link to the storage server is gone");
        }
    }

    /// Has the flushes of `volume` wait for the pool, or no longer, as `wish`
    /// of its machine asks: what is answered to an order before counts no more.
    pub fn order_flushes(&self, volume: &VolumeName, wait: bool, wish: u64) {
        let number = 1 + self
            .heard
            .flushes_ordered
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.heard.change(|heard| {
            let ordered = FlushesOrdered {
                number,
                wait,
                wish,
                answered: None,
            };
            heard.flushes.insert(volume.clone(), ordered);
        });
        self.order(Order::FlushesWait {
            volume: volume.clone(),
            wait,
            number,
        });
    }
}

async fn talk<C: Cluster>(
    at: PathBuf,
    cluster: Arc<C>,
    mut orders: mpsc::UnboundedReceiver<(Order, Option<virtax_program::TraceContext>)>,
    heard: Arc<Hearing>,
) {
    let mut connected_before = false;
    let mut in_flight: Vec<(Order, Option<virtax_program::TraceContext>)> = Vec::new();
    loop {
        let mut client = StorageLinkClient::new(virtax_program::unix_channel(&at));
        let (sending, sent) = mpsc::channel(256);
        let mut said = match client.talk(ReceiverStream::new(sent)).await {
            Ok(said) => said.into_inner(),
            Err(status) => {
                tracing::debug!(%status, "the storage server does not talk yet");
                tokio::time::sleep(AGAIN).await;
                continue;
            }
        };
        tracing::info!(again = connected_before, at = %at.display(), "talking with the storage server");
        connected_before = true;
        heard.change(Heard::forget_what_the_link_said);
        if let Some(standbys) = cluster.standbys() {
            standbys.talks_anew();
        }
        heard
            .cannot_forget_said
            .store(false, std::sync::atomic::Ordering::Relaxed);
        heard.heard_from();
        heard.fail_cut(&in_flight);
        heard
            .conversations
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let lost: Vec<_> = heard
            .still_unanswered(&in_flight)
            .into_iter()
            .filter(|(order, _)| order.is_given_again())
            .collect();
        in_flight.clear();
        if !lost.is_empty() {
            tracing::warn!(
                orders = lost.len(),
                "the orders the storage server did not answer before the conversation broke are sent again"
            );
        }
        if send_again(&sending, lost, &mut in_flight).await {
            loop {
                tokio::select! {
                    order = orders.recv() => {
                        let Some((order, trace)) = order else { return };
                        if order.is_answered() {
                            in_flight.retain(|(waiting, _)| !waiting.same(&order));
                            in_flight.push((order.clone(), trace.clone()));
                        }
                        let request = wire::TalkRequest {
                            from_worker: Some(wire::talk_request::FromWorker::Ordered(ordered_wire(order, trace))),
                        };
                        if sending.send(request).await.is_err() {
                            break;
                        }
                    }
                    message = said.message() => {
                        if let Ok(Some(_)) = &message {
                            heard.heard_from();
                        }
                        match message {
                            Ok(Some(wire::TalkAnswer {
                                said: Some(wire::talk_answer::Said::Asked(asked)),
                            })) => {
                                tokio::spawn(answer_once_known(cluster.clone(), heard.clone(), asked, sending.clone()));
                            }
                            Ok(Some(wire::TalkAnswer { said: Some(said) })) => {
                                if let Some(answered) = hear(cluster.as_ref(), &heard, said).await {
                                    let request = wire::TalkRequest {
                                        from_worker: Some(wire::talk_request::FromWorker::Answered(answered)),
                                    };
                                    if sending.send(request).await.is_err() {
                                        break;
                                    }
                                }
                                if !send_forgets(&sending, heard.take_forgets()).await {
                                    break;
                                }
                            }
                            Ok(Some(wire::TalkAnswer { said: None })) => {
                                tracing::warn!("the storage server said nothing in a message");
                            }
                            Ok(None) => {
                                tracing::warn!("the storage server ended the conversation");
                                break;
                            }
                            Err(status) => {
                                tracing::warn!(%status, "the conversation with the storage server broke");
                                break;
                            }
                        }
                    }
                }
            }
        }
        // A warm ordered while no conversation holds would go first on the
        // next, before its storage server says what its store is.
        heard.change(|heard| heard.sized = false);
        tokio::time::sleep(AGAIN).await;
    }
}

/// Orders the storage server to forget `forgotten`: the layers of disk and
/// memory in one order, the points' states in another, so that a storage
/// server of a build before, which reads no point's state in a Forget and
/// fails the whole order, still forgets the layers. Says whether the
/// conversation still holds.
async fn send_forgets(sending: &mpsc::Sender<wire::TalkRequest>, forgotten: Vec<AnyLayer>) -> bool {
    let (states, layers): (Vec<AnyLayer>, Vec<AnyLayer>) = forgotten
        .into_iter()
        .partition(|layer| matches!(layer, AnyLayer::State(_)));
    for these in [layers, states] {
        if these.is_empty() {
            continue;
        }
        let request = wire::TalkRequest {
            from_worker: Some(wire::talk_request::FromWorker::Ordered(wire::Ordered {
                order: Some(wire::ordered::Order::Forget(wire::OrderForget {
                    layers: these.iter().map(wire_layer).collect(),
                })),
                trace: None,
            })),
        };
        if sending.send(request).await.is_err() {
            return false;
        }
    }
    true
}

/// Sends `lost` again on a new conversation; says whether it still holds.
async fn send_again(
    sending: &mpsc::Sender<wire::TalkRequest>,
    lost: Vec<(Order, Option<virtax_program::TraceContext>)>,
    in_flight: &mut Vec<(Order, Option<virtax_program::TraceContext>)>,
) -> bool {
    for (order, trace) in lost {
        in_flight.push((order.clone(), trace.clone()));
        let request = wire::TalkRequest {
            from_worker: Some(wire::talk_request::FromWorker::Ordered(ordered_wire(
                order, trace,
            ))),
        };
        if sending.send(request).await.is_err() {
            return false;
        }
    }
    true
}

/// A new link whose storage server has not said yet what it holds, as the
/// instant after a reconnect: for tests.
#[cfg(test)]
pub fn not_said_yet_for_test(heard: &Hearing) {
    heard.change(Heard::forget_what_the_link_said);
}

/// A storage server that said what it holds, and that it does not serve
/// `volume`, its live layer `live` not in its store: for tests.
#[cfg(test)]
pub fn not_served_for_test(heard: &Hearing, volume: VolumeName, live: LayerName) {
    heard.change(|heard| {
        heard.server_holds = Some(true);
        heard.behind.insert(volume, live);
    });
}

/// A layer of memory the storage server said whole in the pool, saved from
/// here, as the link hears it: for tests.
#[cfg(test)]
pub fn saved_for_test(heard: &Hearing, layer: MemoryLayerName) {
    heard.change(|heard| {
        heard.saved.insert(layer);
    });
}

/// What the storage server says, as the link hears it: for tests that play a
/// storage server's words to a worker.
#[cfg(test)]
pub async fn heard_for_test<C: Cluster>(cluster: &C, heard: &Hearing, told: wire::told::Told) {
    let said = wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let _ = hear(cluster, heard, said).await;
}

async fn hear<C: Cluster>(
    cluster: &C,
    heard: &Hearing,
    said: wire::talk_answer::Said,
) -> Option<wire::Answered> {
    match said {
        wire::talk_answer::Said::Asked(asked) => {
            Some(heard.with_own(cluster, answer(cluster, asked).await))
        }
        wire::talk_answer::Said::Told(wire::Told {
            told: Some(wire::told::Told::Failed(failed)),
        }) => {
            let unknown = matches!(&failed.order, Some(wire::Ordered { order: None, .. }));
            let forgets_a_state = matches!(
                &failed.order,
                Some(wire::Ordered { order: Some(wire::ordered::Order::Forget(forget)), .. })
                    if forget.layers.iter().any(|layer| matches!(layer.kind, Some(wire::any_layer::Kind::State(_))))
            );
            if forgets_a_state {
                if heard.say_once_per_link() {
                    tracing::warn!(
                        why = failed.why,
                        "the storage server did not forget a point's state, for the reason it gives (most likely a build before, which cannot forget one yet): it tells the points kept again at every link"
                    );
                }
                return None;
            }
            let failed_order = failed.order.map(Order::try_from);
            match failed_order {
                Some(Ok(order @ (Order::Forget(_) | Order::Local))) => {
                    heard.answered(|waiting| waiting.same(&order));
                    tracing::warn!(?order, why = failed.why, "the storage server kept layers");
                }
                Some(Ok(order)) => {
                    tracing::error!(
                        ?order,
                        why = failed.why,
                        "the storage server says an order failed"
                    );
                    let answered = order.clone();
                    heard.change(|heard| {
                        // A KnownStore that failed is ordered again after a
                        // pause that grows with each failure in a row: until
                        // it is answered, warms wait.
                        if let Order::KnownStore { store, .. } = &order
                            && let Some(kept) =
                                heard.store.as_mut().filter(|kept| kept.id == *store)
                        {
                            kept.fresh = true;
                            kept.failed = kept.failed.saturating_add(1);
                            kept.again_at = Some(Instant::now() + Store::pause(kept.failed));
                        }
                        if let Order::GiveUp(volume) = &order {
                            heard.giving_up.remove(volume);
                            if failed.takes_writes {
                                heard.give_up_refused.insert(volume.clone());
                            }
                        }
                        heard.failed.push((order, failed.why));
                    });
                    heard.answered(|waiting| waiting.same(&answered));
                }
                _ if unknown => {
                    let releases = heard.unanswered(&|order| matches!(order, Order::Release(_)));
                    heard.answered(|order| matches!(order, Order::Release(_)));
                    tracing::error!(
                        why = failed.why,
                        releases = releases.len(),
                        "the storage server does not know an order this worker sent: a disk let go as it is is the only one it may not know yet"
                    );
                    heard.change(|heard| {
                        heard.release_unknown = true;
                        for order in releases {
                            heard.failed.push((
                                order,
                                format!(
                                    "the storage server does not know the order: {}",
                                    failed.why
                                ),
                            ));
                        }
                    });
                }
                _ => tracing::error!(
                    why = failed.why,
                    "the storage server says an unreadable order failed"
                ),
            }
            None
        }
        wire::talk_answer::Said::Told(wire::Told { told: Some(told) }) => {
            use wire::told::Told as T;
            let told_end = match &told {
                T::Pushed(pushed) if pushed.end > 0 => Some(pushed.end),
                _ => None,
            };
            match told {
                T::Warm(warm) => {
                    tracing::info!(volume = warm.volume, live = warm.live, "told warm");
                    heard.answered(|order| {
                        matches!(order, Order::Warm(volume) | Order::WarmHeld(volume) | Order::TakeOver { volume, .. } if volume.0 == warm.volume)
                    });
                    heard.change(|heard| {
                        let volume = VolumeName::from(warm.volume);
                        match warm.held {
                            true => heard.held.insert(volume.clone()),
                            false => heard.held.remove(&volume),
                        };
                        heard.given_up.remove(&volume);
                        if heard.giving_up.remove(&volume) {
                            heard.landed_while_giving_up.insert(volume.clone());
                        }
                        heard.give_up_refused.remove(&volume);
                        // Open here, as taken over from the pool.
                        heard.behind.remove(&volume);
                        heard.cut.remove(&volume);
                        match warm.live.is_empty() {
                            true => {
                                heard.lives.remove(&volume);
                            }
                            false => {
                                heard.frozen.remove(&volume);
                                heard
                                    .lives
                                    .insert(volume.clone(), LayerName::from(warm.live));
                            }
                        }
                        heard.warm.insert(volume);
                    });
                }
                T::Pinned(pinned) => match layer(pinned.of) {
                    Some(of) => {
                        let here = match pinned.whole {
                            true => PinnedHere::Whole,
                            false => PinnedHere::Lacking { room: pinned.lacks },
                        };
                        tracing::info!(%of, ?here, "told how far something pinned is here");
                        heard.change(|heard| {
                            heard.pinned.insert(of, here);
                        });
                    }
                    None => tracing::warn!("told how far something pinned is, without saying what"),
                },
                T::Behind(behind) => {
                    match behind.cut {
                        true => tracing::warn!(
                            volume = behind.volume,
                            live = behind.live,
                            "told a volume is not served: a layer of it is here only as it was before the kernel last started, and the pool may have more of it"
                        ),
                        false => tracing::error!(
                            volume = behind.volume,
                            live = behind.live,
                            "told a volume is not served: its live layer is not in the storage server's store, which is new to it"
                        ),
                    }
                    heard.change(|heard| {
                        let volume = VolumeName::from(behind.volume);
                        heard.warm.remove(&volume);
                        heard.lives.remove(&volume);
                        match behind.cut {
                            true => heard.cut.insert(volume.clone()),
                            false => heard.cut.remove(&volume),
                        };
                        heard.behind.insert(volume, LayerName::from(behind.live));
                    });
                }
                T::Dropped(dropped)
                    if heard.keeps_held(&VolumeName::from(dropped.volume.clone())) =>
                {
                    let volume = VolumeName::from(dropped.volume);
                    tracing::error!(%volume, "{DROPPED_NOT_SERVED}");
                    let cut = heard.unanswered(&|order| {
                        matches!(order, Order::Drop { volume: of, .. } | Order::GiveUp(of) if *of == volume)
                    });
                    heard.answered(|order| cut.iter().any(|waiting| waiting.same(order)));
                    heard.change(|heard| {
                        for order in cut {
                            heard.failed.push((order, DROPPED_NOT_SERVED.to_owned()));
                        }
                    });
                }
                T::LetGo(let_go) => {
                    tracing::info!(
                        volume = let_go.volume,
                        "told let go: nothing of it is on its way to the pool"
                    );
                    let volume = VolumeName::from(let_go.volume);
                    heard.answered(
                        |order| matches!(order, Order::LetGo { volume: of, .. } if *of == volume),
                    );
                    heard.change(|heard| {
                        heard.frozen.remove(&volume);
                        heard.lives.remove(&volume);
                        heard.held.remove(&volume);
                        heard.behind.remove(&volume);
                        heard.dropped.insert(volume.clone());
                    });
                    cluster.register(Change::Dropped {
                        volumes: vec![volume],
                        by: cluster.node().clone(),
                    });
                }
                T::Dropped(dropped) => {
                    tracing::info!(volume = dropped.volume, "told dropped");
                    heard.answered(|order| {
                        matches!(order, Order::Drop { volume, .. } | Order::GiveUp(volume) if volume.0 == dropped.volume)
                    });
                    heard.change(|heard| {
                        let volume = VolumeName::from(dropped.volume.clone());
                        heard.frozen.remove(&volume);
                        heard.lives.remove(&volume);
                        heard.held.remove(&volume);
                        if heard.giving_up.remove(&volume) {
                            heard.given_up.insert(volume.clone());
                        }
                        heard.give_up_refused.remove(&volume);
                        heard.behind.remove(&volume);
                        heard.dropped.insert(volume);
                    });
                    cluster.register(Change::Dropped {
                        volumes: vec![dropped.volume.into()],
                        by: cluster.node().clone(),
                    });
                }
                T::Released(released) => {
                    tracing::info!(
                        volume = released.volume,
                        live = released.live,
                        end = released.end,
                        sequence = released.sequence,
                        "told released"
                    );
                    heard.answered(
                        |order| matches!(order, Order::Release(volume) if volume.0 == released.volume),
                    );
                    heard.change(|heard| {
                        let volume = VolumeName::from(released.volume.clone());
                        heard.released.insert(
                            volume.clone(),
                            crate::state::Released {
                                volume,
                                live: released.live.into(),
                                end: released.end,
                                sequence: released.sequence,
                                held: released
                                    .held
                                    .into_iter()
                                    .map(|segment| (segment.on.into(), segment.at))
                                    .collect(),
                                newest: released.newest_slot.zip(released.newest_at),
                            },
                        );
                    });
                }
                T::Fetched(fetched) => {
                    heard.answered(
                        |order| matches!(order, Order::Fetch { point, .. } if point.0 == fetched.point),
                    );
                    tracing::info!(
                        point = fetched.point,
                        bytes = fetched.state.len(),
                        "told fetched"
                    );
                    heard.change(|heard| {
                        let point = PointId::from(fetched.point);
                        if let Some(seen) = fetched.seen {
                            heard.seen.insert(point.clone(), SeenFile::from(seen));
                        }
                        heard.fetched.insert(point, Saved(fetched.state));
                    });
                }
                T::Sizes(sizes) => {
                    tracing::info!(?sizes, "told the pool volumes' sizes");
                    if let Some(standbys) = cluster.standbys() {
                        standbys.storage_takes(sizes.gates);
                    }
                    heard.change(|heard| {
                        heard.keeps_logs = sizes.keeps_logs;
                        heard.keeps_pins = sizes.keeps_pins;
                        heard.lets_go = sizes.lets_go;
                        heard.closes_lost = sizes.closes_lost;
                        heard.forgets_lost = sizes.forgets_lost;
                        heard.flushes_wait = sizes.flushes_wait;
                        heard.takes_cuts = sizes.cuts;
                        heard.deletes_given_back = sizes
                            .pools
                            .iter()
                            .filter(|pool| pool.deletes_given_back)
                            .map(|pool| PoolVolumeName::from(pool.pool.as_str()))
                            .collect();
                        let ordered = heard
                            .store
                            .as_ref()
                            .is_some_and(|store| store.id == sizes.store && !store.fresh);
                        let (failed, again_at) = heard
                            .store
                            .as_ref()
                            .filter(|store| store.id == sizes.store)
                            .map_or((0, None), |store| (store.failed, store.again_at));
                        heard.store = (!sizes.store.is_empty()).then(|| Store {
                            id: sizes.store.clone(),
                            fresh: sizes.fresh && !ordered,
                            unknown: sizes.fresh && sizes.answers_known_store,
                            failed,
                            again_at,
                        });
                        heard.sized = true;
                    });
                    cluster.sizes(
                        sizes
                            .pools
                            .into_iter()
                            .map(|seen| (seen.pool, seen.size))
                            .collect(),
                    );
                }
                T::Waiting(waiting) => {
                    let volumes: std::collections::BTreeSet<String> =
                        waiting.volumes.into_iter().collect();
                    let state = cluster.state();
                    let why = cluster.no_piece().unwrap_or_else(|| {
                        String::from("its disk waits for room in the pool to be freed")
                    });
                    for (id, machine) in &state.machines {
                        if machine.on.as_ref() != Some(cluster.node()) {
                            continue;
                        }
                        match machine
                            .disks
                            .iter()
                            .any(|disk| volumes.contains(&disk.volume.0))
                        {
                            true => {
                                crate::waiting::says(id, crate::waiting::Source::PoolRoom, &why)
                            }
                            false => crate::waiting::over(id, crate::waiting::Source::PoolRoom),
                        }
                    }
                }
                T::Saving(saving) => heard.change(|heard| {
                    heard.saving.insert(
                        MemoryLayerName::from(saving.layer),
                        Saving {
                            saved: saving.saved,
                            of: saving.of,
                        },
                    );
                }),
                T::Deleting(deleting) => {
                    let segments: Vec<(PoolVolumeName, u64)> = deleting
                        .segments
                        .into_iter()
                        .map(|segment| (PoolVolumeName::from(segment.on), segment.at))
                        .collect();
                    tracing::info!(
                        segments = ?segments,
                        "the storage server is still deleting these: held, granted to no one, until each is told deleted"
                    );
                    // The held set, then the list, both held together, in the
                    // order a publish of the held set takes them: the two
                    // never disagree to one that reads them both.
                    let mut held = heard
                        .held_for_deletes
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    for (on, at) in &segments {
                        held.insert(on.clone(), *at);
                    }
                    heard
                        .deleting
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend(segments);
                    drop(held);
                }
                T::Deleted(deleted) => {
                    let segments: Vec<(PoolVolumeName, u64)> = deleted
                        .segments
                        .into_iter()
                        .map(|segment| (PoolVolumeName::from(segment.on), segment.at))
                        .collect();
                    heard
                        .deleted
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend(segments);
                }
                T::Disk(disk) => heard.told_disk(Disk {
                    size: disk.size,
                    used: disk.used,
                    unpushed: disk.unpushed,
                    cached: disk.cached,
                }),
                T::Local(local) => {
                    heard.change(|heard| heard.server_holds = Some(local.holds_until_resumed));
                    let mut kept: Vec<AnyLayer> = local
                        .layers
                        .iter()
                        .cloned()
                        .filter_map(|kept| layer(Some(kept)))
                        .collect();
                    // Below the ninth rules what is reported is what the
                    // storage server keeps alone, as before.
                    if cluster.rules() >= 9 {
                        let written: Vec<AnyLayer> = heard
                            .written_here()
                            .into_iter()
                            .filter(|written| !kept.contains(written))
                            .collect();
                        kept.extend(written);
                    }
                    *heard
                        .last_local
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some((heard.conversations(), kept.iter().cloned().collect()));
                    cluster.register(Change::Local {
                        kept,
                        agreed: cluster.agreed_reports(),
                    });
                    let layers: Vec<LocalLayer> = local
                        .layers
                        .into_iter()
                        .filter_map(|layer| LocalLayer::try_from(layer).ok())
                        .collect();
                    tracing::info!(layers = layers.len(), "told the layers kept locally");
                    heard.change(|heard| heard.local = Some(layers));
                }
                T::Frozen(frozen) => {
                    let (volume, live) = (
                        VolumeName::from(frozen.volume),
                        LayerName::from(frozen.live),
                    );
                    let was = (!frozen.was.is_empty()).then(|| LayerName::from(frozen.was));
                    heard.answered(|order| {
                        matches!(order, Order::Freeze { volume: ordered, live: made } if *ordered == volume && *made == live)
                    });
                    register_unless_known(
                        cluster,
                        heard,
                        Change::Frozen {
                            volume: volume.clone(),
                            live: live.clone(),
                            was,
                        },
                    );
                    heard.change(|heard| {
                        heard.frozen.insert(volume, live);
                    });
                }
                T::Resumed(resumed) => {
                    tracing::info!(volume = resumed.volume, "told resumed");
                    heard.answered(
                        |order| matches!(order, Order::Resume(volume) if volume.0 == resumed.volume),
                    );
                    heard.change(|heard| {
                        let volume = VolumeName::from(resumed.volume);
                        heard.released.remove(&volume);
                        heard.held.remove(&volume);
                        heard.given_up.remove(&volume);
                        heard.giving_up.remove(&volume);
                        heard.give_up_refused.remove(&volume);
                        heard.resumed.insert(volume);
                    });
                }
                T::Followed(followed) => {
                    tracing::debug!(
                        volume = followed.volume,
                        at = followed.at,
                        sequence = followed.sequence,
                        ready = followed.ready,
                        "told followed"
                    );
                    heard.answered(
                        |order| matches!(order, Order::Follow { volume, .. } if volume.0 == followed.volume),
                    );
                    heard.change(|heard| {
                        heard.followed.insert(
                            VolumeName::from(followed.volume),
                            crate::state::Followed {
                                at: followed.at,
                                sequence: followed.sequence,
                                ready: followed.ready,
                            },
                        );
                    });
                }
                T::Kept(kept) => {
                    let point = PointId::from(kept.point);
                    heard.answered(|order| matches!(order, Order::Keep { point: ordered, .. } if *ordered == point));
                    register_unless_known(
                        cluster,
                        heard,
                        Change::Kept {
                            point: point.clone(),
                            of: places_in(kept.of),
                        },
                    );
                    heard.change(|heard| {
                        heard.kept.insert(point);
                    });
                }
                T::Closed(closed) => {
                    tracing::info!(volume = closed.volume, attempt = closed.attempt, live = closed.live, layers = closed.layers.len(), "told a lost volume is closed");
                    heard.answered(|order| {
                        matches!(order, Order::CloseLost { volume, attempt, .. } if volume.0 == closed.volume && *attempt == closed.attempt)
                    });
                    let volume = VolumeName::from(closed.volume);
                    let closed = Closed {
                        attempt: closed.attempt,
                        layers: closed
                            .layers
                            .into_iter()
                            .map(|closed| {
                                let of = places_in(closed.of).unwrap_or_default();
                                (LayerName::from(closed.layer), of)
                            })
                            .collect(),
                        live: (!closed.live.is_empty()).then(|| closed.live.into()),
                    };
                    heard.change(|heard| {
                        heard.behind.remove(&volume);
                        heard.cut.remove(&volume);
                        heard.closed.insert(volume, closed);
                    });
                }
                T::ForgotLost(forgot) => {
                    tracing::info!(volume = forgot.volume, layers = ?forgot.layers, "told let go of as recovered from this worker");
                    let volume = VolumeName::from(forgot.volume);
                    let layers: BTreeSet<LayerName> =
                        forgot.layers.into_iter().map(LayerName::from).collect();
                    heard.answered(
                        |order| matches!(order, Order::ForgetLost { volume: of, layers: asked } if *of == volume && asked.is_subset(&layers)),
                    );
                    heard.change(|heard| heard.forgot(volume, layers));
                }
                T::Quiet(quiet) => heard.change(|heard| {
                    heard.quiet = Some(Quiet {
                        layers: quiet.layers.into_iter().map(LayerName::from).collect(),
                        writing: quiet.writing.into_iter().map(LayerName::from).collect(),
                        unchanged_for: quiet.connections_ms.map(Duration::from_millis),
                    });
                }),
                T::FlushesWait(flushes) => heard.change(|heard| {
                    let volume = VolumeName::from(flushes.volume);
                    if let Some(ordered) = heard.flushes.get_mut(&volume)
                        && ordered.number == flushes.number
                    {
                        tracing::info!(%volume, wait = flushes.wait, "told whether a volume's flushes wait for the pool");
                        ordered.answered = Some(flushes.wait);
                    }
                }),
                // One that nobody waits for any more is not kept.
                T::Cut(cut) => heard.change(|heard| {
                    if let Some(asked) = heard.cuts.get_mut(&cut.number) {
                        *asked = Some(DisksCut {
                            disks: cut
                                .disks
                                .into_iter()
                                .filter_map(|disk| Some((disk.volume.into(), disk.live?.into())))
                                .collect(),
                            kept: cut.kept,
                        });
                    }
                }),
                T::Gate(gate) => {
                    tracing::info!(volume = gate.volume, machine = gate.machine, generation = gate.generation, "told that no flush of a volume is answered without its machine's standby");
                    if let Some(standbys) = cluster.standbys() {
                        let pair = virtax_pair::Pair {
                            generation: gate.generation,
                            run: gate.run,
                        };
                        standbys.stands(gate.volume.into(), gate.machine, pair);
                    }
                }
                T::Reached(reached) => {
                    if let Some(standbys) = cluster.standbys() {
                        standbys.pools_answer(reached.number, reached.reached);
                    }
                }
                told => match change(told, cluster.node()) {
                    Some(Change::Pushed { layer, through }) => {
                        let end = match &told_end {
                            Some(end) => *end,
                            None => through,
                        };
                        heard.change(|heard| {
                            heard.pushed.insert(layer.clone(), (through, end));
                        });
                        cluster.register(Change::Pushed { layer, through });
                    }
                    Some(mut change) => {
                        // A give-back's places this worker holds for the
                        // layer, when it holds fewer than told.
                        let mut passed_on: Option<Vec<(PoolVolumeName, u64)>> = None;
                        match &change {
                            Change::Whole {
                                layer: AnyLayer::Memory(whole),
                                ..
                            } => {
                                heard.answered(
                                    |order| matches!(order, Order::Save(layer) if layer == whole),
                                );
                                heard.change(|heard| {
                                    heard.saved.insert(whole.clone());
                                    heard.saving.remove(whole);
                                });
                            }
                            Change::Here { layer: here, .. } => {
                                heard.answered(|order| match order {
                                    Order::Bring(layers) => {
                                        layers.retain(|layer| layer != here);
                                        layers.is_empty()
                                    }
                                    _ => false,
                                })
                            }
                            Change::GivenBack {
                                segments,
                                layer,
                                by,
                            } => {
                                // Deleted only where this give-back frees the
                                // place: held, as this worker's view has it
                                // (with its grants on their way), by this
                                // worker for that layer. The record frees
                                // nothing else (its give-back is checked by
                                // layer), and a place given back late, after
                                // it was freed around it and granted again,
                                // is someone's.
                                let wanted = wire_layer(layer);
                                let (freeing, not): (Vec<_>, Vec<_>) =
                                    segments.iter().cloned().partition(|(on, at)| {
                                        at_place(cluster, on, *at).iter().any(|segment| {
                                            matches!(&segment.r#use,
                                                Some(wire::segment::Use::Held(held))
                                                    if held.by == by.0 && held.layer.as_ref() == Some(&wanted))
                                        })
                                    });
                                if !not.is_empty() {
                                    tracing::info!(%layer, segments = ?not, "a give-back of places this worker's view does not hold for the layer: they are not deleted");
                                    // Passed on only where the agreed state
                                    // holds it by this worker for the layer,
                                    // as a view behind it may lack: a
                                    // give-back of a place no one holds
                                    // changes nothing now, and applied after
                                    // a grant of that place to the layer it
                                    // would free it under what is written
                                    // there.
                                    let agreed: BTreeSet<(PoolVolumeName, u64)> =
                                        cluster.held_here(layer).into_iter().collect();
                                    let (passed, unheld) =
                                        given_back_passed_on(&freeing, not, &agreed);
                                    if !unheld.is_empty() {
                                        tracing::info!(%layer, segments = ?unheld, "a give-back of places neither this worker's view nor the agreed state holds for the layer: they are not passed on");
                                    }
                                    passed_on = Some(passed);
                                }
                                heard.given_back_told(&freeing);
                            }
                            _ => {}
                        }
                        if let (Some(only), Change::GivenBack { segments, .. }) =
                            (passed_on, &mut change)
                        {
                            *segments = only;
                        }
                        let nothing = matches!(&change, Change::GivenBack { segments, .. } if segments.is_empty());
                        if !nothing {
                            register_unless_known(cluster, heard, change);
                        }
                    }
                    None => tracing::warn!("the storage server told something unreadable"),
                },
            }
            None
        }
        wire::talk_answer::Said::Told(wire::Told { told: None }) => {
            tracing::warn!("the storage server told nothing");
            None
        }
    }
}

/// Reports `change` to the cluster unless the cluster's state shows it
/// already: what a storage server tells again on a new link is mostly what
/// the cluster has, and reporting it again would pile reports up behind
/// which a disk's writes wait. A change the state does not show is reported
/// as it is, for the cluster to apply or refuse.
///
/// A whole or a kept of a layer or point's state the cluster has no record
/// of any more ([`gone`]) is not reported either: the storage server, which
/// tells it again on every link until it forgets it, is ordered to forget it.
fn register_unless_known<C: Cluster>(cluster: &C, heard: &Hearing, change: Change) {
    if known(&cluster.state(), &change) {
        tracing::debug!(
            ?change,
            "told what the cluster has already: not reported again"
        );
        return;
    }
    if let Some(gone) = gone(cluster, &change) {
        tracing::info!(%gone, "told whole or kept of what the cluster has no record of any more: not reported, and the storage server forgets it");
        heard.forget_told(gone);
        return;
    }
    cluster.register(change);
}

/// The layer or point's state that `change` tells whole or kept, when the
/// cluster has no record of it any more and none can be on its way, whatever
/// the report names: this worker follows the cluster
/// ([`Cluster::follows_now`]), so its own reports before this program's are
/// applied in its view; no report of its own that it is whole or kept is
/// still on its way ([`Cluster::own_report_pending`]), which its view may
/// show applied before the cluster agrees or refuses it; no grant of it is on
/// its way; and the view, read after all of that, has neither the thing, nor
/// anything that names it, nor a place held or sealed for it: a layer of disk
/// has an entry in `layers` for any such place, a layer of memory is in
/// `memory_placed`, a point's state in `stated`. That is the cluster's own
/// condition for refusing the report before it frees or seals anything.
fn gone<C: Cluster>(cluster: &C, change: &Change) -> Option<AnyLayer> {
    let layer = match change {
        Change::Whole { layer, .. } => layer.clone(),
        Change::Kept { point, .. } => AnyLayer::State(point.clone()),
        _ => return None,
    };
    if !cluster.follows_now()
        || cluster.own_report_pending(&layer)
        || !cluster.granted_to(&layer).is_empty()
    {
        return None;
    }
    let state = cluster.state();
    let gone = match &layer {
        AnyLayer::Disk(name) => {
            !state.layers.contains_key(name)
                && !state.images.contains(name)
                && !state.volumes.values().any(|volume| {
                    volume.frozen.contains(name) || volume.live.as_ref() == Some(name)
                })
        }
        AnyLayer::Memory(name) => {
            !state.memory.contains_key(name) && !state.memory_placed.contains(name)
        }
        AnyLayer::State(point) => {
            !state.points.contains_key(point) && !state.stated.contains(point)
        }
    };
    gone.then_some(layer)
}

/// Whether the cluster's state shows `change` already. A change about a
/// point or a layer the state does not have yet is reported: this worker's
/// own report of it may not be applied here yet.
fn known(state: &crate::state::State, change: &Change) -> bool {
    match change {
        Change::Kept { point, .. }
        | Change::Whole {
            layer: AnyLayer::State(point),
            ..
        } => state
            .points
            .get(point)
            .is_some_and(|known| known.kept_in_pool),
        Change::Whole {
            layer: AnyLayer::Memory(layer),
            ..
        } => state.memory.get(layer).is_some_and(|known| known.whole),
        Change::Whole {
            layer: AnyLayer::Disk(layer),
            ..
        } => state
            .layers
            .get(layer)
            .is_some_and(|known| matches!(known.is, crate::state::LayerIs::Frozen { whole: true })),
        Change::Here { layer, on } => state
            .memory
            .get(layer)
            .is_some_and(|known| known.here.contains(on)),
        Change::Frozen { volume, live, .. } => state
            .volumes
            .get(volume)
            .is_some_and(|known| known.live.as_ref() == Some(live)),
        _ => false,
    }
}

/// Places of the pool, each by its pool volume and where it starts.
type PoolPlaces = Vec<(PoolVolumeName, u64)>;

/// Of the places a storage server told given back for a layer, those passed
/// on, and those not: a place held for (this worker, the layer) by the view
/// with this worker's own grants on their way (`in_view`), or by the agreed
/// state (`agreed`), is passed on: the view may lack one the agreed state
/// still holds, as while a switch of the layer is on its way, and a grant
/// on its way is not in the agreed state yet. A place neither holds is not:
/// applied, it frees nothing now, and applied after a grant of that place
/// to the layer it would free it under what is written there.
fn given_back_passed_on(
    in_view: &[(PoolVolumeName, u64)],
    not_in_view: PoolPlaces,
    agreed: &BTreeSet<(PoolVolumeName, u64)>,
) -> (PoolPlaces, PoolPlaces) {
    let (held, unheld): (Vec<_>, Vec<_>) = not_in_view
        .into_iter()
        .partition(|place| agreed.contains(place));
    (in_view.iter().cloned().chain(held).collect(), unheld)
}

/// The places a storage server names for a layer or a point's state, when
/// it names them.
fn places_in(of: Option<wire::Places>) -> Option<Vec<(PoolVolumeName, u64)>> {
    of.map(|of| {
        of.places
            .into_iter()
            .map(|place| (place.on.into(), place.at))
            .collect()
    })
}

fn layer(layer: Option<wire::AnyLayer>) -> Option<AnyLayer> {
    match layer?.kind? {
        wire::any_layer::Kind::Disk(name) => Some(AnyLayer::Disk(name.into())),
        wire::any_layer::Kind::Memory(name) => Some(AnyLayer::Memory(name.into())),
        wire::any_layer::Kind::State(point) => Some(AnyLayer::State(point.into())),
    }
}

fn change(told: wire::told::Told, node: &NodeName) -> Option<Change> {
    use wire::told::Told as T;
    Some(match told {
        T::Frozen(frozen) => Change::Frozen {
            volume: frozen.volume.into(),
            live: frozen.live.into(),
            was: (!frozen.was.is_empty()).then(|| frozen.was.into()),
        },
        T::Pushed(pushed) => Change::Pushed {
            layer: pushed.layer.into(),
            through: pushed.through,
        },
        T::Whole(whole) => Change::Whole {
            layer: layer(whole.layer)?,
            of: places_in(whole.of),
        },
        T::Here(here) => Change::Here {
            layer: here.layer.into(),
            on: node.clone(),
        },
        T::Kept(kept) => Change::Kept {
            point: kept.point.into(),
            of: places_in(kept.of),
        },
        T::GivenBack(given) => Change::GivenBack {
            layer: layer(given.layer).unwrap_or_else(|| AnyLayer::Disk(given.disk.into())),
            segments: given
                .segments
                .into_iter()
                .map(|segment| (segment.on.into(), segment.at))
                .collect(),
            by: node.clone(),
        },
        T::Failed(_)
        | T::Warm(_)
        | T::Dropped(_)
        | T::LetGo(_)
        | T::Fetched(_)
        | T::Local(_)
        | T::Sizes(_)
        | T::Disk(_)
        | T::Deleted(_)
        | T::Deleting(_)
        | T::Waiting(_)
        | T::Saving(_)
        | T::Released(_)
        | T::Resumed(_)
        | T::Followed(_)
        | T::Behind(_)
        | T::Closed(_)
        | T::ForgotLost(_)
        | T::Quiet(_)
        | T::FlushesWait(_)
        | T::Cut(_)
        | T::Gate(_)
        | T::Reached(_)
        | T::Pinned(_) => {
            return None;
        }
    })
}

/// Whether `asked` is about a point this worker's copy of the state does not
/// know yet: one that a report of this worker names and the cluster has not
/// applied here.
fn not_known_yet<C: Cluster>(cluster: &C, asked: &wire::Asked) -> bool {
    match &asked.ask {
        Some(wire::asked::Ask::State(ask)) => cluster
            .state()
            .state_segments(&PointId::from(ask.point.as_str()))
            .is_err(),
        _ => false,
    }
}

/// Answers a question about a point once this worker's copy of the state knows
/// it, or after waiting long enough, without holding up anything else the
/// storage server asks or is ordered meanwhile.
async fn answer_once_known<C: Cluster>(
    cluster: Arc<C>,
    heard: Arc<Hearing>,
    asked: wire::Asked,
    sending: mpsc::Sender<wire::TalkRequest>,
) {
    let question = asked.question;
    let volume = matches!(&asked.ask, Some(wire::asked::Ask::Volume(_)));
    if volume {
        heard.volume_question(question, true);
    }
    let answered = answer_when_known(cluster.as_ref(), asked).await;
    let answered = heard.with_own(cluster.as_ref(), answered);
    if volume {
        heard.volume_question(question, false);
    }
    let _ = sending
        .send(wire::TalkRequest {
            from_worker: Some(wire::talk_request::FromWorker::Answered(answered)),
        })
        .await;
}

/// Answers `asked` once what it needs is known here: a save's or a write's
/// question once this worker's view has applied a report of its own, waited
/// for at most [`KNOWING`]; a volume's question once it has and the worker
/// follows the cluster ([`Cluster::follows`]), however long that takes; a
/// question about a point once the view knows the point, waited for at most
/// [`KNOWING`].
pub(crate) async fn answer_when_known<C: Cluster>(
    cluster: &C,
    asked: wire::Asked,
) -> wire::Answered {
    // The places a save of a layer of memory, or a write of a point's state,
    // asks for are answered from a view that has applied a report of this
    // program: a grant an earlier run of this worker made, which the storage
    // server never had, is then among them, so the save gives it back. A read
    // of a layer or state saved long before does not wait.
    let writing = matches!(
        &asked.ask,
        Some(wire::asked::Ask::Layer(wire::AskLayer {
            writing: true,
            ..
        })) | Some(wire::asked::Ask::State(wire::AskState {
            writing: true,
            ..
        })) | Some(wire::asked::Ask::Place(_))
    );
    // A volume is asked for as it is opened, followed or let go: answered
    // from a view that lacks the segments an earlier run of this worker had
    // granted its live layer, the storage server would open that layer fresh
    // where it holds no copy of its own, and lose what it held. So a volume's
    // question waits for the view to apply a report of this program, and for
    // the worker to follow the cluster (a held worker's view lacks for good
    // what the cluster agreed after it), for as long as that takes: the open
    // waits with it, and the machines already open run on.
    let volume = matches!(&asked.ask, Some(wire::asked::Ask::Volume(_)));
    if writing {
        let mut caught_up = std::pin::pin!(cluster.caught_up());
        if tokio::time::timeout(Duration::ZERO, &mut caught_up)
            .await
            .is_err()
        {
            let waiting = std::time::Instant::now();
            tracing::info!(
                question = asked.question,
                "a save's question waits for this worker's view to apply a report of its own"
            );
            match tokio::time::timeout(KNOWING, caught_up).await {
                Ok(()) => tracing::info!(
                    question = asked.question,
                    waited_ms = waiting.elapsed().as_millis(),
                    "this worker's view applied a report of its own; the save's question is answered"
                ),
                Err(_) => tracing::warn!(
                    question = asked.question,
                    "waited {KNOWING:?} for this worker's view to apply a report of its own; the save's question is answered as the view has it"
                ),
            }
        }
    }
    if volume {
        let mut follows = std::pin::pin!(cluster.follows());
        if tokio::time::timeout(Duration::ZERO, &mut follows)
            .await
            .is_err()
        {
            let waiting = std::time::Instant::now();
            tracing::info!(
                question = asked.question,
                "a volume's question waits for this worker's view to catch up, and for the worker to follow the cluster"
            );
            loop {
                match tokio::time::timeout(KNOWING, &mut follows).await {
                    Ok(()) => {
                        tracing::info!(
                            question = asked.question,
                            waited_ms = waiting.elapsed().as_millis(),
                            "this worker's view caught up; the volume's question is answered"
                        );
                        break;
                    }
                    Err(_) => tracing::warn!(
                        question = asked.question,
                        waited_s = waiting.elapsed().as_secs(),
                        held = cluster.held(),
                        "a volume's question still waits: it is never answered from a view that may lack the segments of its live layer, nor while this worker cannot follow the cluster"
                    ),
                }
            }
        }
    }
    let mut changes = cluster.changes();
    let known = tokio::time::timeout(KNOWING, async {
        loop {
            changes.mark_unchanged();
            if !not_known_yet(cluster, &asked) || changes.changed().await.is_err() {
                return;
            }
        }
    })
    .await;
    if known.is_err() {
        tracing::warn!(
            question = asked.question,
            "waited {KNOWING:?} for this worker to know the point it was asked about"
        );
    }
    answer(cluster, asked).await
}

/// What this worker reported of the places of one layer that the agreed state
/// has not seen yet, beside the view it was read with: those it granted to it
/// ([`Cluster::granted_to`]), and those it gave back ([`Cluster::giving_back`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct OwnReports {
    layer: AnyLayer,
    pub(crate) granted: Vec<crate::state::Placed>,
    giving_back: crate::state::Places,
}

/// The view, and beside it what this worker granted to the `layers` of it and
/// gave back of them. Both are read before the view and after it, until the
/// two readings are the same: a grant agreed after a view was read would be
/// neither in that view nor, by then, among the grants on their way, one
/// agreed and given back between the grants and the view would still be told
/// as the layer's, and so would a place whose give-back is agreed after the
/// view was read.
/// `known` are the layers when the view is not needed to name them: then a
/// view is read once.
pub(crate) fn view_and_own_reports<C: Cluster>(
    cluster: &C,
    known: &[AnyLayer],
    layers: impl Fn(&crate::state::State) -> Vec<AnyLayer>,
) -> (Arc<crate::state::State>, Vec<OwnReports>) {
    let read = |layers: &[AnyLayer]| -> Vec<OwnReports> {
        layers
            .iter()
            .map(|layer| OwnReports {
                layer: layer.clone(),
                granted: cluster.granted_to(layer),
                giving_back: cluster.giving_back(layer),
            })
            .collect()
    };
    let mut before = read(known);
    loop {
        let state = cluster.state();
        let after = read(&layers(&state));
        if after == before {
            return (state, after);
        }
        before = after;
    }
}

/// The view, and what this worker granted to `layer` and gave back of it
/// beside it.
fn view_and_own_reports_of<C: Cluster>(
    cluster: &C,
    layer: &AnyLayer,
) -> (Arc<crate::state::State>, Vec<OwnReports>) {
    let known = [layer.clone()];
    view_and_own_reports(cluster, &known, |_| known.to_vec())
}

/// Adds to `segments` the places of `own` that `segments` does not have: an
/// answer is made from the state without the pool's reports on their way, so
/// these are added from what this worker granted, for the asked layers alone.
/// None to a layer of a disk that `state` has whole, from the rules that
/// recover: such a layer is made of its sealed places alone. And takes from it
/// those `node`, this worker, holds and gave back: the agreed state has them
/// as the layer's only until it sees that.
fn with_own_reports(
    own: &[OwnReports],
    state: &crate::state::State,
    node: &NodeName,
    segments: &mut Vec<wire::Segment>,
) {
    for OwnReports {
        layer, giving_back, ..
    } in own
    {
        if giving_back.0.is_empty() {
            continue;
        }
        let layer = Some(wire_layer(layer));
        segments.retain(|known| {
            let is_held_here = matches!(&known.r#use, Some(wire::segment::Use::Held(held))
                if held.by == node.0 && held.layer == layer);
            !is_held_here || !giving_back.holds(&PoolVolumeName::from(known.on.as_str()), known.at)
        });
    }
    for OwnReports {
        layer,
        granted,
        giving_back,
    } in own
    {
        if let AnyLayer::Disk(name) = layer
            && state.outlive
            && state.layers.get(name).is_some_and(|layer| layer.is_whole())
        {
            continue;
        }
        for placed in granted
            .iter()
            .filter(|placed| !giving_back.holds(&placed.on, placed.at))
        {
            let known = segments
                .iter()
                .any(|known| known.on == placed.on.0 && known.at == placed.at);
            if !known {
                segments.push(segment(placed, wire_layer(layer), false));
            }
        }
    }
}

/// Who holds `on:at`: every segment the state has there, and this worker's
/// own grant of it still on its way, as the storage server reads them.
pub(crate) fn at_place<C: Cluster>(
    cluster: &C,
    on: &PoolVolumeName,
    at: u64,
) -> Vec<wire::Segment> {
    // Its own grant on its way, only where the view has no other holder:
    // a view that has one is not overruled by what this worker granted. Read
    // before the view and after it, as [`view_and_own_reports`] does.
    let mut own = cluster.granted_at(on, at);
    let mut segments = loop {
        let segments = cluster.state().at_place(on, at);
        if !segments.is_empty() {
            break segments;
        }
        let after = cluster.granted_at(on, at);
        if after == own {
            break segments;
        }
        own = after;
    };
    if segments.is_empty()
        && let Some(layer) = own
    {
        let placed = crate::state::Placed {
            on: on.clone(),
            at,
            by: cluster.node().clone(),
        };
        segments.push(segment(&placed, wire_layer(&layer), false));
    }
    segments
}

pub async fn answer<C: Cluster>(cluster: &C, asked: wire::Asked) -> wire::Answered {
    use wire::answered::To;
    let question = asked.question;
    let to = match asked.ask {
        Some(wire::asked::Ask::Volume(ask)) => {
            let name = VolumeName::from(ask.volume);
            let (state, own) = view_and_own_reports(cluster, &[], |state| {
                state.volume(&name).map_or_else(
                    |_| Vec::new(),
                    |(volume, _)| {
                        volume
                            .chain
                            .iter()
                            .map(|layer| AnyLayer::Disk(LayerName::from(layer.layer.as_str())))
                            .collect()
                    },
                )
            });
            match state.volume(&name) {
                Ok((mut volume, mut segments)) => {
                    with_own_reports(&own, &state, cluster.node(), &mut segments);
                    volume.gate = cluster
                        .standbys()
                        .and_then(|found| found.answers(&name))
                        .map(Box::new);
                    tracing::info!(question, volume = %name, layers = volume.chain.len(), segments = segments.len(), "answered a volume");
                    To::Volume(wire::VolumeAnswer {
                        volume: Some(volume),
                        segments,
                    })
                }
                Err(refused) => {
                    tracing::warn!(question, %refused, "asked for a volume");
                    To::Missing(wire::NoSuchVolume { volume: name.0 })
                }
            }
        }
        Some(wire::asked::Ask::Layer(wire::AskLayer { any: Some(any), .. })) => {
            match layer(Some(any)) {
                Some(asked) => {
                    let named = match &asked {
                        AnyLayer::Disk(name) => name.0.clone(),
                        AnyLayer::Memory(name) => name.0.clone(),
                        AnyLayer::State(point) => point.0.clone(),
                    };
                    let (state, own) = view_and_own_reports_of(cluster, &asked);
                    let found = state.places(&asked).or_else(|refused| {
                        match own.iter().all(|own| own.granted.is_empty()) {
                            true => Err(refused),
                            false => Ok(Vec::new()),
                        }
                    });
                    match found {
                        Ok(mut segments) => {
                            with_own_reports(&own, &state, cluster.node(), &mut segments);
                            tracing::info!(question, layer = %asked, segments = segments.len(), "answered a layer's places");
                            To::Layer(wire::LayerAnswer {
                                layer: named,
                                segments,
                            })
                        }
                        Err(refused) => {
                            tracing::info!(question, %refused, "asked for the places of a layer this worker's view has not");
                            To::MissingLayer(wire::NoSuchLayer { layer: named })
                        }
                    }
                }
                None => {
                    tracing::warn!(question, "asked for the places of a layer of no kind");
                    To::MissingLayer(wire::NoSuchLayer::default())
                }
            }
        }
        Some(wire::asked::Ask::Layer(ask)) => {
            let name = MemoryLayerName::from(ask.layer);
            let (state, own) = view_and_own_reports_of(cluster, &AnyLayer::Memory(name.clone()));
            let found = state.memory_layer(&name).or_else(|refused| {
                match own.iter().all(|own| own.granted.is_empty()) {
                    true => Err(refused),
                    false => Ok(Vec::new()),
                }
            });
            match found {
                Ok(mut segments) => {
                    with_own_reports(&own, &state, cluster.node(), &mut segments);
                    tracing::info!(question, layer = %name, segments = segments.len(), "answered a layer of memory");
                    To::Layer(wire::LayerAnswer {
                        layer: name.0,
                        segments,
                    })
                }
                Err(refused) => {
                    tracing::info!(question, %refused, "asked for a layer of memory no segment is granted to yet");
                    To::MissingLayer(wire::NoSuchLayer { layer: name.0 })
                }
            }
        }
        Some(wire::asked::Ask::State(ask)) => {
            let point = PointId::from(ask.point);
            let (state, own) = view_and_own_reports_of(cluster, &AnyLayer::State(point.clone()));
            match state.state_segments(&point) {
                Ok(mut segments) => {
                    with_own_reports(&own, &state, cluster.node(), &mut segments);
                    tracing::info!(question, %point, segments = segments.len(), "answered a point's state");
                    To::State(wire::StateAnswer {
                        point: point.0,
                        segments,
                    })
                }
                Err(refused) => {
                    tracing::warn!(question, %refused, "asked for a point's state");
                    To::MissingPoint(wire::NoSuchPoint { point: point.0 })
                }
            }
        }
        Some(wire::asked::Ask::Place(ask)) => {
            let on = PoolVolumeName::from(ask.on.as_str());
            let segments = at_place(cluster, &on, ask.at);
            tracing::info!(
                question,
                %on,
                at = ask.at,
                ?segments,
                position = cluster.position(),
                follows = cluster.follows_now(),
                "answered who holds a place, from this worker's view at its position"
            );
            To::Place(wire::PlaceAnswer { segments })
        }
        Some(wire::asked::Ask::Room(_)) => match cluster.pool_room().await {
            Some((free, kept)) => To::Room(wire::RoomAnswer { free, kept }),
            None => To::None(wire::PoolFull {}),
        },
        Some(wire::asked::Ask::Segment(ask)) if ask.lend > 0 => match layer(ask.layer) {
            Some(wanted) => {
                let lent = cluster.lend(&wanted, ask.lend, ask.returns).await;
                tracing::info!(question, layer = %wanted, asked = ask.lend, returns = ask.returns, lent = lent.len(), "asked for a loan of segments");
                To::Lent(wire::SegmentsAnswer {
                    segments: lent
                        .iter()
                        .map(|placed| segment(placed, wire_layer(&wanted), false))
                        .collect(),
                })
            }
            None => {
                tracing::warn!(question, "asked for a loan of segments of no layer");
                To::None(wire::PoolFull {})
            }
        },
        Some(wire::asked::Ask::Segment(ask)) => match layer(ask.layer) {
            Some(wanted) => match cluster.grant(&wanted).await {
                Ok(placed) => {
                    tracing::info!(question, layer = %wanted, on = %placed.on, at = placed.at, "granted a segment");
                    To::Segment(wire::SegmentAnswer {
                        segment: Some(segment(&placed, wire_layer(&wanted), false)),
                    })
                }
                Err(refused) => {
                    tracing::warn!(question, layer = %wanted, %refused, "no segment granted");
                    To::None(wire::PoolFull {})
                }
            },
            None => {
                tracing::warn!(question, "asked for a segment of no layer");
                To::None(wire::PoolFull {})
            }
        },
        None => {
            tracing::warn!(question, "asked nothing");
            To::None(wire::PoolFull {})
        }
    };
    wire::Answered {
        question,
        to: Some(to),
    }
}

#[cfg(test)]
mod answer_tests;
#[cfg(test)]
mod dropped_tests;
#[cfg(test)]
mod given_back_tests;
#[cfg(test)]
mod gone_tests;
#[cfg(test)]
mod keeps_logs_tests;
#[cfg(test)]
mod known_tests;
#[cfg(test)]
mod own_left_tests;
#[cfg(test)]
mod pins_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::Local;
    use crate::state::{Boot, Kept, Point, Shape, State};

    #[tokio::test]
    async fn a_question_about_a_point_not_known_yet_is_answered_once_it_is() {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 << 20, Vec::new()),
            )
            .unwrap(),
        );
        let asked = wire::Asked {
            question: 7,
            ask: Some(wire::asked::Ask::State(wire::AskState {
                point: "mch_a.18ed".into(),
                ..Default::default()
            })),
        };
        assert!(not_known_yet(local.as_ref(), &asked));
        let (sending, mut sent) = mpsc::channel(4);
        tokio::spawn(answer_once_known(
            local.clone(),
            Arc::new(Hearing::default()),
            asked,
            sending,
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            sent.try_recv().is_err(),
            "nothing is answered while the point is not known here"
        );
        local
            .change(|state| {
                state.points.insert(
                    PointId::from("mch_a.18ed"),
                    Point {
                        of: MachineId::from("mch_a"),
                        kept: Kept::WhileMoving,
                        shape: Shape {
                            cpus: 1,
                            memory: 64 << 20,
                            boot: "root".into(),
                            nets: Vec::new(),
                        },
                        boot: Boot::Firmware {
                            firmware: "/firmware.fd".into(),
                        },
                        taken: None,
                        kept_in_pool: false,
                        segments: Vec::new(),
                        disks: Vec::new(),
                        ready: false,
                        failed: false,
                    },
                );
            })
            .unwrap();
        let answered = tokio::time::timeout(Duration::from_secs(5), sent.recv())
            .await
            .expect("the question is answered once the point is known")
            .unwrap();
        let Some(wire::talk_request::FromWorker::Answered(answered)) = answered.from_worker else {
            panic!("the worker answered nothing");
        };
        assert_eq!(answered.question, 7);
        assert!(
            matches!(answered.to, Some(wire::answered::To::State(_))),
            "{:?}",
            answered.to
        );
    }

    /// A cluster that notes, as each change is registered, whether the link
    /// already shows it as heard.
    struct Watching {
        local: Local,
        heard: Arc<Hearing>,
        heard_first: Mutex<Vec<bool>>,
    }

    impl Cluster for Watching {
        fn node(&self) -> &NodeName {
            self.local.node()
        }

        fn state(&self) -> Arc<State> {
            self.local.state()
        }

        fn changes(&self) -> watch::Receiver<u64> {
            self.local.changes()
        }

        fn position(&self) -> u64 {
            self.local.position()
        }

        fn register(&self, change: Change) {
            let heard_first = self.heard.read(|heard| match &change {
                Change::Kept { point, .. } => heard.kept.contains(point),
                Change::Frozen { volume, .. } => heard.frozen.contains_key(volume),
                _ => false,
            });
            self.heard_first.lock().unwrap().push(heard_first);
        }

        async fn decide(&self, change: Change) -> Result<(), String> {
            self.local.decide(change).await
        }

        async fn grant(
            &self,
            layer: &AnyLayer,
        ) -> Result<crate::state::Placed, crate::state::Refused> {
            self.local.grant(layer).await
        }

        async fn usage(&self, usage: virtax_cluster::Usage) {
            self.local.usage(usage).await;
        }
    }

    #[tokio::test]
    async fn what_the_storage_server_tells_is_in_the_cluster_s_state_before_it_is_marked_heard() {
        let directory = tempfile::tempdir().unwrap();
        let heard = Arc::new(Hearing::default());
        let cluster = Watching {
            local: Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 << 20, Vec::new()),
            )
            .unwrap(),
            heard: Arc::clone(&heard),
            heard_first: Mutex::default(),
        };
        cluster
            .local
            .change(|state| {
                // The places its keep was granted, as a point's state kept
                // here always has in the cluster's state.
                state.stated.insert(PointId::from("mch_a.18ed"));
            })
            .unwrap();
        let told =
            |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
        hear(
            &cluster,
            &heard,
            told(wire::told::Told::Kept(wire::TellKept {
                point: "mch_a.18ed".into(),
                of: None,
            })),
        )
        .await;
        hear(
            &cluster,
            &heard,
            told(wire::told::Told::Frozen(wire::TellFrozen {
                volume: "dsk_a".into(),
                live: "dsk_a.2".into(),
                ..Default::default()
            })),
        )
        .await;
        assert!(heard.read(|heard| heard.kept.contains(&PointId::from("mch_a.18ed"))));
        assert_eq!(
            cluster.heard_first.lock().unwrap().as_slice(),
            [false, false],
            "a point kept and a volume frozen reach the state before anything that waits on them sees them"
        );
    }
}
