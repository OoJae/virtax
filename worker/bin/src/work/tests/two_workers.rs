//! Two workers on one host, each with its real program and its real storage
//! server, sharing one file pool, under one real control node: the record
//! is the cluster's own, so grants, switches and their hand-overs,
//! bring-backs, give-backs, Locals and removals are applied as the cluster
//! applies them. Machines move between the two while their disks are
//! written, and what the record holds is checked against the pool after
//! every step.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use tokio::runtime::Runtime;
use virtax_cluster::proto as cluster;
use virtax_cluster::{Cluster as Nodes, Common, Learner, Node, NodeAddress, NodeName, ports};
use virtax_machine::proto as model;

use super::hibernation::{
    Memories, PATIENCE, Running, Serving, change, learns, logs, serve_cluster,
};
use super::*;
use crate::real::{Fitted, Real};

mod asked;
mod continues;
mod guest;
mod power;
mod record;
mod recover;
mod standby;
mod visitor;
use guest::Guest;
use power::{Files, Lasts, Line, Power};
use record::Journal;

/// The pool both storage servers share.
const POOL: u64 = 16 << 30;
/// A disk's size.
const DISK: u64 = 1 << 30;
/// The writes of a leg between two moves: 80 MiB of log, past a
/// segment's end.
const LEG: u64 = 20_000;
/// How long each pass of a worker is held after it takes the state it
/// decides from: a busy worker's pass, inside which a switch may land.
const SLOW_PASS: Duration = Duration::from_millis(20);
/// How fast a guest writes: 4 KiB blocks a second, 16 MiB/s, a busy disk
/// whose moves still end.
const WRITES_PER_SECOND: u64 = 4000;
/// How long the held pass of the worker a machine moves to is kept past its
/// switch's answer.
const HELD_PAST_THE_SWITCH: Duration = Duration::from_millis(10);

/// One worker: its program, its storage server, its vmms.
struct Side {
    name: String,
    at: Ipv4Addr,
    directory: PathBuf,
    real: Arc<Real>,
    memories: Memories,
    processes: Arc<FakeProcesses>,
    storage: Option<Serving>,
    worker: Option<Running>,
    /// Holds one pass of its program when a switch to it arms it.
    hold: Arc<slowed::Hold>,
    /// Every worker's hold, by name: what a switch from this worker arms.
    holds: Arc<slowed::Holds>,
    /// What lies between its storage server and the pool, in this run of it.
    line: Arc<Line>,
    /// Its part of the cluster runs in the first of these, and is served in the
    /// second: each ends with its runtime, at once and with nothing said.
    clustered: Option<Runtime>,
    served: Option<Runtime>,
    /// What its grants wait for while it is cut off.
    grants: Arc<tokio::sync::Notify>,
    /// Nothing the other workers' standbys and machines ask or say reaches it
    /// while this is set.
    is_deaf: Arc<std::sync::atomic::AtomicBool>,
    power: Power,
    /// What its program keeps for its next start, until the power goes.
    files: Arc<Files>,
}

/// The control node and two workers.
struct Bench {
    /// No two benches are at the same one.
    place: u8,
    _directory: tempfile::TempDir,
    /// The pool file both storage servers share.
    pool: PathBuf,
    /// Every change the record applied.
    journal: Journal,
    common: Common,
    control: Arc<Nodes>,
    /// Where the control node keeps its state and is reached, and what
    /// serves it: it can be started again on another build.
    control_keep: PathBuf,
    control_at: Ipv4Addr,
    control_serving: ControlServing,
    /// Every worker's hold of one pass, armed by a switch.
    holds: Arc<slowed::Holds>,
    sides: [Side; 2],
    stop: CancellationToken,
    _logs: tracing::dispatcher::DefaultGuard,
}

/// The loopback addresses of bench `place`: its control node's, then each
/// worker's.
fn addresses(place: u8) -> [Ipv4Addr; 3] {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    [0, 1, 2].map(|n| Ipv4Addr::new(127, b, c, 100 + 3 * place + n))
}

/// What serves the control node: it ends once `served` returns.
struct ControlServing {
    stop: CancellationToken,
    served: tokio::task::JoinHandle<()>,
}

/// Serves control node `control` at `at` until `stop`.
fn serve_control(control: &Nodes, at: Ipv4Addr, stop: CancellationToken) -> ControlServing {
    let replica = tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(control.replica()),
        SocketAddr::new(IpAddr::V4(at), ports::REPLICA),
        stop.clone(),
    ));
    let nodes = tokio::spawn(virtax_program::serve_tcp(
        tonic::transport::Server::builder().add_service(control.nodes()),
        SocketAddr::new(IpAddr::V4(at), ports::NODES),
        stop.clone(),
    ));
    ControlServing {
        stop,
        served: tokio::spawn(async move {
            let _ = replica.await;
            let _ = nodes.await;
        }),
    }
}

/// Starts the control node on `keep`, as a node of a build that applies
/// `applies` (this build's when none), and waits until it leads.
async fn start_control(
    common: &Common,
    keep: &Path,
    at: Ipv4Addr,
    applies: Option<cluster::Applies>,
    stop: &CancellationToken,
) -> (Arc<Nodes>, ControlServing) {
    let node = Node::Control(common.controls[0].clone());
    let control = Arc::new(match applies {
        Some(applies) => Nodes::start_applying(node, common.clone(), keep, applies)
            .await
            .unwrap(),
        None => Nodes::start(node, common.clone(), keep).await.unwrap(),
    });
    let serving = serve_control(&control, at, stop.child_token());
    tokio::time::timeout(PATIENCE, async {
        while control.leader().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the control node leads");
    (control, serving)
}

impl Bench {
    /// The bench at `place`, its control node of a build that applies
    /// `applies` (this build's when none): a new cluster is raised to the
    /// newest it applies.
    async fn up(place: u8, applies: Option<cluster::Applies>) -> Self {
        let logs = tracing::dispatcher::set_default(logs());
        // The bench's local stores share a host whose disk may be smaller
        // than a worker's usual reserve.
        virtax_storage::reserve_for_tests(1 << 30);
        let directory = tempfile::tempdir().unwrap();
        let [control_at, w0, w1] = addresses(place);
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .unwrap();
        let stop = CancellationToken::new();
        let control_keep = directory.path().join("ctl-0");
        let (control, control_serving) =
            start_control(&common, &control_keep, control_at, applies, &stop).await;
        let pool = directory.path().join("pool");
        // One host: what a vmm of either worker saves, a vmm of the other
        // takes.
        let states = Arc::new(States::default());
        let holds = Arc::<slowed::Holds>::default();
        let mut sides = Vec::new();
        for (index, at) in [w0, w1].into_iter().enumerate() {
            sides.push(
                Side::up(
                    &format!("worker-{index}"),
                    at,
                    &directory.path().join(format!("worker-{index}")),
                    Around {
                        pool: &pool,
                        states: &states,
                        common: &common,
                        control: &control,
                        holds: &holds,
                        stop: &stop,
                    },
                )
                .await,
            );
        }
        let sides: [Side; 2] = sides.try_into().map_err(|_| ()).unwrap();
        let journal = Journal::keep(&control, &pool, &stop);
        let bench = Self {
            place,
            _directory: directory,
            pool,
            journal,
            common,
            control,
            control_keep,
            control_at,
            control_serving,
            holds,
            sides,
            stop,
            _logs: logs,
        };
        for side in &bench.sides {
            bench
                .propose(cluster::change::Change::Join(cluster::JoinNode {
                    name: side.name.clone(),
                    at: side.at.to_string(),
                    kind: cluster::NodeKind::Worker as i32,
                    // The workers are of this build: only the control
                    // node's may be older.
                    applies: Some(virtax_cluster::APPLIES),
                    has: Some(virtax_machine::proto::Has {
                        architecture: virtax_machine::proto::Architecture::X8664 as i32,
                        interrupt_controllers: Vec::new(),
                    }),
                }))
                .await;
        }
        // Each worker says its build, as its program does when it starts: a
        // raise waits for every member to have said that it can apply it.
        for side in &bench.sides {
            bench
                .propose(cluster::change::Change::Built(cluster::Built {
                    node: side.name.clone(),
                    build: virtax_cluster::BUILD.to_owned(),
                    applies: Some(virtax_cluster::APPLIES),
                    size: None,
                }))
                .await;
        }
        bench
            .propose(cluster::change::Change::CreateNetwork(
                cluster::CreateNetwork {
                    extern_: None,
                    own: None,
                    id: "net-0".into(),
                    made: None,
                    described: None,
                    range: None,
                },
            ))
            .await;
        bench
    }

    /// Proposes `proposed` on the control node until it is agreed: its
    /// answer, or why it was refused. Refused because a worker has not let go
    /// of a disk yet, it is proposed again, unless a worker cannot say so: one
    /// that is off or cut off.
    async fn try_propose(&self, proposed: cluster::change::Change) -> Result<Vec<u8>, String> {
        let proposed = change(proposed);
        let is_unheard = self.sides.iter().any(|side| side.served.is_none());
        let within = match is_unheard {
            true => Duration::from_secs(2),
            false => PATIENCE,
        };
        let since = std::time::Instant::now();
        tokio::time::timeout(PATIENCE, async {
            loop {
                match self.control.proposer().propose(proposed.clone()).await {
                    Ok((_, Some(virtax_cluster::apply::Outcome::Done(answer)))) => {
                        return Ok(answer.bytes);
                    }
                    Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal))))
                        if refusal.detail_type == "virtax.machine.DiskNotLetGo"
                            && since.elapsed() < within =>
                    {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => {
                        return Err(refusal.reason);
                    }
                    Ok((_, None)) => return Ok(Vec::new()),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("a change is agreed or refused in time")
    }

    async fn propose(&self, proposed: cluster::change::Change) -> Vec<u8> {
        let shown = format!("{proposed:?}");
        self.try_propose(proposed)
            .await
            .unwrap_or_else(|why| panic!("the cluster refused {shown}: {why}"))
    }

    fn agreed(&self) -> Arc<virtax_cluster::state::State> {
        self.control.repository().agreed().1
    }

    fn placed(&self, machine: &str) -> Option<cluster::Placed> {
        self.agreed()
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .cloned()
    }

    /// Waits until `machine` is `phase` on `on`, and not moving.
    async fn until_on(&self, machine: &str, on: &str, phase: model::Phase) {
        let reached = tokio::time::timeout(PATIENCE, async {
            loop {
                if self.placed(machine).is_some_and(|placed| {
                    placed.phase() == phase
                        && placed.on.as_deref() == Some(on)
                        && placed.moving.is_none()
                        && placed.arriving.is_none()
                }) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if reached.is_err() {
            self.fail(&format!(
                "{machine} is not {phase:?} on {on} after {PATIENCE:?}: {:?}; its worker says {:?}",
                self.placed(machine),
                crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Worker),
            ));
        }
    }

    /// Makes disk `id` of `size` bytes and waits until it is made.
    async fn disk(&self, id: &str, size: u64) {
        self.propose(cluster::change::Change::CreateDisk(cluster::CreateDisk {
            id: id.into(),
            made: None,
            size,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        }))
        .await;
        let made = tokio::time::timeout(PATIENCE, async {
            while self
                .agreed()
                .table::<virtax_cluster::state::Makings>()
                .get(&String::from(id))
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(made.is_ok(), "the disk {id} is made in time");
    }

    /// Makes machine `id` on worker `on`, booting from a disk of its own,
    /// and waits for it to run.
    async fn machine(&self, id: &str, on: &str) {
        self.machine_with(id, on, Vec::new()).await;
    }

    async fn machine_with(&self, id: &str, on: &str, devices: Vec<cluster::NewDevice>) {
        let disk = format!("dsk-{id}");
        self.disk(&disk, DISK).await;
        self.propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: id.into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        architecture: None,
                        disk,
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 64 << 20,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices,
                on: on.into(),
            },
        ))
        .await;
        self.until_on(id, on, model::Phase::Running).await;
    }

    /// Asks `machine` to move to `to`: whether the cluster took the move.
    async fn move_to(&self, machine: &str, to: &str) -> Result<(), String> {
        self.try_propose(cluster::change::Change::MoveMachine(cluster::MoveMachine {
            machine: machine.into(),
            to: to.into(),
            held_still_at_most: None,
            draining: String::new(),
        }))
        .await
        .map(drop)
    }

    /// Waits until the move of `machine` to `to` is over: why it was called off,
    /// if it was.
    async fn is_moved(&self, machine: &str, to: &str) -> Result<(), String> {
        self.until(&format!("the move of {machine} to {to} ends"), |bench| {
            bench
                .placed(machine)
                .is_some_and(|placed| placed.moving.is_none())
        })
        .await;
        let placed = self.placed(machine).expect("placed");
        if placed.on.as_deref() == Some(to) {
            return Ok(());
        }
        Err(placed
            .called_off
            .map_or_else(|| String::from("nobody said why"), |off| off.why))
    }

    /// Stops the control node and starts it again on its keep, of this
    /// build, as a roll of the control nodes does before a raise: the
    /// workers reach it again where they did.
    async fn restart_control(&mut self) {
        self.stop_control().await;
        self.start_control_again().await;
    }

    async fn stop_control(&mut self) {
        self.control.stop().await;
        let serving = std::mem::replace(
            &mut self.control_serving,
            ControlServing {
                stop: CancellationToken::new(),
                served: tokio::spawn(async {}),
            },
        );
        serving.stop.cancel();
        let _ = serving.served.await;
    }

    async fn start_control_again(&mut self) {
        let (control, serving) = start_control(
            &self.common,
            &self.control_keep,
            self.control_at,
            None,
            &self.stop,
        )
        .await;
        self.journal.follow(&control, &self.pool, &self.stop);
        self.control = control;
        self.control_serving = serving;
    }

    /// Raises the cluster's rules to `to` and waits until they are agreed.
    async fn raise(&self, to: u32) {
        if let Err(why) = self
            .try_propose(cluster::change::Change::RaiseRules(cluster::RaiseRules {
                to,
            }))
            .await
        {
            let members: Vec<String> = self
                .agreed()
                .table::<virtax_cluster::state::Members>()
                .in_order()
                .map(|member| {
                    format!(
                        "{:?}: {:?} applies {:?}",
                        member.node,
                        member.health(),
                        member.applies
                    )
                })
                .collect();
            panic!("the raise to {to} is refused: {why}; the members: {members:?}");
        }
        let raised = tokio::time::timeout(PATIENCE, async {
            while virtax_cluster::rules_of(&self.agreed()) < to {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(raised.is_ok(), "the rules are raised to {to}");
    }

    /// Stops side `side`'s worker program and starts it again, as a restart
    /// of its process does: its vmms and its storage server go on.
    async fn restart_worker(&mut self, side: usize) {
        let side = &mut self.sides[side];
        if let Some(running) = side.worker.take() {
            running.stop.cancel();
            let _ = running.working.await;
            running.runtime.shutdown_background();
        }
        side.start_worker(&self.common, &self.stop);
    }

    async fn down(mut self) {
        for side in &mut self.sides {
            if let Some(running) = side.worker.take() {
                running.stop.cancel();
                let _ = running.working.await;
                running.runtime.shutdown_background();
            }
            if let Some(serving) = side.storage.take() {
                serving.stop.cancel();
                let _ = serving.served.await;
            }
            for runtime in [side.served.take(), side.clustered.take()] {
                runtime.expect("it runs").shutdown_background();
            }
        }
        self.stop.cancel();
    }
}

/// What both workers of a bench share as they come up.
#[derive(Clone, Copy)]
struct Around<'a> {
    pool: &'a Path,
    states: &'a Arc<States>,
    common: &'a Common,
    control: &'a Nodes,
    holds: &'a Arc<slowed::Holds>,
    stop: &'a CancellationToken,
}

fn learner(name: &str, at: Ipv4Addr) -> Learner {
    Learner::Worker(virtax_cluster::Worker {
        name: NodeName::from(name.to_owned()),
        at: NodeAddress::from(at.to_string()),
    })
}

/// A runtime for a part of a worker that ends without the rest.
fn runtime(threads: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .on_thread_start(|| std::mem::forget(tracing::dispatcher::set_default(logs())))
        .enable_all()
        .build()
        .unwrap()
}

/// Starts `learner`'s part of the cluster on what `directory` keeps of it, in a
/// runtime of its own.
async fn start_real(learner: &Learner, common: &Common, directory: &Path) -> (Runtime, Arc<Real>) {
    let runtime = runtime(2);
    let (learner, common, directory) = (learner.clone(), common.clone(), directory.to_owned());
    let started = runtime.spawn(async move {
        Real::start(
            Node::Learner(learner),
            common,
            &directory.join("worker"),
            vec![crate::state::Stretch {
                on: "p0".into(),
                from: 0,
                to: POOL,
            }],
            Fitted {
                kernel: directory.join("no-kernel"),
                command_line: String::new(),
                firmware: Some(directory.join("no-firmware")),
                inside: None,
                kek: None,
            },
        )
        .await
    });
    let real = started.await.unwrap().unwrap();
    (runtime, real)
}

/// Serves `real`'s part of the cluster at `at`, in a runtime of its own.
fn serve_real(real: &Real, at: Ipv4Addr, stop: &CancellationToken) -> Runtime {
    let runtime = runtime(1);
    let entered = runtime.enter();
    serve_cluster(real.cluster(), at, false, stop);
    drop(entered);
    runtime
}

impl Side {
    async fn up(name: &str, at: Ipv4Addr, directory: &Path, around: Around<'_>) -> Self {
        let Around {
            pool,
            states,
            common,
            control,
            holds,
            stop,
        } = around;
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(
            directory.join("storage.toml"),
            format!(
                "node = \"{name}\"\nlocal = \"{}\"\nqueues = 2\npush_before_stop_seconds = 1\n\n[pools.p0]\nfile = \"{}\"\nsize = {POOL}\n",
                directory.join("local").display(),
                pool.display(),
            ),
        )
        .unwrap();
        let memories = Memories::default();
        let line = Line::over(pool);
        let storage = line.serve_storage("boot-0", directory, &memories, stop);
        let learner = learner(name, at);
        let (clustered, real) = start_real(&learner, common, directory).await;
        let served = serve_real(&real, at, stop);
        learns(control, &learner).await;
        let processes = Arc::new(FakeProcesses {
            states: Some(Arc::clone(states)),
            serving: Some(tokio::runtime::Handle::current()),
            says_built: Some(built()),
            ..FakeProcesses::default()
        });
        let mut side = Self {
            name: name.to_owned(),
            at,
            directory: directory.to_owned(),
            real,
            memories,
            processes,
            storage: Some(storage),
            worker: None,
            hold: holds.of(name),
            holds: Arc::clone(holds),
            line,
            clustered: Some(clustered),
            served: Some(served),
            grants: Arc::default(),
            is_deaf: Arc::default(),
            power: Power::default(),
            files: Arc::default(),
        };
        side.start_worker(common, stop);
        side
    }

    /// Starts the worker's program, with its peers served at its address.
    fn start_worker(&mut self, common: &Common, bench_stop: &CancellationToken) {
        // The program's own stop: its peers are served until it ends.
        let stop = bench_stop.child_token();
        let (peers, asked) = crate::peers::peers();
        let proof = virtax_cluster::proof::NodeProof::new(common.node_key.as_ref());
        // Its peers and its reach, as its program serves them: the worker a
        // machine moved from asks this one whether it runs it.
        let (sockets, landing, runs) = (
            Sockets::default(),
            crate::work::Landing::default(),
            crate::work::runs::Runs::default(),
        );
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder()
                .add_service(
                    crate::proto::workers_server::WorkersServer::with_interceptor(
                        peers,
                        proof.check(),
                    ),
                )
                .add_service(crate::reach::reach(
                    sockets.clone(),
                    landing.clone(),
                    runs.clone(),
                    proof.check(),
                )),
            SocketAddr::new(IpAddr::V4(self.at), ports::WORKERS),
            stop.clone(),
        ));
        let at = SocketAddr::new(IpAddr::V4(self.at), ports::STANDBYS);
        let mut voice = crate::standby::Voice::at(at).expect("the last program has ended");
        voice.is_deaf = Arc::clone(&self.is_deaf);
        let standing = Arc::clone(&self.real);
        let program_stop = stop;
        let directory = self.directory.clone();
        let (hold, holds) = (Arc::clone(&self.hold), Arc::clone(&self.holds));
        let (real, memories, processes, name) = (
            Arc::clone(&self.real),
            self.memories.clone(),
            Arc::clone(&self.processes),
            self.name.clone(),
        );
        let files = Arc::clone(&self.files);
        let runtime = runtime(2);
        let stop = program_stop;
        let working = runtime.spawn({
            let stop = stop.clone();
            async move {
                let pools = virtax_storage::Config::load(&directory.join("storage.toml"))?.pools;
                let slowed = Arc::new(slowed::Slowed(real, SLOW_PASS, hold, holds));
                let worker = Worker::new(Parts {
                    cluster: Arc::clone(&slowed),
                    link: Link::open(directory.join("link.sock"), slowed),
                    memory: Arc::new(memories),
                    processes,
                    paths: Paths {
                        vmm: "virtax-vmm".into(),
                        vmms: directory.join("vmm"),
                        blocks: directory.join("blocks.sock"),
                        held: directory.join("held.json"),
                        taps: "vx".into(),
                    },
                    spare: 1,
                    sockets,
                    maker: Some(Arc::new(crate::maker::Images {
                        node: name.as_str().into(),
                        pools: virtax_images::open_pools(&pools)?,
                        scratch: directory.join("scratch"),
                        reach: Arc::new(virtax_images::Public::default),
                    })),
                    network: None,
                    nets: nets(),
                })?
                .answering(asked)
                .with_landing(landing)
                .with_steps(files)
                .with_runs(runs)?;
                let standbys = Arc::clone(standing.standbys());
                let keeps = crate::standby::keep(standing, standbys, voice, stop.clone());
                let (worked, kept) = tokio::join!(worker.work(stop), keeps);
                kept?;
                worked
            }
        });
        self.worker = Some(Running {
            stop,
            working,
            runtime,
        });
    }
}

/// How the vmms say a bench machine is built: its memory, one processor,
/// its boot disk.
fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 << 20,
        room_cpus: 1,
        room_memory: 64 << 20,
        queues: 1,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "boot".into(),
            queues: 1,
        }],
        ..Default::default()
    }
}

/// The 4 KiB blocks a guest writes over and over: 32 MiB of its disk.
const SLOTS: u64 = 8192;

/// The write each slot holds, by the slot.
type Writes = BTreeMap<u64, u64>;

/// A slot that holds something older after a crash than what it held when a
/// flush was answered, or nothing a guest wrote there: the slot, the write
/// that was flushed, the write it holds.
type Lost = (u64, Option<u64>, Option<u64>);

/// What a block holds after write `write`: the write's number in its first
/// eight bytes, then a pattern of it, so that a block read back wrong says
/// which write it is from.
fn block_of(write: u64) -> [u8; 4096] {
    let mut block = [(write % 251) as u8; 4096];
    block[..8].copy_from_slice(&write.to_le_bytes());
    block
}

/// The write of slot `slot` that `block`, read from it, is whole from.
fn held_in(block: &[u8; 4096], slot: u64) -> Option<u64> {
    let write = u64::from_le_bytes(block[..8].try_into().expect("eight bytes"));
    (write % SLOTS == slot && *block == block_of(write)).then_some(write)
}

/// What the test asks of a guest that writes on.
#[derive(Default)]
struct Asked {
    /// Read back every slot at the next chance, and say what is wrong.
    read_back: bool,
    /// Write this many blocks a second from here on, not
    /// [`WRITES_PER_SECOND`].
    pace: Option<u64>,
    /// What whoever hears the machine was told is safe. Of one that goes on
    /// from a cut only that has to be there when it boots elsewhere: what it
    /// was told since, nobody else ever heard.
    told: Option<Told>,
    /// End.
    end: bool,
}

/// The last write of each slot that somebody was told is safe.
type Told = Arc<Mutex<Arc<Writes>>>;

/// A read back: the worker it was read from, and each slot that did not
/// hold its last write (slot, written, held).
type ReadBack = (String, Vec<(u64, u64, u64)>);

/// What a guest says back.
#[derive(Default)]
struct Said {
    /// Each read back: the worker it was read from and the slots that did
    /// not hold their last write (slot, written, held).
    read_back: Vec<ReadBack>,
    /// The writes answered so far.
    answered: u64,
    /// The last write of each slot when a flush was last answered.
    flushed: Writes,
    /// Every session in order: the worker, and the writes answered when it
    /// ended.
    sessions: Vec<(String, u64)>,
    /// What each start from the disk alone found of it: the worker it was read
    /// through, and what was lost.
    stock: Vec<(String, Vec<Lost>)>,
    /// What each start from a cut found of its disk before it wrote anything:
    /// as [`Said::read_back`].
    went_on: Vec<ReadBack>,
    /// The requests answered as failed: through which worker, the write
    /// (none for a read), its status. The guest writes no more after one.
    failed: Vec<(String, Option<u64>, u8)>,
}

/// A guest writing on machine `machine`'s disk `volume` through whichever
/// worker runs the machine, on a thread of its own.
struct Writing {
    asked: Arc<Mutex<Asked>>,
    said: Arc<Mutex<Said>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// Answers how a side runs a machine now, if it does.
type HowRuns = dyn Fn(&str) -> Option<Runs> + Send + Sync;

/// Opens a session of a machine's disk in one of a side's vmms, if that runs it.
type Opens = dyn Fn(&Path, &str) -> Option<Within> + Send + Sync;

/// A session of a machine's disk in the vmm that runs it: the vmm saves the
/// machine only once it has ended, and it ends at once when the vmm is killed.
struct Within {
    sessions: Arc<std::sync::atomic::AtomicUsize>,
    killed: CancellationToken,
    vmm: FakeVmm,
}

impl Within {
    fn is_killed(&self) -> bool {
        self.killed.is_cancelled()
    }

    fn standing(&self) -> living::Standing {
        self.vmm.0.lock().unwrap().standing.clone()
    }

    /// The disk's driver stands still for a cut, and knows this.
    fn stands_still(&self, driver: living::Driver) {
        let mut held = self.vmm.0.lock().unwrap();
        held.driver = Some(Arc::new(driver));
        if held.standing == living::Standing::Asked {
            held.standing = living::Standing::Still;
        }
    }

    /// The guest was told that all of `flushed` is safe.
    fn flushed(&self, flushed: &Writes) {
        self.vmm.0.lock().unwrap().life.flushed = Arc::new(flushed.clone());
    }
}

impl Drop for Within {
    fn drop(&mut self) {
        self.sessions
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Where a side serves its disks: its storage server's socket and the
/// directory of its vhost-user sockets.
#[derive(Clone)]
struct Serves {
    name: String,
    blocks: PathBuf,
    runs: Arc<HowRuns>,
    within: Arc<Opens>,
    power: Power,
}

/// How a machine runs somewhere: in which vmm, and whether it was started
/// there from its disks alone, with nothing in its memory.
#[derive(Debug, PartialEq, Eq)]
struct Runs {
    vmm: PathBuf,
    anew: bool,
    /// What its disk's driver knew in the cut it went on from there.
    from: Option<Arc<living::Driver>>,
}

/// What a guest is like as it starts.
#[derive(Default)]
struct Like {
    /// How many writes it hands over between two flushes; it flushes nothing
    /// when none.
    flushes: Option<u64>,
    /// It is the guest of a machine started again from its disk alone: what
    /// was flushed before, and the number of its first write.
    after: Option<(Writes, u64)>,
}

impl Writing {
    fn start(machine: &str, volume: &str, sides: &[Serves]) -> Self {
        Self::start_like(Like::default(), machine, volume, sides)
    }

    fn start_like(like: Like, machine: &str, volume: &str, sides: &[Serves]) -> Self {
        let asked: Arc<Mutex<Asked>> = Arc::default();
        let said: Arc<Mutex<Said>> = Arc::default();
        let runtime = tokio::runtime::Handle::current();
        let thread = std::thread::spawn({
            let (asked, said, sides) = (asked.clone(), said.clone(), sides.to_vec());
            let (machine, volume) = (machine.to_owned(), volume.to_owned());
            move || {
                let _entered = runtime.enter();
                // Whether its disk is to be looked through before the next
                // write: the guest starts from it alone.
                let mut starts_over = like.after.is_some();
                let mut guest = match like.after {
                    Some((flushed, first)) => Guest::started_again(flushed, first),
                    None => Guest::new(),
                };
                let first = guest.next_write;
                let mut unflushed = first;
                // Since when it writes how fast, and its next write then.
                let mut pace = (std::time::Instant::now(), WRITES_PER_SECOND, first);
                // The vmm the guest runs in, or ran in last.
                let mut within: Option<(usize, PathBuf)> = None;
                // The side whose session is open, its attachment, and the
                // session.
                let mut open: Option<(usize, u64, guest::Session)> = None;
                // Whether it went on from a cut, and has not looked at its disk
                // since.
                let mut went_on = false;
                loop {
                    if open
                        .as_ref()
                        .is_some_and(|(_, _, session)| session.is_over())
                    {
                        // The power went, or its vmm was killed: nobody there
                        // is left to tell.
                        let (side, _, session) = open.take().expect("open");
                        drop(session);
                        guest.starts_again();
                        starts_over = true;
                        said.lock()
                            .unwrap()
                            .sessions
                            .push((sides[side].name.clone(), guest.answered));
                    }
                    if let Some((_, _, session)) = &mut open
                        && session.within().standing() == living::Standing::Asked
                    {
                        if guest.stands_still(session) {
                            session.within().stands_still(guest.driver());
                            while session.within().standing() == living::Standing::Still
                                && !session.is_over()
                            {
                                std::thread::sleep(Duration::from_micros(100));
                            }
                            guest.goes_on(session);
                        }
                        continue;
                    }
                    if asked.lock().unwrap().end {
                        if let Some((side, number, session)) = open.take() {
                            guest.disconnect(session);
                            detach(&runtime, &sides[side], &volume, number);
                        }
                        return;
                    }
                    let running = sides.iter().enumerate().find_map(|(at, side)| {
                        let lasts = side.power.now()?;
                        Some((at, lasts, (side.runs)(&machine)?))
                    });
                    match (&open, &running) {
                        (Some((side, _, _)), Some((now, _, runs)))
                            if *side == *now
                                && within.as_ref().map(|(_, vmm)| vmm) == Some(&runs.vmm) => {}
                        (Some(_), _) => {
                            // Its vmm there no longer runs it: held still for
                            // a move, or gone. The device stops as a vmm's
                            // does, every request answered.
                            let (side, number, session) = open.take().expect("open");
                            if !guest.disconnect(session) {
                                guest.starts_again();
                                starts_over = true;
                            }
                            detach(&runtime, &sides[side], &volume, number);
                            said.lock()
                                .unwrap()
                                .sessions
                                .push((sides[side].name.clone(), guest.answered));
                            continue;
                        }
                        (None, Some((now, lasts, runs))) => {
                            let Some(number) = attach(&runtime, &sides[*now], &volume, lasts)
                            else {
                                continue;
                            };
                            let before = within.replace((*now, runs.vmm.clone()));
                            if let Some((was_on, _)) = before.filter(|(_, vmm)| *vmm != runs.vmm) {
                                if let Some(driver) = &runs.from {
                                    guest.goes_on_from(driver);
                                    (starts_over, went_on) = (false, true);
                                    unflushed = guest.next_write;
                                    pace = (std::time::Instant::now(), pace.1, unflushed);
                                } else if runs.anew {
                                    guest.starts_again();
                                    let told = asked.lock().unwrap().told.clone();
                                    if let Some(told) = told.filter(|_| was_on != *now) {
                                        guest.flushed = Writes::clone(&told.lock().unwrap());
                                    }
                                    (starts_over, went_on) = (true, false);
                                }
                            }
                            let socket = virtax_storage::vhost_socket(
                                &sides[*now].blocks,
                                &volume.as_str().into(),
                            );
                            // Not once its vmm was told to hold it.
                            let Some(within) = (sides[*now].within)(&runs.vmm, &machine) else {
                                detach(&runtime, &sides[*now], &volume, number);
                                continue;
                            };
                            let Some(session) = guest.connect(&socket, lasts.clone(), within)
                            else {
                                continue;
                            };
                            open = Some((*now, number, session));
                        }
                        (None, None) => {
                            std::thread::sleep(Duration::from_millis(1));
                            continue;
                        }
                    }
                    let (side, _, session) = open.as_ref().expect("open");
                    if !guest.failed.is_empty() {
                        if session.is_over() {
                            continue;
                        }
                        let mut said = said.lock().unwrap();
                        if said.failed.is_empty() {
                            said.failed = guest
                                .failed
                                .iter()
                                .map(|(write, status)| (sides[*side].name.clone(), *write, *status))
                                .collect();
                        }
                        drop(said);
                        std::thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    if starts_over {
                        let Some(lost) = guest.take_stock(session) else {
                            continue;
                        };
                        starts_over = false;
                        said.lock()
                            .unwrap()
                            .stock
                            .push((sides[*side].name.clone(), lost));
                    }
                    if went_on {
                        let Some(wrong) = guest.read_back(session) else {
                            continue;
                        };
                        went_on = false;
                        let mut said = said.lock().unwrap();
                        said.went_on.push((sides[*side].name.clone(), wrong));
                        said.flushed.clone_from(&guest.flushed);
                    }
                    if asked.lock().unwrap().read_back {
                        let Some(wrong) = guest.read_back(session) else {
                            continue;
                        };
                        asked.lock().unwrap().read_back = false;
                        said.lock()
                            .unwrap()
                            .read_back
                            .push((sides[*side].name.clone(), wrong));
                    }
                    let another = asked.lock().unwrap().pace.take();
                    if let Some(per_second) = another {
                        pace = (std::time::Instant::now(), per_second, guest.next_write);
                    }
                    let (since, per_second, from) = pace;
                    let allowed = u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
                        * per_second
                        / 1000;
                    guest.write_on(session, from + allowed);
                    if like
                        .flushes
                        .is_some_and(|every| guest.next_write >= unflushed + every)
                    {
                        unflushed = guest.next_write;
                        guest.flush(session);
                        session.within().flushed(&guest.flushed);
                        said.lock().unwrap().flushed.clone_from(&guest.flushed);
                    }
                    said.lock().unwrap().answered = guest.answered;
                    std::thread::sleep(Duration::from_micros(200));
                }
            }
        });
        Self {
            asked,
            said,
            thread: Some(thread),
        }
    }

    /// The writes answered so far.
    fn answered(&self) -> u64 {
        self.said.lock().unwrap().answered
    }

    /// The guest writes `per_second` blocks a second from here on.
    fn pace(&self, per_second: u64) {
        self.asked.lock().unwrap().pace = Some(per_second);
    }

    /// The last write of each slot when a flush was last answered.
    fn flushed(&self) -> Writes {
        self.said.lock().unwrap().flushed.clone()
    }

    /// What failed of the guest's requests, if any did.
    fn failed(&self) -> Result<(), String> {
        let said = self.said.lock().unwrap();
        match said.failed.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "requests of the guest were answered as failed (through, write, status): {:?}",
                &said.failed[..said.failed.len().min(10)]
            )),
        }
    }

    /// Waits until at least `more` writes past now are answered.
    async fn until_written(&self, more: u64) -> Result<(), String> {
        let target = self.answered() + more;
        let reached = tokio::time::timeout(PATIENCE, async {
            while self.answered() < target && self.failed().is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        self.failed()?;
        match reached {
            Ok(()) => Ok(()),
            Err(_) => Err(format!(
                "the guest writes {more} blocks: {} of {target} answered",
                self.answered()
            )),
        }
    }

    /// Reads back every slot written, through the worker that runs the
    /// machine now: whether each holds its last write.
    async fn read_back(&self) -> Result<(), String> {
        self.failed()?;
        let before = self.said.lock().unwrap().read_back.len();
        self.asked.lock().unwrap().read_back = true;
        let (through, wrong) = self
            .until_said("the guest reads its disk back", |said| {
                said.read_back.get(before).cloned()
            })
            .await?;
        match wrong.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "read back through {through}: {} slots do not hold their last write (slot, written, held): {:?}",
                wrong.len(),
                &wrong[..wrong.len().min(20)]
            )),
        }
    }

    /// Waits until the guest has looked through its disk after its start
    /// number `start` from it alone, the first being none: the worker it was
    /// read through, and what was lost of what it had flushed.
    async fn stock(&self, start: usize) -> Result<(String, Vec<Lost>), String> {
        self.until_said("the guest looks through its disk", |said| {
            said.stock.get(start).cloned()
        })
        .await
    }

    /// Waits until the guest has said what `of` finds.
    async fn until_said<T>(
        &self,
        what: &str,
        of: impl Fn(&Said) -> Option<T>,
    ) -> Result<T, String> {
        let since = std::time::Instant::now();
        loop {
            let found = of(&self.said.lock().unwrap());
            if let Some(found) = found {
                return Ok(found);
            }
            self.failed()?;
            if since.elapsed() > PATIENCE {
                return Err(format!("{what}: not in time"));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn end(mut self) -> Said {
        self.asked.lock().unwrap().end = true;
        if let Some(thread) = self.thread.take() {
            thread.join().expect("the guest ended");
        }
        std::mem::take(&mut *self.said.lock().unwrap())
    }
}

/// Attaches the disk of a vmm that runs on `side`: none when the power there is
/// cut first.
fn attach(
    runtime: &tokio::runtime::Handle,
    side: &Serves,
    volume: &str,
    lasts: &Lasts,
) -> Option<u64> {
    let since = std::time::Instant::now();
    while !lasts.is_over() {
        let attached = runtime.block_on(
            virtax_storage::storage_client::StorageClient::new(virtax_program::unix_channel(
                side.blocks.clone(),
            ))
            .attach(virtax_storage::AttachRequest {
                volume: volume.to_owned(),
                r#as: "boot".to_owned(),
            }),
        );
        match attached {
            Ok(answer) => return Some(answer.into_inner().attachment),
            Err(status) => {
                assert!(
                    since.elapsed() < PATIENCE,
                    "{} serves {volume}: {status}",
                    side.name
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
    None
}

fn detach(runtime: &tokio::runtime::Handle, side: &Serves, volume: &str, attachment: u64) {
    let _ = runtime.block_on(
        virtax_storage::storage_client::StorageClient::new(virtax_program::unix_channel(
            side.blocks.clone(),
        ))
        .detach(virtax_storage::DetachRequest {
            volume: volume.to_owned(),
            attachment,
        }),
    );
}

impl Bench {
    /// Where each side serves disks, for a guest.
    fn serves(&self) -> Vec<Serves> {
        self.sides
            .iter()
            .map(|side| {
                let processes = Arc::clone(&side.processes);
                let vmms = Arc::clone(&side.processes);
                Serves {
                    name: side.name.clone(),
                    blocks: side.directory.join("blocks.sock"),
                    runs: Arc::new(move |machine: &str| processes.runs(machine)),
                    within: Arc::new(move |vmm: &Path, machine: &str| vmms.within(vmm, machine)),
                    power: side.power.clone(),
                }
            })
            .collect()
    }
}

impl FakeProcesses {
    /// A session of the disk of `machine` in its vmm at `vmm`, if that runs it.
    fn within(&self, vmm: &Path, machine: &str) -> Option<Within> {
        let running = self.running.lock().unwrap();
        let (killed, vmm) = running.get(vmm)?;
        let ours = vmm.clone();
        let held = vmm.0.lock().unwrap();
        let (holding, phase) = held.holding.as_ref()?;
        if holding.id != machine
            || *phase != i32::from(machine::Phase::Running)
            || held.standing != living::Standing::Runs
        {
            return None;
        }
        held.sessions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(Within {
            sessions: Arc::clone(&held.sessions),
            killed: killed.clone(),
            vmm: ours,
        })
    }

    /// How one of its vmms runs `machine` now, if one does.
    /// Every machine here runs virtual machines of its own from now on, or none.
    fn run_machines_themselves(&self, do_so: bool) {
        for (_, vmm) in self.running.lock().unwrap().values() {
            vmm.0.lock().unwrap().runs_machines = do_so;
        }
    }

    fn runs(&self, machine: &str) -> Option<Runs> {
        self.running
            .lock()
            .unwrap()
            .iter()
            .find_map(|(at, (_, vmm))| {
                let held = vmm.0.lock().unwrap();
                let (holding, phase) = held.holding.as_ref()?;
                let runs = holding.id == machine && *phase == i32::from(machine::Phase::Running);
                runs.then(|| Runs {
                    vmm: at.clone(),
                    anew: !held.taken_with_state && held.restored.is_none(),
                    from: held.came.driver.clone(),
                })
            })
    }
}

impl Bench {
    /// Removes `machine` and its `disk`, and starts both workers' programs
    /// again, each of which asks its storage server what it keeps: no place
    /// stays held for the removed disk's layers.
    async fn remove(&mut self, machine: &str, disk: &str) {
        let layers = self.layers_of(disk);
        self.propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: machine.into(),
            force: true,
            grace: 0,
        }))
        .await;
        self.until(&format!("{machine} stops"), |bench| {
            bench
                .placed(machine)
                .is_some_and(|placed| placed.phase() == model::Phase::Stopped)
        })
        .await;
        self.propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: machine.into(),
            },
        ))
        .await;
        self.propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: disk.into(),
        }))
        .await;
        for side in 0..2 {
            self.restart_worker(side).await;
        }
        let gone = tokio::time::timeout(PATIENCE, async {
            while !self.held_for(&layers).is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        assert!(
            gone.is_ok(),
            "after the removal of {disk} and each worker's next Local, places stay held for its layers {layers:?}: {:?}",
            self.held_for(&layers)
        );
    }

    /// Waits until `holds`.
    async fn until(&self, what: &str, holds: impl Fn(&Self) -> bool) {
        let reached = tokio::time::timeout(PATIENCE, async {
            while !holds(self) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if reached.is_err() {
            self.fail(&format!("{what}: not in {PATIENCE:?}"));
        }
    }
}

/// How a scenario runs.
struct Scenario {
    /// Its own addresses, sockets, pool and directories.
    place: u8,
    /// A name of its own for its machines and disks.
    tag: &'static str,
    /// How many times the machine moves, from worker-0 to worker-1 and back.
    moves: usize,
    /// The move that is undone: worker-1 cannot run the machine, and it is
    /// brought back to worker-0, which writes on.
    undone: Option<usize>,
    /// The move before which the cluster's rules are raised: it starts at
    /// rules 8, its control node of a build that applies no newer, and that
    /// node is started again on this build just before the raise.
    raised: Option<usize>,
    /// Whether, at each move, a pass of the worker it moves to is held
    /// after it took its state until the switch is agreed: that pass then
    /// decides from a state from before the switch, every time.
    held: bool,
}

/// How many moves of one scenario may be called off and asked for again, as
/// whoever wanted them would: each has to come there in the end. A host that is
/// slow for a second has one called off, as it should, and one that many share is
/// slow for more than one of them.
const ASKED_AGAIN_AT_MOST: usize = 4;

/// Whether a move was called off because of its time, which a slow host can do:
/// its machine would have been held still for too long, its disk was not let go
/// of in that time, or its disk did not get into the pool while the rounds of its
/// memory may go on, and the last of them had no time left. Any other reason is a
/// fault.
fn is_for_its_time(why: &str) -> bool {
    why.contains("held still")
        || (why.contains("its disks were not let go as they are in time")
            && why.contains("waited "))
        || (why.contains("of the machine's memory did not reach") && why.contains(" within "))
}

/// Runs `scenario`: a machine whose disk is written all along moves between
/// the two workers while a second machine's disk on worker-0 is written all
/// along too, so that what is freed is soon granted again. After every step
/// the record is checked against the pool and the disks read back; at the
/// end the moved machine and its disk are removed, both workers' programs
/// start again (each asks its storage server what it keeps), and no place
/// stays held for the removed disk's layers.
async fn run(scenario: Scenario) {
    let Scenario {
        place,
        tag,
        moves,
        undone,
        raised,
        held,
    } = scenario;
    let older = raised.map(|_| cluster::Applies { from: 5, to: 8 });
    let mut bench = Bench::up(place, older).await;
    if let Some(older) = older {
        assert_eq!(
            virtax_cluster::rules_of(&bench.agreed()),
            older.to,
            "the cluster starts at the rules its control node's build applies"
        );
    }
    tracing::info!(
        rules = virtax_cluster::rules_of(&bench.agreed()),
        tag,
        "the bench is up"
    );
    let (moved, pressing) = (format!("mch-{tag}"), format!("prs-{tag}"));
    let (moved_disk, pressing_disk) = (format!("dsk-{moved}"), format!("dsk-{pressing}"));
    bench.machine(&moved, "worker-0").await;
    bench.machine(&pressing, "worker-0").await;
    let serves = bench.serves();
    let writing = Writing::start(&moved, &moved_disk, &serves);
    let pressure = Writing::start(&pressing, &pressing_disk, &serves);
    bench.ok("the first writes", writing.until_written(LEG).await);
    bench.ok("the first read back", writing.read_back().await);
    bench.ok("the second disk's read back", pressure.read_back().await);
    bench.check("the first writes", &[]);
    let mut on = "worker-0";
    let mut asked_again = 0;
    for n in 0..moves {
        let to = if on == "worker-0" {
            "worker-1"
        } else {
            "worker-0"
        };
        if raised == Some(n) {
            bench.restart_control().await;
            bench.raise(virtax_cluster::APPLIES.to).await;
            bench.check("the raise", &[&moved_disk]);
            bench.ok("the read back after the raise", writing.read_back().await);
            tracing::info!(
                to = virtax_cluster::APPLIES.to,
                "the bench's cluster is raised"
            );
        }
        let undoes = undone == Some(n);
        if undoes {
            // Worker-1's vmm built ahead refuses the machine's state, and the
            // vmm that would take it instead refuses to start it: worker-1
            // says it does not run it, and worker-0 asks it back.
            let starts = &bench.sides[1].processes.starts;
            starts
                .unfit
                .store(true, std::sync::atomic::Ordering::SeqCst);
            starts
                .refusing
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let asks = async || {
            bench
                .holds
                .armed
                .store(held, std::sync::atomic::Ordering::SeqCst);
            if let Err(why) = bench.move_to(&moved, to).await {
                bench.fail(&format!("move {n} to {to} is refused: {why}"));
            }
        };
        asks().await;
        if !undoes {
            while let Err(why) = bench.is_moved(&moved, to).await {
                tracing::info!(n, to, why, asked_again, "the move was called off");
                if asked_again == ASKED_AGAIN_AT_MOST || !is_for_its_time(&why) {
                    bench.fail(&format!(
                        "move {n} to {to} was called off, after {asked_again} that were asked for again: {why}"
                    ));
                }
                asked_again += 1;
                asks().await;
            }
        }
        let ends_on = if undoes { on } else { to };
        if undoes {
            // Asked back once worker-1 cannot run it: until then it is on
            // worker-1, or still moving there.
            let back = tokio::time::timeout(PATIENCE, async {
                loop {
                    if bench.placed(&moved).is_some_and(|placed| {
                        placed.called_off.is_some() && placed.on.as_deref() == Some(on)
                    }) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            if back.is_err() {
                bench.fail(&format!(
                    "move {n} is not undone: {:?}",
                    bench.placed(&moved)
                ));
            }
            let starts = &bench.sides[1].processes.starts;
            starts
                .unfit
                .store(false, std::sync::atomic::Ordering::SeqCst);
            starts
                .refusing
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
        bench.until_on(&moved, ends_on, model::Phase::Running).await;
        on = ends_on;
        let step = format!("move {n} to {to}{}", if undoes { ", undone" } else { "" });
        bench.check(&step, &[&moved_disk]);
        bench.ok(
            &format!("the writes after {step}"),
            writing.until_written(LEG).await,
        );
        bench.ok(
            &format!("the read back after {step}"),
            writing.read_back().await,
        );
        bench.ok(
            &format!("the second disk's read back after {step}"),
            pressure.read_back().await,
        );
        bench.check(&format!("the writes after {step}"), &[&moved_disk]);
        tracing::info!(step, answered = writing.answered(), "a bench step is done");
    }
    if held {
        let held_over = bench.holds.over.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            held_over > 0,
            "no move held a pass of the worker it moved to over its switch: the case is not tried"
        );
        tracing::info!(
            held_over,
            moves,
            "moves whose switch was agreed while the pass of the worker it moved to was held"
        );
    }
    let said = writing.end();
    let pressed = pressure.end();
    tracing::info!(sessions = ?said.sessions, pressure = pressed.answered, asked_again, "the bench's writes are done");
    bench.remove(&moved, &moved_disk).await;
    bench.check("the removal", &[]);
    bench.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_written_all_along_moves_six_times_and_the_record_holds_what_it_writes() {
    run(Scenario {
        place: 2,
        tag: "a",
        moves: 6,
        undone: None,
        raised: None,
        held: false,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_undone_takes_the_machine_back_and_its_writes_go_on_with_their_places_held() {
    run(Scenario {
        place: 4,
        tag: "c",
        moves: 5,
        undone: Some(2),
        raised: None,
        held: false,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_written_all_along_moves_through_a_raise_of_the_rules_and_the_record_holds_what_it_writes()
 {
    run(Scenario {
        place: 6,
        tag: "b",
        moves: 6,
        undone: None,
        raised: Some(2),
        held: false,
    })
    .await;
}

/// As the first, with a pass of the worker each move goes to held, after it
/// took its state, until the switch is agreed: the case a busy worker meets
/// by chance, every time.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_moved_while_its_destination_decides_from_before_each_switch_keeps_the_record_whole()
{
    run(Scenario {
        place: 8,
        tag: "h",
        moves: 4,
        undone: None,
        raised: None,
        held: true,
    })
    .await;
}

mod slowed {
    use std::future::Future;

    use tokio::sync::watch;
    use virtax_cluster::Usage;

    use crate::cluster::{Placement, Unbrought, Unswitched};
    use crate::names::{MachineId, NodeName};
    use crate::state::{AnyLayer, Change, Placed, Refused, State, Stretch, Switch};

    use super::*;

    /// A worker's real view of the cluster, whose every pass is held a while
    /// after it takes the state it decides from, as a busy worker's pass is (one
    /// with many machines, on a loaded host): a change of the record, a switch
    /// among them, can land while the pass decides from a state from before it.
    /// The worker's program sees no other difference. One pass is held
    /// until the bench lets it go, when it arms the worker's [`Hold`].
    pub(super) struct Slowed(
        pub(super) Arc<Real>,
        pub(super) Duration,
        pub(super) Arc<Hold>,
        pub(super) Arc<Holds>,
    );

    /// A hold of one pass of a worker, after it took the state it decides
    /// from: armed, the next pass waits until the bench lets it go, or
    /// [`PATIENCE`] has passed.
    #[derive(Default)]
    pub(super) struct Hold(Mutex<Option<Held>>);

    /// One armed hold: whether a pass reached it, and its release.
    #[derive(Clone, Default)]
    pub(super) struct Held {
        pub(super) reached: CancellationToken,
        pub(super) released: CancellationToken,
    }

    /// Every worker's hold, by name, and whether the next switch arms the
    /// hold of the worker it goes to: how many switches were agreed while a
    /// pass of that worker was held, after it took its state.
    #[derive(Default)]
    pub(super) struct Holds {
        by: Mutex<BTreeMap<String, Arc<Hold>>>,
        pub(super) armed: std::sync::atomic::AtomicBool,
        /// Whether what is held is the first pass that sees the switch, until
        /// the program of that worker ends: it never runs the machine.
        pub(super) for_good: std::sync::atomic::AtomicBool,
        /// What was held for good last.
        pub(super) last: Mutex<Option<Held>>,
        pub(super) over: std::sync::atomic::AtomicUsize,
        /// How many of the next calls from one worker to another reach nobody.
        pub(super) lost_calls: std::sync::atomic::AtomicUsize,
    }

    impl Holds {
        /// Whether a call from one worker to another reaches nobody.
        fn loses_a_call(&self) -> bool {
            use std::sync::atomic::Ordering::SeqCst;
            let lost = |left: usize| left.checked_sub(1);
            self.lost_calls.try_update(SeqCst, SeqCst, lost).is_ok()
        }

        /// The hold of worker `name`.
        pub(super) fn of(&self, name: &str) -> Arc<Hold> {
            Arc::clone(self.by.lock().unwrap().entry(name.to_owned()).or_default())
        }

        /// Proposes `switch` through `switching`: when armed, once a pass of
        /// the worker it goes to has taken its state and is held there, and
        /// that pass is let go only once the switch is answered.
        async fn around<T, E>(
            &self,
            switch: &Switch,
            switching: impl Future<Output = Result<T, E>>,
        ) -> Result<T, E> {
            if !self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                return switching.await;
            }
            let held = self.of(&switch.to.0).arm();
            if self.for_good.load(std::sync::atomic::Ordering::SeqCst) {
                *self.last.lock().unwrap() = Some(held);
                return switching.await;
            }
            let reached = tokio::time::timeout(Duration::from_secs(2), held.reached.cancelled())
                .await
                .is_ok();
            let answered = switching.await;
            let over = reached && answered.is_ok();
            if over {
                self.over.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            // Let go once the worker it goes to has answered what it was
            // ordered for the switch, and before it is ordered to take the
            // volume up: the pass then decides with nothing of the volume
            // waiting on its storage server.
            tokio::time::sleep(HELD_PAST_THE_SWITCH).await;
            held.released.cancel();
            tracing::info!(machine = %switch.machine, to = %switch.to, reached, over, "a switch was answered while a pass of the worker it goes to was held");
            answered
        }
    }

    impl Hold {
        /// Arms the hold for the worker's next pass.
        pub(super) fn arm(&self) -> Held {
            let held = Held::default();
            *self.0.lock().unwrap() = Some(held.clone());
            held
        }

        /// No pass is held any more unless the hold is armed anew.
        pub(super) fn disarm(&self) {
            *self.0.lock().unwrap() = None;
        }

        /// Holds this pass if the hold is armed, and disarms it.
        async fn pass(&self) -> bool {
            let Some(held) = self.0.lock().unwrap().take() else {
                return false;
            };
            held.reached.cancel();
            let _ = tokio::time::timeout(PATIENCE, held.released.cancelled()).await;
            true
        }
    }

    impl crate::cluster::Cluster for Slowed {
        fn node(&self) -> &NodeName {
            self.0.node()
        }

        fn state(&self) -> Arc<State> {
            self.0.state()
        }

        fn granted_at(&self, on: &crate::names::PoolVolumeName, at: u64) -> Option<AnyLayer> {
            self.0.granted_at(on, at)
        }

        fn held_for_deletes(&self, held: std::sync::Arc<std::sync::Mutex<crate::state::Places>>) {
            self.0.held_for_deletes(held)
        }

        fn granted_to(&self, layer: &AnyLayer) -> Vec<crate::state::Placed> {
            self.0.granted_to(layer)
        }

        fn giving_back(&self, layer: &AnyLayer) -> crate::state::Places {
            self.0.giving_back(layer)
        }

        fn is_granting(&self, layer: &AnyLayer) -> bool {
            self.0.is_granting(layer)
        }

        fn held_here(&self, layer: &AnyLayer) -> Vec<(crate::names::PoolVolumeName, u64)> {
            self.0.held_here(layer)
        }

        fn states_ended_here(&self) -> Vec<crate::names::PointId> {
            self.0.states_ended_here()
        }

        fn refers_to(&self, layer: &AnyLayer) -> bool {
            self.0.refers_to(layer)
        }

        fn rules(&self) -> u32 {
            self.0.rules()
        }

        fn unnamed(
            &self,
            layer: &crate::names::LayerName,
            named: &[(crate::names::PoolVolumeName, u64)],
        ) -> Vec<(crate::names::PoolVolumeName, u64)> {
            self.0.unnamed(layer, named)
        }

        fn agreed(&self) -> Arc<State> {
            self.0.agreed()
        }

        fn caught_up(&self) -> impl Future<Output = ()> + Send {
            self.0.caught_up()
        }

        fn follows(&self) -> impl Future<Output = ()> + Send {
            self.0.follows()
        }

        fn own_report_pending(&self, thing: &AnyLayer) -> bool {
            self.0.own_report_pending(thing)
        }

        fn first_word(&self) {
            self.0.first_word()
        }

        fn standbys(&self) -> Option<&Arc<crate::standby::Standbys>> {
            Cluster::standbys(&*self.0)
        }

        fn is_member(&self) -> bool {
            self.0.is_member()
        }

        fn is_current(&self) -> bool {
            self.0.is_current()
        }

        fn fences_here(&self) -> Vec<(crate::names::LayerName, crate::names::VolumeName)> {
            self.0.fences_here()
        }

        fn recover_here(
            &self,
            what: &crate::cluster::Recovers,
            attempt: &str,
        ) -> impl Future<Output = Result<(), String>> + Send {
            self.0.recover_here(what, attempt)
        }

        fn holds_here(&self, volumes: &[VolumeName]) -> bool {
            self.0.holds_here(volumes)
        }

        fn is_lost(&self, volume: &VolumeName) -> bool {
            self.0.is_lost(volume)
        }

        fn wrote_here(&self, machine: &MachineId) -> bool {
            self.0.wrote_here(machine)
        }

        fn follows_now(&self) -> bool {
            self.0.follows_now()
        }

        fn agreed_reports(&self) -> (u64, u64) {
            self.0.agreed_reports()
        }

        async fn reports_settled(&self, by: std::time::Instant) -> bool {
            self.0.reports_settled(by).await
        }

        fn memory_layer(
            &self,
            layer: &crate::names::MemoryLayerName,
        ) -> Option<crate::cluster::MemoryFacts> {
            self.0.memory_layer(layer)
        }

        fn point_facts(&self, point: &crate::names::PointId) -> Option<crate::cluster::PointFacts> {
            self.0.point_facts(point)
        }

        fn placed_where(
            &self,
            id: &crate::names::MachineId,
        ) -> Option<(Option<NodeName>, crate::state::Phase)> {
            self.0.placed_where(id)
        }

        fn changes(&self) -> watch::Receiver<u64> {
            self.0.changes()
        }

        fn position(&self) -> u64 {
            self.0.position()
        }

        fn generation(&self) -> u64 {
            self.0.generation()
        }

        fn register(&self, change: Change) {
            self.0.register(change)
        }

        fn decide(&self, change: Change) -> impl Future<Output = Result<(), String>> + Send {
            self.0.decide(change)
        }

        fn pinned_here(&self) -> std::collections::BTreeSet<AnyLayer> {
            self.0.pinned_here()
        }

        fn held(&self) -> Option<String> {
            self.0.held()
        }

        fn decide_placing(
            &self,
            change: Change,
            machine: &MachineId,
        ) -> impl Future<Output = (Result<(), String>, Option<Placement>)> + Send {
            self.0.decide_placing(change, machine)
        }

        async fn switch(&self, switch: Switch, by: std::time::Instant) -> Result<u64, Unswitched> {
            let shown = switch.clone();
            self.3.around(&shown, self.0.switch(switch, by)).await
        }

        fn grant(&self, layer: &AnyLayer) -> impl Future<Output = Result<Placed, Refused>> + Send {
            self.0.grant(layer)
        }

        fn lend(
            &self,
            layer: &AnyLayer,
            count: u32,
            returns: u32,
        ) -> impl Future<Output = Vec<Placed>> + Send {
            self.0.lend(layer, count, returns)
        }

        fn pool_room(&self) -> impl Future<Output = Option<(u64, u64)>> + Send {
            self.0.pool_room()
        }

        fn usage(&self, usage: Usage) -> impl Future<Output = ()> + Send {
            self.0.usage(usage)
        }

        fn sizes(&self, sizes: std::collections::BTreeMap<String, u64>) {
            self.0.sizes(sizes)
        }

        fn no_piece(&self) -> Option<String> {
            self.0.no_piece()
        }

        fn room(&self) -> impl Future<Output = Result<(), String>> + Send {
            self.0.room()
        }

        fn draining(&self) -> bool {
            self.0.draining()
        }

        fn granted(&self) -> crate::state::Places {
            self.0.granted()
        }

        fn give_back(&self, piece: Stretch) -> impl Future<Output = Result<(), String>> + Send {
            self.0.give_back(piece)
        }

        fn routes(&self, tap: &dyn Fn(&str, &str) -> String) -> Option<virtax_network::Routes> {
            self.0.routes(tap)
        }

        fn connected(&self) -> crate::speaker::Told {
            self.0.connected()
        }

        fn directory(&self) -> crate::dns::Directory {
            self.0.directory()
        }

        fn placed_at(&self, address: &str) -> Option<virtax_cluster::proto::Placed> {
            self.0.placed_at(address)
        }

        fn secret(&self, store: &str, name: &str) -> Option<Vec<u8>> {
            self.0.secret(store, name)
        }

        fn worker_at(&self, worker: &NodeName) -> Option<std::net::Ipv4Addr> {
            self.0.worker_at(worker)
        }

        fn peer(&self, worker: &NodeName) -> Option<crate::peers::Client> {
            self.0.peer(worker).filter(|_| !self.3.loses_a_call())
        }

        fn runs_there(
            &self,
            worker: &NodeName,
            machine: &MachineId,
        ) -> impl Future<Output = Option<bool>> + Send {
            self.0.runs_there(worker, machine)
        }

        fn bring_back(
            &self,
            machine: &MachineId,
            to: &NodeName,
        ) -> impl Future<Output = Result<(), Unbrought>> + Send {
            self.0.bring_back(machine, to)
        }

        fn triggered(
            &self,
            of: &crate::triggers::Subject,
            through: u64,
        ) -> impl Future<Output = Option<crate::triggers::Triggered>> + Send {
            self.0.triggered(of, through)
        }

        async fn keep_triggers(
            &self,
            through: u64,
            relevant: &(dyn Fn(&crate::triggers::Subject) -> bool + Sync),
        ) {
            self.0.keep_triggers(through, relevant).await;
            if !self.2.pass().await {
                tokio::time::sleep(self.1).await;
            }
        }
    }
}

/// The bench's view forwards every method of a worker's view of the cluster
/// to the real one: a method it left out would take the trait's default, and
/// the worker under the bench would decide from that instead, unseen, as a
/// view on a tree whose trait has such a method would.
#[test]
fn the_bench_s_view_forwards_every_method_of_the_cluster() {
    fn methods(source: &str, from: &str, indent: &str) -> Vec<String> {
        let start = source.find(from).expect("the block is there");
        let body = &source[start..];
        let mut depth = 0usize;
        let mut end = body.len();
        for (at, character) in body.char_indices() {
            match character {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = at;
                        break;
                    }
                }
                _ => {}
            }
        }
        body[..end]
            .lines()
            .filter_map(|line| {
                let line = line.strip_prefix(indent)?;
                let line = line.strip_prefix("async ").unwrap_or(line);
                let name = line.strip_prefix("fn ")?;
                Some(name.split(['(', '<']).next()?.to_owned())
            })
            .collect()
    }
    let trait_methods = methods(
        include_str!("../../cluster.rs"),
        "pub trait Cluster",
        "    ",
    );
    let forwarded = methods(
        include_str!("two_workers.rs"),
        "impl crate::cluster::Cluster for Slowed",
        "        ",
    );
    assert!(!trait_methods.is_empty(), "the trait's methods are read");
    let missing: Vec<&String> = trait_methods
        .iter()
        .filter(|method| !forwarded.contains(method))
        .collect();
    assert!(
        missing.is_empty(),
        "the bench's view does not forward {missing:?}"
    );
}
