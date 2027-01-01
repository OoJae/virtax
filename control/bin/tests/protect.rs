//! A machine is protected, its worker goes silent, and it goes on elsewhere:
//! what a client says and is told on the way, over the wire.

mod common;
mod worker_says;

use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Code, Status};
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::reported::Reported;
use virtax_cluster::proto::{
    self, Change, FlushesWait, Learner, Member, Placed, ProposeRequest, ReadyDisk, Recovery,
    Transition, Worker, change, learner,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::Carry, proof::NodeProof};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::cluster::{event::What, node_answer};
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::{PORT, cluster, disk, machine, network};
use virtax_machine::proto::{self as model, FromEfi, Level, Phase, Protection, Size, Start, start};
use virtax_program::testing::{Running, loopback, tcp};

const PATIENCE: Duration = Duration::from_secs(20);

fn configure(directory: &Path, address: Ipv4Addr) -> PathBuf {
    let config = directory.join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.join("keep").display()
        ),
    )
    .expect("the configuration is written");
    config
}

/// A server that is off, as one that asks it for a connection finds it: the
/// kernel drops what comes for a listener whose queue is full.
struct Silent {
    _listener: tokio::net::TcpListener,
    _queued: Vec<tokio::net::TcpStream>,
}

impl Silent {
    async fn at(address: Ipv4Addr) -> Self {
        let at = SocketAddr::new(address.into(), ports::WORKERS);
        let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
        socket.set_reuseaddr(true).expect("the port is free again");
        socket.bind(at).expect("the port");
        let listener = socket.listen(1).expect("it listens");
        let mut queued = Vec::new();
        while let Ok(taken) = tokio::time::timeout(
            Duration::from_millis(300),
            tokio::net::TcpStream::connect(at),
        )
        .await
        {
            queued.push(taken.expect("the kernel takes it"));
            assert!(queued.len() < 600, "the queue is full in the end");
        }
        Self {
            _listener: listener,
            _queued: queued,
        }
    }
}

struct Cluster {
    cluster: ClusterClient<InterceptedService<Channel, Proof>>,
    disks: DiskClient<InterceptedService<Channel, Proof>>,
    machines: MachineClient<InterceptedService<Channel, Proof>>,
    networks: NetworkClient<InterceptedService<Channel, Proof>>,
    nodes: NodesClient<InterceptedService<Channel, Carry>>,
}

impl Cluster {
    async fn started(running: &mut Running, config: &Path, address: Ipv4Addr) -> Self {
        let api = tcp(running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(config).await;
        let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
        tokio::time::timeout(PATIENCE, async {
            loop {
                if let Ok(nodes) = cluster.nodes(cluster::NodesRequest {}).await
                    && nodes.into_inner().leader.is_some()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("a leader is elected in time");
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .expect("a node key");
        let nodes_at = tcp(running, SocketAddr::new(address.into(), ports::NODES)).await;
        Self {
            cluster,
            disks: DiskClient::with_interceptor(api.clone(), proof.clone()),
            machines: MachineClient::with_interceptor(api.clone(), proof.clone()),
            networks: NetworkClient::with_interceptor(api, proof),
            nodes: NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry()),
        }
    }

    async fn joins(&mut self, name: &str, at: Ipv4Addr) {
        self.nodes
            .usage(worker_says::first_report(name))
            .await
            .expect("the worker's first report is taken");
        let worker = Worker {
            name: name.to_owned(),
            at: at.to_string(),
        };
        self.cluster
            .join(cluster::JoinRequest {
                node: Some(Learner {
                    kind: Some(learner::Kind::Worker(worker)),
                }),
                applies: Some(virtax_cluster::APPLIES),
            })
            .await
            .expect("the worker joins");
    }

    async fn says(&mut self, worker: &str, reported: Reported) {
        let reported = proto::Reported {
            reported: Some(reported),
            ..Default::default()
        };
        self.nodes
            .propose(ProposeRequest {
                from: worker.to_owned(),
                change: Some(Change {
                    change: Some(change::Change::Reported(reported)),
                }),
                trace: None,
            })
            .await
            .expect("the report is agreed");
    }

    async fn ready_disk(&mut self) -> String {
        let create = disk::CreateRequest {
            size: 1 << 30,
            described: None,
        };
        let id = self.disks.create(create).await.expect("a disk");
        let id = id.into_inner().id;
        let ready = ReadyDisk {
            disk: id.clone(),
            size: 0,
            says: None,
        };
        self.says("worker-0", Reported::Ready(ready)).await;
        let ready = disk::ReadyRequest { disk: id.clone() };
        self.disks.ready(ready).await.expect("the disk is ready");
        id
    }

    /// A machine made with its level, which starts from `disk`.
    async fn made_at(&mut self, disk: &str, level: Level) -> Placed {
        let from = FromEfi {
            disk: disk.to_owned(),
            size: Some(Size {
                cpus: 1,
                memory: 1 << 30,
                most: None,
            }),
            architecture: None,
        };
        let create = machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Efi(from)),
            }),
            ..Default::default()
        };
        let create = machine::CreateProtectedRequest {
            machine: Some(create),
            level: level as i32,
        };
        let made = self.machines.create_protected(create).await;
        made.expect("a machine").into_inner()
    }

    async fn machine(&mut self, id: &str) -> Placed {
        let get = machine::GetRequest {
            machine: id.to_owned(),
        };
        let got = self.machines.get(get).await.expect("the machine");
        got.into_inner()
    }

    async fn member(&mut self, name: &str) -> Member {
        let node = cluster::NodeRequest {
            node: name.to_owned(),
        };
        let answer = self.cluster.node(node).await.expect("the node");
        match answer.into_inner().node {
            Some(node_answer::Node::Member(member)) => member,
            other => panic!("{name} is a member: {other:?}"),
        }
    }

    async fn recover(
        &mut self,
        id: &str,
        off: Option<&str>,
    ) -> Result<machine::RecoverAnswer, Status> {
        let request = machine::RecoverRequest {
            machine: id.to_owned(),
            on: None,
            off: off.map(String::from),
            standby_off: None,
        };
        let answer = self.machines.recover(request).await;
        answer.map(tonic::Response::into_inner)
    }
}

/// The name of the detail `status` carries, and that it is a conflict.
fn conflict(status: &Status) -> String {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    let details = String::from_utf8_lossy(status.details()).into_owned();
    let from = details.find("virtax.").expect("a detail");
    details[from..]
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '.')
        .collect()
}

#[tokio::test]
async fn a_protected_machine_goes_on_elsewhere_once_its_server_is_silent_and_said_to_be_off() {
    tokio::time::timeout(Duration::from_secs(120), story())
        .await
        .expect("in time");
}

async fn story() {
    let directory = tempfile::tempdir().expect("a directory");
    let address = loopback();
    let config = configure(directory.path(), address);
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("a path in UTF-8")],
    );
    let mut c = Cluster::started(&mut running, &config, address).await;
    let its_server = loopback();
    c.joins("worker-0", its_server).await;
    let disk = c.ready_disk().await;

    // It is made with its level, and says so from the first answer on.
    let made = c.made_at(&disk, Level::Disk).await;
    let at_level = |safe| {
        Some(Protection {
            level: Level::Disk as i32,
            safe,
        })
    };
    assert_eq!(made.protection, at_level(false));
    assert_eq!(made.on.as_deref(), Some("worker-0"));
    let id = made.id;
    let runs = Transition {
        machine: id.clone(),
        to: Phase::Running as i32,
        on: String::from("worker-0"),
    };
    c.says("worker-0", Reported::Transition(runs)).await;

    let not = machine::UnprotectRequest {
        machine: id.clone(),
    };
    let not = c.machines.unprotect(not).await.expect("unprotected");
    assert_eq!(not.into_inner().protection, None);
    let again = machine::ProtectRequest {
        machine: id.clone(),
        level: Level::Disk as i32,
    };
    let wish = c.machines.protect(again).await.expect("protected");
    let waits = FlushesWait {
        machine: id.clone(),
        wish: wish.into_inner().wish,
    };
    c.says("worker-0", Reported::FlushesWait(waits)).await;
    assert_eq!(c.machine(&id).await.protection, at_level(true));

    // A second worker, where it can go on.
    c.joins("worker-1", loopback()).await;

    // While its server answers, no word of anybody's counts.
    let at = SocketAddr::new(its_server.into(), ports::WORKERS);
    let listener = tokio::net::TcpListener::bind(at).await.expect("the port");
    for off in [None, Some("worker-0")] {
        let refused = c.recover(&id, off).await.expect_err("it takes connections");
        assert_eq!(conflict(&refused), "virtax.control.cluster.StillAnswers");
    }
    drop(listener);
    let refused = c.recover(&id, Some("worker-0")).await;
    let refused = refused.expect_err("it refuses connections, so it is there");
    assert_eq!(conflict(&refused), "virtax.control.cluster.StillAnswers");

    let silent = Silent::at(its_server).await;
    let refused = c.recover(&id, None).await.expect_err("nobody said so");
    assert_eq!(conflict(&refused), "virtax.control.machine.NotSaidOff");
    assert_eq!(c.machine(&id).await.on.as_deref(), Some("worker-0"));

    let recovered = c.recover(&id, Some("worker-0")).await.expect("recovered");
    assert_eq!(recovered.from, "worker-0");
    assert_eq!(recovered.on.as_deref(), Some("worker-1"));
    assert_eq!(recovered.writes_may_be_missing, Some(false), "it was safe");

    // What is still to be done is said wherever the machine or the worker is.
    let left = Some(Recovery {
        from: vec![String::from("worker-0")],
        on: Some(String::from("worker-1")),
        disks: vec![disk],
    });
    assert_eq!(recovered.machine.expect("the machine").recovery, left);
    let got = c.machine(&id).await;
    assert_eq!(got.recovery, left);
    assert_eq!(got.on.as_deref(), Some("worker-1"));
    let list = machine::ListRequest::default();
    let list = c.machines.list(list).await.expect("the machines");
    assert_eq!(list.into_inner().machines[0].recovery, left);
    let fenced = c.member("worker-0").await.fenced;
    assert!(fenced.is_some_and(|layers| layers > 0), "{fenced:?}");
    assert_eq!(c.member("worker-1").await.fenced, None);

    // It does not leave while its own word may still come.
    let mut why = Vec::new();
    for is_off in [None, Some(false), Some(true)] {
        let leave = cluster::LeaveRequest {
            node: String::from("worker-0"),
            is_off,
        };
        let refused = c.cluster.leave(leave).await.expect_err("it stays");
        why.push(conflict(&refused));
    }
    // Its first report is seconds old: the word that it is off is not taken.
    let not_drained = "virtax.cluster.NotDrained";
    assert_eq!(why, [not_drained, not_drained, "virtax.cluster.NotOff"]);
    drop(silent);

    let events = cluster::EventsRequest {
        after: Some(0),
        follow: Some(false),
        machine: Some(id.clone()),
        ..Default::default()
    };
    let mut events = c.cluster.events(events).await.expect("events").into_inner();
    let mut told = Vec::new();
    while let Some(event) = events.message().await.expect("an event") {
        match event.what {
            Some(What::MachineProtection(e)) => {
                told.push(format!("level {}, safe: {}", e.level, e.safe))
            }
            Some(What::MachineRecovering(e)) => told.push(format!(
                "from {} on {:?}, missing: {}, by {:?}",
                e.from,
                e.on,
                e.writes_may_be_missing,
                e.by()
            )),
            Some(What::MachineMoved(e)) => panic!("it did not move: {e:?}"),
            _ => {}
        }
    }
    assert_eq!(
        told,
        [
            "level 0, safe: false",
            "level 1, safe: false",
            "level 1, safe: true",
            "from worker-0 on Some(\"worker-1\"), missing: false, by Person",
        ]
    );
}

#[tokio::test]
async fn a_machine_at_level_continue_is_given_no_net_of_a_connected_network() {
    let directory = tempfile::tempdir().expect("a directory");
    let address = loopback();
    let config = configure(directory.path(), address);
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("a path in UTF-8")],
    );
    let mut c = Cluster::started(&mut running, &config, address).await;
    c.joins("worker-0", loopback()).await;
    let disk = c.ready_disk().await;
    let id = c.made_at(&disk, Level::Continue).await.id;
    let evpn = model::extern_::Kind::Evpn(model::Evpn {
        vni: 10_042,
        import: vec!["65000:10042".to_owned()],
        export: vec!["65000:10042".to_owned()],
    });
    let connected = network::CreateRequest {
        described: None,
        range: Some("10.20.0.0/24".to_owned()),
        extern_: Some(model::Extern { kind: Some(evpn) }),
    };
    let connected = c.networks.create(connected).await.expect("a network");
    let net = model::NetDevice {
        name: "eth0".to_owned(),
        network: connected.into_inner().id,
        ..Default::default()
    };
    let plug = machine::PlugRequest {
        machine: id.clone(),
        device: Some(model::Device {
            kind: Some(model::device::Kind::Net(net)),
        }),
    };
    let refused = c.machines.plug(plug).await.expect_err("it would end it");
    assert_eq!(conflict(&refused), "virtax.cluster.NoStandby");
    let devices = c.machine(&id).await.shape.expect("its shape").devices;
    assert_eq!(devices.len(), 1, "its boot disk alone: {devices:?}");
}
