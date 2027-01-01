//! Protecting a machine, recovering one whose server is lost, and taking that server out of the cluster.

use std::collections::VecDeque;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, async_trait};
use virtax_cluster_proto::{self as cluster, Placed, Recovery, Standby};
use virtax_control_api::cluster::{self as c, event::What};
use virtax_control_api::machine as m;
use virtax_machine::proto as model;
use virtax_machine::proto::Phase;

const WITHIN: Duration = Duration::from_secs(20);

/// What the fake control node does with a machine after it has answered.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum After {
    /// What was asked for comes about a moment later, and events tell of it.
    #[default]
    Settles,
    /// Somebody takes the machine's protection away again.
    IsUnprotected,
    /// The worker that got the machine cannot start it.
    IsCalledOff,
    /// The event comes from a control node that is ahead of the one that is read.
    SettlesBehindItsEvent,
}

#[derive(Default)]
struct Kept {
    machine: Placed,
    after: After,
    /// What each read of the machine says of its protection, one after the other, and the level the event after it names.
    reads: VecDeque<(Option<model::Protection>, Option<Standby>, model::Level)>,
    /// Whether the cluster heard the lost worker a moment ago.
    heard: bool,
    created: Vec<m::CreateProtectedRequest>,
    recovered: Vec<m::RecoverRequest>,
    left: Vec<c::LeaveRequest>,
    rehearsed: Option<m::RehearseAnswer>,
}

#[derive(Clone)]
struct Fake {
    kept: Arc<Mutex<Kept>>,
    events: broadcast::Sender<c::Event>,
    at: Ipv4Addr,
}

fn a_machine(phase: Phase, wanted: Phase) -> Placed {
    Placed {
        id: "m-1".to_owned(),
        name: "ledger".to_owned(),
        shape: Some(model::Shape {
            cpus: 1,
            memory: 1 << 30,
            most: None,
            kind: model::Kind::Oci.into(),
            devices: Vec::new(),
        }),
        phase: phase.into(),
        wanted: wanted.into(),
        on: (phase == Phase::Running).then(|| "worker-1".to_owned()),
        ..Placed::default()
    }
}

fn at(level: model::Level, safe: bool) -> Option<model::Protection> {
    Some(model::Protection {
        level: level.into(),
        safe,
    })
}

fn at_disk(safe: bool) -> Option<model::Protection> {
    at(model::Level::Disk, safe)
}

impl Fake {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the machine a moment after what was asked of it was answered, and tells of it.
    fn later(&self, change: impl FnOnce(&mut Placed) -> What + Send + 'static) {
        let fake = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let what = change(&mut fake.kept().machine);
            let _ = fake.events.send(c::Event {
                at: 7,
                time: None,
                what: Some(what),
            });
        });
    }

    fn becomes_safe(&self) {
        if self.kept().after == After::SettlesBehindItsEvent {
            let fake = self.clone();
            self.later(move |machine| {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    fake.kept().machine.protection = at_disk(true);
                });
                What::MachineProtection(c::MachineProtection {
                    machine: machine.id.clone(),
                    level: model::Level::Disk.into(),
                    safe: true,
                    standby: None,
                })
            });
            return;
        }
        let safe = self.kept().after != After::IsUnprotected;
        self.later(move |machine| {
            machine.protection = safe.then(|| at_disk(true)).flatten();
            What::MachineProtection(c::MachineProtection {
                machine: machine.id.clone(),
                level: if safe {
                    model::Level::Disk.into()
                } else {
                    model::Level::None.into()
                },
                safe,
                standby: None,
            })
        });
    }

    async fn vx(&self, words: &[&str]) -> Output {
        let ran = Command::new(env!("CARGO_BIN_EXE_vx"))
            .args(words)
            .env("VIRTAX_API", self.at.to_string())
            .env("VIRTAX_API_KEY", "secret")
            .env("HOME", home())
            .env_remove("XDG_CONFIG_HOME")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output();
        let ran = tokio::time::timeout(WITHIN, ran).await;
        ran.expect("vx ends in time").expect("vx runs")
    }
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    async fn events(
        &self,
        _: Request<c::EventsRequest>,
    ) -> Result<Response<BoxStream<c::Event>>, Status> {
        let mut events = self.events.subscribe();
        let (send, receive) = mpsc::channel(16);
        tokio::spawn(async move {
            while let Ok(event) = events.recv().await {
                if send.send(Ok(event)).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receive))))
    }

    async fn leave(
        &self,
        request: Request<c::LeaveRequest>,
    ) -> Result<Response<c::LeaveAnswer>, Status> {
        let request = request.into_inner();
        self.kept().left.push(request.clone());
        if request.node == "worker-9" {
            return Err(virtax_program::failure(
                Code::FailedPrecondition,
                "the server of the worker answers",
                "virtax.control.cluster.StillAnswers",
                &c::StillAnswers {
                    worker: request.node,
                    at: "10.0.0.9:7070".to_owned(),
                    how: "refuses connections".to_owned(),
                },
            ));
        }
        Ok(Response::new(c::LeaveAnswer { left: request.node }))
    }

    async fn node(
        &self,
        request: Request<c::NodeRequest>,
    ) -> Result<Response<c::NodeAnswer>, Status> {
        let worker = cluster::Worker {
            name: request.into_inner().node,
            at: "10.0.0.1".to_owned(),
        };
        let heard = self.kept().heard;
        let health = match heard {
            true => cluster::Health::Alive,
            false => cluster::Health::Dead,
        };
        let member = cluster::Member {
            node: Some(cluster::Learner {
                kind: Some(cluster::learner::Kind::Worker(worker)),
            }),
            health: health.into(),
            ..cluster::Member::default()
        };
        Ok(Response::new(c::NodeAnswer {
            node: Some(c::node_answer::Node::Member(member)),
        }))
    }
}

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn get(&self, _: Request<m::GetRequest>) -> Result<Response<Placed>, Status> {
        let mut kept = self.kept();
        if let Some((protection, standby, named)) = kept.reads.pop_front() {
            kept.machine.protection = protection;
            kept.machine.standby = standby;
            self.later(move |machine| {
                What::MachineProtection(c::MachineProtection {
                    machine: machine.id.clone(),
                    level: named.into(),
                    safe: named != model::Level::None,
                    standby: None,
                })
            });
        }
        Ok(Response::new(kept.machine.clone()))
    }

    async fn list(&self, _: Request<m::ListRequest>) -> Result<Response<m::ListAnswer>, Status> {
        let machines = vec![self.kept().machine.clone()];
        Ok(Response::new(m::ListAnswer { machines }))
    }

    async fn create_protected(
        &self,
        request: Request<m::CreateProtectedRequest>,
    ) -> Result<Response<Placed>, Status> {
        let mut kept = self.kept();
        kept.created.push(request.into_inner());
        kept.machine.protection = at_disk(false);
        Ok(Response::new(kept.machine.clone()))
    }

    async fn protect(
        &self,
        request: Request<m::ProtectRequest>,
    ) -> Result<Response<Placed>, Status> {
        let level = request.into_inner().level();
        if !self.kept().reads.is_empty() {
            let mut answer = self.kept().machine.clone();
            answer.protection = at(level, false);
            return Ok(Response::new(answer));
        }
        assert_eq!(level, model::Level::Disk);
        let answer = {
            let mut kept = self.kept();
            kept.machine.protection = at_disk(false);
            kept.machine.clone()
        };
        self.becomes_safe();
        Ok(Response::new(answer))
    }

    async fn unprotect(&self, _: Request<m::UnprotectRequest>) -> Result<Response<Placed>, Status> {
        let mut kept = self.kept();
        kept.machine.protection = None;
        Ok(Response::new(kept.machine.clone()))
    }

    async fn rehearse(
        &self,
        request: Request<m::RehearseRequest>,
    ) -> Result<Response<m::RehearseAnswer>, Status> {
        let answer = self.kept().rehearsed.clone();
        answer.map(Response::new).ok_or_else(|| {
            let why = "it has no standby yet: no other worker can take it over: worker-2 is full";
            virtax_program::failure(
                Code::FailedPrecondition,
                "the cluster is not as the recovery expects it: nothing is changed",
                "virtax.cluster.NotRecovered",
                &virtax_cluster_proto::NotRecovered {
                    what: request.into_inner().machine,
                    why: why.to_owned(),
                },
            )
        })
    }

    async fn recover(
        &self,
        request: Request<m::RecoverRequest>,
    ) -> Result<Response<m::RecoverAnswer>, Status> {
        let request = request.into_inner();
        let on = request.on.clone().unwrap_or_else(|| "worker-2".to_owned());
        let (answer, after) = {
            let mut kept = self.kept();
            kept.recovered.push(request.clone());
            let safe = kept.machine.protection.is_some_and(|now| now.safe);
            if request.off.is_none() {
                return Err(virtax_program::failure(
                    Code::FailedPrecondition,
                    "the worker is silent, and nobody has said that its server is off",
                    "virtax.control.machine.NotSaidOff",
                    &m::NotSaidOff {
                        machine: request.machine,
                        worker: "worker-1".to_owned(),
                        on: Some(on),
                        writes_may_be_missing: !safe,
                        heard: kept.heard,
                        standby: None,
                    },
                ));
            }
            kept.machine.phase = Phase::Stopped.into();
            kept.machine.on = None;
            kept.machine.recovery = Some(Recovery {
                from: vec!["worker-1".to_owned()],
                on: Some(on.clone()),
                disks: vec!["d-1".to_owned(), "d-2".to_owned()],
            });
            let answer = m::RecoverAnswer {
                machine: Some(kept.machine.clone()),
                from: "worker-1".to_owned(),
                on: Some(on.clone()),
                writes_may_be_missing: Some(!safe),
            };
            (answer, kept.after)
        };
        self.later(move |machine| {
            let machine_id = machine.id.clone();
            if let Some(recovery) = machine.recovery.as_mut() {
                recovery.disks.clear();
            }
            if after == After::IsCalledOff {
                machine.wanted = Phase::Stopped.into();
                machine.called_off = Some(virtax_cluster_proto::LastCalledOff {
                    doing: virtax_cluster_proto::Doing::Start.into(),
                    why: "its boot disk cannot be read".to_owned(),
                    at: None,
                });
            } else if machine.wanted() == Phase::Running {
                machine.phase = Phase::Running.into();
                machine.on = Some(on.clone());
            }
            What::MachineRecovered(c::MachineRecovered {
                machine: machine_id,
                on: Some(on),
            })
        });
        Ok(Response::new(answer))
    }
}

async fn serve(last: u8, machine: Placed) -> Fake {
    let at = Ipv4Addr::new(127, 79, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((at, 7400)))
        .await
        .expect("a loopback address to listen on");
    let fake = Fake {
        kept: Arc::new(Mutex::new(Kept {
            machine,
            ..Kept::default()
        })),
        events: broadcast::channel(16).0,
        at,
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(m::machine_server::MachineServer::new(fake.clone()))
            .add_service(c::cluster_server::ClusterServer::new(fake.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    fake
}

fn home() -> PathBuf {
    let home = std::env::temp_dir().join(format!("vx-protect-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    home
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("text")
}

/// The code vx ended with, and what it wrote to standard output and to standard error.
fn said(output: &Output) -> (Option<i32>, String, String) {
    (
        output.status.code(),
        text(&output.stdout),
        text(&output.stderr),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn protect_answers_at_once_and_with_wait_once_the_machine_is_safe() {
    let fake = serve(1, a_machine(Phase::Running, Phase::Running)).await;
    let protect = ["machine", "protect", "m-1", "--level", "disk"];
    let (code, out, err) = said(&fake.vx(&protect).await);
    assert_eq!((code, err.as_str()), (Some(0), ""));
    assert_eq!(
        out,
        "The machine m-1 is protected at level disk. It is not safe yet: what it wrote before is still on its way to the pool.\n"
    );
    let (code, out, err) = said(&fake.vx(&[&protect[..], &["--wait"]].concat()).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(out, "The machine m-1 is safe at level disk.\n");
    assert!(err.contains("Protecting machine m-1\n"), "{err}");
    let (code, out, _) = said(&fake.vx(&["machine", "unprotect", "m-1"]).await);
    assert_eq!(
        (code, out.as_str()),
        (Some(0), "The machine m-1 is protected no longer.\n")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_ends_though_what_is_read_after_the_last_event_is_from_before_it() {
    let fake = serve(13, a_machine(Phase::Running, Phase::Running)).await;
    fake.kept().after = After::SettlesBehindItsEvent;
    let protect = ["machine", "protect", "m-1", "--level", "disk", "--wait"];
    let (code, out, err) = said(&fake.vx(&protect).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(out, "The machine m-1 is safe at level disk.\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn protect_wants_a_level_and_only_one_there_is() {
    let fake = serve(2, a_machine(Phase::Running, Phase::Running)).await;
    for words in [
        &["machine", "protect", "m-1"][..],
        &["machine", "protect", "m-1", "--level", "none"],
        &["machine", "protect", "m-1", "--level", "forever"],
    ] {
        let (code, _, err) = said(&fake.vx(words).await);
        assert_eq!(code, Some(2), "{words:?}: {err}");
    }
    assert_eq!(fake.kept().machine.protection, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_protection_taken_away_ends_the_wait_for_it() {
    let fake = serve(3, a_machine(Phase::Running, Phase::Running)).await;
    fake.kept().after = After::IsUnprotected;
    let protect = ["machine", "protect", "m-1", "--level", "disk", "--wait"];
    let (code, out, err) = said(&fake.vx(&protect).await);
    assert_eq!((code, out.as_str()), (Some(4), ""), "{err}");
    assert!(
        err.ends_with("error: the machine is protected no longer\n  machine: m-1\n"),
        "{err}"
    );
}

/// A machine that goes from one level to another stays safe meanwhile, so a read from before it is no end.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_for_a_level_does_not_end_at_the_one_the_machine_had_before() {
    let fake = serve(18, a_machine(Phase::Running, Phase::Running)).await;
    let ready = Standby {
        node: "worker-2".to_owned(),
        stands: true,
        ..Standby::default()
    };
    let now = model::Level::Continue;
    fake.kept().reads = VecDeque::from([
        (at_disk(true), None, now),
        (at(now, true), None, now),
        (at(now, true), Some(ready), now),
    ]);
    let protect = ["machine", "protect", "m-1", "--level", "continue", "--wait"];
    let (code, out, err) = said(&fake.vx(&protect).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        out,
        "The machine m-1 is safe at level continue. worker-2 takes it over when its worker is lost.\n"
    );
}

/// No read ever shows the level: only the events tell that the machine had it. The first one is from before it was asked
/// for.
#[tokio::test(flavor = "multi_thread")]
async fn a_level_that_only_an_event_named_ends_the_wait_once_it_is_taken_away() {
    let fake = serve(19, a_machine(Phase::Running, Phase::Running)).await;
    fake.kept().reads = VecDeque::from([
        (None, None, model::Level::None),
        (None, None, model::Level::Continue),
        (None, None, model::Level::None),
        (None, None, model::Level::None),
    ]);
    let protect = ["machine", "protect", "m-1", "--level", "continue", "--wait"];
    let (code, out, err) = said(&fake.vx(&protect).await);
    assert_eq!((code, out.as_str()), (Some(4), ""), "{err}");
    assert!(
        err.ends_with("error: the machine is protected no longer\n  machine: m-1\n"),
        "{err}"
    );
    assert!(fake.kept().reads.is_empty(), "it ended too early");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_can_be_made_protected() {
    let fake = serve(4, a_machine(Phase::Stopped, Phase::Stopped)).await;
    let create = ["machine", "create", "d-1", "--name", "ledger"];
    let made = fake
        .vx(&[&create[..], &["--protect", "disk"]].concat())
        .await;
    let (code, out, err) = said(&made);
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains("Protection: disk, not safe yet\n"), "{out}");
    let kept = fake.kept();
    let asked = kept.created.first().expect("it was made protected");
    assert_eq!(asked.level(), model::Level::Disk);
    let described = asked.machine.as_ref().and_then(|it| it.described.as_ref());
    let name = described.and_then(|described| described.name.as_deref());
    assert_eq!(name, Some("ledger"));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_and_list_show_protection_only_where_there_is_one() {
    let fake = serve(5, a_machine(Phase::Running, Phase::Running)).await;
    let (_, get, _) = said(&fake.vx(&["machine", "get", "m-1"]).await);
    let (_, list, _) = said(&fake.vx(&["machine", "list"]).await);
    for word in ["Protection", "Recovering", "Still to let go"] {
        assert!(!get.contains(word), "{word}: {get}");
    }
    assert!(!list.contains("PROTECTION"), "{list}");

    {
        let machine = &mut fake.kept().machine;
        machine.protection = at_disk(true);
        machine.recovery = Some(Recovery {
            from: vec!["worker-1".to_owned(), "worker-3".to_owned()],
            on: Some("worker-2".to_owned()),
            disks: vec!["d-1".to_owned()],
        });
    }
    let (_, get, _) = said(&fake.vx(&["machine", "get", "m-1"]).await);
    for line in [
        "Protection: disk, safe\n",
        "Recovering: on worker-2: 1 disk to close\n",
        "Still to let go: worker-1\n                 worker-3\n",
    ] {
        assert!(get.contains(line), "{line}: {get}");
    }
    let (_, list, _) = said(&fake.vx(&["machine", "list"]).await);
    let mut lines = list.lines();
    assert!(
        lines
            .next()
            .is_some_and(|line| line.ends_with("PROTECTION")),
        "{list}"
    );
    assert!(
        lines
            .next()
            .is_some_and(|line| line.ends_with("disk, safe")),
        "{list}"
    );
}

/// No terminal is there to ask, so nothing is recovered until the command itself says that the server is off.
#[tokio::test(flavor = "multi_thread")]
async fn recover_without_a_word_changes_nothing_and_says_what_to_say() {
    let fake = serve(6, a_machine(Phase::Running, Phase::Running)).await;
    let (code, out, err) = said(&fake.vx(&["machine", "recover", "m-1"]).await);
    assert_eq!((code, out.as_str()), (Some(4), ""), "{err}");
    assert!(
        err.starts_with(
            "error: the worker is silent, and nobody has said that its server is off\n"
        ),
        "{err}"
    );
    assert!(
        err.contains("  say: --is-off worker-1, once its server is off\n"),
        "{err}"
    );
    let words = ["--json", "machine", "recover", "m-1"];
    let (code, _, err) = said(&fake.vx(&words).await);
    assert_eq!(code, Some(4), "{err}");
    let failed: serde_json::Value = serde_json::from_str(&err).expect("JSON");
    assert!(failed.to_string().contains("--is-off worker-1"), "{failed}");
    assert_eq!(fake.kept().machine.on.as_deref(), Some("worker-1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn recover_with_a_word_sends_it_and_says_what_may_be_missing() {
    let fake = serve(7, a_machine(Phase::Running, Phase::Running)).await;
    let words = ["machine", "recover", "m-1", "--is-off", "worker-1"];
    let (code, out, err) = said(&fake.vx(&[&words[..], &["--on", "worker-3"]].concat()).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        out,
        "The machine m-1 was on worker-1. It starts on worker-3 once its disks are closed.\n"
    );
    assert!(err.contains("may be missing"), "{err}");
    assert_eq!(
        fake.kept().recovered,
        [m::RecoverRequest {
            machine: "m-1".to_owned(),
            on: Some("worker-3".to_owned()),
            off: Some("worker-1".to_owned()),
            standby_off: None
        }]
    );
}

/// A script cannot be asked, and has said it: it goes on, and its log has the warning.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_about_a_worker_that_was_just_heard_is_taken_with_a_warning_where_no_terminal_is() {
    let fake = serve(16, a_machine(Phase::Running, Phase::Running)).await;
    let words = ["machine", "recover", "m-1", "--is-off", "worker-1"];
    let heard =
        "warning: The cluster heard worker-1 less than 30 s ago. It may only be starting again.\n";
    let (code, _, err) = said(&fake.vx(&words).await);
    assert_eq!(code, Some(0), "{err}");
    assert!(!err.contains(heard), "{err}");
    fake.kept().heard = true;
    let (code, _, err) = said(&fake.vx(&words).await);
    assert_eq!(code, Some(0), "{err}");
    assert!(err.starts_with(heard), "{err}");
    assert!(!err.contains("type the worker's name"), "{err}");
    assert_eq!(fake.kept().recovered.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_waited_for_says_where_the_machine_runs_now() {
    let mut machine = a_machine(Phase::Running, Phase::Running);
    machine.protection = at_disk(true);
    let fake = serve(8, machine).await;
    let words = [
        "machine", "recover", "m-1", "--is-off", "worker-1", "--wait",
    ];
    let (code, out, err) = said(&fake.vx(&words).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(out, "The machine m-1 is on worker-2.\n");
    assert!(err.contains("Recovering machine m-1\n"), "{err}");
    assert!(!err.contains("missing"), "it was safe: {err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_waited_for_under_json_prints_one_value() {
    let fake = serve(9, a_machine(Phase::Running, Phase::Running)).await;
    let words = [
        "machine", "recover", "m-1", "--is-off", "worker-1", "--wait",
    ];
    let (code, out, err) = said(&fake.vx(&[&["--json"][..], &words].concat()).await);
    assert_eq!(code, Some(0), "{err}");
    let answer: serde_json::Value = serde_json::from_str(&out).expect("one JSON value");
    assert_eq!(answer["from"], "worker-1");
    assert_eq!(answer["on"], "worker-2");
    assert_eq!(answer["writesMayBeMissing"], true);
    assert_eq!(answer["machine"]["phase"], "running");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_machine_is_recovered_once_its_disks_are_closed() {
    let fake = serve(10, a_machine(Phase::Stopped, Phase::Stopped)).await;
    let words = ["machine", "recover", "m-1", "--is-off", "worker-1"];
    let (code, out, err) = said(&fake.vx(&words).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        out,
        "The machine m-1 was on worker-1. It stays stopped; worker-2 closes its disks.\n"
    );
    let (code, out, err) = said(&fake.vx(&[&words[..], &["--wait"]].concat()).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(out, "The machine m-1 is stopped.\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovered_machine_that_cannot_start_ends_the_wait_in_its_own_words() {
    let fake = serve(11, a_machine(Phase::Running, Phase::Running)).await;
    fake.kept().after = After::IsCalledOff;
    let words = [
        "machine", "recover", "m-1", "--is-off", "worker-1", "--wait",
    ];
    let (code, out, err) = said(&fake.vx(&words).await);
    assert_eq!((code, out.as_str()), (Some(4), ""), "{err}");
    assert!(
        err.ends_with(
            "error: the operation was called off\n  machine: m-1\n  doing: start\n  why: its boot disk cannot be read\n"
        ),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_is_said_to_be_off_leaves_without_being_drained() {
    let fake = serve(12, a_machine(Phase::Stopped, Phase::Stopped)).await;
    let (code, out, err) = said(&fake.vx(&["node", "leave", "worker-1"]).await);
    assert_eq!((code, err.as_str()), (Some(0), ""));
    assert_eq!(out, "Node worker-1 left the cluster.\n");
    let (code, out, err) = said(&fake.vx(&["node", "leave", "worker-1", "--is-off"]).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        out,
        "Node worker-1 left the cluster. Never start that server again with the disk it has.\n"
    );
    assert!(err.contains("about a minute"), "{err}");
    let off: Vec<_> = fake.kept().left.iter().map(|left| left.is_off).collect();
    assert_eq!(off, [None, Some(true)]);
    let (code, _, err) = said(&fake.vx(&["node", "leave", "worker-9", "--is-off"]).await);
    assert_eq!(code, Some(4), "{err}");
    assert!(err.contains("refuses connections"), "{err}");
}

/// What is not undone by another command is said before the command is given.
#[tokio::test(flavor = "multi_thread")]
async fn the_help_says_what_a_rehearsal_leaves_and_what_a_wrong_word_about_a_server_does() {
    let fake = serve(17, a_machine(Phase::Stopped, Phase::Stopped)).await;
    for (words, says) in [
        (
            ["machine", "rehearse", "--help"],
            "leaves one more layer in the pool of every disk",
        ),
        (
            ["node", "leave", "--help"],
            "are given to other disks then, so if it runs after all, it writes into them",
        ),
    ] {
        let (code, out, err) = said(&fake.vx(&words).await);
        assert_eq!(code, Some(0), "{err}");
        let out = out.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(out.contains(says), "{out}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_without_a_standby_says_why_it_has_none() {
    let mut machine = a_machine(Phase::Running, Phase::Running);
    machine.protection = Some(model::Protection {
        level: model::Level::Continue.into(),
        safe: true,
    });
    let why = "no other worker can take it over: worker-2 is full, worker-3 is drained";
    machine.no_standby = Some(why.to_owned());
    let fake = serve(14, machine).await;
    let (code, out, err) = said(&fake.vx(&["machine", "get", "m-1"]).await);
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains(&format!("No standby, as: {why}\n")), "{out}");
    let (_, out, _) = said(&fake.vx(&["machine", "get", "m-1", "--json"]).await);
    let out: serde_json::Value = serde_json::from_str(&out).expect("json");
    assert_eq!(out["noStandby"], why);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rehearsal_says_where_the_machine_went_on_and_fails_if_it_did_not() {
    let fake = serve(15, a_machine(Phase::Running, Phase::Running)).await;
    let rehearse = ["machine", "rehearse", "m-1"];
    let (code, out, err) = said(&fake.vx(&rehearse).await);
    assert_eq!((code, out.as_str()), (Some(4), ""), "{err}");
    assert!(
        err.ends_with(
            "error: the take-over was not rehearsed: nothing is changed\n  machine: m-1\n  why: it has no standby yet: no other worker can take it over: worker-2 is full\n"
        ),
        "{err}"
    );

    let went_on = m::RehearseAnswer {
        machine: Some(a_machine(Phase::Running, Phase::Running)),
        from: "worker-1".to_owned(),
        on: "worker-2".to_owned(),
        went_on: true,
        after_ms: 412,
    };
    fake.kept().rehearsed = Some(went_on.clone());
    let (code, out, err) = said(&fake.vx(&rehearse).await);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        out,
        "The machine m-1 went on at worker-2, 0.41 s after its standby was told to. It was on worker-1. Whether it has its memory cannot be read from outside.\n"
    );
    let (code, out, _) = said(&fake.vx(&[&rehearse[..], &["--json"]].concat()).await);
    let out: serde_json::Value = serde_json::from_str(&out).expect("json");
    assert_eq!(code, Some(0));
    assert_eq!(
        (&out["from"], &out["on"], &out["wentOn"], &out["afterMs"]),
        (
            &"worker-1".into(),
            &"worker-2".into(),
            &true.into(),
            &412.into()
        )
    );

    fake.kept().rehearsed = Some(m::RehearseAnswer {
        went_on: false,
        ..went_on
    });
    let (code, out, err) = said(&fake.vx(&rehearse).await);
    assert_eq!((code, out.as_str()), (Some(4), ""), "{err}");
    assert!(err.contains("which runs where it was"), "{err}");
}
