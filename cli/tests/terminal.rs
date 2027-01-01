use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nix::libc;
use nix::pty::{Winsize, openpty};
use nix::sys::termios::{self, LocalFlags, Termios};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, Streaming, async_trait};
use virtax_cluster_proto::{self as cluster, Placed, Recovery};
use virtax_control_api::cluster as c;
use virtax_control_api::inside as i;
use virtax_control_api::machine as m;
use virtax_machine::proto as model;

const CLI: &str = env!("CARGO_BIN_EXE_vx");
const LEAVE: u8 = 0x1d;
const WITHIN: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
struct Seen {
    typed: Arc<Mutex<Vec<u8>>>,
    terminal: Arc<Mutex<Option<(u32, u32)>>>,
    /// The worker each recovery said is off.
    said_off: Arc<Mutex<Vec<Option<String>>>>,
    /// The machines whose standby was told to go on with them.
    rehearsed: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone, Default)]
struct Fake {
    seen: Seen,
}

fn ledger(id: String) -> Placed {
    Placed {
        id,
        name: "ledger".to_owned(),
        shape: Some(model::Shape {
            cpus: 1,
            memory: 1 << 30,
            most: None,
            kind: model::Kind::Oci.into(),
            devices: Vec::new(),
        }),
        wanted: model::Phase::Running.into(),
        ..Placed::default()
    }
}

fn chunk(bytes: &[u8]) -> Result<m::Chunk, Status> {
    Ok(m::Chunk {
        bytes: bytes.to_vec(),
    })
}

fn output(bytes: &[u8]) -> Result<i::Written, Status> {
    Ok(i::Written {
        written: Some(i::written::Written::Output(bytes.to_vec())),
    })
}

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn console(
        &self,
        request: Request<Streaming<m::ConsoleRequest>>,
    ) -> Result<Response<BoxStream<m::Chunk>>, Status> {
        let mut typed = request.into_inner();
        let (sender, receiver) = mpsc::channel(16);
        let seen = self.seen.clone();
        tokio::spawn(async move {
            let _ = sender.send(chunk(b"login: ")).await;
            while let Ok(Some(message)) = typed.message().await {
                let Some(m::console_request::Request::Typed(keys)) = message.request else {
                    continue;
                };
                seen.typed.lock().expect("typed").extend(&keys.bytes);
                if keys.bytes.contains(&b'q') {
                    return;
                }
                let _ = sender.send(chunk(&keys.bytes)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn recover(
        &self,
        request: Request<m::RecoverRequest>,
    ) -> Result<Response<m::RecoverAnswer>, Status> {
        let request = request.into_inner();
        let mut said_off = self.seen.said_off.lock().expect("said off");
        said_off.push(request.off.clone());
        if request.off.is_none() {
            return Err(virtax_program::failure(
                Code::FailedPrecondition,
                "the worker is silent, and nobody has said that its server is off",
                "virtax.control.machine.NotSaidOff",
                &m::NotSaidOff {
                    machine: request.machine,
                    worker: "worker-1".to_owned(),
                    on: Some("worker-2".to_owned()),
                    writes_may_be_missing: true,
                    heard: true,
                    standby: None,
                },
            ));
        }
        Ok(Response::new(m::RecoverAnswer {
            machine: Some(Placed {
                recovery: Some(Recovery {
                    from: vec!["worker-1".to_owned()],
                    on: Some("worker-2".to_owned()),
                    disks: vec!["d-1".to_owned()],
                }),
                ..ledger(request.machine)
            }),
            from: "worker-1".to_owned(),
            on: Some("worker-2".to_owned()),
            writes_may_be_missing: Some(true),
        }))
    }

    async fn rehearse(
        &self,
        request: Request<m::RehearseRequest>,
    ) -> Result<Response<m::RehearseAnswer>, Status> {
        let id = request.into_inner().machine;
        let mut rehearsed = self.seen.rehearsed.lock().expect("rehearsed");
        rehearsed.push(id.clone());
        Ok(Response::new(m::RehearseAnswer {
            machine: Some(ledger(id)),
            from: "worker-1".to_owned(),
            on: "worker-2".to_owned(),
            went_on: true,
            after_ms: 412,
        }))
    }
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    /// worker-1 was heard a moment ago, and no other for long.
    async fn node(
        &self,
        request: Request<c::NodeRequest>,
    ) -> Result<Response<c::NodeAnswer>, Status> {
        let name = request.into_inner().node;
        let health = match name.as_str() {
            "worker-1" => cluster::Health::Alive,
            _ => cluster::Health::Dead,
        };
        let worker = cluster::Worker {
            name,
            at: "10.0.0.1".to_owned(),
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
impl i::inside_server::Inside for Fake {
    async fn exec(
        &self,
        request: Request<Streaming<i::ExecRequest>>,
    ) -> Result<Response<BoxStream<i::Written>>, Status> {
        let mut typed = request.into_inner();
        let Some(i::ExecRequest {
            request: Some(i::exec_request::Request::Start(start)),
        }) = typed.message().await?
        else {
            return Err(Status::invalid_argument("start first"));
        };
        *self.seen.terminal.lock().expect("terminal") = start
            .exec
            .and_then(|exec| exec.terminal)
            .map(|terminal| (terminal.columns, terminal.rows));
        let (sender, receiver) = mpsc::channel(16);
        let seen = self.seen.clone();
        tokio::spawn(async move {
            let _ = sender.send(output(b"$ ")).await;
            while let Ok(Some(message)) = typed.message().await {
                let Some(i::exec_request::Request::Typed(i::Typed { typed: Some(typed) })) =
                    message.request
                else {
                    continue;
                };
                match typed {
                    i::typed::Typed::Bytes(bytes) if bytes.contains(&b'x') => {
                        let exited = i::Written {
                            written: Some(i::written::Written::Exited(i::Exited {
                                exited: Some(i::exited::Exited::Code(7)),
                            })),
                        };
                        let _ = sender.send(Ok(exited)).await;
                        return;
                    }
                    i::typed::Typed::Bytes(bytes) => {
                        seen.typed.lock().expect("typed").extend(&bytes);
                        let _ = sender.send(output(&bytes)).await;
                    }
                    i::typed::Typed::Resize(size) => {
                        let shown = format!("[{}x{}]", size.columns, size.rows);
                        let _ = sender.send(output(shown.as_bytes())).await;
                    }
                    _ => {}
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

async fn serve(last: u8) -> (Ipv4Addr, Seen) {
    let address = Ipv4Addr::new(127, 78, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((address, 7400)))
        .await
        .expect("a loopback address to listen on");
    let fake = Fake::default();
    let seen = fake.seen.clone();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(m::machine_server::MachineServer::new(fake.clone()))
            .add_service(c::cluster_server::ClusterServer::new(fake.clone()))
            .add_service(i::inside_server::InsideServer::new(fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    (address, seen)
}

fn home() -> PathBuf {
    let home = std::env::temp_dir().join(format!("vx-terminal-{}", std::process::id()));
    std::fs::create_dir_all(&home).expect("a home for vx");
    home
}

struct Terminal {
    master: std::fs::File,
    slave: OwnedFd,
    shown: Arc<Mutex<Vec<u8>>>,
    child: Child,
}

fn size(columns: u16, rows: u16) -> Winsize {
    Winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

impl Terminal {
    fn open(api: Ipv4Addr, words: &[&str], columns: u16, rows: u16) -> Self {
        let pty = openpty(&size(columns, rows), None).expect("a pty");
        let end = |fd: &OwnedFd| Stdio::from(fd.try_clone().expect("the pty's end"));
        let mut command = Command::new(CLI);
        command
            .args(words)
            .env("VIRTAX_API", api.to_string())
            .env("VIRTAX_API_KEY", "secret")
            .env("HOME", home())
            .env("NO_COLOR", "1")
            .stdin(end(&pty.slave))
            .stdout(end(&pty.slave))
            .stderr(end(&pty.slave));
        // SAFETY: between fork and exec the closure only calls setsid and ioctl, which are
        // async-signal-safe, and touches no memory of the parent
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().expect("vx to start");
        let master = std::fs::File::from(pty.master);
        let shown = Arc::new(Mutex::new(Vec::new()));
        let mut reader = master.try_clone().expect("the pty's master");
        let into = Arc::clone(&shown);
        std::thread::spawn(move || {
            let mut buffer = [0; 4096];
            while let Ok(read @ 1..) = reader.read(&mut buffer) {
                into.lock()
                    .expect("shown")
                    .extend(buffer.get(..read).unwrap_or_default());
            }
        });
        Self {
            master,
            slave: pty.slave,
            shown,
            child,
        }
    }

    fn settings(&self) -> Termios {
        termios::tcgetattr(&self.slave).expect("the terminal's settings")
    }

    fn shown(&self) -> Vec<u8> {
        self.shown.lock().expect("shown").clone()
    }

    fn wait_for(&self, what: &[u8]) {
        let until = Instant::now() + WITHIN;
        while !self
            .shown()
            .windows(what.len())
            .any(|window| window == what)
        {
            assert!(
                Instant::now() < until,
                "{:?} never came; the terminal shows {:?}",
                String::from_utf8_lossy(what),
                String::from_utf8_lossy(&self.shown())
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn wait_for_raw(&self) {
        let until = Instant::now() + WITHIN;
        while self.settings().local_flags.contains(LocalFlags::ECHO) {
            assert!(Instant::now() < until, "the terminal never went raw");
            std::thread::sleep(Duration::from_millis(20));
        }
        let raw = self.settings();
        assert!(!raw.local_flags.contains(LocalFlags::ICANON));
        assert!(!raw.local_flags.contains(LocalFlags::ISIG));
    }

    fn typed(&mut self, keys: &[u8]) {
        self.master.write_all(keys).expect("keys to be typed");
    }

    fn resize(&self, columns: u16, rows: u16) {
        let size = size(columns, rows);
        // SAFETY: TIOCSWINSZ reads one winsize from the pointer, which points at a live local
        let set =
            unsafe { libc::ioctl(self.master.as_raw_fd(), libc::TIOCSWINSZ, &raw const size) };
        assert_eq!(set, 0, "the terminal's size to be set");
    }

    fn exit(&mut self) -> Option<i32> {
        let until = Instant::now() + WITHIN;
        loop {
            if let Some(status) = self.child.try_wait().expect("vx's status") {
                return status.code();
            }
            assert!(Instant::now() < until, "vx never ended");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn same(before: &Termios, after: &Termios) {
    assert_eq!(before.local_flags, after.local_flags);
    assert_eq!(before.input_flags, after.input_flags);
    assert_eq!(before.output_flags, after.output_flags);
    assert_eq!(before.control_flags, after.control_flags);
}

fn times(shown: &[u8], what: &[u8]) -> usize {
    shown
        .windows(what.len())
        .filter(|window| *window == what)
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn console_sends_every_key_and_leaves_on_ctrl_right_bracket() {
    let (api, seen) = serve(1).await;
    let mut terminal = Terminal::open(api, &["machine", "console", "m-1"], 80, 24);
    let before = terminal.settings();
    terminal.wait_for(b"Connected to the console of the machine; press Ctrl-] to leave");
    terminal.wait_for(b"login: ");
    terminal.wait_for_raw();
    terminal.typed(b"root\x03\x04");
    terminal.wait_for(b"root\x03\x04");
    assert_eq!(times(&terminal.shown(), b"root"), 1);
    terminal.typed(&[LEAVE]);
    assert_eq!(terminal.exit(), Some(0));
    same(&before, &terminal.settings());
    assert_eq!(*seen.typed.lock().expect("typed"), b"root\x03\x04");
}

#[tokio::test(flavor = "multi_thread")]
async fn console_ends_when_the_machine_closes_it() {
    let (api, _) = serve(2).await;
    let mut terminal = Terminal::open(api, &["machine", "console", "m-1"], 80, 24);
    let before = terminal.settings();
    terminal.wait_for(b"login: ");
    terminal.wait_for_raw();
    terminal.typed(b"q");
    assert_eq!(terminal.exit(), Some(0));
    terminal.wait_for(b"The machine m-1 stopped, or its serial port closed");
    same(&before, &terminal.settings());
}

#[tokio::test(flavor = "multi_thread")]
async fn exec_with_a_terminal_is_raw_sized_and_exits_as_the_command() {
    let (api, seen) = serve(3).await;
    let mut terminal = Terminal::open(api, &["machine", "exec", "m-1", "sh"], 100, 30);
    let before = terminal.settings();
    terminal.wait_for(b"$ ");
    terminal.wait_for_raw();
    assert_eq!(*seen.terminal.lock().expect("terminal"), Some((100, 30)));
    terminal.typed(b"ls\x03");
    terminal.wait_for(b"ls\x03");
    assert_eq!(times(&terminal.shown(), b"ls"), 1);
    terminal.resize(120, 40);
    terminal.wait_for(b"[120x40]");
    terminal.typed(b"x");
    assert_eq!(terminal.exit(), Some(7));
    same(&before, &terminal.settings());
    assert_eq!(*seen.typed.lock().expect("typed"), b"ls\x03");
}

#[tokio::test(flavor = "multi_thread")]
async fn exec_without_a_terminal_leaves_the_terminal_alone() {
    let (api, seen) = serve(4).await;
    let mut terminal = Terminal::open(
        api,
        &["machine", "exec", "m-1", "--no-terminal", "--input", "sh"],
        100,
        30,
    );
    let before = terminal.settings();
    terminal.wait_for(b"$ ");
    assert_eq!(*seen.terminal.lock().expect("terminal"), None);
    assert!(terminal.settings().local_flags.contains(LocalFlags::ECHO));
    terminal.typed(b"x\n");
    assert_eq!(terminal.exit(), Some(7));
    same(&before, &terminal.settings());
}

#[tokio::test(flavor = "multi_thread")]
async fn console_sends_the_keys_before_ctrl_right_bracket() {
    let (api, seen) = serve(5).await;
    let mut terminal = Terminal::open(api, &["machine", "console", "m-1"], 80, 24);
    terminal.wait_for(b"login: ");
    terminal.wait_for_raw();
    terminal.typed(b"exit\r\x1d");
    assert_eq!(terminal.exit(), Some(0));
    assert_eq!(*seen.typed.lock().expect("typed"), b"exit\r");
}

const QUESTION: &[u8] = b"Switch the server off, then type the worker's name:";

#[tokio::test(flavor = "multi_thread")]
async fn recover_tells_what_it_costs_and_goes_on_once_the_workers_name_is_typed() {
    let (api, seen) = serve(6).await;
    let mut terminal = Terminal::open(api, &["machine", "recover", "m-1"], 200, 24);
    terminal.wait_for(QUESTION);
    for warning in [
        "worker-1 does not answer. If its server still runs, the machine would run twice.",
        "What m-1 has in memory is lost. It starts again on worker-2 from its disks",
        "writes it was told are safe may be missing",
        "The cluster heard worker-1 less than 30 s ago.",
    ] {
        assert_eq!(times(&terminal.shown(), warning.as_bytes()), 1, "{warning}");
    }
    assert_eq!(*seen.said_off.lock().expect("said off"), [None]);
    terminal.typed(b"worker-1\n");
    terminal.wait_for(b"The machine m-1 was on worker-1. It starts on worker-2");
    assert_eq!(terminal.exit(), Some(0));
    let word = Some("worker-1".to_owned());
    assert_eq!(*seen.said_off.lock().expect("said off"), [None, word]);
}

#[tokio::test(flavor = "multi_thread")]
async fn recover_changes_nothing_for_another_word_or_ctrl_c() {
    let (api, seen) = serve(7).await;
    for (keys, code) in [
        (&b"yes\n"[..], 2),
        (b"worker-2\n", 2),
        (b"\n", 2),
        (b"\x03", 130),
    ] {
        let mut terminal = Terminal::open(api, &["machine", "recover", "m-1"], 200, 24);
        terminal.wait_for(QUESTION);
        terminal.typed(keys);
        assert_eq!(terminal.exit(), Some(code), "{keys:?}");
    }
    assert_eq!(*seen.said_off.lock().expect("said off"), vec![None; 4]);
}

/// Whoever gives the word with the command has not seen what the question would have told them.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_about_a_worker_that_was_just_heard_is_asked_for_once_more() {
    let (api, seen) = serve(9).await;
    let recover = |worker| ["machine", "recover", "m-1", "--is-off", worker];
    let word = |worker: &str| Some(worker.to_owned());
    for (keys, code) in [(&b"yes\n"[..], 2), (b"\x03", 130)] {
        let mut terminal = Terminal::open(api, &recover("worker-1"), 200, 24);
        terminal.wait_for(b"The cluster heard worker-1 less than 30 s ago.");
        terminal.wait_for(b"type the worker's name:");
        terminal.typed(keys);
        assert_eq!(terminal.exit(), Some(code), "{keys:?}");
    }
    assert!(seen.said_off.lock().expect("said off").is_empty());

    let mut terminal = Terminal::open(api, &recover("worker-1"), 200, 24);
    terminal.wait_for(b"type the worker's name:");
    terminal.typed(b"worker-1\n");
    assert_eq!(terminal.exit(), Some(0));
    assert_eq!(*seen.said_off.lock().expect("said off"), [word("worker-1")]);

    let mut terminal = Terminal::open(api, &recover("worker-3"), 200, 24);
    assert_eq!(terminal.exit(), Some(0));
    assert_eq!(times(&terminal.shown(), b"type the worker's name"), 0);
    assert_eq!(
        *seen.said_off.lock().expect("said off"),
        [word("worker-1"), word("worker-3")]
    );
}

/// A machine that is taken over while all is well loses connections, so whoever sits at a terminal is asked first, however
/// the answer is to be printed.
#[tokio::test(flavor = "multi_thread")]
async fn a_rehearsal_is_asked_about_at_a_terminal_with_json_too_unless_yes_is_said() {
    let (api, seen) = serve(8).await;
    let plain = &["machine", "rehearse", "m-1"][..];
    let json = &["--json", "machine", "rehearse", "m-1"][..];
    let rehearsed = || seen.rehearsed.lock().expect("rehearsed").len();
    for words in [plain, json] {
        for (keys, code, times_rehearsed) in [(&b"no\n"[..], 2, 0), (b"yes\n", 0, 1)] {
            let before = rehearsed();
            let mut terminal = Terminal::open(api, words, 200, 24);
            terminal.wait_for(b"gets one more layer in the pool");
            terminal.wait_for(b"Type yes to go on:");
            assert_eq!(rehearsed(), before, "nothing is done before the answer");
            terminal.typed(keys);
            assert_eq!(terminal.exit(), Some(code), "{words:?}");
            assert_eq!(rehearsed(), before + times_rehearsed, "{words:?}");
        }
    }
    let before = rehearsed();
    let mut terminal = Terminal::open(api, &[json, &["--yes"]].concat(), 200, 24);
    assert_eq!(terminal.exit(), Some(0));
    assert_eq!(times(&terminal.shown(), b"Type yes"), 0);
    assert_eq!(rehearsed(), before + 1);
}
