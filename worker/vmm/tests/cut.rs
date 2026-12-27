//! A machine that is cut again and again while it serves, ends without a word,
//! and goes on in another monitor's hands from the last cut that its standby
//! had: whoever has a connection to it notices a pause and nothing else.
//!
//! Both lives are in one process here, on one tap, and the standby is a copy of
//! the memory, the state and the disk of each cut. What the machine sends is
//! real, and so are the kernel that serves it and the one it is heard by.

use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::os::unix::fs::FileExt;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use virtax_asks::{StandsBy, Word};
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineAddress, MachineId, Most, Net,
    NetName, VolumeName,
};
use virtax_pair::{Key, Pair};
use virtax_storage::storage_server::{self, StorageServer};
use virtax_storage::vhost;
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest};
use virtax_vmm::fitting::{self, Fittings, Largest, Tap, TapName};
use virtax_vmm::outlet::Outlet;
use virtax_vmm::proto::saved;
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Ending, NotRestored, Setup, Shape, Vm, memory};

const UP: &str = "virtax-guest: up";
const COMMAND_LINE: &str =
    "console=ttyS0 root=/dev/vda rw init=/init panic=-1 virtax_address=10.99.0.2";
const MEMORY: u64 = 256 << 20;
/// What the machine answers each line with is known to its memory alone.
const COUNTS: &str = "echo 'n=0; while read l; do n=$((n+1)); echo \"$n $l\"; done' > /counts; nc -lk -p 7000 -e /bin/sh /counts &";
/// One that only sends.
const STREAMS: &str =
    "echo 'exec seq 1 1000000000' > /streams; nc -lk -p 7001 -e /bin/sh /streams &";
/// One that writes to its disk and flushes it all the time.
const WRITES: &str = "(while :; do date > /w.new; mv /w.new /w; sync; done) &";
const TALKERS: usize = 8;
/// Longer than any pause here, retries of the kernel's TCP included.
const SILENCE: Duration = Duration::from_secs(20);

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn number(name: &str, otherwise: u64) -> u64 {
    let given = std::env::var(name).ok();
    given
        .and_then(|value| value.parse().ok())
        .unwrap_or(otherwise)
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Numbers that look drawn, and are the same again for the same seed.
struct Drawn(u64);

impl Drawn {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}

const PIECE: usize = 4096;
type Pieces = Vec<Arc<[u8; PIECE]>>;

/// A disk in memory: what it had at some moment is kept by keeping its pieces.
struct Disk(Mutex<Pieces>);

impl Disk {
    fn of_file(path: &str) -> Self {
        let bytes = std::fs::read(path).expect("the root is read");
        let pieces = bytes.chunks(PIECE).map(|chunk| {
            let mut piece = [0; PIECE];
            piece[..chunk.len()].copy_from_slice(chunk);
            Arc::new(piece)
        });
        Self(Mutex::new(pieces.collect()))
    }

    fn as_it_is(&self) -> Pieces {
        locked(&self.0).clone()
    }

    fn each(
        &self,
        at: u64,
        long: usize,
        mut does: impl FnMut(&mut Arc<[u8; PIECE]>, usize, usize, usize),
    ) {
        let mut pieces = locked(&self.0);
        let mut done = 0;
        while done < long {
            let at = usize::try_from(at).expect("a small disk") + done;
            let within = at % PIECE;
            let many = (PIECE - within).min(long - done);
            does(&mut pieces[at / PIECE], within, done, many);
            done += many;
        }
    }
}

impl vhost::Block for Disk {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        (locked(&self.0).len() * PIECE) as u64
    }

    fn read(&self, at: u64, into: &mut [u8]) -> std::io::Result<()> {
        self.each(at, into.len(), |piece, within, done, many| {
            into[done..done + many].copy_from_slice(&piece[within..within + many]);
        });
        Ok(())
    }

    fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
        self.each(at, data.len(), |piece, within, done, many| {
            Arc::make_mut(piece)[within..within + many].copy_from_slice(&data[done..done + many]);
        });
        Ok(())
    }

    fn write_zeroes(&self, at: u64, len: u64) -> std::io::Result<()> {
        let long = usize::try_from(len).map_err(std::io::Error::other)?;
        self.each(at, long, |piece, within, _, many| {
            Arc::make_mut(piece)[within..within + many].fill(0);
        });
        Ok(())
    }

    fn discard(&self, _at: u64, _len: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Plenty;

impl vhost::Room for Plenty {
    fn free(&self) -> std::io::Result<vhost::Free> {
        Ok(vhost::Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

/// A storage server with the disk of each life of the machine.
#[derive(Clone)]
struct Served {
    disks: Arc<Mutex<Vec<Arc<Disk>>>>,
    vhost: PathBuf,
    watcher: Arc<vhost::Watcher>,
}

fn volume(life: usize) -> String {
    format!("virtax-try-cut-{life}")
}

impl Served {
    /// The disk of the next life.
    fn has(&self, disk: Arc<Disk>) {
        let life = {
            let mut disks = locked(&self.disks);
            disks.push(Arc::clone(&disk));
            disks.len() - 1
        };
        let volume = volume(life);
        let socket = virtax_vmm::storage::socket(&self.vhost, &VolumeName::from(volume.as_str()));
        let listener = UnixListener::bind(&socket).expect("the stand-in listens");
        let watcher = Arc::clone(&self.watcher);
        std::thread::spawn(move || {
            while let Ok((stream, _)) = listener.accept() {
                let mapped = Arc::new(vhost::Mapped::default());
                let around = vhost::Around {
                    channel: &vhost::Channel::default(),
                    watcher: &watcher,
                    volume: &volume,
                    mapped: &mapped,
                };
                let _ = vhost::serve(stream, Arc::clone(&disk), [7; vhost::ID_BYTES], 2, around);
            }
        });
    }
}

#[tonic::async_trait]
impl storage_server::Storage for Served {
    async fn attach(
        &self,
        request: Request<AttachRequest>,
    ) -> Result<Response<AttachAnswer>, Status> {
        Ok(Response::new(AttachAnswer {
            attached: request.into_inner().volume,
            ..Default::default()
        }))
    }

    async fn detach(
        &self,
        request: Request<DetachRequest>,
    ) -> Result<Response<DetachAnswer>, Status> {
        Ok(Response::new(DetachAnswer {
            detached: request.into_inner().volume,
            ..Default::default()
        }))
    }
}

/// All that a life of the machine is made from.
struct Lives {
    served: Served,
    storage: Storage,
    tap: String,
    console: Arc<Mutex<String>>,
}

struct Life {
    vm: Vm,
    outlet: Arc<Outlet>,
    memory: Arc<File>,
    disk: Arc<Disk>,
    generation: u64,
}

/// What the machine's standby has of it.
struct Cut {
    state: saved::State,
    memory: Arc<File>,
    disk: Pieces,
}

impl Lives {
    fn begins(&self, life: usize, from: Option<Cut>) -> Life {
        let (state, memory, disk) = match from {
            None => (
                None,
                Arc::new(memory::plain(MEMORY).expect("memory is made")),
                Arc::new(Disk::of_file(&wanted("VIRTAX_TRY_ROOT"))),
            ),
            Some(cut) => (
                Some(cut.state),
                cut.memory,
                Arc::new(Disk(Mutex::new(cut.disk))),
            ),
        };
        self.served.has(Arc::clone(&disk));
        let block = Block {
            name: BlockName::from("disk0"),
            volume: VolumeName::from(volume(life).as_str()),
        };
        let machine = Machine {
            id: MachineId::from("virtax-try-cut"),
            cpus: 2,
            memory: Bytes(MEMORY),
            most: Most {
                cpus: 2,
                memory: Bytes(MEMORY),
            },
            boot: Boot {
                by: By::Kernel,
                block: block.name.clone(),
            },
            blocks: Blocks {
                first: block,
                rest: Vec::new(),
            },
            nets: vec![Net {
                name: NetName::from("eth0"),
                address: MachineAddress::from("10.99.0.2"),
            }],
        };
        let tap = Tap {
            tap: TapName::from(self.tap.clone()),
            largest: Largest::USUAL,
        };
        let fittings = Fittings {
            interrupt_controller: fitting::InterruptController::GicV3,
            seen: None,
            boot: fitting::Boot::Kernel {
                kernel: wanted("VIRTAX_TRY_KERNEL").into(),
                command_line: COMMAND_LINE.into(),
                initramfs: None,
            },
            taps: [(NetName::from("eth0"), tap)].into_iter().collect(),
            memory: None,
            files: Default::default(),
            state: None,
            assets: None,
        };
        let (out, mut written) = mpsc::unbounded_channel::<Vec<u8>>();
        let console = Arc::clone(&self.console);
        tokio::runtime::Handle::current().spawn(async move {
            while let Some(bytes) = written.recv().await {
                locked(&console).push_str(&String::from_utf8_lossy(&bytes));
            }
        });
        let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
        let backing = Backing::File(Arc::clone(&memory));
        let outlet = Outlet::new();
        let setup = Setup {
            machine: &machine,
            fittings: &fittings,
            memory: &backing,
            storage: &self.storage,
            assets: None,
            out,
            outlet: Arc::clone(&outlet),
            endings,
        };
        let vm = match state {
            None => Vm::start(setup, Beginning::Boot).expect("the machine boots"),
            Some(state) => {
                let shape = Shape::of_state(&state).expect("a shape");
                let prepared = Vm::prepare(setup, shape).expect("a machine is prepared");
                match prepared.restore(&state, false) {
                    Ok(vm) => vm,
                    Err(NotRestored::Failed(error)) => panic!("it does not go on: {error:#}"),
                    Err(NotRestored::NotAsBuilt(shape)) => panic!("it is built as {shape:?}"),
                }
            }
        };
        Life {
            vm,
            outlet,
            memory,
            disk,
            generation: life as u64 + 1,
        }
    }

    fn waits_for(&self, wanted: &str) {
        let until = Instant::now() + Duration::from_secs(90);
        while !locked(&self.console).contains(wanted) {
            if Instant::now() >= until {
                let seen = locked(&self.console).clone();
                let from = seen.len().saturating_sub(3000);
                let from = (from..=seen.len()).find(|at| seen.is_char_boundary(*at));
                panic!(
                    "the machine never said {wanted:?}; its console ends with:\n{}",
                    &seen[from.unwrap_or(0)..]
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// How long a cut had the machine stand still, and its parts.
#[derive(Default)]
struct Took {
    stands: Vec<Duration>,
    state: Vec<Duration>,
    all: Vec<Duration>,
}

impl Life {
    fn pair(&self) -> Pair {
        Pair {
            generation: self.generation,
            run: 7,
        }
    }

    /// Its standby goes on from cuts.
    fn stands_by(&self) {
        self.has_standby(Some(StandsBy {
            run: 7,
            at: "127.0.0.1:9".parse().expect("an address"),
            counts: false,
            goes_on: false,
            key: Key::default(),
        }));
    }

    /// It has none any more, and what waited for one leaves.
    fn stands_alone(&self) {
        self.has_standby(None);
    }

    fn has_standby(&self, standby: Option<StandsBy>) {
        let word = Word {
            machine: String::from("virtax-try-cut"),
            generation: self.generation,
            standby,
            agreed_to: self.generation,
        };
        self.outlet
            .hears(word, true, || self.vm.outlet_turned())
            .expect("its frames can be held");
    }

    fn types(&self, line: &str) {
        let line = format!("{line}\n");
        let mut rest = line.as_bytes();
        while !rest.is_empty() {
            rest = &rest[self.vm.type_in(rest)..];
            std::thread::sleep(Duration::from_millis(2));
        }
        std::thread::sleep(Duration::from_millis(300));
    }

    fn cut(&self, number: u64, shuts: bool, into: Arc<File>, took: &mut Took) -> Cut {
        let began = Instant::now();
        let mut stood = Duration::ZERO;
        let taken = self.vm.cut(|| {
            stood = began.elapsed();
            if shuts {
                self.outlet.cut(self.pair(), number)?;
            }
            Ok(())
        });
        let (state, _) = taken.expect("the machine is cut");
        let state_after = began.elapsed();
        // As it is told to a standby.
        let state = virtax_vmm::saved::encode(&state);
        copies(&self.memory, &into);
        let disk = self.disk.as_it_is();
        self.vm.goes_on();
        took.stands.push(stood);
        took.state.push(state_after);
        took.all.push(began.elapsed());
        Cut {
            state: virtax_vmm::saved::decode(&state).expect("it is read as it was written"),
            memory: into,
            disk,
        }
    }
}

fn copies(from: &File, to: &File) {
    const MANY: u64 = 4;
    std::thread::scope(|scope| {
        for part in 0..MANY {
            scope.spawn(move || {
                let mut bytes = vec![0; 1 << 20];
                let long = bytes.len() as u64;
                let mut at = part * long;
                while at < MEMORY {
                    from.read_exact_at(&mut bytes, at).expect("read");
                    to.write_all_at(&bytes, at).expect("written");
                    at += MANY * long;
                }
            });
        }
    });
}

/// What the callers of the machine have to say.
#[derive(Default)]
struct Callers {
    over: AtomicBool,
    /// How many of them have heard from the machine.
    known: AtomicUsize,
    answers: AtomicU64,
    streamed: AtomicU64,
    longest_ms: AtomicU64,
    wrong: Mutex<Vec<String>>,
}

impl Callers {
    fn hears(&self, since: Instant) {
        let ms = u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.longest_ms.fetch_max(ms, Ordering::Relaxed);
    }

    /// Waits until `many` of them have heard from the machine.
    fn are_known(&self, many: usize) {
        let since = Instant::now();
        while self.known.load(Ordering::SeqCst) < many {
            let wrong = locked(&self.wrong);
            assert!(wrong.is_empty() && since.elapsed() < SILENCE, "{wrong:?}");
            drop(wrong);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Runs `calls` until it says what is wrong, or all is over.
    fn calls(
        self: &Arc<Self>,
        name: String,
        port: u16,
        calls: impl Fn(&Self, TcpStream) -> Result<(), String> + Send + 'static,
    ) -> std::thread::JoinHandle<()> {
        let callers = Arc::clone(self);
        std::thread::spawn(move || {
            let stream = TcpStream::connect_timeout(
                &format!("10.99.0.2:{port}").parse().expect("an address"),
                SILENCE,
            );
            let stream = stream.expect("the machine listens");
            stream.set_nodelay(true).expect("set");
            stream.set_read_timeout(Some(SILENCE)).expect("set");
            stream.set_write_timeout(Some(SILENCE)).expect("set");
            if let Err(wrong) = calls(&callers, stream)
                && !callers.over.load(Ordering::SeqCst)
            {
                locked(&callers.wrong).push(format!("{name}: {wrong}"));
            }
        })
    }

    fn talks(&self, mut stream: TcpStream) -> Result<(), String> {
        let mut answers = BufReader::new(stream.try_clone().expect("a copy"));
        let mut line = String::new();
        for count in 1u64.. {
            if self.over.load(Ordering::SeqCst) {
                break;
            }
            let since = Instant::now();
            let word = count.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let sent = stream.write_all(format!("{word:x}\n").as_bytes());
            sent.map_err(|error| format!("line {count} is not taken: {error}"))?;
            line.clear();
            let read = answers.read_line(&mut line);
            read.map_err(|error| format!("line {count} has no answer: {error}"))?;
            if line != format!("{count} {word:x}\n") {
                return Err(format!("line {count}, {word:x}, was answered {line:?}"));
            }
            if count == 1 {
                self.known.fetch_add(1, Ordering::SeqCst);
            }
            self.hears(since);
            self.answers.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn listens(&self, stream: TcpStream) -> Result<(), String> {
        let mut since = Instant::now();
        for (count, line) in (1u64..).zip(BufReader::with_capacity(1 << 16, stream).lines()) {
            let line = line.map_err(|error| format!("nothing after {count}: {error}"))?;
            if line != count.to_string() {
                return Err(format!("{line:?} where {count} was due"));
            }
            if count == 1 {
                self.known.fetch_add(1, Ordering::SeqCst);
            }
            if since.elapsed() > Duration::from_millis(1) {
                self.hears(since);
            }
            since = Instant::now();
            self.streamed.fetch_add(1, Ordering::Relaxed);
            if self.over.load(Ordering::SeqCst) {
                return Ok(());
            }
        }
        Err(String::from("the stream ended"))
    }
}

fn says(name: &str, took: &mut [Duration]) -> String {
    took.sort_unstable();
    let at = |part: usize| took[(took.len() - 1) * part / 100].as_micros();
    format!("{name} {}/{}/{}", at(50), at(99), at(100))
}

/// Has the machine live `lives` times, each but the first from the last cut that
/// its standby had when it ended. What its callers say is wrong.
async fn lived(lives: usize, seed: u64, shuts: bool) -> Vec<String> {
    let directory = tempfile::tempdir().expect("a directory");
    let vhost = directory.path().join("vhost");
    std::fs::create_dir(&vhost).expect("the try is set up");
    let served = Served {
        disks: Arc::default(),
        vhost,
        watcher: vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).expect("a watcher"),
    };
    let stop = CancellationToken::new();
    let socket = directory.path().join("blocks.sock");
    {
        let (socket, stop) = (socket.clone(), stop.clone());
        let router = Server::builder().add_service(StorageServer::new(served.clone()));
        tokio::spawn(async move { virtax_program::serve_unix(router, &socket, stop).await });
    }
    while !socket.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let all = Lives {
        served,
        storage: Storage::new(&socket, tokio::runtime::Handle::current()),
        tap: wanted("VIRTAX_TRY_TAP"),
        console: Arc::default(),
    };
    let wrong = tokio::task::spawn_blocking(move || lives_through(&all, lives, seed, shuts));
    let wrong = wrong.await.expect("no panic");
    stop.cancel();
    wrong
}

fn lives_through(all: &Lives, lives: usize, seed: u64, shuts: bool) -> Vec<String> {
    let mut drawn = Drawn(seed | 1);
    let mut life = all.begins(0, None);
    all.waits_for(UP);
    for line in [COUNTS, STREAMS, WRITES] {
        life.types(line);
    }
    std::thread::sleep(Duration::from_secs(1));
    let callers = Arc::<Callers>::default();
    // One after the other: the guest's `nc` has room for one that waits, and beyond that its
    // kernel answers with SYN cookies. It knows nothing of such a connection until the caller's
    // first segment. If the machine goes on elsewhere just then, the kernel's answer is sent
    // twice, the caller acknowledges the second with a later number, and is refused.
    let mut calls = Vec::new();
    for talker in 0..TALKERS {
        calls.push(callers.calls(format!("talker {talker}"), 7000, Callers::talks));
        callers.are_known(calls.len());
    }
    calls.push(callers.calls(String::from("listener"), 7001, Callers::listens));
    callers.are_known(calls.len());

    let mut took = Took::default();
    let mut without = Vec::new();
    for next in 1..=lives {
        if shuts {
            life.stands_by();
        }
        let room = || Arc::new(memory::plain(MEMORY).expect("memory is made"));
        let mut spare = [room(), room()];
        let mut has: Option<Cut> = None;
        let cuts = 3 + drawn.below(12);
        for number in 1..=cuts {
            let into = Arc::clone(&spare[0]);
            let cut = life.cut(number, shuts, into, &mut took);
            // As long as it takes to a standby, which the machine runs through.
            std::thread::sleep(Duration::from_millis(drawn.below(60)));
            // The last one may never get there.
            if number == cuts && drawn.below(2) == 0 {
                break;
            }
            has = Some(cut);
            spare.swap(0, 1);
            if shuts {
                assert!(life.outlet.is_held(life.pair(), number));
            }
        }
        if next == lives {
            break;
        }
        std::thread::sleep(Duration::from_millis(drawn.below(120)));
        // From one moment to the next there is no such machine any more.
        let ended = Instant::now();
        drop(life);
        life = all.begins(next, has);
        without.push(ended.elapsed());
        // Each caller hears from it again.
        let (answers, since) = (callers.answers.load(Ordering::Relaxed), Instant::now());
        while callers.answers.load(Ordering::Relaxed) < answers + 100
            && locked(&callers.wrong).is_empty()
            && since.elapsed() < SILENCE * 2
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        if !locked(&callers.wrong).is_empty() {
            break;
        }
    }
    callers.over.store(true, Ordering::SeqCst);
    let wrong = locked(&callers.wrong).clone();
    println!(
        "virtax-try: seed {seed}, {} deaths, {} cuts, {} answers, {} lines streamed, longest wait {} ms, without a machine {:?}",
        without.len(),
        took.all.len(),
        callers.answers.load(Ordering::Relaxed),
        callers.streamed.load(Ordering::Relaxed),
        callers.longest_ms.load(Ordering::Relaxed),
        without,
    );
    println!(
        "virtax-try: median/99th/longest us: {}, {}, {}",
        says("stands", &mut took.stands),
        says("state", &mut took.state),
        says("with a whole copy of its memory", &mut took.all),
    );
    if !wrong.is_empty() {
        println!("virtax-try: wrong: {wrong:#?}");
    }
    // Each caller ends with its next answer.
    life.stands_alone();
    for call in calls {
        let _ = call.join();
    }
    wrong
}

fn seed() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    number("VIRTAX_TRY_SEED", now.expect("a clock").as_millis() as u64)
}

/// One process has one log, whichever tests run in it.
static LOGS: std::sync::Once = std::sync::Once::new();

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine and calls it over a net: needs root, KVM, /dev/vhost-net, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_TAP (10.99.0.1/24)"]
async fn a_machine_goes_on_from_its_last_cut_and_its_callers_only_wait() {
    LOGS.call_once(virtax_program::logs);
    let lives = number("VIRTAX_TRY_LIVES", 12) as usize;
    let wrong = lived(lives, seed(), true).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The same with an outlet that holds nothing back: its callers know more than
/// the machine that goes on. If nobody noticed that, the test above would say
/// nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine and calls it over a net: needs root, KVM, /dev/vhost-net, VIRTAX_TRY_KERNEL, VIRTAX_TRY_ROOT and VIRTAX_TRY_TAP (10.99.0.1/24)"]
async fn a_machine_whose_frames_do_not_wait_is_caught_out() {
    LOGS.call_once(virtax_program::logs);
    let wrong = lived(4, seed(), false).await;
    assert!(
        !wrong.is_empty(),
        "nobody noticed that answers were forgotten"
    );
}
