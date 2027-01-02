//! What takes a bench worker away and brings it back: its power, its way to
//! the pool, its way to the cluster. Nothing of a worker whose power was cut
//! goes on: its vmms, its program, its storage server and the memory of its
//! host are gone, no write of it reaches the pool after the cut, and what its
//! storage server and its program had not synced to its own disk may be missing
//! there.

use std::collections::HashMap;
use std::sync::Condvar;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;
use virtax_storage::engine::{
    FilePool, LayerState, PoolFailure, PoolIo, PoolName, ReadDone, WriteDone,
};

use super::super::hibernation::serve_storage_on;
use super::*;
use crate::work::durable::power_loss::{Lost, PowerLoss};

/// How much faster than on a real host the time runs in which a pool that
/// lost no connection proves that no write is on its way.
const HASTE: u32 = 600;

/// A storage server's way to the pool, for one run of it.
pub(super) struct Line {
    pool: FilePool,
    way: Mutex<Way>,
    changed: Condvar,
}

struct Way {
    /// Nothing goes through any more.
    cut: bool,
    /// Writes wait on the way, and land once it is open again.
    stopped: bool,
    /// Reads wait on the way.
    unread: bool,
    /// How long a write is on its way.
    slow: Duration,
    /// When it was last lost or made.
    since: Instant,
}

impl Line {
    /// A way to the pool in the file `pool`.
    pub(super) fn over(pool: &Path) -> Arc<Self> {
        Arc::new(Self {
            pool: FilePool::create(pool, POOL, 4096).expect("the pool file"),
            way: Mutex::new(Way {
                cut: false,
                stopped: false,
                unread: false,
                slow: Duration::ZERO,
                since: Instant::now(),
            }),
            changed: Condvar::new(),
        })
    }

    fn change(&self, how: impl FnOnce(&mut Way)) {
        how(&mut self.way.lock().unwrap());
        self.changed.notify_all();
    }

    /// Nothing passes from now on, and nothing that was on its way lands.
    pub(super) fn cut(&self) {
        self.change(|way| way.cut = true);
    }

    /// Every write is on its way for `slow`.
    pub(super) fn slow(&self, slow: Duration) {
        self.change(|way| way.slow = slow);
    }

    /// Writes wait on the way until [`Self::go_on`].
    pub(super) fn stop(&self) {
        self.change(|way| way.stopped = true);
    }

    /// Reads wait on the way until [`Self::go_on`].
    pub(super) fn stop_reads(&self) {
        self.change(|way| way.unread = true);
    }

    pub(super) fn go_on(&self) {
        self.change(|way| {
            way.stopped = false;
            way.unread = false;
            way.since = Instant::now();
        });
    }

    /// Whether a write is on its way for no time at all.
    fn is_clear(&self) -> bool {
        let way = self.way.lock().unwrap();
        !way.cut && !way.stopped && way.slow.is_zero()
    }

    /// Takes as long as a write is on its way; fails once the way is cut.
    fn pass(&self) -> Result<(), PoolFailure> {
        let slow = self.way.lock().unwrap().slow;
        std::thread::sleep(slow);
        let mut way = self.way.lock().unwrap();
        while way.stopped && !way.cut {
            way = self.changed.wait(way).unwrap();
        }
        match way.cut {
            true => Err(PoolFailure("the way to the pool is cut".to_owned())),
            false => Ok(()),
        }
    }

    fn is_cut(&self) -> Result<(), PoolFailure> {
        let is_cut = self.way.lock().unwrap().cut;
        match is_cut {
            true => Err(PoolFailure("the way to the pool is cut".to_owned())),
            false => Ok(()),
        }
    }

    /// Waits for as long as nothing is read; fails once the way is cut.
    fn read(&self) -> Result<(), PoolFailure> {
        let mut way = self.way.lock().unwrap();
        while way.unread && !way.cut {
            way = self.changed.wait(way).unwrap();
        }
        drop(way);
        self.is_cut()
    }

    /// Serves the storage server of `directory` over this way, on a host whose
    /// kernel drew `boot` as it started.
    pub(super) fn serve_storage(
        self: &Arc<Self>,
        boot: &str,
        directory: &Path,
        memories: &Memories,
        stop: &CancellationToken,
    ) -> Serving {
        let way = OnTheWay(Arc::clone(self));
        let host = virtax_storage::Host {
            boot: Some(boot.to_owned()),
            pools: Some(HashMap::from([(
                PoolName::from("p0"),
                Arc::new(way) as Arc<dyn PoolIo>,
            )])),
        };
        serve_storage_on(host, directory, memories, stop)
    }
}

/// The pool as a storage server has it at the end of its [`Line`].
struct OnTheWay(Arc<Line>);

impl PoolIo for OnTheWay {
    fn unchanged_for(&self) -> Option<Duration> {
        Some(self.0.way.lock().unwrap().since.elapsed() * HASTE)
    }

    fn size(&self) -> u64 {
        self.0.pool.size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.0.is_cut()?;
        self.0.pool.refresh()
    }

    fn block(&self) -> u32 {
        self.0.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.0.read()?;
        self.0.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.0.pass()?;
        self.0.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.0.pass()?;
        self.0.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.0.pass()?;
        self.0.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        if !self.0.way.lock().unwrap().unread {
            return match self.0.is_cut() {
                Ok(()) => self.0.pool.read_then(at, len, done),
                Err(cut) => done(Err(cut)),
            };
        }
        let line = Arc::clone(&self.0);
        std::thread::spawn(move || match line.read() {
            Ok(()) => line.pool.read_then(at, len, done),
            Err(cut) => done(Err(cut)),
        });
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.write_bytes_then(at, Bytes::from_owner(data), done);
    }

    fn write_bytes_then(&self, at: u64, data: Bytes, done: WriteDone) {
        if self.0.is_clear() {
            return self.0.pool.write_bytes_then(at, data, done);
        }
        let line = Arc::clone(&self.0);
        std::thread::spawn(move || match line.pass() {
            Ok(()) => line.pool.write_bytes_then(at, data, done),
            Err(cut) => done(Err(cut)),
        });
    }
}

/// A host's power as whoever is with it sees it: it is on after an even
/// number of turns.
#[derive(Clone, Default)]
pub(super) struct Power(Arc<AtomicU64>);

impl Power {
    fn turn(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    /// How often it was turned on.
    fn boots(&self) -> u64 {
        self.0.load(Ordering::SeqCst) / 2
    }

    /// This time it is on; none while it is off.
    pub(super) fn now(&self) -> Option<Lasts> {
        let turns = self.0.load(Ordering::SeqCst);
        turns.is_multiple_of(2).then(|| Lasts {
            power: self.clone(),
            turns,
        })
    }
}

/// One time a host's power is on.
#[derive(Clone)]
pub(super) struct Lasts {
    power: Power,
    turns: u64,
}

impl Lasts {
    /// Whether the power was cut since.
    pub(super) fn is_over(&self) -> bool {
        self.power.0.load(Ordering::SeqCst) != self.turns
    }
}

/// What a worker's own disk has after its power was cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Disk {
    /// All its storage server wrote there. Of its program's own files the names
    /// are as they were last made safe.
    Whole,
    /// Half of all its storage server had not synced (see [`tear`]), and zeros
    /// in each of its program's own files that it had not synced.
    Torn,
}

/// The files the worker's program keeps for its next start, in one time its
/// host's power is on.
#[derive(Default)]
pub(super) struct Files {
    kept: PowerLoss,
    is_over: RwLock<bool>,
}

impl Files {
    /// The power goes: what was not made safe is lost, and whatever of the
    /// program still ends here changes nothing any more.
    fn power_goes(&self, lost: Lost) {
        let mut is_over = self.is_over.write().unwrap();
        *is_over = true;
        self.kept.lose(lost);
    }

    fn while_it_is_on(&self, step: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
        let is_over = self.is_over.read().unwrap();
        match *is_over {
            true => Err(std::io::Error::other("the power is gone")),
            false => step(),
        }
    }
}

impl durable::Steps for Files {
    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        self.while_it_is_on(|| self.kept.write(path, bytes))
    }

    fn sync(&self, path: &Path) -> std::io::Result<()> {
        self.while_it_is_on(|| self.kept.sync(path))
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.while_it_is_on(|| self.kept.rename(from, to))
    }

    fn remove(&self, path: &Path) -> std::io::Result<()> {
        self.while_it_is_on(|| self.kept.remove(path))
    }
}

/// Waits until nobody listens at `at`, so that who listens there next can.
async fn until_free(at: Ipv4Addr, ports: &[u16]) {
    for &port in ports {
        let address = SocketAddr::new(IpAddr::V4(at), port);
        let free = tokio::time::timeout(PATIENCE, async {
            while std::net::TcpListener::bind(address).is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        assert!(free.await.is_ok(), "{address} is free again");
    }
}

/// Waits until the last program at `at` has ended the thread that answers for
/// standbys, which it does on its own.
async fn until_silent(at: Ipv4Addr) {
    let address = SocketAddr::new(IpAddr::V4(at), ports::STANDBYS);
    let free = tokio::time::timeout(PATIENCE, async {
        while std::net::UdpSocket::bind(address).is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    assert!(free.await.is_ok(), "datagrams to {address} are free again");
}

/// Waits until the last program has let go of what it keeps in `kept` of the
/// cluster, which it does once the last thread of it has ended.
async fn until_let_go(kept: &Path) {
    let is_held = |of: &str| {
        let Ok(lock) = std::fs::File::open(kept.join(of).join("lock")) else {
            return false;
        };
        lock.try_lock().is_err()
    };
    let free = tokio::time::timeout(PATIENCE, async {
        while is_held("log") || is_held("state.rows") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    assert!(free.await.is_ok(), "{} is let go of", kept.display());
}

impl Side {
    /// Every vmm of the side is gone at once.
    pub(super) fn vmms_end(&self) {
        let vmms = std::mem::take(&mut *self.processes.running.lock().unwrap());
        for (stop, _) in vmms.into_values() {
            stop.cancel();
        }
    }

    /// The worker's program and its part of the cluster are gone at once, with
    /// nothing said and nothing ended.
    async fn end_program(&mut self) {
        self.real.hold_reports_back(true);
        self.real.hold_grants(Some(Arc::clone(&self.grants)));
        if let Some(running) = self.worker.take() {
            running.runtime.shutdown_background();
            running.stop.cancel();
        }
        self.hold.disarm();
        self.served
            .take()
            .expect("it is served")
            .shutdown_background();
        self.real.cluster().stop().await;
        self.clustered
            .take()
            .expect("it runs")
            .shutdown_background();
        until_free(self.at, &[ports::REPLICA, ports::WORKERS]).await;
        until_silent(self.at).await;
        until_let_go(&self.directory.join("worker")).await;
    }

    /// The worker's program starts, as another run of it: its view is what its
    /// disk has, until it hears of the cluster again.
    async fn start_program(&mut self, common: &Common, stop: &CancellationToken) {
        let (clustered, real) =
            start_real(&learner(&self.name, self.at), common, &self.directory).await;
        self.real = real;
        self.grants = Arc::default();
        self.clustered = Some(clustered);
        self.served = Some(serve_real(&self.real, self.at, stop));
        self.start_worker(common, stop);
    }
}

impl Bench {
    /// Cuts the power of side `side`.
    pub(super) async fn cut_power(&mut self, side: usize, disk: Disk) {
        let whole = self.whole_layers();
        let side = &mut self.sides[side];
        side.power.turn();
        side.files.power_goes(match disk {
            Disk::Whole => Lost::Names,
            Disk::Torn => Lost::Bytes,
        });
        side.line.cut();
        side.vmms_end();
        side.end_program().await;
        if let Some(storage) = side.storage.take() {
            storage.stop.cancel();
            let ended = tokio::time::timeout(PATIENCE, storage.served).await;
            assert!(ended.is_ok(), "the storage server of {} ends", side.name);
        }
        side.memories = side.memories.after_power_cut();
        for socket in std::fs::read_dir(side.directory.join("vmm"))
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
        {
            let _ = std::fs::remove_file(socket.path());
        }
        let local = side.directory.join("local");
        // Ended by nobody, it could not say that nothing is on its way.
        let store = std::fs::read_to_string(local.join("store")).expect("the store's identity");
        std::fs::write(
            local.join("store"),
            store.replace("quiet = true", "quiet = false"),
        )
        .expect("written");
        if disk == Disk::Torn {
            tear(&local.join("layers"), &whole);
        }
        tracing::info!(worker = side.name, ?disk, "the bench cut its power");
    }

    /// Side `side` has power again, and starts.
    pub(super) async fn power_on(&mut self, side: usize) {
        let side = &mut self.sides[side];
        side.power.turn();
        let boot = format!("boot-{}", side.power.boots());
        tracing::info!(worker = side.name, boot, "the bench turned its power on");
        side.line = Line::over(&self.pool);
        side.files = Arc::default();
        side.storage =
            Some(
                side.line
                    .serve_storage(&boot, &side.directory, &side.memories, &self.stop),
            );
        side.start_program(&self.common, &self.stop).await;
    }

    /// The program of side `side` is killed and started again, and nothing
    /// else on its host.
    pub(super) async fn kill_program(&mut self, side: usize) {
        let side = &mut self.sides[side];
        side.end_program().await;
        side.start_program(&self.common, &self.stop).await;
    }

    /// The program of side `side` ends, and is not there again before
    /// [`Bench::starts_program`].
    pub(super) async fn ends_program(&mut self, side: usize) {
        self.sides[side].end_program().await;
    }

    pub(super) async fn starts_program(&mut self, side: usize) {
        self.sides[side]
            .start_program(&self.common, &self.stop)
            .await;
    }

    /// Every vmm on side `side` is killed, and nothing else.
    pub(super) fn kill_vmms(&self, side: usize) {
        self.sides[side].vmms_end();
    }

    /// As [`Bench::kill_program`], and every vmm there is killed with it.
    pub(super) async fn kill_program_and_vmms(&mut self, side: usize) {
        let side = &mut self.sides[side];
        side.end_program().await;
        side.vmms_end();
        side.start_program(&self.common, &self.stop).await;
    }

    /// Side `side` neither hears of the cluster nor is heard. All else of it
    /// goes on.
    pub(super) fn cut_off(&mut self, side: usize) {
        let side = &mut self.sides[side];
        side.real.hold_reports_back(true);
        side.real.hold_grants(Some(Arc::clone(&side.grants)));
        side.served
            .take()
            .expect("it is served")
            .shutdown_background();
    }

    /// Side `side` hears of the cluster again, and is heard.
    pub(super) async fn cut_off_no_more(&mut self, side: usize) {
        let side = &mut self.sides[side];
        until_free(side.at, &[ports::REPLICA]).await;
        side.served = Some(serve_real(&side.real, side.at, &self.stop));
        side.real.hold_reports_back(false);
        side.real.hold_grants(None);
        // Every one that waits, and one that is about to.
        side.grants.notify_waiters();
        side.grants.notify_one();
    }
}

/// Takes from every layer under `directory` half of all that is not known to
/// be on the disk: of the log written here and of its checkpoints, unless the
/// layer is one of `whole` and was synced as it was written, and of the record
/// of the chunks kept. The chunks themselves are synced before they are
/// recorded, and so is what a layer is.
fn tear(directory: &Path, whole: &BTreeSet<String>) {
    let entries: Vec<PathBuf> = std::fs::read_dir(directory)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    let layer = std::fs::read(directory.join("layer"))
        .ok()
        .and_then(|record| LayerState::decode(&record).ok());
    let is_lasting = layer.as_ref().is_none_or(|layer| {
        layer.local_from == u64::MAX
            || (whole.contains(&layer.layer) && !directory.join("unsynced").exists())
    });
    for path in entries {
        if path.is_dir() {
            tear(&path, whole);
            continue;
        }
        let Some(layer) = &layer else {
            continue;
        };
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("named");
        let synced = match name.parse::<u64>() {
            _ if name == "have" => 0,
            _ if is_lasting => continue,
            Ok(ordinal) => layer.local_from.saturating_sub(ordinal * layer.segment),
            Err(_) if name.starts_with("checkpoint-") => 0,
            Err(_) => continue,
        };
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("a file of the store");
        let length = file.metadata().expect("its length").len();
        let kept = synced.min(length);
        file.set_len(kept + (length - kept) / 2).expect("torn");
    }
}
