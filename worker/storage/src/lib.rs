mod awake;
#[cfg(target_os = "linux")]
mod blocks;
pub use virtax_bucket as bucket;
pub mod config;
pub mod engine;
pub mod identity;
mod link;
pub mod memory;
mod metered;
#[cfg(not(target_os = "linux"))]
mod off_linux;
#[cfg(not(target_os = "linux"))]
use off_linux::{blocks, vhost};
mod orders;
mod pools;
pub mod private;
/// The vhost-user block server, for the vmm's tests to serve a volume as the
/// storage server does.
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub mod vhost;
#[cfg(all(feature = "testing", target_os = "linux"))]
pub use vhost::ending as vhost_ending;
#[cfg(feature = "testing")]
pub use vhost::reserve_for_tests;
/// What holds a disk's writes while they have no room, for the engine's tests
/// to hold them as the block server does.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod room {
    pub use crate::vhost::{BUDGET, Free, Room, Waiting, Watcher};
}
mod wire;

/// Reads what the cluster says of a volume as the engine knows it, for a program
/// that reads a volume from the pool itself.
pub use wire::{Unreadable, place_answer, volume_answer};

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tower::Layer as _;
use virtax_program::telemetry::grpc::{GrpcServerLayer, GrpcTrust, always_traced, metrics_only};

#[cfg(target_os = "linux")]
pub use blocks::socket_name as vhost_socket_name;
pub use config::Config;

tonic::include_proto!("virtax.storage");

impl std::fmt::Debug for gate::StandsBy {
    fn fmt(&self, to: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shown = match self.key.is_empty() {
            true => "none",
            false => "not shown",
        };
        to.debug_struct("StandsBy")
            .field("run", &self.run)
            .field("at", &self.at)
            .field("counts", &self.counts)
            .field("goes_on", &self.goes_on)
            .field("key", &shown)
            .finish()
    }
}

pub const METHODS: &[(&str, &[&str])] = include!(concat!(env!("OUT_DIR"), "/methods.rs"));

pub const BLOCKS: &str = "/run/virtax/storage/blocks.sock";
pub const LINK: &str = "/run/virtax/storage/link.sock";

pub struct Sockets {
    pub blocks: PathBuf,
    pub link: PathBuf,
}

#[cfg(target_os = "linux")]
pub fn vhost_socket(blocks: &Path, volume: &virtax_machine::VolumeName) -> PathBuf {
    blocks::socket(&vhost_directory(blocks), volume)
}

fn vhost_directory(blocks: &Path) -> PathBuf {
    blocks
        .parent()
        .map_or_else(|| PathBuf::from("vhost"), |parent| parent.join("vhost"))
}

/// Pushes what the pool lacks until `until`, the end of the time the stop
/// gives the push from its signal, or until no worker can be answered.
fn push_before_stopping(
    engine: &engine::Engine,
    link: &link::Link,
    marks: &engine::Marks,
    until: Instant,
) {
    let started = Instant::now();
    while !engine.settle_to(marks, Duration::from_secs(1)) {
        if Instant::now() >= until || link.unanswerable() {
            tracing::warn!(left = ?engine.left_to_push(), "stopping with layers not yet in the pool; they are on this worker's disk and are pushed when their volume is warm here again");
            return;
        }
    }
    tracing::info!(took = ?started.elapsed(), "everything written is in the pool");
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Engine(#[from] engine::EngineError),
    #[error(transparent)]
    Pools(#[from] pools::PoolsError),
    #[error(transparent)]
    Serve(#[from] virtax_program::Error),
    #[error("cannot start looking at the room for writes: {0}")]
    Room(#[source] std::io::Error),
    #[error("cannot read or name the local store: {0}")]
    Store(#[source] std::io::Error),
    #[error("cannot ask the workers that stand by: {0}")]
    Asks(#[source] std::io::Error),
}

pub type Pools = std::collections::HashMap<engine::PoolName, Arc<dyn engine::PoolIo>>;

/// Each bucket pool volume's requests to its store, bytes sent and received,
/// connections opened, and failed answers by kind, by the volume's name:
/// kept alive as long as what is returned is.
fn bucket_counters(
    meter: &opentelemetry::metrics::Meter,
    pools: &Pools,
) -> Vec<opentelemetry::metrics::ObservableCounter<u64>> {
    use opentelemetry::KeyValue;
    use virtax_program::telemetry::metrics::storage;
    let buckets: Vec<(KeyValue, Arc<dyn engine::PoolIo>)> = pools
        .iter()
        .filter(|(_, pool)| pool.bucket_counts().is_some())
        .map(|(name, pool)| {
            (
                KeyValue::new("virtax.pool.volume", name.as_str().to_owned()),
                Arc::clone(pool),
            )
        })
        .collect();
    if buckets.is_empty() {
        return Vec::new();
    }
    let buckets = Arc::new(buckets);
    let traffic = |name: &'static str, unit: &'static str, of: fn(&bucket::Traffic) -> u64| {
        let buckets = Arc::clone(&buckets);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_callback(move |observer| {
                for (volume, pool) in buckets.iter() {
                    if let Some(traffic) = pool.bucket_counts().and_then(|counts| counts.traffic) {
                        observer.observe(of(&traffic), std::slice::from_ref(volume));
                    }
                }
            })
            .build()
    };
    let failed = {
        let buckets = Arc::clone(&buckets);
        meter
            .u64_observable_counter(storage::BUCKET_FAILED)
            .with_unit("{answer}")
            .with_callback(move |observer| {
                for (volume, pool) in buckets.iter() {
                    let Some(counts) = pool.bucket_counts() else {
                        continue;
                    };
                    let failed = counts.failed;
                    for (class, count) in [
                        ("late", failed.late),
                        ("throttled", failed.throttled),
                        ("gone", failed.gone),
                        ("refused", failed.refused),
                        ("denied", failed.denied),
                        ("unsent", failed.unsent),
                    ] {
                        observer.observe(
                            count,
                            &[volume.clone(), KeyValue::new("virtax.failure.class", class)],
                        );
                    }
                }
            })
            .build()
    };
    let retried = {
        let buckets = Arc::clone(&buckets);
        meter
            .u64_observable_counter(storage::BUCKET_RETRIED)
            .with_unit("{request}")
            .with_callback(move |observer| {
                for (volume, pool) in buckets.iter() {
                    let Some(retried) = pool.bucket_counts().and_then(|counts| counts.retried)
                    else {
                        continue;
                    };
                    for (cause, count) in [
                        ("connection", retried.connection),
                        ("timeout", retried.timeout),
                        ("slowed", retried.slowed),
                        ("conflict", retried.conflict),
                        ("server", retried.server),
                        ("other", retried.other),
                    ] {
                        observer.observe(
                            count,
                            &[volume.clone(), KeyValue::new("virtax.retry.cause", cause)],
                        );
                    }
                }
            })
            .build()
    };
    vec![
        traffic(storage::BUCKET_REQUESTS, "{request}", |traffic| {
            traffic.requests
        }),
        traffic(storage::BUCKET_SENT_BYTES, "By", |traffic| traffic.sent),
        traffic(storage::BUCKET_RECEIVED_BYTES, "By", |traffic| {
            traffic.received
        }),
        traffic(
            storage::BUCKET_CONNECTIONS_OPENED,
            "{connection}",
            |traffic| traffic.opened,
        ),
        failed,
        retried,
    ]
}

const SIZES: std::time::Duration = std::time::Duration::from_secs(60);

/// Asks every pool volume for its size again every minute, so that a volume
/// made larger is larger here without a restart.
async fn sizes(
    pools: std::collections::HashMap<engine::PoolName, Arc<dyn engine::PoolIo>>,
    link: Arc<link::Link>,
    stop: CancellationToken,
) {
    let mut told = None;
    loop {
        let now: std::collections::BTreeMap<String, (u64, bool)> = pools
            .iter()
            .map(|(name, pool)| {
                (
                    name.as_str().to_owned(),
                    (pool.size(), pool.deletes_given_back()),
                )
            })
            .collect();
        if told.as_ref() != Some(&now) {
            link.sizes(now.clone());
            told = Some(now);
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(SIZES) => {}
        }
        for (name, pool) in &pools {
            let pool = Arc::clone(pool);
            match tokio::task::spawn_blocking(move || pool.refresh()).await {
                Ok(Ok(_)) => {}
                Ok(Err(failure)) => {
                    tracing::warn!(pool = %name, %failure, "cannot read the pool volume's size again")
                }
                Err(_) => return,
            }
        }
    }
}

const DISK_EVERY: std::time::Duration = std::time::Duration::from_secs(10);
const WAITING_EVERY: std::time::Duration = std::time::Duration::from_millis(500);
const WAITING_LONG: std::time::Duration = std::time::Duration::from_secs(1);

async fn tell_waiting(engine: Arc<engine::Engine>, link: Arc<link::Link>, stop: CancellationToken) {
    let mut told: Vec<engine::VolumeName> = Vec::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(WAITING_EVERY) => {}
        }
        let looked = engine.clone();
        let Ok(waiting) =
            tokio::task::spawn_blocking(move || looked.waiting_volumes(WAITING_LONG)).await
        else {
            return;
        };
        if waiting != told {
            link.tell(engine::Told::Waiting(waiting.clone()));
            told = waiting;
        }
    }
}

async fn tell_disk(engine: Arc<engine::Engine>, link: Arc<link::Link>, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(DISK_EVERY) => {}
        }
        let counted = engine.clone();
        match tokio::task::spawn_blocking(move || counted.disk_usage()).await {
            Ok(usage) => link.tell(engine::Told::Disk(usage)),
            Err(_) => return,
        }
    }
}

/// Says every second in `no_pool` whether a flush, or a write that has no more
/// room on the way there (`watcher`), has waited for the pool for so long that a
/// standby would do better. In a pool that is full it would not: there is no room
/// for what it writes either, and it could not even close the disks.
async fn look_at_pool(
    engine: Arc<engine::Engine>,
    watcher: Weak<vhost::Watcher>,
    no_pool: Arc<AtomicBool>,
    stop: CancellationToken,
) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        let writes = watcher.upgrade().and_then(|its| its.longest_wait());
        let ails = engine
            .longest_flush()
            .max(writes)
            .is_some_and(|long| long >= virtax_pair::silence::AILS_AFTER)
            && !engine.is_pool_full();
        if no_pool.swap(ails, Ordering::SeqCst) != ails {
            tracing::warn!(
                ails,
                "whether the pool keeps flushes or writes waiting for too long"
            );
        }
    }
}

/// What a storage server finds around it. The program takes its own host's; a
/// test that cuts the power of one, or its way to the pool, says another.
#[derive(Default)]
pub struct Host {
    /// The id the kernel drew as it started, where it tells one.
    pub boot: Option<String>,
    /// The pool volumes, opened already; those of the configuration are opened
    /// when none are given.
    pub pools: Option<Pools>,
}

pub async fn serve(
    config: Config,
    module: Arc<dyn memory::Module>,
    sockets: &Sockets,
    stop: CancellationToken,
) -> Result<(), Error> {
    let host = Host {
        boot: identity::boot_id(),
        pools: None,
    };
    serve_on(host, config, module, sockets, stop).await
}

/// As [`serve`], on `host`.
pub async fn serve_on(
    host: Host,
    config: Config,
    module: Arc<dyn memory::Module>,
    sockets: &Sockets,
    stop: CancellationToken,
) -> Result<(), Error> {
    // What this server keeps of machines on the host's disk is root's alone:
    // its roots private at once (nothing under them reached by another user,
    // whatever an older build made), and every file an older build left
    // made private too, once, in the background.
    {
        let vhost = vhost_directory(&sockets.blocks);
        let files: Vec<&std::path::Path> = config
            .pools
            .values()
            .filter_map(|pool| match pool {
                config::PoolSource::File { path, .. } => Some(path.as_path()),
                _ => None,
            })
            .collect();
        let mut roots: Vec<&std::path::Path> = vec![config.local.as_path(), vhost.as_path()];
        roots.extend(files);
        for root in &roots {
            for (dir, owner, mode) in private::writable_above(root) {
                tracing::warn!(root = %root.display(), dir = %dir.display(), owner, mode = format!("{mode:o}"), "a directory above a root of the local store can be changed by a user who is not root: that user can put another in the root's place, so the store is not private to root");
            }
        }
        for open in private::roots(&roots) {
            tracing::error!(root = %open.root.display(), mode = format!("{:o}", open.mode), error = %open.error, "a root of the local store at {} can be read by other users of this host and could not be made private: it is served as before", open.root.display());
        }
        if !private::done(&config.local) {
            let local = config.local.clone();
            let _ = std::thread::Builder::new()
                .name("virtax-private".to_owned())
                .spawn(move || match private::every_file(&local) {
                    Ok(changed) => tracing::info!(changed, local = %local.display(), "every file of the local store an older build left is private to root"),
                    Err(error) => tracing::warn!(%error, local = %local.display(), "the files of the local store an older build left were not all made private; its root is, so no other user reaches them, and it is tried again at the next start"),
                });
        }
    }
    let link = link::Link::new();
    let (identity, came) = identity::Identity::open(&config.local).map_err(Error::Store)?;
    let identity = Arc::new(identity);
    match came {
        identity::Came::Had => {
            tracing::info!(
                store = identity.id(),
                fresh = identity.fresh(),
                "the local store is the one this server had"
            );
        }
        identity::Came::Adopted => {
            tracing::info!(
                store = identity.id(),
                "the local store a build before kept is named"
            );
        }
        identity::Came::New => tracing::warn!(
            store = identity.id(),
            local = %config.local.display(),
            "the local store is new to this server: a disk the record has open on this worker whose live layer is not in this store is not served, and its machine is stopped. If a disk is to be mounted at this place and is not, stop this server, mount the disk and start the server again: that store serves its disks again. If this worker is new, or its store was emptied on purpose, there is nothing to do"
        ),
    }
    link.keep_identity(identity.clone());
    // Held while the server serves: the pools reached through a target keep
    // the host's processors out of deep idle until their volumes are closed.
    let pools::Opened {
        pools,
        awake: _kept_awake,
    } = match host.pools {
        Some(pools) => pools::Opened {
            pools,
            awake: Vec::new(),
        },
        None => pools::open(&config.pools, &awake::Awake::new())?,
    };
    if !identity.begun().map_err(Error::Store)? {
        for pool in pools.values() {
            pool.may_have_been_left_writing();
        }
    }
    tokio::spawn(sizes(pools.clone(), link.clone(), stop.clone()));
    let counted_pools = pools.clone();
    let engine = engine::Engine::new(engine::EngineConfig {
        node: engine::NodeName::from(config.node.as_str()),
        local: config.local.clone(),
        pools,
        chunk: config.chunk,
        segment: engine::SEGMENT,
        cluster: link.clone(),
        pieces: engine::PIECES,
    })?;
    engine.keep_identity(identity.clone());
    let no_pool = Arc::new(AtomicBool::new(false));
    let _asking = {
        let (no_pool, link) = (Arc::clone(&no_pool), link.clone());
        let its_worker = link.clone();
        let beat = move || virtax_pair::Beat {
            no_cluster: false,
            no_pool: no_pool.load(Ordering::SeqCst),
            no_program: !its_worker.is_open(),
        };
        let lives = virtax_asks::Lives {
            node: config.node.clone(),
            beat: Box::new(beat),
        };
        virtax_asks::Asking::begin(engine.gates(), Some(lives), move |stands| {
            link.tell(engine::Told::Gate(stands));
        })
        .map_err(Error::Asks)?
    };
    let boot = host.boot;
    if identity.cut(boot.as_deref()) {
        let marked = engine.mark_cut()?;
        tracing::warn!(
            marked,
            "the kernel was started again since this server last ran: what is here of the layers written here may lack what was not synced"
        );
    }
    identity.booted(boot.as_deref()).map_err(Error::Store)?;
    let watcher = vhost::Watcher::start(
        Arc::new(vhost::FileSystem(config.local.clone())),
        vhost::BUDGET,
    )
    .map_err(Error::Room)?;
    let watches = Arc::downgrade(&watcher);
    tokio::spawn(look_at_pool(engine.clone(), watches, no_pool, stop.clone()));
    {
        let engine = Arc::downgrade(&engine);
        watcher.tell_room(move |free, reserve| {
            if let Some(engine) = engine.upgrade() {
                engine.room_seen(free.free, reserve, free.total);
            }
        });
    }
    {
        let watcher = Arc::downgrade(&watcher);
        engine.on_push(move || {
            if let Some(watcher) = watcher.upgrade() {
                watcher.pushed();
            }
        });
    }
    let blocks = Arc::new(blocks::Blocks::new(
        engine.clone(),
        link.clone(),
        watcher.clone(),
        vhost_directory(&sockets.blocks),
        config.queues.get(),
    ));
    let storage_meter = opentelemetry::global::meter("virtax-storage");
    let _bucket_counters = bucket_counters(&storage_meter, &counted_pools);
    let _open_volumes = {
        let blocks = blocks.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::VOLUMES_OPEN)
            .with_unit("{volume}")
            .with_callback(move |observer| observer.observe(blocks.open_count(), &[]))
            .build()
    };
    let _unpushed_layers = {
        let engine = engine.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::UNPUSHED_LAYERS)
            .with_unit("{layer}")
            .with_callback(move |observer| {
                observer.observe(engine.left_to_push().len() as u64, &[])
            })
            .build()
    };
    let _local_tight = {
        let engine = engine.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::LOCAL_TIGHT)
            .with_callback(move |observer| observer.observe(u64::from(engine.is_tight()), &[]))
            .build()
    };
    let _writes_waiting = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::WRITES_WAITING)
            .with_unit("{request}")
            .with_callback(move |observer| observer.observe(watcher.stats().writes_waiting, &[]))
            .build()
    };
    let _volumes_waiting = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::VOLUMES_WAITING)
            .with_unit("{volume}")
            .with_callback(move |observer| observer.observe(watcher.stats().volumes_waiting, &[]))
            .build()
    };
    let _local_total = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::LOCAL_TOTAL)
            .with_unit("By")
            .with_callback(move |observer| {
                if let Some(total) = watcher.stats().local_total {
                    observer.observe(total, &[]);
                }
            })
            .build()
    };
    let _local_free = {
        let watcher = watcher.clone();
        storage_meter
            .u64_observable_gauge(virtax_program::telemetry::metrics::storage::LOCAL_FREE)
            .with_unit("By")
            .with_callback(move |observer| {
                if let Some(free) = watcher.stats().local_free {
                    observer.observe(free, &[]);
                }
            })
            .build()
    };
    let orders = orders::Orders::new(engine.clone(), link.clone(), module, blocks.clone());
    tokio::spawn(tell_disk(engine.clone(), link.clone(), stop.clone()));
    tokio::spawn(tell_waiting(engine.clone(), link.clone(), stop.clone()));
    let push_before_stop = config.push_before_stop;
    // When the stop was signalled: both pushes of a stop share its time.
    let signalled = Arc::new(std::sync::OnceLock::<Instant>::new());
    // Where every layer ended when the stop was told: what both pushes
    // push, and no more.
    let marked = Arc::new(std::sync::OnceLock::<engine::Marks>::new());
    let ending = tokio::spawn({
        let link = link.clone();
        let stop = stop.clone();
        let blocks = blocks.clone();
        let engine = engine.clone();
        let signalled = Arc::clone(&signalled);
        let marked = Arc::clone(&marked);
        async move {
            stop.cancelled().await;
            // The push leaves room for the blocks' own stop after it, so
            // that push, blocks and the engine's stop end before the
            // server ends itself, with a margin: see Config::stopping_at_most.
            let until = *signalled.get_or_init(Instant::now)
                + push_before_stop.saturating_sub(blocks::SERVED);
            let _ = marked.set(engine.mark());
            let waiting = link.clone();
            let _ = tokio::task::spawn_blocking(move || {
                // The disks are served while the push runs, so a machine
                // writing on goes on through the stop's push; what it writes
                // meanwhile is pushed with the rest, until the deadline.
                push_before_stopping(&engine, &waiting, marked.get().expect("marked"), until);
                blocks.stop();
                engine.write_out();
            })
            .await;
            link.stop();
        }
    });
    let blocks_layer = GrpcServerLayer::new(GrpcTrust::Internal, METHODS, always_traced);
    let link_layer = GrpcServerLayer::new(GrpcTrust::Internal, METHODS, metrics_only);
    let served = tokio::try_join!(
        virtax_program::serve_unix(
            Server::builder().add_service(
                blocks_layer.layer(storage_server::StorageServer::from_arc(blocks.clone())),
            ),
            &sockets.blocks,
            stop.clone(),
        ),
        virtax_program::serve_unix(
            Server::builder().add_service(link_layer.layer(
                storage_link_server::StorageLinkServer::new(link::LinkService {
                    link: link.clone(),
                    orders,
                }),
            )),
            &sockets.link,
            stop,
        ),
    );
    match &served {
        Ok(_) => {
            let _ = ending.await;
        }
        Err(_) => ending.abort(),
    }
    link.stop();
    let stopping = blocks.clone();
    let left = push_before_stop.saturating_sub(signalled.get_or_init(Instant::now).elapsed());
    let _ = tokio::task::spawn_blocking(move || {
        stopping.stop();
        match marked.get() {
            Some(marks) => engine.push_to_then_stop(marks, left),
            None => engine.push_then_stop(left),
        };
        if engine.is_quiet()
            && let Err(error) = identity.ended_quiet()
        {
            tracing::warn!(%error, "that nothing is left on its way to the pools is not kept: the next start waits before it gives a place back");
        }
    })
    .await;
    served?;
    Ok(())
}
