//! A machine recovered from a worker that is gone, on both workers: the one
//! that has it now closes its disks before it starts it, and the one it was
//! recovered from ends what it still has of it and lets go of it as it is.

use super::overtaken::holders;
use super::*;
use crate::cluster::Recovers;
use crate::state::{Layer, LayerIs, Placed, Protection, Volume};
use crate::waiting::{Source as Waits, reason};

/// This worker, and the one that is gone.
const HERE: &str = "worker-0";
const GONE: &str = "worker-9";

/// A worker at Outlive's rules, whose storage server knows its orders, once
/// `before` has had the cluster and the storage server.
async fn worker(before: impl FnOnce(&Arc<Local>, &mut Here)) -> Bench {
    Bench::prepared(Silences::default(), |_, local, here| {
        local.at_outlives_rules();
        let mut here = here.lock().unwrap();
        here.outlives.knows = true;
        before(local, &mut here);
    })
    .await
}

async fn within(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not within 20 s: {what}"));
}

/// Long enough for a worker that would do something wrong to do it: it looks
/// at every change, and a try that failed is made again within 200 ms.
async fn a_while(bench: &Bench) {
    for look in 0..15 {
        bench
            .local
            .change(|state| state.failed.insert("nudged".into(), format!("look {look}")))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn root(machine: &str) -> VolumeName {
    format!("{machine}.root").as_str().into()
}

/// The live layer of `volume` that was written on the worker that is gone.
fn written(volume: &VolumeName) -> LayerName {
    format!("{volume}.0").as_str().into()
}

/// A disk that `GONE` wrote two places of.
fn disk_there(state: &mut State, volume: &VolumeName) {
    let first = state.layers.len() as u64 * 8;
    let live = written(volume);
    state.volumes.insert(
        volume.clone(),
        Volume {
            size: 64 * MIB,
            frozen: Vec::new(),
            live: Some(live.clone()),
            open: Some(GONE.into()),
            held: Some(GONE.into()),
            left: None,
        },
    );
    let places = (first..first + 2).map(|at| Placed {
        on: "pool".into(),
        at: at * 64 * MIB,
        by: GONE.into(),
    });
    state.layers.insert(
        live,
        Layer {
            is: LayerIs::Live { pushed: 0 },
            segments: places.collect(),
        },
    );
}

/// Machine `id` with `disks`, running on the worker that is gone.
fn there(state: &mut State, id: &str, disks: &[&str]) {
    let disks: Vec<Disk> = disks
        .iter()
        .map(|name| Disk {
            name: (*name).into(),
            volume: format!("{id}.{name}").as_str().into(),
        })
        .collect();
    for disk in &disks {
        disk_there(state, &disk.volume);
    }
    state.machines.insert(
        id.into(),
        Machine {
            interrupt_controller: crate::state::InterruptController::GicV3,
            most: None,
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks,
            on: Some(GONE.into()),
            phase: Phase::Running,
            wanted: Phase::Running,
            from: None,
            begin: None,
            regions: Vec::new(),
            moving: None,
            gently: None,
            held_still_at_most: None,
            arriving: None,
        },
    );
}

/// Recovers what the worker that is gone had to this one.
fn recover_here(local: &Local, what: &Recovers, attempt: &str) {
    local
        .change(|state| state.recover(what, attempt, &GONE.into(), &HERE.into()))
        .unwrap();
}

fn machine(id: &str) -> Recovers {
    Recovers::Machine(id.into())
}

/// Waits until a vmm here has machine `id`, whatever the state says of it.
async fn runs(bench: &Bench, id: &str) {
    within("a vmm here has it", || holders(&bench.processes, id) == 1).await;
    want(&bench.local, phase_of(id, Phase::Running)).await;
}

/// The recoveries `Recovered` was agreed for, in order: volume and attempt.
fn closed(bench: &Bench) -> Vec<(VolumeName, String)> {
    let decided = bench.local.outlived(|hooks| hooks.decided.clone());
    let closed = decided.into_iter().filter_map(|change| match change {
        Change::Recovered {
            volume, attempt, ..
        } => Some((volume, attempt)),
        _ => None,
    });
    closed.collect()
}

fn on_storage<T>(bench: &Bench, read: impl FnOnce(&mut Here) -> T) -> T {
    read(&mut bench.here.lock().unwrap())
}

/// Every order that would push something of `volume`, or give its places back.
fn wrote_or_gave_back(bench: &Bench, volume: &VolumeName) -> Vec<String> {
    on_storage(bench, |here| {
        let is_it = |of: &&String| of.as_str() == volume.0;
        let mut orders: Vec<String> = Vec::new();
        orders.extend(here.dropped.iter().filter(is_it).map(|_| "drop".into()));
        orders.extend(here.released.iter().filter(is_it).map(|_| "release".into()));
        let let_go = here.let_go.iter().filter(|(of, _)| is_it(&of));
        orders.extend(let_go.map(|_| "let go".into()));
        let disks = here.disks.iter().filter(|(_, of)| is_it(&of));
        orders.extend(disks.map(|(what, _)| (*what).to_owned()));
        orders
    })
}

/// A machine recovered to this worker is not started, nor its disk opened,
/// before the storage server closed the disk and the cluster agreed what it is
/// made of; it says meanwhile what it waits for. Then it starts from the disk
/// as from any other.
#[tokio::test]
async fn a_recovered_machine_starts_once_its_disk_is_closed_and_that_is_agreed() {
    let id = "lost-starts";
    let bench = worker(|local, here| {
        local.change(|state| there(state, id, &["root"])).unwrap();
        here.outlives.closing_slowly.insert(root(id).0);
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-1");
    let closing = [(root(id).0, String::from("try-1"))];
    within("the closing is ordered", || {
        on_storage(&bench, |here| here.outlives.closes == closing)
    })
    .await;
    a_while(&bench).await;
    assert_eq!(holders(&bench.processes, id), 0, "no vmm has the machine");
    assert!(
        on_storage(&bench, |here| here.warmed.is_empty()),
        "its disk is not opened"
    );
    assert!(
        reason(&id.into(), Waits::Recovery)
            .is_some_and(|why| why.contains("closed from what worker-9 left of it")),
        "it says what it waits for: {:?}",
        reason(&id.into(), Waits::Recovery)
    );
    assert_eq!(closed(&bench), []);

    on_storage(&bench, |here| here.outlives.closing_slowly.clear());
    want(&bench.local, phase_of(id, Phase::Running)).await;
    assert_eq!(closed(&bench), [(root(id), String::from("try-1"))]);
    assert!(
        on_storage(&bench, |here| here
            .outlives
            .closes
            .iter()
            .all(|close| *close == closing[0])),
        "for that recovery alone"
    );
    let state = bench.local.state();
    let volume = &state.volumes[&root(id)];
    assert_eq!(volume.frozen, [written(&root(id))], "what was written");
    let old = &state.layers[&written(&root(id))];
    assert!(old.is_whole() && old.segments.iter().all(Placed::is_sealed));
    assert_eq!(on_storage(&bench, |here| here.warmed.clone()), [root(id).0]);
    assert_eq!(reason(&id.into(), Waits::Recovery), None);
    bench.end().await;
}

/// Every disk of a machine is closed before it starts, not only the one it
/// boots from.
#[tokio::test]
async fn a_recovered_machine_waits_for_each_of_its_disks() {
    let id = "lost-two-disks";
    let data = VolumeName::from("lost-two-disks.data");
    let bench = worker(|local, here| {
        local
            .change(|state| there(state, id, &["root", "data"]))
            .unwrap();
        here.outlives.closing_slowly.insert(data.0.clone());
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-1");
    within("the first disk is closed", || {
        closed(&bench) == [(root(id), String::from("try-1"))]
    })
    .await;
    a_while(&bench).await;
    assert_eq!(holders(&bench.processes, id), 0, "one disk is still open");
    on_storage(&bench, |here| here.outlives.closing_slowly.clear());
    want(&bench.local, phase_of(id, Phase::Running)).await;
    assert_eq!(closed(&bench).len(), 2);
    bench.end().await;
}

/// A closing that fails is tried again, and the machine says why it waits. No
/// try to start the machine is counted for it, so that it starts at once when
/// the disk is closed.
#[tokio::test]
async fn a_closing_that_failed_is_tried_again_and_the_machine_says_why() {
    let id = "lost-again";
    let bench = worker(|local, here| {
        local.change(|state| there(state, id, &["root"])).unwrap();
        here.outlives.closings_fail = 3;
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-1");
    within("it says why the closing failed", || {
        reason(&id.into(), Waits::Recovery)
            .is_some_and(|why| why.contains("last failed: ") && why.contains("does not answer"))
    })
    .await;
    assert_eq!(holders(&bench.processes, id), 0);
    want(&bench.local, phase_of(id, Phase::Running)).await;
    assert!(on_storage(&bench, |here| here.outlives.closes.len()) >= 4);
    assert_eq!(closed(&bench).len(), 1);
    assert_eq!(
        reason(&id.into(), Waits::Worker),
        None,
        "its start never failed"
    );
    bench.end().await;
}

/// Recovered once more while its disk is closed for the first recovery: that
/// closing ends for nothing, and only what the second one closed is told.
#[tokio::test]
async fn a_second_recovery_while_the_first_closes_drops_the_first() {
    let id = "lost-twice";
    let bench = worker(|local, here| {
        local.change(|state| there(state, id, &["root"])).unwrap();
        here.outlives.closing_slowly.insert(root(id).0);
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-1");
    within("the first closing is ordered", || {
        on_storage(&bench, |here| here.outlives.closes.len() == 1)
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-2");
    a_while(&bench).await;
    on_storage(&bench, |here| here.outlives.closing_slowly.clear());
    want(&bench.local, phase_of(id, Phase::Running)).await;
    assert_eq!(
        closed(&bench),
        [(root(id), String::from("try-2"))],
        "nothing is told of the first"
    );
    bench.end().await;
}

/// The storage server's program ends in the middle of a closing: it is
/// ordered again of the next one.
#[tokio::test]
async fn a_closing_cut_short_by_the_storage_servers_restart_is_ordered_again() {
    let id = "lost-storage-restarts";
    let bench = worker(|local, here| {
        local.change(|state| there(state, id, &["root"])).unwrap();
        here.outlives.closing_slowly.insert(root(id).0);
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-1");
    within("the closing is ordered", || {
        on_storage(&bench, |here| here.outlives.closes.len() == 1)
    })
    .await;
    restart_storage(&bench.here);
    within("it is ordered again", || {
        on_storage(&bench, |here| here.outlives.closes.len() >= 2)
    })
    .await;
    on_storage(&bench, |here| here.outlives.closing_slowly.clear());
    want(&bench.local, phase_of(id, Phase::Running)).await;
    assert_eq!(closed(&bench), [(root(id), String::from("try-1"))]);
    bench.end().await;
}

/// A disk no machine has is closed all the same, and let go of, so that
/// another worker may open it.
#[tokio::test]
async fn a_closed_disk_without_a_machine_is_let_go_of() {
    let volume = VolumeName::from("lost-alone.data");
    let bench = worker(|local, _| {
        local.change(|state| disk_there(state, &volume)).unwrap();
    })
    .await;
    recover_here(&bench.local, &Recovers::Disk(volume.clone()), "try-1");
    within("it is closed", || {
        closed(&bench) == [(volume.clone(), String::from("try-1"))]
    })
    .await;
    within("nobody has it any more", || {
        bench.local.state().volumes[&volume].held.is_none()
    })
    .await;
    assert!(on_storage(&bench, |here| here.warmed.is_empty()));
    bench.end().await;
}

/// A storage server of a build before cannot close a lost disk: the machine
/// waits and says so, and nothing opens its disk.
#[tokio::test]
async fn a_storage_server_of_a_build_before_leaves_a_recovered_machine_waiting() {
    let id = "lost-old-storage";
    let bench = worker(|local, here| {
        local.change(|state| there(state, id, &["root"])).unwrap();
        here.outlives.knows = false;
    })
    .await;
    recover_here(&bench.local, &machine(id), "try-1");
    a_while(&bench).await;
    assert_eq!(holders(&bench.processes, id), 0);
    assert!(on_storage(&bench, |here| here.warmed.is_empty()
        && here.outlives.closes.is_empty()));
    assert!(reason(&id.into(), Waits::Recovery).is_some());
    bench.end().await;
}

/// Machine `id` made and run by this worker.
async fn runs_here(bench: &Bench, id: &str, address: &str) -> LayerName {
    bench.create(id, address).await;
    want(&bench.local, phase_of(id, Phase::Running)).await;
    let live = bench.local.state().volumes[&root(id)].live.clone();
    live.expect("a live layer")
}

/// The copy of a machine that was recovered elsewhere is ended here, running
/// or paused: its vmm goes at once, its disk is forgotten as it is and never
/// dropped, and nothing is reported of the machine, which is another's.
async fn a_copy_is_ended(id: &str, address: &str, phase: Phase) {
    let bench = worker(|_, _| {}).await;
    let live = runs_here(&bench, id, address).await;
    if phase == Phase::Paused {
        want(
            &bench.local,
            Want::Want {
                machine: id.into(),
                phase: Phase::Paused,
            },
        )
        .await;
        want(&bench.local, phase_of(id, Phase::Paused)).await;
    }
    let before = bench.local.registered().len();
    bench.local.lose(&machine(id), "try-1", &"worker-1".into());
    within("its disk is forgotten", || {
        on_storage(&bench, |here| {
            here.outlives.forgets == [(root(id).0, vec![live.0.clone()])]
        })
    })
    .await;
    assert_eq!(holders(&bench.processes, id), 0, "its vmm is ended before");
    a_while(&bench).await;
    assert_eq!(wrote_or_gave_back(&bench, &root(id)), [""; 0]);
    assert!(
        !lock(&bench.shared.held).0.contains_key(&id.into()),
        "nothing of it is held here"
    );
    let said = bench.local.registered().split_off(before);
    assert!(
        !said.iter().any(|change| matches!(
            change,
            Change::Transition { .. } | Change::Dropped { .. } | Change::GivenBack { .. }
        )),
        "nothing is said of it: {said:?}"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_running_copy_of_a_machine_recovered_elsewhere_is_ended() {
    a_copy_is_ended("lost-running-copy", "10.64.0.3", Phase::Running).await;
}

#[tokio::test]
async fn a_paused_copy_of_a_machine_recovered_elsewhere_is_ended() {
    a_copy_is_ended("lost-paused-copy", "10.64.0.4", Phase::Paused).await;
}

fn writes_no_more(bench: &Bench) -> Vec<Vec<LayerName>> {
    let decided = bench.local.outlived(|hooks| hooks.decided.clone());
    let said = decided.into_iter().filter_map(|change| match change {
        Change::WritesNoMore { layers, .. } => Some(layers),
        _ => None,
    });
    said.collect()
}

/// How often the storage server was asked whether something is on its way.
async fn asked_again(bench: &Bench) {
    let asked = on_storage(bench, |here| here.outlives.asked_quiet.len());
    within("it is asked again", || {
        on_storage(bench, |here| here.outlives.asked_quiet.len()) >= asked + 2
    })
    .await;
}

/// The places of what was recovered from this worker stay its own until its
/// storage server writes nothing of it and has had the same connections to the
/// pool for 60 s. Then it is said, also in a cluster in which something changes
/// all the time, and said again while the cluster keeps them.
#[tokio::test]
async fn that_no_write_is_on_its_way_is_said_only_after_sixty_quiet_seconds() {
    let id = "lost-quiet";
    let bench = worker(|local, here| {
        here.outlives.unchanged_ms = Some(59_999);
        local.outlives(|hooks| hooks.keeps_fences = true);
    })
    .await;
    let live = runs_here(&bench, id, "10.64.0.3").await;
    bench.local.lose(&machine(id), "try-1", &"worker-1".into());
    bench
        .local
        .change(|state| {
            let layer = state.layers.get_mut(&live).unwrap();
            layer.is = LayerIs::Frozen { whole: true };
            state.lost.clear();
        })
        .unwrap();
    asked_again(&bench).await;
    assert_eq!(writes_no_more(&bench), [[]; 0], "not a whole minute yet");
    on_storage(&bench, |here| {
        here.outlives.unchanged_ms = Some(60_000);
        here.outlives.writing = vec![live.0.clone()];
    });
    asked_again(&bench).await;
    assert_eq!(writes_no_more(&bench), [[]; 0], "a write is on its way");
    on_storage(&bench, |here| here.outlives.writing.clear());
    let changing = {
        let local = Arc::clone(&bench.local);
        tokio::spawn(async move {
            for look in 0..u32::MAX {
                let look = format!("change {look}");
                local
                    .change(|state| state.failed.insert("changing".into(), look))
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    within("it is said, and said again", || {
        writes_no_more(&bench) == [[live.clone()], [live.clone()]]
    })
    .await;
    changing.abort();
    bench.local.outlives(|hooks| hooks.fences.clear());
    bench.end().await;
}

/// While the layer is not closed yet, the word would be passed over, and a
/// pool that cannot tell is never taken for a quiet one.
#[tokio::test]
async fn no_word_is_said_of_a_layer_not_closed_nor_by_a_pool_that_cannot_tell() {
    let id = "lost-not-closed";
    let bench = worker(|_, here| here.outlives.unchanged_ms = Some(90_000)).await;
    let live = runs_here(&bench, id, "10.64.0.3").await;
    bench.local.lose(&machine(id), "try-1", &"worker-1".into());
    within("its disk is forgotten", || {
        on_storage(&bench, |here| !here.outlives.forgets.is_empty())
    })
    .await;
    tokio::time::sleep(TICK + Duration::from_secs(1)).await;
    assert_eq!(writes_no_more(&bench), [[]; 0], "it is not closed yet");
    on_storage(&bench, |here| here.outlives.unchanged_ms = None);
    bench
        .local
        .change(|state| {
            let layer = state.layers.get_mut(&live).unwrap();
            layer.is = LayerIs::Frozen { whole: true };
            state.lost.clear();
        })
        .unwrap();
    asked_again(&bench).await;
    assert_eq!(writes_no_more(&bench), [[]; 0], "the pool cannot tell");
    bench.end().await;
}

/// A disk that was lost before anything was written to its live layer gets
/// another one as it is closed. The old one never becomes whole, and is no
/// disk's from then on: the word is said all the same.
#[tokio::test]
async fn that_no_write_is_on_its_way_is_said_of_a_layer_that_was_never_written() {
    let id = "lost-unwritten";
    let bench = worker(|_, here| here.outlives.unchanged_ms = Some(90_000)).await;
    let live = runs_here(&bench, id, "10.64.0.3").await;
    bench.local.lose(&machine(id), "try-1", &"worker-1".into());
    bench.local.change(|state| state.lost.clear()).unwrap();
    within("its disk is forgotten", || {
        on_storage(&bench, |here| !here.outlives.forgets.is_empty())
    })
    .await;
    tokio::time::sleep(TICK + Duration::from_secs(1)).await;
    assert_eq!(writes_no_more(&bench), [[]; 0], "the disk still has it");
    bench
        .local
        .change(|state| {
            let volume = state.volumes.get_mut(&root(id)).unwrap();
            volume.live = Some("lost-unwritten.root.next".into());
        })
        .unwrap();
    within("it is said", || writes_no_more(&bench) == [[live.clone()]]).await;
    bench.end().await;
}

/// A machine that came back to this worker after it was recovered from it, and
/// whose old layer this worker has forgotten but may still write to, runs like
/// any other, and its stop lets go of its disk like any other.
#[tokio::test]
async fn a_fence_that_owes_nothing_changes_nothing_for_the_machine() {
    let id = "lost-came-back";
    let old = LayerName::from("lost-came-back.root.before");
    let bench = worker(|local, here| {
        local.outlives(|hooks| hooks.fences = vec![(old.clone(), root(id))]);
        here.outlives
            .forgot
            .insert(root(id).0, BTreeSet::from([old.0.clone()]));
    })
    .await;
    runs_here(&bench, id, "10.64.0.3").await;
    want(
        &bench.local,
        Want::Want {
            machine: id.into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of(id, Phase::Stopped)).await;
    within("its disk is let go of", || {
        !wrote_or_gave_back(&bench, &root(id)).is_empty()
    })
    .await;
    assert_eq!(on_storage(&bench, |here| here.outlives.forgets.len()), 0);
    bench.end().await;
}

/// The storage server has only what was here before a power cut of `id`'s
/// disk, and does not serve it.
async fn cut(id: &str, cut: bool, protection: Option<Protection>) -> Bench {
    worker(|local, here| {
        local
            .change(|state| {
                there(state, id, &["root"]);
                state.machines.get_mut(&id.into()).unwrap().on = Some(HERE.into());
                let volume = state.volumes.get_mut(&root(id)).unwrap();
                (volume.held, volume.open) = (Some(HERE.into()), Some(HERE.into()));
                let layer = state.layers.get_mut(&written(&root(id))).unwrap();
                for placed in &mut layer.segments {
                    placed.by = HERE.into();
                }
                state
                    .protection
                    .extend(protection.map(|protection| (id.into(), protection)));
            })
            .unwrap();
        here.behind.insert(root(id).0, written(&root(id)).0);
        if cut {
            here.outlives.cut.insert(root(id).0);
        }
    })
    .await
}

/// A disk that lacks what was answered before a power cut is recovered from
/// this worker to itself, whatever the machine's level: what is here of it is
/// forgotten, it is closed from the pool, and the machine starts from that.
#[tokio::test]
async fn a_disk_cut_by_a_power_cut_is_recovered_from_the_pool_and_its_machine_starts() {
    let id = "lost-cut";
    let bench = cut(id, true, None).await;
    runs(&bench, id).await;
    let recovered = bench.local.outlived(|hooks| hooks.recovered.clone());
    assert_eq!(recovered.len(), 1, "recovered once: {recovered:?}");
    assert_eq!(recovered[0].0, machine(id));
    assert_eq!(
        on_storage(&bench, |here| here.outlives.forgets.clone()),
        [(root(id).0, vec![written(&root(id)).0])],
        "what was here is forgotten first"
    );
    assert_eq!(closed(&bench), [(root(id), recovered[0].1.clone())]);
    assert_eq!(on_storage(&bench, |here| here.warmed.clone()), [root(id).0]);
    bench.end().await;
}

/// One whose store is gone altogether is recovered so only when every flush of
/// its disks waited for the pool: of any other, the only copy may be the one
/// that is gone.
#[tokio::test]
async fn a_disk_whose_store_is_gone_is_recovered_only_for_a_protected_machine() {
    let safe = Protection {
        wish: 1,
        safe: true,
        restart: false,
        continues: false,
    };
    let id = "lost-store-safe";
    let bench = cut(id, false, Some(safe)).await;
    runs(&bench, id).await;
    assert_eq!(bench.local.outlived(|hooks| hooks.recovered.len()), 1);
    bench.end().await;

    let wished = Protection {
        wish: 1,
        safe: false,
        restart: false,
        continues: false,
    };
    for (id, protection) in [
        ("lost-store-plain", None),
        ("lost-store-wished", Some(wished)),
    ] {
        let bench = cut(id, false, protection).await;
        a_while(&bench).await;
        assert_eq!(bench.local.outlived(|hooks| hooks.recovered.len()), 0);
        assert_eq!(on_storage(&bench, |here| here.outlives.forgets.len()), 0);
        assert_eq!(holders(&bench.processes, id), 0);
        bench.end().await;
    }
}

/// A recovery from this worker to itself that the cluster refuses is tried
/// again, and the machine says why; nothing here is touched before.
#[tokio::test]
async fn a_refused_recovery_is_tried_again_and_the_machine_says_why() {
    let id = "lost-refused";
    let bench = cut(id, true, None).await;
    bench
        .local
        .outlives(|hooks| hooks.refuses = Some("the cluster is not at these rules".into()));
    within("it says why", || {
        reason(&id.into(), Waits::Recovery).is_some_and(|why| why.contains("not at these rules"))
    })
    .await;
    within("it is asked again", || {
        bench.local.outlived(|hooks| hooks.recovered.len()) >= 3
    })
    .await;
    assert_eq!(on_storage(&bench, |here| here.outlives.forgets.len()), 0);
    let attempts = bench.local.outlived(|hooks| {
        let attempts = hooks.recovered.iter().map(|(_, attempt)| attempt.clone());
        attempts.collect::<BTreeSet<_>>().len()
    });
    assert!(attempts >= 3, "each has a name of its own");
    bench.local.outlives(|hooks| hooks.refuses = None);
    runs(&bench, id).await;
    bench.end().await;
}

/// Until this worker's view has a report of this run, and has it as a member,
/// it starts nothing, orders nothing of its storage server and says nothing of
/// its machines: what the view has may be long past.
#[tokio::test]
async fn nothing_starts_before_the_view_is_current() {
    for left_out in [false, true] {
        let id = match left_out {
            true => "lost-gate-member",
            false => "lost-gate-view",
        };
        let bench = worker(|local, _| {
            local.outlives(|hooks| (hooks.lagging, hooks.left_out) = (!left_out, left_out));
            local
                .change(|state| {
                    there(state, id, &["root"]);
                    state.machines.get_mut(&id.into()).unwrap().on = Some(HERE.into());
                    let volume = state.volumes.get_mut(&root(id)).unwrap();
                    (volume.held, volume.open) = (Some(HERE.into()), Some(HERE.into()));
                })
                .unwrap();
        })
        .await;
        a_while(&bench).await;
        assert_eq!(holders(&bench.processes, id), 0, "no vmm is given it");
        assert!(on_storage(&bench, |here| here.warmed.is_empty()));
        assert_eq!(wrote_or_gave_back(&bench, &root(id)), [""; 0]);
        assert!(
            bench.local.outlived(|hooks| hooks.first_words) > 0,
            "it asks for its first word to be agreed"
        );
        let said = bench.local.registered();
        assert!(
            !said
                .iter()
                .any(|change| matches!(change, Change::Transition { .. })),
            "{said:?}"
        );
        bench
            .local
            .outlives(|hooks| (hooks.lagging, hooks.left_out) = (false, false));
        runs(&bench, id).await;
        bench.end().await;
    }
}

fn flushes_said(bench: &Bench) -> Vec<u64> {
    let registered = bench.local.registered();
    let said = registered.into_iter().filter_map(|change| match change {
        Change::FlushesWait { wish, .. } => Some(wish),
        _ => None,
    });
    said.collect()
}

fn protect(bench: &Bench, id: &str, wish: Option<u64>) {
    bench
        .local
        .change(|state| {
            state.protection.remove(&id.into());
            let protection = wish.map(|wish| Protection {
                wish,
                safe: false,
                restart: false,
                continues: false,
            });
            state
                .protection
                .extend(protection.map(|protection| (id.into(), protection)));
        })
        .unwrap();
}

/// A machine protected while it runs is said to have its flushes wait for the
/// pool only once the storage server has answered so, on the link open now; a
/// new wish is ordered and said anew, and its end is ordered too.
#[tokio::test]
async fn the_flushes_of_a_protected_machine_are_said_to_wait_once_the_storage_server_says_so() {
    let id = "lost-flushes";
    let bench = worker(|_, here| here.outlives.flushes_unanswered = true).await;
    runs_here(&bench, id, "10.64.0.3").await;
    protect(&bench, id, Some(1));
    let ordered = |wait: bool| (root(id).0, wait);
    within("it is ordered", || {
        on_storage(&bench, |here| {
            here.outlives.flushes.last() == Some(&ordered(true))
        })
    })
    .await;
    a_while(&bench).await;
    assert_eq!(flushes_said(&bench), [0; 0], "it has not answered");
    on_storage(&bench, |here| {
        here.outlives.flushes_unanswered = false;
        here.outlives.flushes.clear();
    });
    restart_storage(&bench.here);
    within("it is safe", || {
        bench.local.state().protection[&id.into()].safe
    })
    .await;
    assert_eq!(flushes_said(&bench), [1]);
    assert_eq!(
        on_storage(&bench, |here| here.outlives.flushes.clone()),
        [ordered(true)],
        "ordered of the storage server that is there now"
    );
    protect(&bench, id, Some(2));
    within("the new wish is said", || flushes_said(&bench) == [1, 2]).await;
    protect(&bench, id, None);
    within("they wait no more", || {
        on_storage(&bench, |here| {
            here.outlives.flushes.last() == Some(&ordered(false))
        })
    })
    .await;
    a_while(&bench).await;
    assert_eq!(flushes_said(&bench), [1, 2]);
    bench.end().await;
}
