//! A worker whose kernel was started again, and one a volume was recovered
//! from: what of its own it opens, pushes, tells and lets go of.

use super::*;
use virtax_storage::identity::Identity;

pub(super) fn name(volume: &str) -> VolumeName {
    VolumeName::from(volume)
}

pub(super) fn layer(layer: &str) -> LayerName {
    LayerName::from(layer)
}

pub(super) fn disk_layer(name: &str) -> AnyLayer {
    AnyLayer::Disk(layer(name))
}

impl Record {
    pub(super) fn change(&self, volume: &str, change: impl FnOnce(&mut Volume)) {
        let mut state = self.state.lock().expect("record");
        change(state.volumes.get_mut(&name(volume)).expect("the volume"));
    }

    /// Takes what was told frozen of `volume` as agreed: its new live layers go
    /// on top of its chain.
    pub(super) fn agree(&self, volume: &str) {
        for told in self.told() {
            if let Told::Frozen {
                volume: of, live, ..
            } = told
                && of == name(volume)
            {
                self.change(volume, |volume| {
                    if volume.chain.live.as_ref() != Some(&live)
                        && !volume.chain.frozen.contains(&live)
                    {
                        volume.chain.frozen.extend(volume.chain.live.replace(live));
                    }
                });
            }
        }
    }

    pub(super) fn live(&self, volume: &str) -> String {
        let state = self.state.lock().expect("record");
        let live = &state.volumes[&name(volume)].chain.live;
        live.as_ref().expect("a live layer").to_string()
    }

    fn told_since(&self, from: usize) -> Vec<Told> {
        self.told().split_off(from)
    }

    fn forgot(&self, volume: &str) -> Vec<Vec<LayerName>> {
        self.told()
            .into_iter()
            .filter_map(|told| match told {
                Told::ForgotLost { volume: of, layers } if of == name(volume) => Some(layers),
                _ => None,
            })
            .collect()
    }
}

/// worker-0's engine as its server starts it under the kernel's boot `boot`,
/// on a store it knows.
pub(super) fn started(
    place: &Place,
    pool: Arc<dyn PoolIo>,
    boot: &str,
) -> (Arc<Engine>, Arc<Identity>) {
    let local = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&local).expect("the store's directory");
    let (identity, _) = Identity::open(&local).expect("the store");
    identity.known(&identity.id()).expect("known");
    let identity = Arc::new(identity);
    let engine = place.worker_on("worker-0", pool);
    engine.keep_identity(Arc::clone(&identity));
    if identity.cut(Some(boot)) {
        engine.mark_cut().expect("marked");
    }
    identity.booted(Some(boot)).expect("noted");
    (engine, identity)
}

fn layers_here(place: &Place) -> std::path::PathBuf {
    place.dir.path().join("worker-0/layers")
}

/// Marks `layer` here as a level disk's: nothing of it is synced here, and
/// the pool has every write a flush was answered for.
pub(super) fn level(place: &Place, layer: &str) {
    std::fs::write(layers_here(place).join(layer).join("unsynced"), b"").expect("marked");
}

/// Everything in `layer`'s directory of worker-0's store but what marks it.
fn kept_here(place: &Place, layer: &str) -> Vec<(String, u64)> {
    let mut files: Vec<(String, u64)> = std::fs::read_dir(layers_here(place).join(layer))
        .into_iter()
        .flatten()
        .map(|entry| entry.expect("an entry"))
        .map(|entry| {
            let len = entry.metadata().expect("its size").len();
            (entry.file_name().to_string_lossy().into_owned(), len)
        })
        .filter(|(file, _)| file != "before" && file != "unsynced")
        .collect();
    files.sort();
    files
}

/// Has the local log of `layer` lose what it has from `from` on, as a file
/// not synced reads after a power cut: as zeroes.
pub(super) fn lose_from(place: &Place, layer: &str, from: u64) {
    use std::os::unix::fs::FileExt;
    let mut lost = 0;
    for (file, len) in kept_here(place, layer) {
        let Ok(ordinal) = file.parse::<u64>() else {
            continue;
        };
        let begins = ordinal * place.segment;
        let at = from.saturating_sub(begins);
        if at < len {
            std::fs::OpenOptions::new()
                .write(true)
                .open(layers_here(place).join(layer).join(file))
                .expect("a segment")
                .write_all_at(&vec![0; (len - at) as usize], at)
                .expect("zeroed");
            lost += 1;
        }
    }
    assert!(lost > 0, "{layer} has nothing here from {from} on");
}

/// Has `layer`'s record here hold `left`, or be gone.
fn damage_record(place: &Place, layer: &str, left: Option<&[u8]>) {
    let record = layers_here(place).join(layer).join("layer");
    match left {
        Some(left) => std::fs::write(record, left).expect("damaged"),
        None => std::fs::remove_file(record).expect("gone"),
    }
}

pub(super) fn is_behind(opened: Result<Arc<Disk>, EngineError>, live: &str) {
    match opened {
        Err(EngineError::Behind { layer, .. }) => assert_eq!(layer, LayerName::from(live)),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("opened from a log of before the kernel's start"),
    }
}

pub(super) fn is_lost<T>(ended: Result<T, EngineError>) {
    match ended {
        Err(EngineError::Lost(_)) => {}
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("a volume recovered from this worker is not refused"),
    }
}

pub(super) fn until(what: &str, mut is: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(20);
    while !is() {
        assert!(Instant::now() < until, "{what}");
        thread::sleep(Duration::from_millis(5));
    }
}

/// `v` on worker-0, part of its live layer `v-0` in the pool and part only in
/// the local log, its server ended; the boot was "one".
fn left_with_a_log(place: &Place, is_level: bool) -> Model {
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let (engine, _) = started(place, Arc::clone(&gated) as Arc<dyn PoolIo>, "one");
    let disk = engine.warm(&name("v")).expect("warm");
    if is_level {
        level(place, "v-0");
    }
    scribble(&mut model, &disk, 5, 60);
    settle(&engine);
    gated.hold();
    scribble(&mut model, &disk, 6, 10);
    drop(disk);
    gated.fail();
    let _ = engine.stop();
    model
}

/// What was told since `from`, but how full the disk is.
fn told_of_disks(place: &Place, from: usize) -> Vec<Told> {
    let mut told = place.record.told_since(from);
    told.retain(|told| !matches!(told, Told::Disk(_)));
    told
}

fn is_told_cut(told: &[Told], of: &str) {
    assert!(
        !told.is_empty()
            && told.iter().all(
                |told| matches!(told, Told::Behind { live, cut: true, .. } if *live == layer(of))
            ),
        "{told:?}"
    );
}

#[test]
fn a_level_disk_is_not_opened_from_a_log_of_before_the_kernels_start_and_nothing_is_pushed() {
    let place = Place::small();
    left_with_a_log(&place, true);
    let (pool, places) = (
        place.pool_snapshot(),
        place.record.places_of(&disk_layer("v-0")),
    );
    let here = kept_here(&place, "v-0");
    assert!(!places.is_empty() && !here.is_empty());
    let told = place.record.told().len();
    // Its server started again in the same boot does not make it whole.
    for _ in 0..2 {
        let (engine, _) = started(&place, place.base(), "two");
        is_behind(engine.warm(&name("v")), "v-0");
        is_behind(engine.warm(&name("v")), "v-0");
        thread::sleep(Duration::from_millis(300));
        let _ = engine.stop();
    }
    assert_eq!(kept_here(&place, "v-0"), here, "the log stays as it was");
    assert!(
        place.pool_snapshot() == pool,
        "nothing is written to the pool"
    );
    assert_eq!(place.record.places_of(&disk_layer("v-0")), places);
    is_told_cut(&told_of_disks(&place, told), "v-0");
}

/// The record of the layer is damaged as well, or gone: whether it was written
/// here cannot be said, so it is taken for one that was.
#[test]
fn a_level_disk_whose_layer_s_record_is_damaged_is_refused_after_a_cut_too() {
    for left in [None, Some(b"half".as_slice())] {
        let place = Place::small();
        left_with_a_log(&place, true);
        damage_record(&place, "v-0", left);
        let told = place.record.told().len();
        let (engine, _) = started(&place, place.base(), "two");
        is_behind(engine.warm(&name("v")), "v-0");
        is_told_cut(&told_of_disks(&place, told), "v-0");
    }
}

/// Its server started again and not the kernel: what was not synced is still
/// there, and the log goes on.
#[test]
fn a_level_disk_goes_on_in_its_log_after_only_the_server_was_started_again() {
    let place = Place::small();
    let mut model = left_with_a_log(&place, true);
    let told = place.record.told().len();
    let (engine, _) = started(&place, place.base(), "one");
    let disk = engine.warm(&name("v")).expect("warm");
    model.check(&disk);
    scribble(&mut model, &disk, 7, 20);
    settle(&engine);
    model.check(&disk);
    let told = place.record.told_since(told);
    assert!(
        !told.iter().any(|told| matches!(told, Told::Frozen { .. })),
        "{told:?}"
    );
    assert!(!layers_here(&place).join("v-0/before").exists());
}

/// A frozen layer that a cut left unfinished refuses the disk as its live
/// layer would, though the live layer has no place yet.
#[test]
fn a_level_disk_with_an_unfinished_frozen_layer_of_before_the_start_is_refused() {
    let place = Place::small();
    left_with_a_log(&place, true);
    place
        .record
        .put("v", 32 * MIB, &["v-0"], Some("v-1"), Some("worker-0"));
    let told = place.record.told().len();
    let (engine, _) = started(&place, place.base(), "two");
    is_behind(engine.warm(&name("v")), "v-1");
    is_told_cut(&told_of_disks(&place, told), "v-1");
}

/// `v` on worker-0, a level disk or not, whose live layer `v-0` was written
/// and no place of it was ever granted, frozen to `v-1` if `frozen`; the boot
/// was "one".
fn left_with_a_log_the_pool_has_nothing_of(place: &Place, is_level: bool, frozen: bool) -> Model {
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    place.record.state.lock().expect("record").kept = usize::MAX;
    let mut model = Model::new(size);
    let (engine, _) = started(place, place.base(), "one");
    // A look at a pool that grants nothing would have the write wait.
    engine.hold_looks(true);
    let disk = engine.warm(&name("v")).expect("warm");
    if is_level {
        level(place, "v-0");
    }
    model.write(&disk, 0, &pattern(3, 64 * 1024));
    drop(disk);
    let _ = engine.stop();
    place.record.state.lock().expect("record").kept = 0;
    assert!(place.record.places_of(&disk_layer("v-0")).is_empty());
    if frozen {
        place
            .record
            .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    }
    model
}

/// No flush of what was written was answered: the live layer begins anew,
/// under its own name, and goes on after the next start of the server.
#[test]
fn a_level_disks_live_layer_with_no_place_begins_anew_after_a_cut() {
    let place = Place::small();
    left_with_a_log_the_pool_has_nothing_of(&place, true, false);
    let told = place.record.told().len();
    let mut model = Model::new(32 * MIB);
    {
        let (engine, _) = started(&place, place.base(), "two");
        let disk = engine.warm(&name("v")).expect("warm");
        model.check(&disk);
        assert!(!layers_here(&place).join("v-0/before").exists());
        level(&place, "v-0");
        scribble(&mut model, &disk, 7, 20);
        settle(&engine);
        drop(disk);
        let _ = engine.stop();
    }
    let (engine, _) = started(&place, place.base(), "two");
    model.check(&engine.warm(&name("v")).expect("warm"));
    let told = place.record.told_since(told);
    assert!(
        !told
            .iter()
            .any(|told| matches!(told, Told::Frozen { .. } | Told::Behind { .. })),
        "{told:?}"
    );
}

/// A frozen layer of a level disk with no place is not read from here: none of
/// it was synced, so any part of it may be gone, and what was written over it
/// would stand on that. The volume is recovered without it, also when that
/// part is a file that is shorter than it was.
#[test]
fn a_level_disk_with_a_frozen_layer_with_no_place_is_refused_after_a_cut() {
    let place = Place::small();
    left_with_a_log_the_pool_has_nothing_of(&place, true, true);
    let log = std::fs::File::options()
        .write(true)
        .open(layers_here(&place).join("v-0/0"))
        .expect("its log here");
    log.set_len(4096 + 100).expect("cut short");
    let told = place.record.told().len();
    let (engine, _) = started(&place, place.base(), "two");
    is_behind(engine.warm(&name("v")), "v-1");
    is_told_cut(&told_of_disks(&place, told), "v-1");
    assert!(place.record.places_of(&disk_layer("v-0")).is_empty());
}

/// `v` on worker-0, not a level disk, all of its live layer `v-0` in the
/// pool; its local log lost the last writes. Answers the disk as the local
/// log has it.
fn left_with_a_log_shorter_than_the_pools(place: &Place) -> Model {
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let (engine, _) = started(place, place.base(), "one");
    let disk = engine.warm(&name("v")).expect("warm");
    model.write(&disk, 0, &pattern(3, (6 * MIB) as usize));
    settle(&engine);
    model.write(&disk, 0, &pattern(4, 64 * 1024));
    settle(&engine);
    let had = stats(&engine, "v-0");
    // Too little for another checkpoint, before which the log is synced.
    disk.write(MIB, &pattern(5, 64 * 1024)).expect("a write");
    disk.write(2 * MIB, &pattern(6, 64 * 1024))
        .expect("a write");
    settle(&engine);
    let has = stats(&engine, "v-0");
    assert_eq!(has.pushed, has.end);
    assert!(has.end > had.end && has.checkpoint == had.checkpoint);
    assert_eq!(has.end / place.segment, had.end / place.segment);
    drop(disk);
    let _ = engine.stop();
    lose_from(place, "v-0", had.end);
    model
}

/// A disk that is not level opens from its local log after a cut, as before
/// this build. The pool has more of that log. Were it gone on with, the pool
/// would have two logs in one, and whoever reads it would find none of what
/// is written from here on: a new live layer takes it.
#[test]
fn an_old_log_does_not_go_on_after_a_cut_and_the_pool_has_what_is_written_since() {
    let place = Place::small();
    let mut model = left_with_a_log_shorter_than_the_pools(&place);
    let told = place.record.told().len();
    {
        let (engine, _) = started(&place, place.base(), "two");
        let disk = engine.warm(&name("v")).expect("warm");
        model.check(&disk);
        let first = told_of_disks(&place, told);
        assert!(
            matches!(&first[0], Told::Frozen { live, .. } if *live != layer("v-0")),
            "told before the disk is open: {first:?}"
        );
        scribble(&mut model, &disk, 7, 20);
        settle(&engine);
        model.check(&disk);
        drop(disk);
        let _ = engine.stop();
    }
    place.record.agree("v");
    assert_ne!(place.record.live("v"), "v-0");
    // Its server started again in the same boot goes on in the new one.
    let told = place.record.told().len();
    {
        let (engine, _) = started(&place, place.base(), "two");
        model.check(&engine.warm(&name("v")).expect("warm"));
        let _ = engine.stop();
    }
    let told = place.record.told_since(told);
    assert!(
        !told.iter().any(|told| matches!(told, Told::Frozen { .. })),
        "{told:?}"
    );
    // Another worker, from the pool alone.
    place.record.change("v", |volume| volume.open = None);
    let other = place.worker("worker-1");
    model.check(&other.warm(&name("v")).expect("warm"));
}

/// Nothing written since a cut is in the pool before the old log is whole
/// there: the pool has more of that log than this disk had, and whoever closed
/// the volume elsewhere in between would put the one on top of the other. So
/// for a layer frozen since, and after the server is started again.
#[test]
fn what_is_written_since_a_cut_goes_into_the_pool_only_once_the_old_log_is_whole_there() {
    let place = Place::small();
    let mut model = left_with_a_log_shorter_than_the_pools(&place);
    let since = || {
        let chain = place.record.state.lock().expect("record").volumes[&name("v")]
            .chain
            .clone();
        let mut layers = chain.frozen;
        layers.extend(chain.live);
        assert_eq!(layers.remove(0), layer("v-0"));
        layers
    };
    for start in 0..3 {
        let gated = Arc::new(WritesHeld::new(place.base()));
        let (engine, _) = started(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, "two");
        let disk = engine.warm(&name("v")).expect("warm");
        place.record.agree("v");
        if start == 1 {
            engine.freeze(&name("v"), layer("v-9")).expect("freeze");
            place.record.agree("v");
        }
        scribble(&mut model, &disk, 7 + start, 10);
        until("the old log's map is on its way", || gated.holds() > 0);
        thread::sleep(Duration::from_millis(300));
        assert_eq!(since().len(), if start == 0 { 1 } else { 2 });
        for layer in since() {
            let places = place.record.places_of(&AnyLayer::Disk(layer.clone()));
            assert!(places.is_empty(), "start {start}, {layer}: {places:?}");
        }
        assert!(!place.record.whole(&disk_layer("v-0")));
        if start == 2 {
            gated.let_go();
            settle(&engine);
            assert!(place.record.whole(&disk_layer("v-0")));
            model.check(&disk);
        }
        drop(disk);
        gated.fail();
        let _ = engine.stop();
    }
    place.record.change("v", |volume| volume.open = None);
    model.check(&place.worker("worker-1").warm(&name("v")).expect("warm"));
}

/// A second cut before the first one's frozen layer is whole: it is read
/// back from the same log, and nothing is lost under what was written since.
#[test]
fn a_second_cut_before_the_old_log_is_whole_reads_the_same_log_back() {
    let place = Place::small();
    let mut model = left_with_a_log_shorter_than_the_pools(&place);
    let gated = Arc::new(WritesHeld::new(place.base()));
    {
        let (engine, _) = started(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, "two");
        let disk = engine.warm(&name("v")).expect("warm");
        scribble(&mut model, &disk, 7, 5);
        drop(disk);
        gated.fail();
        let _ = engine.stop();
    }
    assert!(!place.record.whole(&disk_layer("v-0")));
    place.record.agree("v");
    let (engine, _) = started(&place, place.base(), "three");
    let disk = engine.warm(&name("v")).expect("warm");
    model.check(&disk);
    scribble(&mut model, &disk, 8, 20);
    settle(&engine);
    place.record.agree("v");
    drop(disk);
    let _ = engine.stop();
    place.record.change("v", |volume| volume.open = None);
    model.check(&place.worker("worker-1").warm(&name("v")).expect("warm"));
}

/// A live layer nothing was written to goes on: a disk of an idle machine
/// gets no layer more at each start of the kernel.
#[test]
fn a_live_layer_never_written_goes_on_after_a_cut() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    {
        let (engine, _) = started(&place, place.base(), "one");
        let disk = engine.warm(&name("v")).expect("warm");
        scribble(&mut model, &disk, 5, 60);
        engine.freeze(&name("v"), layer("v-1")).expect("freeze");
        settle(&engine);
        drop(disk);
        let _ = engine.stop();
    }
    place.record.agree("v");
    let told = place.record.told().len();
    for boot in ["two", "three"] {
        let (engine, _) = started(&place, place.base(), boot);
        let disk = engine.warm(&name("v")).expect("warm");
        model.check(&disk);
        assert!(!layers_here(&place).join("v-1/before").exists());
        drop(disk);
        let _ = engine.stop();
    }
    let told = place.record.told_since(told);
    assert!(
        !told.iter().any(|told| matches!(told, Told::Frozen { .. })),
        "{told:?}"
    );
}

/// The same for a machine on its way here: held until it runs here, and then
/// gone on with over the old log.
#[test]
fn a_disk_held_for_a_machine_on_its_way_does_not_go_on_in_an_old_log_either() {
    let place = Place::small();
    let mut model = left_with_a_log_shorter_than_the_pools(&place);
    let told = place.record.told().len();
    let (engine, _) = started(&place, place.base(), "two");
    let disk = engine.warm_until_resumed(&name("v")).expect("warm");
    assert!(disk.held());
    model.check(&disk);
    assert_eq!(
        told_of_disks(&place, told),
        [],
        "nothing before it runs here"
    );
    engine.resume(&name("v")).expect("resumed");
    scribble(&mut model, &disk, 7, 20);
    settle(&engine);
    model.check(&disk);
    drop(disk);
    let _ = engine.stop();
    place.record.agree("v");
    assert_ne!(place.record.live("v"), "v-0");
    place.record.change("v", |volume| volume.open = None);
    model.check(&place.worker("worker-1").warm(&name("v")).expect("warm"));
}

/// A stop after a cut of a machine whose disk is not level: its log is made
/// whole from here, the new live layer told before the disk is told dropped.
#[test]
fn a_disk_that_is_not_level_is_dropped_whole_for_a_stop_after_a_cut() {
    let place = Place::small();
    let model = left_with_a_log(&place, false);
    let told = place.record.told().len();
    let (engine, _) = started(&place, place.base(), "two");
    engine
        .drop_volume_for(&name("v"), DropFor::Stop)
        .expect("dropped");
    assert!(place.record.whole(&disk_layer("v-0")));
    let told: Vec<Told> = place
        .record
        .told_since(told)
        .into_iter()
        .filter(|told| matches!(told, Told::Frozen { .. } | Told::Dropped(_)))
        .collect();
    assert!(
        matches!(&told[..], [Told::Frozen { .. }, Told::Dropped(_)]),
        "{told:?}"
    );
    place.record.agree("v");
    place.record.change("v", |volume| volume.open = None);
    model.check(&place.worker("worker-1").warm(&name("v")).expect("warm"));
}

/// After a cut the pool has a segment of the log that is not here at all, or
/// the layer's record here cannot be read: the log is read from the pool, as
/// before this build, and ends there just so.
#[test]
fn an_old_log_read_from_the_pool_after_a_cut_does_not_go_on_either() {
    for damaged in [false, true] {
        let place = Place::small();
        let mut model = left_with_a_log(&place, false);
        settle_and_stop(&place, &mut model);
        if damaged {
            damage_record(&place, "v-0", Some(b"half"));
        } else {
            let last = kept_here(&place, "v-0")
                .iter()
                .filter_map(|(file, _)| file.parse::<u32>().ok())
                .max()
                .expect("a segment");
            std::fs::remove_file(layers_here(&place).join("v-0").join(last.to_string()))
                .expect("gone");
        }
        {
            let (engine, _) = started(&place, place.base(), "two");
            let disk = engine.warm(&name("v")).expect("warm");
            model.check(&disk);
            scribble(&mut model, &disk, 7, 20);
            settle(&engine);
            model.check(&disk);
            drop(disk);
            let _ = engine.stop();
        }
        place.record.agree("v");
        assert_ne!(place.record.live("v"), "v-0", "damaged: {damaged}");
        place.record.change("v", |volume| volume.open = None);
        model.check(&place.worker("worker-1").warm(&name("v")).expect("warm"));
    }
}

/// Opens `v` in the boot it was written in, has the pool take all of it, and
/// ends its server.
fn settle_and_stop(place: &Place, model: &mut Model) {
    let (engine, _) = started(place, place.base(), "one");
    let disk = engine.warm(&name("v")).expect("warm");
    scribble(model, &disk, 9, 40);
    settle(&engine);
    drop(disk);
    let _ = engine.stop();
}

/// The end of the last segment of a layer written here, never synced, reads
/// as zeroes after a cut: a layer the pool has all of is read from there.
fn a_whole_layer_whose_copy_here_lost_its_end(is_level: bool) -> (Place, Model) {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    {
        let (engine, _) = started(&place, place.base(), "one");
        let disk = engine.warm(&name("v")).expect("warm");
        if is_level {
            level(&place, "v-0");
        }
        scribble(&mut model, &disk, 5, 60);
        engine.freeze(&name("v"), layer("v-1")).expect("freeze");
        settle(&engine);
        drop(disk);
        let _ = engine.stop();
    }
    place.record.agree("v");
    lose_from(&place, "v-0", place.segment / 2);
    (place, model)
}

#[test]
fn a_layer_the_pool_has_all_of_is_read_from_there_after_a_cut_of_a_level_disk_or_not() {
    for is_level in [true, false] {
        let (place, model) = a_whole_layer_whose_copy_here_lost_its_end(is_level);
        let marked = || layers_here(&place).join("v-0/before").exists();
        for (boot, marks) in [("two", true), ("three", false)] {
            let (engine, _) = started(&place, place.base(), boot);
            // What is here since the first is only a copy, each part synced
            // before it was recorded.
            assert_eq!(marked(), marks, "{boot}");
            model.check(&engine.warm(&name("v")).expect("warm"));
            assert!(!marked());
            let _ = engine.stop();
            assert!(layers_here(&place).join("v-0/have").exists());
        }
    }
}

/// What the test above holds: without a cut seen, the copy here is read.
#[test]
#[should_panic(expected = "differs from the model")]
fn the_copy_here_of_a_whole_layer_is_read_when_no_cut_is_seen() {
    let (place, model) = a_whole_layer_whose_copy_here_lost_its_end(false);
    let (engine, _) = started(&place, place.base(), "one");
    model.check(&engine.warm(&name("v")).expect("warm"));
}

#[test]
fn a_drop_after_a_cut_is_refused_for_a_stop_and_told_dropped_for_a_removal_with_nothing_pushed() {
    let place = Place::small();
    left_with_a_log(&place, true);
    let pool = place.pool_snapshot();
    let (engine, _) = started(&place, place.base(), "two");
    let told = place.record.told().len();
    assert!(matches!(
        engine.drop_volume_for(&name("v"), DropFor::Stop),
        Err(EngineError::Behind { .. })
    ));
    assert!(!told_dropped(&place, &name("v")));
    engine
        .drop_volume_for(&name("v"), DropFor::Removal)
        .expect("dropped");
    assert!(told_dropped(&place, &name("v")));
    thread::sleep(Duration::from_millis(300));
    assert!(
        place.pool_snapshot() == pool,
        "nothing is written to the pool"
    );
    let told = place.record.told_since(told);
    assert!(
        told.iter()
            .all(|told| matches!(told, Told::Behind { .. } | Told::Dropped(_))),
        "{told:?}"
    );
}

/// The cut came as the server froze the layer and wrote its last map, and the
/// cluster heard neither: only the map's first block is looked at to know who
/// froze it, and what follows may not be there. A stop is refused as well.
#[test]
fn a_level_disk_frozen_as_the_power_went_is_not_told_dropped_for_a_stop() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    {
        let (engine, _) = started(&place, place.base(), "one");
        let disk = engine.warm(&name("v")).expect("warm");
        level(&place, "v-0");
        scribble(&mut Model::new(size), &disk, 5, 60);
        engine.freeze(&name("v"), layer("v-1")).expect("freeze");
        settle(&engine);
        drop(disk);
        let _ = engine.stop();
    }
    assert!(place.record.whole(&disk_layer("v-0")));
    for segment in &mut place.record.state.lock().expect("record").segments {
        if segment.layer() == Some(&disk_layer("v-0")) {
            segment.usage = Use::Held {
                by: NodeName::from("worker-0"),
                layer: disk_layer("v-0"),
            };
        }
    }
    let told = place.record.told().len();
    let (engine, _) = started(&place, place.base(), "two");
    assert!(matches!(
        engine.drop_volume_for(&name("v"), DropFor::Stop),
        Err(EngineError::Behind { .. })
    ));
    is_behind(engine.warm(&name("v")), "v-0");
    is_told_cut(&told_of_disks(&place, told), "v-0");
}

/// `v` open on worker-0 with writes of its live layer `v-0` held by the pool,
/// and places of it.
fn with_writes_on_their_way() -> (
    Place,
    Arc<Engine>,
    Arc<Identity>,
    Arc<WritesHeld>,
    Arc<Disk>,
) {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let (engine, identity) = started(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, "one");
    let disk = engine.warm(&name("v")).expect("warm");
    disk.write(0, &pattern(3, (6 * MIB) as usize))
        .expect("a write");
    until("all of it is pushed and a checkpoint written", || {
        let log = stats(&engine, "v-0");
        log.pushed == log.end && log.checkpoint > 0
    });
    gated.hold();
    // Too little for another checkpoint: what is held is the push of it.
    disk.write(0, &pattern(4, 64 * 1024)).expect("a write");
    until("the push writes to the pool", || gated.holds() > 0);
    (place, engine, identity, gated, disk)
}

#[test]
fn a_volume_recovered_from_this_worker_is_let_go_with_nothing_told_or_given_back_and_quiet_only_once_its_writes_landed()
 {
    let (place, engine, identity, gated, disk) = with_writes_on_their_way();
    let layers = [layer("v-0")];
    let told = place.record.told().len();

    engine.mark_lost(&name("v"), &layers);
    assert!(
        disk.write(0, &pattern(9, 4096)).is_err(),
        "it takes no write"
    );
    engine
        .let_go_lost(&name("v"), &layers)
        .expect("let go without waiting for the pool");
    assert_eq!(place.record.forgot("v"), [layers.to_vec()]);
    assert!(engine.disk(&name("v")).is_none());
    assert!(!place.dir.path().join("worker-0/layers/v-0").exists());
    assert!(identity.is_lost(&layer("v-0")));
    let quiet = engine.quiet(&[layer("v-0"), layer("other")]);
    assert_eq!(quiet.writing, layers, "a write of it is on its way");
    assert!(quiet.unchanged_for.is_some());

    let places = place.record.places_of(&disk_layer("v-0"));
    gated.let_go();
    until("its last write lands", || {
        engine.quiet(&layers).writing.is_empty()
    });
    gated.hold();
    thread::sleep(Duration::from_millis(500));
    assert_eq!(gated.holds(), 0, "nothing of it is written after");
    let told = place.record.told_since(told);
    assert!(
        told.iter()
            .all(|told| matches!(told, Told::ForgotLost { .. } | Told::Disk(_))),
        "{told:?}"
    );
    assert_eq!(
        place.record.places_of(&disk_layer("v-0")),
        places,
        "no place of it is given back"
    );
    gated.let_go();
}

/// Ordered again, also by a worker that started again after the volume was
/// opened here anew, it only answers.
#[test]
fn a_volume_let_go_before_and_open_here_again_is_left_alone_by_the_same_order() {
    let (place, engine, _, gated, disk) = with_writes_on_their_way();
    let layers = [layer("v-0")];
    drop(disk);
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("let go");
    gated.let_go();
    // Recovered: a new live layer over none.
    place
        .record
        .put("v", 32 * MIB, &[], Some("v-1"), Some("worker-0"));
    let disk = engine.warm(&name("v")).expect("opened here again");
    let mut model = Model::new(32 * MIB);
    scribble(&mut model, &disk, 11, 40);
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("told again");
    assert_eq!(place.record.forgot("v"), [layers.to_vec(), layers.to_vec()]);
    scribble(&mut model, &disk, 12, 40);
    model.check(&disk);
    settle(&engine);
    drop(disk);
    let _ = engine.stop();

    // After a restart of the server too.
    let (engine, _) = started(&place, place.base(), "one");
    let disk = engine.warm(&name("v")).expect("warm");
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("told again");
    model.check(&disk);
    // A second loss, of the layer it writes to now, ends it.
    engine.mark_lost(&name("v"), &[layer("v-1")]);
    engine
        .let_go_lost(&name("v"), &[layer("v-1")])
        .expect("let go");
    assert!(engine.disk(&name("v")).is_none());
    assert!(disk.write(0, &pattern(9, 4096)).is_err());
    assert_eq!(
        place.record.forgot("v").last(),
        Some(&vec![layer("v-0"), layer("v-1")])
    );
}

/// The volume's layer frozen here after the cluster last knew of it is let go
/// of with the others, though the order does not name it.
#[test]
fn a_layer_frozen_here_that_the_cluster_does_not_know_goes_with_its_volume() {
    let (place, engine, _, gated, disk) = with_writes_on_their_way();
    engine.freeze(&name("v"), layer("v-1")).expect("freeze");
    disk.write(0, &pattern(5, 4096)).expect("into v-1");
    drop(disk);
    engine.mark_lost(&name("v"), &[layer("v-0")]);
    engine
        .let_go_lost(&name("v"), &[layer("v-0")])
        .expect("let go");
    assert_eq!(place.record.forgot("v"), [vec![layer("v-0"), layer("v-1")]]);
    let layers = place.dir.path().join("worker-0/layers");
    assert!(!layers.join("v-0").exists() && !layers.join("v-1").exists());
    gated.let_go();
}

/// A drop waits for the pool before it lets go. Once the volume is recovered
/// by another worker the pushes it waits for never end: it ends, refused,
/// and says nothing dropped.
#[test]
fn a_drop_under_way_ends_once_its_volume_is_recovered_from_this_worker() {
    let (place, engine, _, gated, disk) = with_writes_on_their_way();
    drop(disk);
    let dropping = {
        let engine = Arc::clone(&engine);
        thread::spawn(move || engine.drop_volume_for(&name("v"), DropFor::Stop))
    };
    thread::sleep(Duration::from_millis(500));
    assert!(!dropping.is_finished(), "it waits for the pool");
    engine.mark_lost(&name("v"), &[layer("v-0")]);
    until("the drop ends", || dropping.is_finished());
    is_lost(dropping.join().expect("the drop ran"));
    assert!(!told_dropped(&place, &name("v")));
    engine
        .let_go_lost(&name("v"), &[layer("v-0")])
        .expect("let go");
    assert_eq!(place.record.forgot("v").len(), 1);
    gated.let_go();
}

#[test]
fn a_volume_not_let_go_of_yet_is_not_opened_followed_or_dropped_for_a_stop() {
    let place = Place::small();
    left_with_a_log(&place, false);
    place
        .record
        .change("v", |volume| volume.forget_first = true);
    let (engine, _) = started(&place, place.base(), "one");
    let here = kept_here(&place, "v-0");
    is_lost(engine.warm(&name("v")));
    is_lost(engine.warm_until_resumed(&name("v")));
    is_lost(engine.follow(&name("v"), None));
    is_lost(engine.drop_volume_for(&name("v"), DropFor::Stop));
    assert_eq!(kept_here(&place, "v-0"), here);
}

/// A segment given back while the pool said that a put of it was on its way
/// is kept, and told given back later: not once its volume was recovered
/// from this worker, whose places another worker reads.
#[test]
fn a_give_back_kept_for_a_put_is_not_told_of_a_layer_recovered_from_this_worker() {
    let (place, engine, gated, volume) = with_a_give_back_kept();
    let told = place.record.told().len();
    let places = place.record.places_of(&disk_layer("v-0"));
    engine.mark_lost(&volume, &[layer("v-0")]);
    engine
        .let_go_lost(&volume, &[layer("v-0")])
        .expect("let go");
    gated.let_held_give_backs_go();
    // Anything told tries what is kept again.
    place.record.put("w", MIB, &[], Some("w-0"), None);
    let disk = engine.warm(&name("w")).expect("another volume");
    disk.write(0, &pattern(1, 4096)).expect("a write");
    settle(&engine);
    until("what was kept is let go of", || engine.kept_back() == 0);
    let told = place.record.told_since(told);
    assert!(
        !told.iter().any(|told| matches!(
            told,
            Told::GivenBack { layer, .. } | Told::Whole { layer, .. } if *layer == disk_layer("v-0")
        )),
        "{told:?}"
    );
    assert_eq!(place.record.places_of(&disk_layer("v-0")), places);
}

/// A layer frozen under two volumes of this worker, one of them recovered
/// from it: the other reads on what is here, and is dropped for a stop with
/// the layer not pushed from here any more.
#[test]
fn a_layer_shared_with_a_volume_open_here_is_read_on_after_the_other_is_let_go() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let (engine, _) = started(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, "one");
    let mut model = Model::new(size);
    let disk = engine.warm(&name("v")).expect("warm");
    scribble(&mut model, &disk, 21, 60);
    engine.freeze(&name("v"), layer("v-1")).expect("freeze");
    drop(disk);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some("worker-0"));
    let copy = engine.warm(&name("copy")).expect("a copy");
    model.check(&copy);
    engine.mark_lost(&name("v"), &[layer("v-0")]);
    engine
        .let_go_lost(&name("v"), &[layer("v-0")])
        .expect("let go");
    assert!(
        layers_here(&place).join("v-0/layer").exists(),
        "the copy reads it from here"
    );
    model.check(&copy);
    scribble(&mut model, &copy, 22, 20);
    model.check(&copy);
    drop(copy);
    gated.let_go();
    engine
        .drop_volume_for(&name("copy"), DropFor::Stop)
        .expect("the copy is dropped");
    assert!(told_dropped(&place, &name("copy")));
    assert!(!place.dir.path().join("worker-0/layers/v-0").exists());
}

/// What the pool is asked for, and what it says of its connections, is of
/// every pool: one that cannot say makes the answer none.
#[test]
fn how_long_the_pools_were_unchanged_is_the_least_of_them() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    place.pool.set_unchanged_for(Duration::from_secs(90));
    let ago = engine.quiet(&[]).unchanged_for.expect("a file pool says");
    assert!(ago >= Duration::from_secs(90) && ago < Duration::from_secs(100));
}

/// A push that waits for room at a full pool ends once its volume was
/// recovered from this worker: else it would wait for the room that only
/// its own places, kept until it is quiet, can make.
#[test]
fn a_push_waiting_for_room_ends_once_its_volume_is_recovered_from_this_worker() {
    let place = Place::small();
    place
        .record
        .put("v", 32 * MIB, &[], Some("v-0"), Some("worker-0"));
    let (engine, _) = started(&place, place.base(), "one");
    let disk = engine.warm(&name("v")).expect("warm");
    disk.write(0, &pattern(1, 64 * 1024)).expect("a write");
    settle(&engine);
    for segment in &mut place.record.state.lock().expect("record").segments {
        if segment.usage == Use::Free {
            segment.usage = Use::Held {
                by: NodeName::from("worker-1"),
                layer: disk_layer("another's"),
            };
        }
    }
    engine.freeze(&name("v"), layer("v-1")).expect("freeze");
    drop(disk);
    thread::sleep(Duration::from_millis(500));
    let layers = [layer("v-0")];
    assert_eq!(engine.quiet(&layers).writing, layers, "it waits for room");
    let places = place.record.places_of(&disk_layer("v-0"));
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("let go");
    until("the push ends", || engine.quiet(&layers).writing.is_empty());
    assert_eq!(place.record.places_of(&disk_layer("v-0")), places);
}

/// A frozen layer whose last map is on its way to the pool as its volume is
/// recovered from this worker: the map lands, and the layer is told neither
/// whole nor given back.
#[test]
fn a_layer_finished_as_its_volume_is_recovered_from_this_worker_is_not_told_whole() {
    let (place, engine, _, gated, disk) = with_writes_on_their_way();
    gated.let_go();
    settle(&engine);
    gated.hold();
    engine.freeze(&name("v"), layer("v-1")).expect("freeze");
    drop(disk);
    until("its map is on its way", || gated.holds() > 0);
    let layers = [layer("v-0")];
    let places = place.record.places_of(&disk_layer("v-0"));
    let told = place.record.told().len();
    engine.mark_lost(&name("v"), &layers);
    engine.let_go_lost(&name("v"), &layers).expect("let go");
    assert_eq!(
        engine.quiet(&layers).writing,
        layers,
        "its map is on its way"
    );
    gated.let_go();
    until("the push ends", || engine.quiet(&layers).writing.is_empty());
    let told = place.record.told_since(told);
    assert!(
        told.iter()
            .all(|told| matches!(told, Told::ForgotLost { .. } | Told::Disk(_))),
        "{told:?}"
    );
    assert_eq!(place.record.places_of(&disk_layer("v-0")), places);
}

/// What is held aside and set aside of layers lies among them, each in a
/// directory that stays: neither is a layer, and a mark in one would be put
/// back as one when the server starts, and stop the start after that.
#[test]
fn a_power_cut_marks_the_layers_alone_and_the_server_starts_after_each() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&name("v")).expect("warm");
    disk.write(0, &pattern(1, 4096)).expect("a write");
    disk.flush().expect("a flush");
    drop(disk);
    assert!(engine.stop(), "every thread ends");
    drop(engine);
    for aside in ["%held", "%dropped"] {
        std::fs::create_dir_all(layers_here(&place).join(aside)).expect("a directory");
    }
    for _ in 0..3 {
        let engine = place.worker("worker-0");
        assert_eq!(engine.mark_cut().expect("marked"), 1, "the one layer");
        assert!(engine.stop(), "every thread ends");
    }
    assert!(layers_here(&place).join("v-0").join("before").is_file());
    assert!(!layers_here(&place).join("before").exists());
}
