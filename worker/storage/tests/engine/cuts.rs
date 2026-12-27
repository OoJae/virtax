//! Cuts of a machine: how far the logs of its disks go is said while it stands
//! still, its checkpoints wait for the standby, and a disk that was lost is
//! closed where the last cut has it, whatever its worker wrote after.

use std::net::SocketAddr;

use super::behind::until;
use super::*;
use virtax_pair::Key;
use virtax_storage::engine::{LiveLeft, StandsBy, Word};

const SIZE: u64 = 16 * MIB;

fn v() -> VolumeName {
    VolumeName::from("v")
}

/// `v` open on worker-0, its flushes waiting for the pool, with segments that
/// are small: many are cleaned and given back, and checkpoints are frequent.
fn protected() -> (Place, Arc<Engine>, Arc<Disk>) {
    let place = Place::new(256 * MIB, MIB, 256 << 10);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .change("v", |volume| volume.flushes_wait = true);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&v()).expect("warm");
    (place, engine, disk)
}

/// What was told of cut `number`: where the disks stood, and whether the pool
/// has it, in the order told.
fn told(place: &Place, number: u64) -> Vec<(Vec<(VolumeName, LiveLeft)>, bool)> {
    let is_it = |told| match told {
        Told::Cut {
            number: of,
            disks,
            kept,
        } if of == number => Some((disks, kept)),
        _ => None,
    };
    place.record.told().into_iter().filter_map(is_it).collect()
}

/// Cuts, and answers where `v` stands once the pool has all of it.
fn cut(place: &Place, engine: &Engine, number: u64) -> LiveLeft {
    engine.cut(number, 1, &[v()]).expect("a cut");
    until("the pool has the cut", || {
        told(place, number).last().is_some_and(|(_, kept)| *kept)
    });
    let told = told(place, number);
    assert_eq!(told.len(), 2, "said at once, and once the pool has it");
    assert!(!told[0].1);
    assert_eq!(told[0].0, told[1].0);
    let [(volume, at)] = &told[0].0[..] else {
        panic!("one disk: {told:?}");
    };
    assert_eq!(*volume, v());
    at.clone()
}

fn copied(model: &Model) -> Model {
    Model {
        bytes: model.bytes.clone(),
    }
}

fn checkpoint_of(engine: &Engine) -> u64 {
    stats(engine, "v-0").checkpoint
}

/// Writes one place over and over, `megabytes` in all.
fn write_over(model: &mut Model, disk: &Disk, seed: u64, megabytes: u64) {
    for step in 0..megabytes * 4 {
        let at = (step % 8) * (256 << 10);
        model.write(disk, at, &pattern(seed + step, 256 << 10));
    }
}

/// Worker-0 is gone, and worker-1 has the disk as `at` has it.
fn closed_at(place: &Place, at: &[LiveLeft]) -> Result<(Arc<Engine>, Arc<Disk>), EngineError> {
    place.record.lose("v", "worker-1", "t1");
    let engine = place.worker("worker-1");
    engine.close_lost_at(&v(), "t1", at)?;
    let disk = engine.warm(&v()).expect("warm");
    Ok((engine, disk))
}

#[test]
fn a_cut_says_where_the_disks_stand_at_once_and_again_once_the_pool_has_it() {
    let place = Place::small();
    for name in ["v", "u"] {
        place.record.put(
            name,
            SIZE,
            &[],
            Some(&format!("{name}-0")),
            Some("worker-0"),
        );
        place
            .record
            .change(name, |volume| volume.flushes_wait = true);
    }
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let u = VolumeName::from("u");
    let (first, second) = (engine.warm(&v()).unwrap(), engine.warm(&u).unwrap());
    first.write(0, &pattern(1, 4096)).expect("a write");
    settle(&engine);
    pool.hold();
    second.write(0, &pattern(2, 4096)).expect("a write");
    // One that is not here is not said.
    engine
        .cut(7, 1, &[v(), u.clone(), VolumeName::from("w")])
        .expect("a cut");
    let said = told(&place, 7);
    assert_eq!(said.len(), 1, "the pool does not have it: {said:?}");
    let at: Vec<(&str, &str, u64)> = said[0]
        .0
        .iter()
        .map(|(volume, at)| (volume.as_str(), at.layer.as_str(), at.sequence))
        .collect();
    assert_eq!(at, [("v", "v-0", 1), ("u", "u-0", 1)]);
    assert!(!said[0].1);
    // What is written after it is no part of it.
    let after = Arc::clone(&first);
    after.write(4096, &pattern(3, 4096)).expect("a write");
    pool.let_go();
    until("the pool has the cut", || told(&place, 7).len() == 2);
    let said = told(&place, 7);
    assert!(said[1].1);
    assert_eq!(said[0].0, said[1].0);
}

/// The cleaner writes to the log as well, and what it writes last is in no write
/// of the machine. A cut names the end of the log with that. So the pool has a cut
/// only once it has that too, or a disk could not be closed there.
#[test]
fn the_pool_has_a_cut_only_with_all_that_the_cleaner_wrote_before_it() {
    let place = Place::new(256 * MIB, MIB, 256 << 10);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .change("v", |volume| volume.flushes_wait = true);
    let pool = Arc::new(WritesHeld::new(place.base()));
    pool.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let disk = engine.warm(&v()).expect("warm");
    let mut model = Model::new(SIZE);
    let mut cleaned_last = 0;
    for number in 1..=60 {
        scribble(&mut model, &disk, number * 7919, 60);
        disk.flush().expect("the pool has what the machine wrote");
        pool.hold();
        std::thread::sleep(Duration::from_millis(5));
        engine.cut(number, 1, &[v()]).expect("a cut");
        let said = told(&place, number);
        let end = said[0].0[0].1.end;
        let has = || stats(&engine, "v-0").pushed >= end;
        match said.len() {
            1 => cleaned_last += 1,
            _ => until("the pool has all of a cut it is said to have", has),
        }
        pool.let_go();
        until("the pool has the cut", || told(&place, number).len() == 2);
        until("and all of it", has);
        engine.checkpoints_reach(&v(), &LayerName::from("v-0"), end);
    }
    println!("{cleaned_last} of 60 cuts waited for what the cleaner wrote");
    assert!(cleaned_last > 0, "the cleaner never wrote last");
}

#[test]
fn a_disk_is_closed_where_a_cut_has_it_and_what_was_written_after_is_gone() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 7, 60);
    let at = cut(&place, &engine, 1);
    let as_it_was = copied(&model);
    scribble(&mut model, &disk, 9, 60);
    settle(&engine);
    let _ = engine.stop();
    let (_engine, disk) = closed_at(&place, &[at]).expect("closed");
    as_it_was.check(&disk);
}

/// Closed without a cut, the disk has all the pool has of it.
#[test]
fn a_disk_whose_cuts_are_not_used_is_closed_at_its_end() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 7, 60);
    cut(&place, &engine, 1);
    scribble(&mut model, &disk, 9, 60);
    settle(&engine);
    let _ = engine.stop();
    let (_engine, disk) = closed_at(&place, &[]).expect("closed");
    model.check(&disk);
}

/// A closing that was asked for a cut the pool does not have is refused, and
/// one asked for none after it goes on to the end.
#[test]
fn a_cut_the_pool_has_less_of_closes_nothing() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 7, 20);
    let mut at = cut(&place, &engine, 1);
    let _ = engine.stop();
    at.sequence += 3;
    at.end += 3 * 4096;
    let refused = closed_at(&place, std::slice::from_ref(&at)).err();
    let why = refused.expect("less than the cut").to_string();
    assert!(why.contains("alone"), "{why}");
    let engine = place.worker("worker-2");
    place.record.lose("v", "worker-2", "t2");
    engine.close_lost(&v(), "t2").expect("closed at its end");
    model.check(&engine.warm(&v()).expect("warm"));
}

/// The checkpoints of a machine that is cut wait for its standby: none reaches
/// past the last cut that one has, so the log is read back to it.
#[test]
fn no_checkpoint_reaches_past_the_last_cut_the_standby_has() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    write_over(&mut model, &disk, 1, 12);
    until("a checkpoint", || checkpoint_of(&engine) > 0);
    settle(&engine);
    let first = cut(&place, &engine, 1);
    write_over(&mut model, &disk, 100, 4);
    let second = cut(&place, &engine, 2);
    let as_it_was = copied(&model);
    write_over(&mut model, &disk, 200, 12);
    settle(&engine);
    std::thread::sleep(Duration::from_millis(1200));
    assert!(
        checkpoint_of(&engine) <= first.end,
        "one past the first cut"
    );
    engine.checkpoints_reach(&v(), &second.layer, second.end);
    // One that waits is written once it may be: at the next look of the push.
    write_over(&mut model, &disk, 300, 12);
    settle(&engine);
    std::thread::sleep(Duration::from_millis(1200));
    assert!(
        checkpoint_of(&engine) <= second.end,
        "one past the second cut"
    );
    // An older word changes nothing.
    engine.checkpoints_reach(&v(), &second.layer, first.end);
    let _ = engine.stop();
    let (_engine, disk) = closed_at(&place, &[second]).expect("closed");
    as_it_was.check(&disk);
}

/// What the worker says of the machine: its standby of `generation`, or that
/// this one has ended.
fn word(generation: u64, agreed_to: u64, goes_on: bool) -> Word {
    Word {
        machine: String::from("db"),
        generation,
        standby: goes_on.then(|| StandsBy {
            run: 7,
            at: SocketAddr::from(([127, 0, 0, 1], 7000)),
            counts: false,
            goes_on,
            key: Key::default(),
        }),
        agreed_to,
    }
}

fn says(engine: &Engine, word: Word) {
    engine.gates().word(&v(), word).expect("a number");
    engine.checkpoints_heed_the_standby(&v());
}

/// Writes for long enough that a checkpoint would be written, if one may be.
fn writes_long(model: &mut Model, disk: &Disk, engine: &Engine, seed: u64) {
    write_over(model, disk, seed, 12);
    settle(engine);
    std::thread::sleep(Duration::from_millis(1200));
}

/// A server that starts again does not know which cut the standby has. It is
/// told that there is one that goes on, and no checkpoint is written until it
/// hears of a cut.
#[test]
fn a_server_that_started_again_writes_no_checkpoint_before_it_hears_which_cut_the_standby_has() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    write_over(&mut model, &disk, 1, 12);
    until("a checkpoint", || checkpoint_of(&engine) > 0);
    says(&engine, word(1, 1, true));
    let at = cut(&place, &engine, 1);
    let as_it_was = copied(&model);
    write_over(&mut model, &disk, 100, 4);
    settle(&engine);
    let _ = engine.stop();
    drop((engine, disk));

    place
        .record
        .change("v", |volume| volume.gate = Some(word(1, 1, true)));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&v()).expect("warm");
    let before = checkpoint_of(&engine);
    writes_long(&mut model, &disk, &engine, 200);
    assert_eq!(checkpoint_of(&engine), before, "it heard of no cut");
    let _ = engine.stop();
    let (_engine, disk) = closed_at(&place, &[at]).expect("closed");
    as_it_was.check(&disk);
}

/// With the word that the standby has ended nothing waits for it any more. A cut
/// that was ordered before and comes after that word holds nothing up either,
/// and one for the next standby does.
#[test]
fn a_standby_that_has_ended_holds_no_checkpoint_up() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    says(&engine, word(1, 1, true));
    let first = cut(&place, &engine, 1);
    writes_long(&mut model, &disk, &engine, 1);
    assert!(checkpoint_of(&engine) <= first.end);
    says(&engine, word(1, 2, false));
    until("a checkpoint past the cut", || {
        checkpoint_of(&engine) > first.end
    });

    let late = cut(&place, &engine, 2);
    write_over(&mut model, &disk, 100, 12);
    until("a checkpoint past the late one", || {
        checkpoint_of(&engine) > late.end
    });
    says(&engine, word(2, 3, true));
    engine.cut(9, 2, &[v()]).expect("a cut");
    until("the pool has the cut", || told(&place, 9).len() == 2);
    let next = told(&place, 9)[0].0[0].1.clone();
    writes_long(&mut model, &disk, &engine, 200);
    assert!(checkpoint_of(&engine) <= next.end);
    // What is said of the one before is old by now.
    says(&engine, word(1, 2, false));
    writes_long(&mut model, &disk, &engine, 300);
    assert!(checkpoint_of(&engine) <= next.end);
    model.check(&disk);
}

/// Without the limit a checkpoint soon has more than the cut, and the log is
/// not there from before it any more.
#[test]
fn with_checkpoints_that_do_not_wait_a_cut_cannot_be_closed() {
    let (place, engine, disk) = protected();
    let mut model = Model::new(SIZE);
    write_over(&mut model, &disk, 1, 4);
    let at = cut(&place, &engine, 1);
    says(&engine, word(1, 1, false));
    write_over(&mut model, &disk, 100, 24);
    until("a checkpoint past the cut", || {
        checkpoint_of(&engine) > at.end
    });
    settle(&engine);
    let _ = engine.stop();
    let refused = closed_at(&place, &[at]).err().expect("past the cut");
    assert!(
        refused.to_string().contains("has more than a cut"),
        "{refused}"
    );
}

/// A checkpoint is copied while writes go on, so it may have more than the log
/// up to where it says it is: what it reaches counts, and not what it says.
/// Many lives with random writes, cuts and confirmations, each ended anywhere
/// after its last cut.
#[test]
fn whatever_is_written_a_disk_is_closed_as_any_cut_the_standby_may_have_has_it() {
    let lives = std::env::var("VIRTAX_TEST_CUTS")
        .ok()
        .and_then(|lives| lives.parse().ok())
        .unwrap_or(6);
    for life in 0..lives {
        let (place, engine, disk) = protected();
        let mut model = Model::new(SIZE);
        let mut seed = next(life * 7919 + 13);
        // What the standby may still have to go on from: the last cut it said
        // yes to, and those after it.
        let mut may_have: Vec<(LiveLeft, Model)> = Vec::new();
        for number in 1..=12 {
            seed = next(seed);
            match (seed >> 30) % 3 {
                0 => scribble(&mut model, &disk, seed, (seed >> 50) as usize % 60),
                1 => write_over(&mut model, &disk, seed, (seed >> 50) % 8),
                _ => {}
            }
            let at = cut(&place, &engine, number);
            may_have.push((at, copied(&model)));
            if (seed >> 45).is_multiple_of(2) {
                let had = may_have.split_off((seed >> 40) as usize % may_have.len());
                let (at, _) = &had[0];
                engine.checkpoints_reach(&v(), &at.layer, at.end);
                may_have = had;
            }
        }
        write_over(&mut model, &disk, seed, (seed >> 52) % 8);
        if (seed >> 35).is_multiple_of(2) {
            settle(&engine);
        }
        let _ = engine.stop();
        let (at, as_it_was) = may_have.swap_remove((seed >> 33) as usize % may_have.len());
        println!("life {life}: closed at batch {} of {}", at.sequence, at.end);
        let (_engine, disk) = closed_at(&place, &[at]).expect("closed");
        as_it_was.check(&disk);
    }
}
