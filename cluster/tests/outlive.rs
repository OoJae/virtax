//! Levels disk, restart and continue, and recovery, through thousands of random
//! histories.
//!
//! The cluster's half is the real one: every change goes through `apply_to`, as
//! on every node of a cluster. What stands around it is a model, small enough to
//! be read in one sitting: workers that act on an old copy of the agreed state,
//! lose their power in the middle of a write and come back; a pool in which a
//! write lands late, or twice; reports that come late, twice or never; and an
//! operator who gives their word that a server is off (`outlive/world.rs`).
//!
//! Each history is checked while it runs:
//!
//! - no write that was flushed on a safe machine is ever missing when a worker
//!   opens the disk again, and what is missing of others is missing at the end;
//! - a machine never runs twice, as long as the operator's word was true;
//! - no write lands in a place that is another layer's by then;
//! - a layer that is whole stays as it is, and reads as it was written;
//! - whoever is no member any more has nothing;
//! - a machine at level continue that was taken over from a cut has its disks as
//!   they were at that cut, whoever closed them, and where it goes on with its
//!   memory, that has every answer anybody outside had of it;
//! - and once every worker has its power and its connections again, everything
//!   comes to rest: each machine is as it is wanted, and nothing is left over.
//!
//! What the checks are worth is measured too: each of the rules in [`Broken`]
//! is broken on purpose, and the same histories have to find it.
//!
//! Two rules of the standbys are left to `standby.rs`, which goes through every
//! order of events within its bounds: that no yes is said once a take-over has
//! begun, and that a program that starts again has another number. It takes a
//! third worker to need them, while two others hear nothing for long, and chance
//! hardly ever comes there: once in about 12,000 histories for the first.
//!
//! A history that goes wrong is told step by step and names its seed:
//! `OUTLIVE_SEED=17 cargo test -p virtax-cluster --test outlive` tells that one
//! alone, and `OUTLIVE_SEEDS=100000` goes through more of them.

#![allow(deprecated, reason = "tests read agreed states whole")]

#[path = "outlive/world.rs"]
mod world;

use std::collections::BTreeMap;

use world::{Broken, World};

/// How many histories are gone through unless the environment says otherwise.
const SEEDS: u64 = 5000;
/// How many histories have to find a rule that is broken, among how many, and
/// how many are gone through before they are counted.
const CAUGHT: usize = 3;
const SEEDS_TO_CATCH: u64 = 6000;
const AT_ONCE: u64 = 100;

fn said(name: &str) -> Option<u64> {
    let said = std::env::var(name).ok()?;
    Some(said.parse().expect("a number"))
}

/// What came of many histories.
#[derive(Default)]
struct Came {
    /// The seeds of those that went wrong, each with how.
    wrong: Vec<(u64, String)>,
    /// How often each thing worth a test happened in all of them.
    seen: BTreeMap<&'static str, u64>,
}

/// The histories of `seeds`, on every processor there is.
fn gone_through(broken: Broken, seeds: std::ops::Range<u64>) -> Came {
    let at_once = std::thread::available_parallelism().map_or(1, usize::from);
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    let one_after_another = || {
        let mut came = Came::default();
        loop {
            let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if seed >= seeds.end {
                return came;
            }
            let mut world = World::new(seed, broken, false);
            if let Err(what) = world.goes_through() {
                came.wrong.push((seed, what));
            }
            for (what, often) in world.seen() {
                *came.seen.entry(what).or_default() += often;
            }
        }
    };
    std::thread::scope(|scope| {
        let running: Vec<_> = (0..at_once)
            .map(|_| scope.spawn(one_after_another))
            .collect();
        let mut all = Came::default();
        for one in running {
            let came = one.join().expect("a history does not panic");
            all.wrong.extend(came.wrong);
            for (what, often) in came.seen {
                *all.seen.entry(what).or_default() += often;
            }
        }
        all.wrong.sort();
        all
    })
}

/// The history of `seed`, told step by step.
fn told(seed: u64, broken: Broken) -> String {
    let mut world = World::new(seed, broken, true);
    let ended = world.goes_through();
    let ended = ended.err().unwrap_or_else(|| String::from("all is well"));
    format!("{}\nseed {seed}: {ended}", world.story())
}

#[test]
fn nothing_flushed_is_lost_and_no_machine_runs_twice_in_any_history() {
    if let Some(seed) = said("OUTLIVE_SEED") {
        let mut world = World::new(seed, Broken::Nothing, true);
        let ended = world.goes_through();
        println!("{}", world.story());
        assert_eq!(ended, Ok(()));
        return;
    }
    let seeds = said("OUTLIVE_SEEDS").unwrap_or(SEEDS);
    let Came { wrong, seen } = gone_through(Broken::Nothing, 0..seeds);
    println!("{seeds} histories: {seen:#?}");
    if let Some((seed, _)) = wrong.first() {
        let others: Vec<String> = wrong
            .iter()
            .take(20)
            .map(|(seed, what)| format!("{seed}: {what}"))
            .collect();
        panic!(
            "{}\n\n{} of {seeds} histories go wrong:\n{}",
            told(*seed, Broken::Nothing),
            wrong.len(),
            others.join("\n")
        );
    }
}

/// The model is worth what it finds: with one rule broken, the same histories go
/// wrong, each in a way that rule is there for.
#[test]
fn a_rule_that_is_broken_is_found() {
    const OLDER: &str = " were flushed";
    const TWICE: [&str; 2] = [" is open on ", " and runs on "];
    const LATE: &str = ", which is not its own any more";
    const WITHOUT: &str = ", and somebody opened it since without them";
    const PAST_IT: &str = ", and it was lost at a cut with ";
    for (broken, right) in [
        (Broken::FlushesAtOnce, &[OLDER][..]),
        (Broken::NoGate, &TWICE),
        (Broken::QuietTooEarly, &[LATE]),
        (Broken::WrongWord, &TWICE),
        (Broken::HeardTooLate, &TWICE),
        (Broken::OwnLog, &[OLDER, " with writes it never had"]),
        (Broken::OutTooEarly, &[LATE]),
        (Broken::AsksNobody, &[OLDER, WITHOUT]),
        (Broken::SendsAtOnce, &[OLDER, WITHOUT]),
        (Broken::ClosesAtTheEnd, &[PAST_IT]),
    ] {
        let (mut found, mut gone) = (0, 0);
        while found < CAUGHT && gone < SEEDS_TO_CATCH {
            let came = gone_through(broken, gone..gone + AT_ONCE);
            let is_right = |how: &str| right.iter().any(|right| how.contains(right));
            found += came.wrong.iter().filter(|(_, how)| is_right(how)).count();
            gone += AT_ONCE;
        }
        println!("{broken:?}: found in {found} of {gone} histories");
        assert!(
            found >= CAUGHT,
            "{broken:?} is found in {found} of {gone} histories"
        );
    }
}
