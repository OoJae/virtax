//! A machine and its standby, through every order of events.
//!
//! Three workers, a machine at level restart or continue with one or two
//! disks, a pool, a network that loses, repeats and delays, an operator. Within
//! the bounds of each walk every order in which they can act is gone through,
//! one after the other: a standby that takes over because it is wrong about its
//! partner, servers that lose their power at any step, programs that start
//! again and have forgotten, words that come late.
//!
//! The rules are not modelled. The cluster's are the ones every node of a
//! cluster applies (`apply_to`), and the two workers' are the ones their
//! programs run (`virtax-pair`). Only the guest and the pool are a model
//! (`standby/walk.rs`).
//!
//! In each world:
//!
//! - a machine that starts has every write that was ever answered for;
//! - no two copies of it answer for different things;
//! - its disks are of one age, and where it goes on with its memory, that is of
//!   the same age and has every answer that ever left;
//! - no word about a standby that has ended changes anything.
//!
//! What this is worth is measured too: each rule in [`Broken`] is broken on
//! purpose, and the same walk has to find a way to lose a write, or to have the
//! machine forget what it answered.
//!
//! `STANDBY_WALK=deep cargo test --release -p virtax-cluster --test standby`
//! goes through wider bounds, some tens of millions of worlds, and with a number
//! in place of `deep` through that one of them alone.

#[path = "standby/agreed.rs"]
mod agreed;
#[path = "standby/walk.rs"]
mod walk;

use std::collections::BTreeMap;

use walk::{Bounds, Broken, Walk, Walked};

/// One write to one disk, one standby, one move, and nothing that breaks.
const LEAST: Bounds = Bounds {
    disks: 1,
    writes: 1,
    standbys: 1,
    moves: 1,
    power_cuts: 0,
    programs: 0,
    storages: 0,
    cuts: 0,
};

/// A write to each of two disks.
const TWO_DISKS: Bounds = Bounds {
    disks: 2,
    writes: 2,
    ..LEAST
};

/// The machine is at level continue, and its standby is sent it twice.
const TWO_CUTS: Bounds = Bounds { cuts: 2, ..LEAST };

/// What is gone through each time.
const EACH_TIME: [Bounds; 16] = [
    Bounds {
        writes: 2,
        storages: 1,
        ..LEAST
    },
    Bounds {
        power_cuts: 1,
        ..LEAST
    },
    Bounds {
        power_cuts: 2,
        ..LEAST
    },
    Bounds {
        programs: 1,
        ..LEAST
    },
    Bounds {
        standbys: 2,
        moves: 2,
        ..LEAST
    },
    Bounds {
        writes: 2,
        moves: 2,
        ..LEAST
    },
    TWO_DISKS,
    Bounds {
        moves: 2,
        storages: 1,
        ..TWO_DISKS
    },
    Bounds {
        writes: 2,
        cuts: 3,
        ..LEAST
    },
    Bounds {
        power_cuts: 1,
        ..TWO_CUTS
    },
    Bounds {
        programs: 1,
        ..TWO_CUTS
    },
    Bounds {
        moves: 2,
        programs: 1,
        ..TWO_CUTS
    },
    Bounds {
        storages: 1,
        ..TWO_CUTS
    },
    Bounds {
        standbys: 2,
        moves: 2,
        ..TWO_CUTS
    },
    Bounds {
        cuts: 2,
        ..TWO_DISKS
    },
    Bounds {
        moves: 2,
        cuts: 1,
        ..TWO_DISKS
    },
];

/// What is gone through when it is asked for.
const DEEP: [Bounds; 17] = [
    Bounds {
        writes: 2,
        moves: 2,
        power_cuts: 1,
        ..LEAST
    },
    Bounds {
        power_cuts: 1,
        ..TWO_DISKS
    },
    Bounds {
        moves: 2,
        power_cuts: 2,
        ..LEAST
    },
    Bounds {
        standbys: 2,
        moves: 3,
        power_cuts: 1,
        ..LEAST
    },
    Bounds {
        moves: 2,
        programs: 1,
        storages: 1,
        ..TWO_DISKS
    },
    Bounds {
        standbys: 2,
        moves: 2,
        programs: 2,
        ..LEAST
    },
    Bounds {
        standbys: 3,
        moves: 3,
        ..LEAST
    },
    Bounds {
        writes: 2,
        programs: 1,
        ..TWO_CUTS
    },
    Bounds {
        writes: 2,
        power_cuts: 1,
        ..TWO_CUTS
    },
    Bounds {
        power_cuts: 2,
        ..TWO_CUTS
    },
    Bounds {
        moves: 2,
        power_cuts: 1,
        ..TWO_CUTS
    },
    Bounds {
        standbys: 2,
        moves: 2,
        cuts: 3,
        ..LEAST
    },
    Bounds {
        standbys: 2,
        moves: 2,
        programs: 1,
        cuts: 1,
        ..LEAST
    },
    Bounds {
        moves: 2,
        cuts: 2,
        ..TWO_DISKS
    },
    Bounds {
        programs: 1,
        cuts: 2,
        ..TWO_DISKS
    },
    Bounds {
        power_cuts: 1,
        cuts: 1,
        ..TWO_DISKS
    },
    Bounds {
        writes: 3,
        cuts: 3,
        ..TWO_DISKS
    },
];

/// More worlds than any of these walks has.
const MOST: usize = 100_000_000;

/// Each of `walks`, one beside the other, with what came of it.
fn all_of<W: Copy + Send + Sync>(
    walks: &[W],
    at_once: usize,
    goes: impl Fn(W) -> Walked + Sync,
) -> Vec<(W, Walked)> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let one_after_another = || {
        let mut came = Vec::new();
        loop {
            let which = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let Some(walk) = walks.get(which) else {
                return came;
            };
            came.push((which, (*walk, goes(*walk))));
        }
    };
    let mut all: Vec<_> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..at_once)
            .map(|_| scope.spawn(one_after_another))
            .collect();
        running
            .into_iter()
            .flat_map(|one| one.join().expect("a walk does not panic"))
            .collect()
    });
    all.sort_by_key(|(which, _)| *which);
    all.into_iter().map(|(_, came)| came).collect()
}

fn processors() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

#[test]
fn no_order_of_events_loses_an_answered_write_or_has_two_machines_answer() {
    let asked = std::env::var("STANDBY_WALK").ok();
    let one = asked.as_deref().and_then(|walk| walk.parse::<usize>().ok());
    let (walks, at_once) = match (asked.as_deref(), one) {
        (None, _) => (&EACH_TIME[..], processors()),
        (_, Some(one)) => (&DEEP[one..=one], 1),
        _ => (&DEEP[..], 2),
    };
    let start = std::time::Instant::now();
    let all = all_of(walks, at_once, |bounds| {
        let walked = Walk::new(bounds, Broken::Nothing).goes(MOST);
        println!(
            "{:>10} worlds, {:>4} agreed states, after {:>4} s: {bounds:?}",
            walked.worlds,
            walked.states,
            start.elapsed().as_secs(),
        );
        walked
    });
    let mut met: BTreeMap<&str, usize> = BTreeMap::new();
    for (bounds, walked) in all {
        if let Some((what, way)) = walked.wrong {
            panic!("{bounds:?}\n  {}\n{what}", way.join("\n  "));
        }
        assert!(walked.whole, "{bounds:?} has more than {MOST} worlds");
        for (what, often) in walked.met {
            *met.entry(what).or_default() += often;
        }
    }
    println!("{met:#?}");
    for (what, often) in met {
        assert!(often > 0 || one.is_some(), "never met: {what}");
    }
}

/// The walk is worth what it finds: with one rule broken it finds an order in
/// which that rule was all there was between an answered write and its loss, or
/// between the memory of the machine and its disks.
#[test]
fn a_rule_that_is_broken_is_found() {
    const LOST: &str = "an answered write is lost";
    const OF_ANOTHER_AGE: &str = "the memory of the machine is of another age than its disks";
    const FORGETFUL: &str = "the memory of the machine does not have every answer";
    const TOO_SHORT: &str = "the pool does not have d0 up to the cut";
    let walks = [
        (Broken::FlushesAtOnce, LEAST, LOST),
        (Broken::AsksTooEarly, LEAST, LOST),
        (Broken::OpensByItself, LEAST, LOST),
        (Broken::OpensByItself, TWO_DISKS, LOST),
        (
            Broken::ForgetsTheGate,
            Bounds {
                storages: 1,
                ..LEAST
            },
            LOST,
        ),
        (
            Broken::ForgetsItsWord,
            Bounds {
                storages: 1,
                ..LEAST
            },
            LOST,
        ),
        (
            Broken::TakesItForNew,
            Bounds {
                programs: 1,
                storages: 1,
                ..LEAST
            },
            LOST,
        ),
        (
            Broken::AnyAsker,
            Bounds {
                writes: 2,
                storages: 1,
                ..LEAST
            },
            LOST,
        ),
        (Broken::StandsTooEarly, LEAST, LOST),
        (Broken::YesAfterAll, Bounds { moves: 2, ..LEAST }, LOST),
        (
            Broken::SameRun,
            Bounds {
                moves: 2,
                programs: 1,
                ..LEAST
            },
            LOST,
        ),
        (Broken::ReadsTooEarly, LEAST, LOST),
        (Broken::WrongAboutBoth, LEAST, LOST),
        (
            Broken::NamesItTooLate,
            Bounds {
                power_cuts: 1,
                ..LEAST
            },
            LOST,
        ),
        (
            Broken::OldCopy,
            Bounds {
                programs: 1,
                storages: 1,
                ..LEAST
            },
            LOST,
        ),
        (Broken::SendsAtOnce, TWO_CUTS, FORGETFUL),
        (Broken::OpensTheOutlet, TWO_CUTS, FORGETFUL),
        (Broken::LeavesWithTheCutUnderWay, TWO_CUTS, FORGETFUL),
        (Broken::HasItTooEarly, TWO_CUTS, TOO_SHORT),
        (Broken::TakesACutAfterAll, TWO_CUTS, OF_ANOTHER_AGE),
        (Broken::ClosesAtTheEnd, TWO_CUTS, OF_ANOTHER_AGE),
        (
            Broken::ForgetsItsCuts,
            Bounds {
                standbys: 2,
                cuts: 3,
                ..LEAST
            },
            FORGETFUL,
        ),
        (
            Broken::KeepsAnOldCut,
            Bounds {
                power_cuts: 1,
                ..TWO_CUTS
            },
            OF_ANOTHER_AGE,
        ),
    ];
    let all = all_of(&walks, processors(), |(broken, bounds, _)| {
        Walk::new(bounds, broken).goes(MOST)
    });
    for ((broken, bounds, how), walked) in all {
        let Some((what, way)) = walked.wrong else {
            panic!("{broken:?} is not found in {bounds:?}");
        };
        println!(
            "{broken:?}, after {} worlds and {} steps:\n  {}\n  {what}",
            walked.worlds,
            way.len(),
            way.join("\n  ")
        );
        assert!(what.starts_with(how), "{broken:?}: {what}");
    }
}
