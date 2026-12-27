//! When the machine is at rest: its processors have done what they had to and wait
//! for something to come, and none of its disks has anything to do for it.
//!
//! A cut begins best then. After one, the machine pays anew for each page that it
//! writes, so one that is cut in the middle of its work does that work slowly, and
//! what it sends at the end of it waits for yet another cut.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

/// The machine is looked at this often, and is at rest once it was in so many
/// looks in a row: a processor that is woken takes a moment to run.
const LOOKS_EVERY: Duration = Duration::from_micros(250);
const LOOKS: u32 = 5;
/// The same while a disk has something to do for it. What waits for that does its
/// work after it. But there may always be something of another that does not, and
/// nobody waits longer for that than this.
const LOOKS_BESIDE_A_DISK: u32 = 21;

/// How the threads of the machine's processors are called (`vcpu`).
pub const PROCESSOR: &str = "virtax-cpu-";

/// What Linux tells of each thread of this program that runs a processor. It
/// tells of a processor that waits for an interrupt that its thread sleeps.
pub struct Threads(Vec<File>);

impl Threads {
    pub fn of_processors() -> Self {
        let tasks = std::fs::read_dir("/proc/self/task");
        let stats = tasks.into_iter().flatten().flatten().filter_map(|task| {
            let name = std::fs::read_to_string(task.path().join("comm")).ok()?;
            name.starts_with(PROCESSOR)
                .then(|| File::open(task.path().join("stat")).ok())?
        });
        Self(stats.collect())
    }

    /// Whether one of them runs, or would if there were a processor for it.
    fn run(&self) -> bool {
        self.0.iter().any(|stat| {
            // Its number, its name in brackets, and its state; the name is short.
            let mut said = [0; 64];
            let read = stat.read_at(&mut said, 0).unwrap_or(0);
            runs(&said[..read])
        })
    }
}

/// What a thread's `stat` says of it. One that ended does not run.
fn runs(stat: &[u8]) -> bool {
    let name_ends = stat.windows(2).rposition(|two| two == b") ");
    name_ends
        .and_then(|at| stat.get(at + 2))
        .is_some_and(|state| !matches!(state, b'S' | b'Z' | b'X'))
}

/// One queue of a disk of the machine, in its memory.
pub struct Ring {
    memory: GuestMemoryMmap,
    /// Where the driver counts what it asked for, and the device what it did.
    asked: GuestAddress,
    done: GuestAddress,
}

impl Ring {
    /// The queue whose available ring is at `avail`, and its used ring at `used`:
    /// in both the count comes after two bytes of flags.
    pub fn new(memory: GuestMemoryMmap, avail: u64, used: u64) -> Self {
        Self {
            memory,
            asked: GuestAddress(avail.saturating_add(2)),
            done: GuestAddress(used.saturating_add(2)),
        }
    }

    /// Whether the disk has something to do that the machine asked for. One whose
    /// counts are nowhere has not.
    fn works(&self) -> bool {
        let count = |at| self.memory.load::<u16>(at, Ordering::Acquire).ok();
        count(self.done) != count(self.asked)
    }
}

/// Waits until the machine is at rest, `within` this long, and says whether it is.
/// `disks` are the queues of its disks, or none if they are not known.
pub fn comes(disks: Option<&[Ring]>, within: Duration) -> bool {
    if within.is_zero() {
        return false;
    }
    let (threads, began) = (Threads::of_processors(), Instant::now());
    comes_once(
        || threads.run(),
        || disks.is_none_or(|disks| disks.iter().any(Ring::works)),
        || {
            std::thread::sleep(LOOKS_EVERY);
            began.elapsed() < within
        },
    )
}

/// `waits` until the next look, and says whether there is to be one.
fn comes_once(
    runs: impl Fn() -> bool,
    disk_works: impl Fn() -> bool,
    mut waits: impl FnMut() -> bool,
) -> bool {
    let (mut idle, mut rested) = (0, 0);
    loop {
        idle = if runs() { 0 } else { idle + 1 };
        rested = if idle == 0 || disk_works() {
            0
        } else {
            rested + 1
        };
        if rested == LOOKS || idle == LOOKS_BESIDE_A_DISK {
            return true;
        }
        if !waits() {
            return false;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    /// After which look, the first one being 0, a machine is found at rest whose
    /// processors run and whose disk works at those that these say.
    fn found(runs: impl Fn(u32) -> bool, works: impl Fn(u32) -> bool) -> Option<u32> {
        let look = Cell::new(0);
        let waits = || {
            look.set(look.get() + 1);
            look.get() < 1000
        };
        let rests = comes_once(|| runs(look.get()), || works(look.get()), waits);
        rests.then(|| look.get())
    }

    #[test]
    fn a_machine_is_at_rest_once_no_processor_ran_and_no_disk_worked_for_a_while() {
        assert_eq!(found(|_| false, |_| false), Some(4));
        assert_eq!(found(|look| look < 20, |_| false), Some(24));
        // Between two pieces of work it does not rest for long enough.
        assert_eq!(
            found(|look| look < 40 && look % 4 == 0, |_| false),
            Some(41)
        );
        assert_eq!(found(|look| look == 12, |look| look < 12), Some(17));
        assert_eq!(found(|_| true, |_| false), None);
    }

    #[test]
    fn a_disk_that_always_works_is_waited_for_only_so_long() {
        assert_eq!(found(|_| false, |_| true), Some(20));
        assert_eq!(found(|look| look == 19, |_| true), Some(40));
    }

    #[test]
    fn a_disk_works_while_it_did_not_do_all_that_it_was_asked_for() {
        let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        let says = |at, count: u16| memory.store(count, GuestAddress(at), Ordering::Release);
        let ring = Ring::new(memory.clone(), 0x1000, 0x2000);
        assert!(!ring.works());
        says(0x1002, 3).unwrap();
        assert!(ring.works());
        says(0x2002, 3).unwrap();
        assert!(!ring.works());
        assert!(!Ring::new(memory.clone(), 0x20000, 0x30000).works());
    }

    #[test]
    fn a_thread_runs_unless_linux_says_that_it_sleeps_or_ended() {
        for (stat, does) in [
            ("812 (virtax-cpu-0) R 1 812", true),
            ("812 (virtax-cpu-0) S 1 812", false),
            // It waits for a disk of the host: its work goes on after that.
            ("812 (virtax-cpu-0) D 1 812", true),
            ("812 (a) S (b) R 1 812", true),
            ("812 (virtax-cpu-0) X 0 0", false),
            ("", false),
        ] {
            assert_eq!(runs(stat.as_bytes()), does, "{stat}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_processor_s_thread_that_works_is_seen_to() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let stops = Arc::new(AtomicBool::new(false));
        let works = Arc::clone(&stops);
        let thread = std::thread::Builder::new()
            .name(format!("{PROCESSOR}7"))
            .spawn(move || {
                while !works.load(Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
                std::thread::park();
            })
            .unwrap();
        // It gives itself its name once it runs.
        while Threads::of_processors().0.is_empty() {
            std::thread::sleep(LOOKS_EVERY);
        }
        let long = Duration::from_millis(100);
        assert!(!comes(Some(&[]), long));
        stops.store(true, Ordering::Relaxed);
        assert!(comes(Some(&[]), Duration::from_secs(10)));
        assert!(comes(None, Duration::from_secs(10)));
        thread.thread().unpark();
        thread.join().unwrap();
        assert!(comes(Some(&[]), long));
        assert!(!comes(Some(&[]), Duration::ZERO));
    }
}
