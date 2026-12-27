//! When the machine's processors are at rest: they have done what they had to
//! and wait for something to come.
//!
//! A cut begins best then. After one, the machine pays anew for each page that it
//! writes, so one that is cut in the middle of its work does that work slowly, and
//! what it sends at the end of it waits for yet another cut.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::time::Duration;

use tokio::time::Instant;

/// The processors are looked at this often, and are at rest once none ran this
/// many times in a row.
const LOOKS_EVERY: Duration = Duration::from_millis(1);
const LOOKS: u32 = 6;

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

/// Waits until the machine's processors are at rest, `within` this long, and says
/// whether they are.
pub async fn comes(within: Duration) -> bool {
    if within.is_zero() {
        return false;
    }
    let threads = Threads::of_processors();
    comes_once(|| threads.run(), within).await
}

async fn comes_once(run: impl Fn() -> bool, within: Duration) -> bool {
    let until = Instant::now() + within;
    let mut rested = 0;
    loop {
        rested = if run() { 0 } else { rested + 1 };
        if rested == LOOKS {
            return true;
        }
        if Instant::now() + LOOKS_EVERY > until {
            return false;
        }
        tokio::time::sleep(LOOKS_EVERY).await;
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    const LONG: Duration = Duration::from_millis(100);

    /// How long it takes until processors that run at `runs`, in milliseconds
    /// from the start, are found at rest.
    async fn found(runs: impl Fn(u128) -> bool) -> Option<u128> {
        let began = Instant::now();
        let found = comes_once(|| runs(began.elapsed().as_millis()), LONG).await;
        found.then(|| began.elapsed().as_millis())
    }

    #[tokio::test(start_paused = true)]
    async fn processors_are_at_rest_once_none_ran_for_a_while() {
        assert_eq!(found(|_| false).await, Some(5));
        assert_eq!(found(|at| at < 20).await, Some(25));
        // Between two pieces of work they do not rest for long enough.
        assert_eq!(found(|at| at < 40 && at % 5 == 0).await, Some(41));
    }

    #[tokio::test(start_paused = true)]
    async fn processors_that_never_rest_are_waited_for_only_so_long() {
        let began = Instant::now();
        assert_eq!(found(|_| true).await, None);
        assert_eq!(began.elapsed(), LONG);
        let looked = Cell::new(false);
        assert!(!comes_once(|| looked.replace(true), Duration::from_micros(1)).await);
        assert_eq!(began.elapsed(), LONG);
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
    #[tokio::test]
    async fn a_processor_s_thread_that_works_is_seen_to() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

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
            tokio::time::sleep(LOOKS_EVERY).await;
        }
        assert!(!comes(LONG).await);
        stops.store(true, Ordering::Relaxed);
        assert!(comes(Duration::from_secs(10)).await);
        thread.thread().unpark();
        thread.join().unwrap();
        assert!(comes(LONG).await);
    }
}
