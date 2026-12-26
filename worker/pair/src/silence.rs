//! When a worker counts as silent. No safety rests on anything here: a wrong
//! answer costs a machine its standby for a while, or a restart, and never a
//! write that was answered.

use std::time::Duration;

/// How long a standby hears nothing of a machine's worker before it takes the
/// machine over. It is the longer of the two: when only the link between them
/// is cut, the worker is the first to ask the cluster, and the machine stays
/// where it runs.
pub const STANDBY_WAITS: Duration = Duration::from_millis(1000);

/// How long a machine's worker hears nothing of the standby before it goes on
/// without one.
pub const WORKER_WAITS: Duration = Duration::from_millis(300);

/// How often each says that it lives.
pub const BEATS_EVERY: Duration = Duration::from_millis(20);

/// How long a question waits for its yes before it is sent again.
pub const ASKS_AGAIN_AFTER: Duration = Duration::from_millis(2);

/// How long a worker may be without the pool or the cluster before it says so
/// in its beats.
pub const AILS_AFTER: Duration = Duration::from_secs(10);

/// Since when nothing was heard of somebody. Times are since whatever moment
/// the caller counts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Silence {
    since: Duration,
    looked: Duration,
}

impl Silence {
    /// Counts from `now`: one is not silent before it had the time to speak.
    #[must_use]
    pub fn from(now: Duration) -> Self {
        Self {
            since: now,
            looked: now,
        }
    }

    /// Something was heard.
    pub fn heard(&mut self, now: Duration) {
        self.since = self.since.max(now);
    }

    /// Whether nothing was heard for `long`, looked at every `BEATS_EVERY` or
    /// so. A listener that did not run itself for a while heard nothing in
    /// that time for its own reasons: that time does not count, or a program
    /// that was held up would find everybody dead at once.
    pub fn is_silent(&mut self, now: Duration, long: Duration) -> bool {
        let slept = now.saturating_sub(self.looked);
        self.looked = self.looked.max(now);
        if slept > long / 2 {
            self.since = self.since.max(now);
        }
        now.saturating_sub(self.since) >= long
    }
}

#[cfg(test)]
#[path = "silence_tests.rs"]
mod tests;
