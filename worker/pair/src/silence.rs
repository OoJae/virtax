//! When a worker counts as silent. No safety rests on anything here: a wrong
//! answer costs a machine its standby for a while, or a restart, and never a
//! write that was answered.

use std::time::Duration;

/// How long the two workers of a machine hear nothing of each other before one
/// of them asks the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Waits {
    /// The standby, before it takes the machine over. It is the longer of the
    /// two: when only the link between them is cut, the worker is the first to
    /// ask, and the machine stays where it runs.
    pub standby: Duration,
    /// The machine's worker, before it goes on without a standby.
    pub worker: Duration,
}

/// At level restart a standby that is wrong about it restarts the machine.
pub const RESTARTS: Waits = Waits {
    standby: Duration::from_millis(1000),
    worker: Duration::from_millis(300),
};

/// At level continue it costs next to nothing: the machine goes on where it
/// was, on the standby. And there are clients that wait. One whose segment got
/// no answer sends it again after about 0.2, 0.7 and 1.6 s, so the machine has
/// to be there before the second of these, or it is missed until the third.
pub const CONTINUES: Waits = Waits {
    standby: Duration::from_millis(320),
    worker: Duration::from_millis(150),
};

/// How often each says that it lives.
pub const BEATS_EVERY: Duration = Duration::from_millis(20);

/// How long a question waits for its yes before it is sent again.
pub const ASKS_AGAIN_AFTER: Duration = Duration::from_millis(2);

/// How long a worker may be without the pool or the cluster before it says so
/// in its beats.
pub const AILS_AFTER: Duration = Duration::from_secs(10);

/// How long a worker's program may be gone while its storage server lives,
/// before the standby of a machine that only this program can cut takes it over.
/// One that starts again needs less, and ends the standby itself.
pub const NO_PROGRAM_AFTER: Duration = Duration::from_secs(5);

/// Since when nothing was heard of somebody. Times are since whatever moment
/// the caller counts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Silence {
    since: Duration,
    looked: Duration,
    longest: Duration,
}

impl Silence {
    /// Counts from `now`: one is not silent before it had the time to speak.
    #[must_use]
    pub fn from(now: Duration) -> Self {
        Self {
            since: now,
            looked: now,
            longest: Duration::ZERO,
        }
    }

    /// Something was heard.
    pub fn heard(&mut self, now: Duration) {
        self.longest = self.longest.max(now.saturating_sub(self.since));
        self.since = self.since.max(now);
    }

    /// The longest that nothing was heard for, and then something was: how near
    /// one that lives came to be taken for dead.
    #[must_use]
    pub fn longest(&self) -> Duration {
        self.longest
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
