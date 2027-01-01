use std::ops::Range;
use std::time::{Duration, Instant};

/// How long after the loss of its connection a write that was on it may still
/// land: what the network, or a target that hangs, had of it by then.
pub const LANDS_LATE_MOST: Duration = Duration::from_secs(60);

/// Where writes were on their way as their connections were lost. Each was
/// sent again or has failed; the first one of it may land all the same, over
/// whatever was written there since.
#[derive(Debug, Default)]
pub(crate) struct Astray(Vec<(Range<u64>, Instant)>);

/// Where a server before may have left writes on their way: no one can say.
pub const ANYWHERE: Range<u64> = 0..u64::MAX;

impl Astray {
    pub fn note(&mut self, at: Range<u64>, now: Instant) {
        self.forget_landed(now);
        match self.0.last_mut() {
            // The commands of one long write, lost together.
            Some((last, since)) if last.end == at.start && *since == now => last.end = at.end,
            _ => self.0.push((at, now)),
        }
    }

    /// Whether a write to any of `at` may still land.
    pub fn is_any_in(&mut self, at: &Range<u64>, now: Instant) -> bool {
        self.forget_landed(now);
        self.0
            .iter()
            .any(|(lost, _)| lost.start < at.end && at.start < lost.end)
    }

    /// The same, but for those a server before may have left on their way.
    pub fn is_any_of_ours_in(&mut self, at: &Range<u64>, now: Instant) -> bool {
        self.forget_landed(now);
        self.0
            .iter()
            .any(|(lost, _)| *lost != ANYWHERE && lost.start < at.end && at.start < lost.end)
    }

    fn forget_landed(&mut self, now: Instant) {
        self.0
            .retain(|(_, since)| now.saturating_duration_since(*since) < LANDS_LATE_MOST);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_lost_with_its_connection_may_land_for_as_long_as_said_and_only_where_it_went() {
        let mut astray = Astray::default();
        let began = Instant::now();
        let later = |seconds| began + Duration::from_secs(seconds);
        assert!(!astray.is_any_in(&(0..u64::MAX), began));
        astray.note(4096..8192, began);
        astray.note(8192..12288, began);
        astray.note(1 << 20..(1 << 20) + 512, later(30));
        for (at, may) in [
            (0..4096, false),
            (0..4097, true),
            (12287..12288, true),
            (12288..1 << 20, false),
            ((1 << 20) + 511..1 << 21, true),
        ] {
            assert_eq!(astray.is_any_in(&at, later(59)), may, "{at:?}");
        }
        assert!(!astray.is_any_in(&(0..1 << 20), later(60)));
        assert!(astray.is_any_in(&(1 << 20..1 << 21), later(89)));
        astray.note(ANYWHERE, later(80));
        let free = 0..4096;
        assert!(astray.is_any_in(&free, later(80)));
        assert!(!astray.is_any_of_ours_in(&free, later(80)));
        assert!(astray.is_any_of_ours_in(&(1 << 20..1 << 21), later(89)));
        assert!(!astray.is_any_of_ours_in(&(0..u64::MAX), later(90)));
        assert!(!astray.is_any_in(&(0..u64::MAX), later(140)));
        assert!(astray.0.is_empty(), "nothing is kept of what has landed");
    }
}
