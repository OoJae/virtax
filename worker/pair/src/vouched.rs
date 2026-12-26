//! What the cluster may have been told of a machine's standby.

/// The newest standby of one machine for which the machine's worker has told
/// the cluster, or may have, that nothing leaves without its yes.
///
/// From that word on the standby may take the machine over, and the word may be
/// agreed at any time after it was given, also when who gave it has long
/// forgotten. So a gate that is made anew, because the storage server started
/// again, is shut from the start for a standby that may have been vouched for,
/// and only for others is it open until their first yes ([`Gate`](crate::Gate)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Vouched(u64);

impl Vouched {
    /// What a program goes by for a machine that has standby number
    /// `generation` in the first copy of the agreed state it went by. Its last
    /// run may have vouched for that one and for each before it. For no later
    /// one: that first copy is newer than any its last run ever saw. A machine
    /// that has none there, or comes to this worker later, starts with the
    /// default.
    #[must_use]
    pub fn when_it_began(generation: u64) -> Self {
        Self(generation)
    }

    /// The word for standby number `generation` is given from now on. Before it
    /// leaves, not after.
    pub fn gives(&mut self, generation: u64) {
        self.0 = self.0.max(generation);
    }

    /// Whether the cluster may think that standby number `generation` counts,
    /// when the worker's own copy says `stands` of it.
    #[must_use]
    pub fn counts(self, generation: u64, stands: bool) -> bool {
        stands || generation <= self.0
    }
}

#[cfg(test)]
mod tests {
    use super::Vouched;

    #[test]
    fn what_may_have_been_said_counts_and_what_came_later_does_not() {
        let mut new = Vouched::default();
        assert!(!new.counts(1, false));
        assert!(new.counts(1, true), "the copy has it");
        new.gives(1);
        assert!(new.counts(1, false), "said, and not agreed yet");
        assert!(!new.counts(2, false));

        let mut again = Vouched::when_it_began(3);
        assert!(again.counts(3, false), "the last run may have said it");
        assert!(!again.counts(4, false));
        again.gives(2);
        assert!(again.counts(3, false), "nothing is taken back");
    }
}
