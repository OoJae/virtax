//! Where what a machine is told waits for its standby's yes.

use crate::Pair;
use crate::message::Question;

/// What a worker's own copy of the agreed state says of a machine that is on
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Agreed {
    /// It has no standby. `generation` is the number of the last one it had,
    /// 0 when it never had one.
    Alone { generation: u64 },
    /// It has one.
    Standby {
        pair: Pair,
        /// Whether that one may be able to take the machine over by now: the
        /// cluster was told that nothing leaves without its yes, or may have
        /// been ([`Vouched`](crate::Vouched)).
        counts: bool,
    },
}

impl Agreed {
    fn generation(self) -> u64 {
        match self {
            Agreed::Alone { generation } => generation,
            Agreed::Standby { pair, .. } => pair.generation,
        }
    }
}

/// A gate: open while the machine has no standby, shut while it has one that
/// counts. What comes to it when it is shut passes with a yes that was asked
/// for after it came.
///
/// A new standby is asked at once, and the gate shuts with its first yes: one
/// that cannot be reached holds nothing up. Until every gate of the machine is
/// shut the cluster is not told that the standby counts, and until it is told
/// the standby takes nothing over. So nothing is lost of what passes before.
///
/// A gate is never opened by silence, by an error or by a program that starts
/// again. It opens when the worker's own copy of the agreed state shows that
/// the standby it was shut for is none any more: whoever ended that, the
/// standby cannot take the machine over from then on.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Gate {
    /// The machine's standby, which is asked.
    standby: Option<Pair>,
    /// Whether what comes waits for its yes.
    is_shut: bool,
    /// The newest generation it was told of. The agreed state never goes back,
    /// so anything older is an old word that comes late.
    newest: u64,
    /// The number of the last question that left.
    asked: u64,
    /// The number of the newest question whose yes came, or of the last one
    /// that left for an earlier standby: those are answered by nobody.
    settled: u64,
    /// The number of the question that has yet to leave for what came last.
    wanted: u64,
    /// Whether this standby has said yes at all.
    heard: bool,
}

/// What came to a shut gate and waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ticket {
    generation: u64,
    number: u64,
}

/// Whether what holds a ticket may go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Passage {
    Goes,
    Waits,
    /// The machine has another standby since, which was never asked: it takes
    /// a new ticket.
    Again,
}

impl Gate {
    /// A gate that is open, for a machine nothing is known of yet. Whoever
    /// makes one tells it what is agreed before anything comes to it.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes in what the worker's own copy of the agreed state says. Whether
    /// anything changed: what waits looks again then.
    pub fn agreed(&mut self, agreed: Agreed) -> bool {
        let known = self.standby.map_or(self.newest, |pair| pair.generation);
        if agreed.generation() < known {
            return false;
        }
        let (standby, counts) = match agreed {
            Agreed::Alone { .. } => (None, false),
            // One that has ended does not come back.
            Agreed::Standby { pair, .. }
                if self.standby.is_none() && pair.generation == self.newest =>
            {
                return false;
            }
            Agreed::Standby { pair, counts } => (Some(pair), counts),
        };
        self.newest = agreed.generation();
        if standby == self.standby {
            let shuts = counts && !self.is_shut;
            self.is_shut |= shuts;
            return shuts;
        }
        self.standby = standby;
        self.is_shut = counts;
        self.heard = false;
        self.settled = self.asked;
        // A new standby is asked at once, whether or not anything waits: only
        // its first yes shows that it can be reached.
        self.wanted = self.asked + u64::from(standby.is_some());
        true
    }

    /// Something is ready to go: written, flushed, or waiting to be sent. None
    /// when it may go at once. It is called only once the thing is ready, as a
    /// yes covers what was ready before it was asked for and nothing else.
    pub fn comes(&mut self) -> Option<Ticket> {
        let pair = self.shut_for()?;
        self.wanted = self.asked + 1;
        Some(Ticket {
            generation: pair.generation,
            number: self.wanted,
        })
    }

    /// The question to send now: a new one when something came since the last
    /// one left, the last one again while its yes has not come, none when
    /// there is nothing to ask. How often is for whoever sends it to say.
    pub fn asks(&mut self) -> Option<Question> {
        let pair = self.standby?;
        self.asked = self.asked.max(self.wanted);
        (self.asked > self.settled).then_some(Question {
            pair,
            number: self.asked,
        })
    }

    /// Whether something waits that no question has left for yet.
    #[must_use]
    pub fn has_new(&self) -> bool {
        self.standby.is_some() && self.wanted > self.asked
    }

    /// How many questions have left that no answer covers yet.
    #[must_use]
    pub fn on_their_way(&self) -> u64 {
        self.asked - self.settled
    }

    /// Whether its standby has yet to answer: the last question, or one that is
    /// still to be asked.
    #[must_use]
    pub fn is_unanswered(&self) -> bool {
        self.standby.is_some() && self.wanted.max(self.asked) > self.settled
    }

    /// The standby said yes to `question`: from its first one on the gate is
    /// shut. One of another standby, of another run of its program, or to a
    /// question that never left counts for nothing.
    pub fn yes(&mut self, question: Question) {
        let is_its = self.standby == Some(question.pair) && question.number <= self.asked;
        if is_its && question.number > self.settled {
            self.heard = true;
            self.is_shut = true;
            self.settled = question.number;
        }
    }

    #[must_use]
    pub fn passes(&self, ticket: Ticket) -> Passage {
        match self.shut_for() {
            None => Passage::Goes,
            Some(pair) if pair.generation != ticket.generation => Passage::Again,
            Some(_) if ticket.number <= self.settled => Passage::Goes,
            Some(_) => Passage::Waits,
        }
    }

    /// The standby this gate is shut for, once it has said yes: from then on
    /// nothing leaves without it, and it is known to answer. The worker tells
    /// the cluster so when all its gates for the machine say the same.
    #[must_use]
    pub fn stands(&self) -> Option<Pair> {
        self.shut_for().filter(|_| self.heard)
    }

    /// The standby this gate is shut for.
    #[must_use]
    pub fn shut_for(&self) -> Option<Pair> {
        self.standby.filter(|_| self.is_shut)
    }
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod tests;
