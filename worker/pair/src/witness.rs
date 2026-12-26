//! The standby's side: who may say yes, and until when.

use std::collections::BTreeMap;

use crate::Pair;
use crate::message::Question;

/// What a worker's program knows of the machines it is the standby of. It
/// says yes for each until it begins to take that machine over, and never
/// after that.
///
/// The promise is kept in memory alone. A program that starts again has
/// forgotten it, but draws another number, and the cluster names the number of
/// the one that promised: nobody asks the new one for a yes of the old one's,
/// and it gives none.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Witness {
    run: u64,
    machines: BTreeMap<String, StandsBy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct StandsBy {
    generation: u64,
    /// The machine's worker has said that nothing leaves without a yes: only
    /// from then on may the machine be taken over.
    stands: bool,
    /// It began to take it over: no yes any more.
    over: bool,
}

/// A machine this worker is named the standby of, as its own copy of the
/// agreed state has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Named {
    pub machine: String,
    pub pair: Pair,
    pub stands: bool,
}

impl Witness {
    /// The witness of a program that drew `run` when it started.
    #[must_use]
    pub fn new(run: u64) -> Self {
        Self {
            run,
            machines: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn run(&self) -> u64 {
        self.run
    }

    /// Takes in every machine the agreed state names this worker the standby
    /// of. One it names for another run of the program is not this one's to
    /// speak for. One it does not name any more is forgotten, with what was
    /// promised for it: its generation never comes back.
    pub fn agreed(&mut self, named: impl IntoIterator<Item = Named>) {
        let mut machines = BTreeMap::new();
        for Named {
            machine,
            pair,
            stands,
        } in named
        {
            if pair.run != self.run {
                continue;
            }
            let over = self
                .machines
                .get(&machine)
                .is_some_and(|known| known.generation == pair.generation && known.over);
            machines.insert(
                machine,
                StandsBy {
                    generation: pair.generation,
                    stands,
                    over,
                },
            );
        }
        self.machines = machines;
    }

    /// Whether it says yes to `question` about `machine`.
    #[must_use]
    pub fn says_yes(&self, machine: &str, question: Question) -> bool {
        question.pair.run == self.run
            && self
                .machines
                .get(machine)
                .is_some_and(|known| known.generation == question.pair.generation && !known.over)
    }

    /// Begins to take `machine` over: from here on it says yes no more, in this
    /// generation, whatever comes of it. The standby to name to the cluster;
    /// none when the machine cannot be taken over, because this is not its
    /// standby, or its worker has not said yet that nothing leaves without a
    /// yes. Asked again it says the same: the word to the cluster may be lost.
    pub fn takes_over(&mut self, machine: &str) -> Option<Pair> {
        let known = self
            .machines
            .get_mut(machine)
            .filter(|known| known.stands)?;
        known.over = true;
        Some(Pair {
            generation: known.generation,
            run: self.run,
        })
    }

    /// Whether it has begun to take `machine` over, and has not heard how that
    /// ended.
    #[must_use]
    pub fn has_begun(&self, machine: &str) -> bool {
        self.machines.get(machine).is_some_and(|known| known.over)
    }

    /// The machines it is the standby of, and whether each may be taken over.
    pub fn machines(&self) -> impl Iterator<Item = (&str, bool)> {
        self.machines
            .iter()
            .map(|(machine, known)| (machine.as_str(), known.stands))
    }
}

#[cfg(test)]
#[path = "witness_tests.rs"]
mod tests;
