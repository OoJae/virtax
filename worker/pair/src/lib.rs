//! The rules between a machine's worker and its standby.
//!
//! A machine that is to outlive its worker by itself has a standby: a second
//! worker, named by an agreed change, that starts the machine from the pool
//! when the first one is gone. Nobody can tell a worker that is gone from one
//! that is only cut off, so the standby may be wrong about it. Two promises
//! keep that from ever costing a write that was answered:
//!
//! - what the machine is told is safe waits, on its worker, for a **yes** of
//!   the standby that was asked for after it was ready ([`Gate`]). That begins
//!   before the cluster is told that the standby may take over ([`Vouched`]);
//! - the standby says yes only while it has not begun to take the machine
//!   over, and once it has begun it never says it again ([`Witness`]).
//!
//! A standby that has the machine's memory as well, at level continue, is sent
//! one cut of it after the other. What the machine sends waits there until the
//! standby has a cut that was begun later, and from the moment it begins to take
//! the machine over it takes no other ([`Witness::holds`]).
//!
//! So whatever was answered was in the pool before the standby began, and it
//! begins before it reads the pool. Who goes on is not decided here: the
//! cluster agrees on one of the two, and each reads the outcome in its own
//! copy of the agreed state. Silence and clocks ([`silence`]) only ever start
//! a question.
//!
//! Everything here is a plain state and what happens to it. Nothing waits,
//! sends or looks at a clock, so a test can put these same rules through every
//! order of events within small bounds (`cluster/tests/standby.rs`).

pub mod gate;
pub mod key;
pub mod message;
pub mod silence;
pub mod vouched;
pub mod witness;

pub use gate::{Agreed, Gate, Passage, Ticket};
pub use key::Key;
pub use message::{Beat, Message, Question};
pub use silence::Silence;
pub use vouched::Vouched;
pub use witness::Witness;

/// One standby of one machine, as the cluster agreed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pair {
    /// How many standbys the machine had been given with this one: no two of
    /// them ever have the same number.
    pub generation: u64,
    /// The run of the standby's worker program that may say yes, by the number
    /// it drew when it started. A program that starts again has forgotten what
    /// it promised, and has another number.
    pub run: u64,
}
