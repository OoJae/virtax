//! How a program of a worker has what a machine is told wait for a yes of the
//! machine's standby.
//!
//! The rules are those of [`virtax_pair`]. Here is what they leave out: the
//! gates of one program ([`Gates`]), what waits at them, when a question
//! leaves and when it is asked again, and the sockets ([`Asking`]). The storage
//! server has a gate for each disk, where flushes wait; a machine's monitor has
//! one, where all waits that the machine sends.

mod asking;
mod gates;

pub use asking::{Asking, Lives};
pub use gates::{Gated, Gates, Passed, Sends, Stands, StandsBy, Then, Word};
/// Why a gate could not be made: the system gave no number for it.
pub use getrandom::Error as NoNumber;
