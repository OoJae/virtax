//! The parts of the lab that run on the host, outside every machine it judges:
//!
//! - [`disk`]: a disk with a volatile cache, and what a power cut leaves of it
//! - [`nbd`]: that disk served to a virtual machine
//! - [`wire`]: the network between the virtual machines, with links to cut
//! - [`ledger`]: the small service inside the machine that writes, syncs, answers
//! - [`client`]: the client outside, and its log
//! - [`judge`]: the verdict over that log
//!
//! Nothing here needs root, and nothing here is part of virtax.

pub mod client;
pub mod control;
pub mod dice;
pub mod disk;
pub mod judge;
pub mod ledger;
pub mod nbd;
pub mod wire;
