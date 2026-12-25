//! What the rest of this crate needs of `blocks` and `vhost` where there is no
//! vhost, so that the engine, the orders and the link build and are tested on
//! macOS as they are. No disk is served: an Attach is answered Unimplemented.

#[allow(dead_code)]
#[path = "vhost/room.rs"]
mod room;

#[allow(unused_imports)]
pub mod vhost {
    pub use super::room::{BUDGET, FileSystem, Free, Room, Watcher};
    #[cfg(feature = "testing")]
    pub use super::room::{Waiting, reserve_for_tests};
}

pub mod blocks {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use virtax_machine::VolumeName;

    use super::vhost::Watcher;
    use crate::engine::Engine;
    use crate::link::Link;

    pub const SERVED: Duration = Duration::from_secs(5);

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum LetGo {
        Dropped,
        GivenUp,
    }

    /// No vmm ever has a volume here.
    pub struct Blocks;

    impl Blocks {
        pub fn new(_: Arc<Engine>, _: Arc<Link>, _: Arc<Watcher>, _: PathBuf, _: u16) -> Self {
            Self
        }

        pub fn open_count(&self) -> u64 {
            0
        }

        pub fn stop(&self) {}

        pub fn rings(&self, _: &VolumeName) -> usize {
            0
        }

        pub fn let_go(&self, _: &VolumeName, _: LetGo) {}

        pub fn grown(&self, _: &VolumeName) {}
    }

    impl crate::storage_server::Storage for Blocks {}

    // Called by the real one alone, at an Attach: not said to be unused here.
    const _: () = {
        let _ = Link::attached_unsaid;
    };
}
