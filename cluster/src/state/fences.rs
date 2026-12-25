//! The fences, from rules 1010: the layers of a volume that was recovered from
//! a worker, for as long as that worker may still write to them.

use super::derived::{Derived, LayerRef};
use super::kinds::Feeds;
use super::table::{Field, Kind};
use crate::proto;

/// The fences, by the worker that lost the volume, the layer and the volume:
/// put by a recovery (`apply::recover`), and taken out by the worker's word
/// that it writes no more to the layer, or with the worker once it is off for
/// good.
pub struct Fences;

crate::index!(
    /// The fences of a worker for a volume it lost.
    pub FenceByVolume on Fences: (String, String) = |fence| {
        Some((fence.node.clone(), fence.volume.clone()))
    }
);
crate::indexes!(pub FenceIndexes for Fences { FenceByVolume });

impl Field for Fences {
    const FIELD: &'static str = "fences";
    type Key = (String, String, String);
    type Row = proto::Fence;
}

impl Kind for Fences {
    type Indexes = FenceIndexes;

    fn key(row: &proto::Fence) -> (String, String, String) {
        (row.node.clone(), row.layer.clone(), row.volume.clone())
    }
}

/// A fence refers to its layer: whatever else no longer does, the layer's
/// places are nobody else's while the worker may still write to them.
impl Feeds for Fences {
    fn feed(derived: &mut Derived, before: Option<&Self::Row>, after: Option<&Self::Row>) {
        let layer = |row: &proto::Fence| LayerRef::Disk(row.layer.clone());
        derived.layers.moved(before.map(layer), after.map(layer));
    }
}
