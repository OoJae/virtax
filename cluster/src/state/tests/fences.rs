//! The fences: what they feed, and their index by the volume.

use std::collections::BTreeMap;

use super::derived::fed_is_built_again;
use crate::proto;
use crate::state::derived::{Derived, LayerRef};
use crate::state::{FenceByVolume, Fences, State};

fn fence(node: u64, layer: u64, volume: u64) -> proto::Fence {
    proto::Fence {
        node: format!("w{node}"),
        layer: format!("l{layer}"),
        volume: format!("d{volume}"),
    }
}

/// A fence keeps its layer, as a volume whose chain has it does: a layer two
/// workers may still write to is let go only once neither does.
#[test]
fn what_the_fences_feed_is_what_their_rows_make_after_every_write() {
    fed_is_built_again::<Fences>(
        2_000,
        |dice| fence(dice.roll(3), dice.roll(6), dice.roll(2)),
        |state| {
            let mut wanted = Derived::default();
            for row in state.table::<Fences>().in_order() {
                wanted.layers.add(LayerRef::Disk(row.layer.clone()));
            }
            wanted
        },
    );
}

#[test]
fn a_volume_a_worker_lost_is_found_by_its_fences_for_as_long_as_one_is_left() {
    let mut state = State::from(proto::State::default());
    let mut wanted: BTreeMap<(String, String), u64> = BTreeMap::new();
    for (node, layer, volume) in [(1, 1, 1), (1, 2, 1), (2, 1, 1), (1, 3, 2)] {
        let row = fence(node, layer, volume);
        *wanted
            .entry((row.node.clone(), row.volume.clone()))
            .or_default() += 1;
        let Ok(_) = state.put::<Fences>(row);
    }
    for (value, count) in &wanted {
        assert_eq!(
            state.table::<Fences>().count::<FenceByVolume>(value),
            *count
        );
    }
    let of_d1 = (String::from("w1"), String::from("d1"));
    for (layer, left) in [("l1", 1), ("l2", 0)] {
        state.delete::<Fences>(&(of_d1.0.clone(), String::from(layer), of_d1.1.clone()));
        assert_eq!(state.table::<Fences>().count::<FenceByVolume>(&of_d1), left);
    }
}
