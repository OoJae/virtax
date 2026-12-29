use virtax_machine::proto::{Level, Phase, Protection};

use super::machines_by_level;
use crate::proto::{Placed, Standby};
use crate::state::{Machines, State};

#[test]
fn the_protected_gauge_counts_the_machines_by_level_and_by_whether_it_holds() {
    let mut state = State::default();
    let machine = |id: &str, level: Option<Level>, safe: bool, stands: Option<bool>| Placed {
        id: id.to_owned(),
        phase: Phase::Running.into(),
        protection: level.map(|level| Protection {
            level: level.into(),
            safe,
        }),
        standby: stands.map(|stands| Standby {
            node: String::from("worker-1"),
            stands,
            ..Default::default()
        }),
        ..Default::default()
    };
    for row in [
        machine("mch_a", None, false, None),
        machine("mch_b", Some(Level::Disk), true, None),
        machine("mch_c", Some(Level::Disk), false, None),
        machine("mch_d", Some(Level::Restart), true, Some(true)),
        machine("mch_e", Some(Level::Restart), true, Some(false)),
        machine("mch_f", Some(Level::Restart), true, None),
        machine("mch_g", Some(Level::Continue), true, Some(true)),
        machine("mch_h", Some(Level::Continue), true, Some(true)),
        machine("mch_i", Some(Level::Continue), false, Some(true)),
    ] {
        let Ok(_) = state.put::<Machines>(row);
    }
    for (id, phase) in [("mch_j", Phase::Stopped), ("mch_k", Phase::Hibernated)] {
        let Ok(_) = state.put::<Machines>(Placed {
            phase: phase.into(),
            ..machine(id, Some(Level::Continue), true, None)
        });
    }
    assert_eq!(
        machines_by_level(&state),
        [("disk", [1, 1]), ("restart", [1, 2]), ("continue", [2, 1])]
    );
    assert_eq!(
        machines_by_level(&State::default()),
        [("disk", [0, 0]), ("restart", [0, 0]), ("continue", [0, 0])],
        "every level is told of, also where it has no machine"
    );
}
