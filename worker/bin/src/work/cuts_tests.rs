use super::*;
use crate::state::{Boot, Phase, Volume};

fn machine(disks: &[&str]) -> Machine {
    let disk = |volume: &&str| Disk {
        name: (*volume).into(),
        volume: (*volume).into(),
    };
    Machine {
        interrupt_controller: crate::state::InterruptController::GicV3,
        most: None,
        shape: Shape {
            cpus: 1,
            memory: 1 << 20,
            boot: disks[0].into(),
            nets: Vec::new(),
        },
        boot: Boot::Firmware {
            firmware: "/firmware".into(),
        },
        disks: disks.iter().map(disk).collect(),
        on: Some("worker-1".into()),
        phase: Phase::Stopped,
        wanted: Phase::Running,
        from: None,
        regions: Vec::new(),
        moving: None,
        gently: None,
        held_still_at_most: None,
        arriving: None,
        begin: None,
    }
}

/// Each volume with its live layer.
fn state(volumes: &[(&str, &str)]) -> State {
    let mut state = State::new(1 << 20, Vec::new());
    for (volume, live) in volumes {
        let volume = VolumeName::from(*volume);
        state.volumes.insert(
            volume,
            Volume {
                size: 1 << 20,
                frozen: Vec::new(),
                live: Some((*live).into()),
                open: None,
                held: Some("worker-1".into()),
                left: None,
            },
        );
    }
    state
}

fn standby(closed: &[(&str, &str)]) -> StandsBy {
    let pair = Pair {
        generation: 1,
        run: 7,
    };
    let closed = closed
        .iter()
        .map(|(volume, live)| (VolumeName::from(*volume), LayerName::from(*live)))
        .collect();
    StandsBy {
        closed: Some(closed),
        ..StandsBy::of(pair, &machine(&["a", "b"]))
    }
}

#[test]
fn a_machine_goes_on_from_its_cut_only_as_it_was_in_it() {
    let state = state(&[("a", "a-9"), ("b", "b-9")]);
    let closed = standby(&[("a", "a-9"), ("b", "b-9")]);
    assert_eq!(closed.is_past(&state, &machine(&["a", "b"])), None);
    let more_memory = {
        let mut machine = machine(&["a", "b"]);
        machine.shape.memory *= 2;
        machine
    };
    for (what, other) in [
        ("a disk less", machine(&["a"])),
        ("a disk more", machine(&["a", "b", "c"])),
        ("more memory", more_memory),
    ] {
        assert!(closed.is_past(&state, &other).is_some(), "{what}");
    }
}

/// Whoever closed a disk writes a layer of its own from then on, so another one
/// tells that somebody else had the disk meanwhile.
#[test]
fn a_machine_goes_on_from_its_cut_only_with_the_disks_this_worker_closed_there() {
    let state = state(&[("a", "a-9"), ("b", "b-9")]);
    let machine = machine(&["a", "b"]);
    for (what, closed) in [
        ("one of them it did not close", standby(&[("a", "a-9")])),
        (
            "one of them was opened by another",
            standby(&[("a", "a-9"), ("b", "b-8")]),
        ),
        ("none", standby(&[])),
    ] {
        assert!(closed.is_past(&state, &machine).is_some(), "{what}");
    }
    let mut not_taken_over = standby(&[("a", "a-9"), ("b", "b-9")]);
    not_taken_over.closed = None;
    assert!(not_taken_over.is_past(&state, &machine).is_some());
}

/// A machine that says nothing and does little is soon left alone for four
/// seconds at a time. One that does much meanwhile is cut as often as it can be,
/// so that its next answer does not wait for all of that.
#[test]
fn a_quiet_machine_is_cut_less_often_the_less_it_stands_still_for_it() {
    let quiets = |stood: u64, times: usize| {
        let next = |quiet: &Duration| Some(quieter(*quiet, Duration::from_millis(stood)));
        let quiets = std::iter::successors(Some(QUIET_FOR), next);
        let millis = quiets.map(|quiet| quiet.as_millis());
        millis.take(times).collect::<Vec<_>>()
    };
    assert_eq!(quiets(1, 4), [1000, 2000, 4000, 4000]);
    assert_eq!(quiets(50, 4), [1000, 2000, 4000, 4000]);
    assert_eq!(quiets(75, 3), [1000, 1000, 1000]);
    assert_eq!(quiets(300, 3), [1000, 1000, 1000]);
}

#[test]
fn a_machine_gets_the_longer_to_come_to_rest_the_longer_it_stood_still() {
    let within = |stood| rests_within(Duration::from_millis(stood)).as_millis();
    assert_eq!([0, 1, 3, 12, 40].map(within), [100, 100, 120, 480, 1000]);
}

/// A machine whose memory changes faster than it goes over is given no cut that
/// what it sends would wait for. What is known of the pace is from rounds that are
/// large enough to tell.
#[test]
fn what_is_left_after_the_rounds_is_too_much_if_it_takes_longer_than_a_cut_may() {
    let mib = 1_u64 << 20;
    let second = Duration::from_secs(1);
    let pace = pace_of(110 * mib, second);
    assert_eq!(pace, 110 * mib);
    assert_eq!(pace_of(55 * mib, second / 2), pace);
    assert_eq!(pace_of(LEFT_AT_MOST - 1, second / 1000), 0);
    assert!(!is_too_much(219 * mib, pace));
    assert!(is_too_much(220 * mib, pace));
    assert!(!is_too_much(1 << 40, 0), "nothing is known of it");
}
