//! A standby that has the machine's memory as well, and goes on with it from the
//! last cut it was sent.

use super::*;
use crate::apply::fabric_tests::{connected, net_named};
use crate::apply::{held, volume};
use crate::rules::CONTINUE;
use crate::state::Regions;
use proto::lost::End;

const GIB: u64 = 1 << 30;

/// [`waiting`], at level continue.
fn waiting() -> State {
    let mut state = super::waiting().with_rules(CONTINUE);
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Continue)));
    state
}

/// The same, and w2 has its first cut of it.
fn stood_by() -> State {
    let mut state = waiting();
    gets(&mut state, "w2");
    says_it_stands(&mut state, 1);
    state
}

fn log_at(layer: &str, end: u64, sequence: u64) -> proto::LogAt {
    proto::LogAt {
        layer: String::from(layer),
        end,
        sequence,
    }
}

/// Where the last cut that w2 has says each disk of m1 was.
fn its_cut() -> Vec<proto::LogAt> {
    vec![log_at("boot-live", 4096, 7), log_at("data-live", 12288, 9)]
}

fn goes_on(on: &str, attempt: &str, at: Vec<proto::LogAt>) -> Change {
    let Change::Recover(change) = takes_over(on, 1, 102, attempt) else {
        unreachable!("it is a take-over");
    };
    Change::Recover(proto::Recover { at, ..change })
}

/// Where each layer of `disk` is to be closed that is not closed at its end.
fn closed_at(state: &State, disk: &str) -> Vec<(String, End)> {
    let lost = volume(state, disk).expect("the disk").lost.clone();
    lost.into_iter()
        .flat_map(|lost| lost.layers)
        .filter_map(|layer| Some((layer.layer, layer.at?)))
        .collect()
}

fn at(layer: &str, end: u64, sequence: u64) -> Vec<(String, End)> {
    vec![(String::from(layer), End { end, sequence })]
}

fn regions(state: &State) -> Vec<proto::MachineRegion> {
    let regions = state.table::<Regions>();
    regions.of_machine("m1").cloned().collect()
}

/// The memory of m1 lies on two layers besides what it wrote itself.
fn has_regions(state: &mut State) {
    let region = |at: u64, layer: &str| proto::MemoryRegion {
        at,
        size: GIB / 2,
        layers: vec![String::from(layer)],
    };
    let are = vec![region(0, "of-boot"), region(GIB / 2, "of-more")];
    let said = proto::Regions {
        machine: String::from("m1"),
        are,
        ..Default::default()
    };
    done::<proto::Noted>(report(state, "w1", Reported::Regions(said)));
}

fn changes_its_shape(state: &mut State, change: impl FnOnce(&mut model::Shape)) {
    held::change_of(state, "m1", |machine| {
        change(machine.shape.as_mut().expect("its shape"));
    });
}

fn agreed(state: &mut State, change: Change) {
    let outcome = apply(state, change);
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

fn captured(point: &str) -> Change {
    let disk_of = |name: &str, disk: &str| proto::CapturedDisk {
        name: String::from(name),
        disk: format!("{point}-{disk}"),
        live: format!("{disk}-{point}"),
    };
    Change::CaptureMachine(proto::CaptureMachine {
        machine: String::from("m1"),
        point: String::from(point),
        disks: vec![
            disk_of(crate::apply::BOOT_BLOCK, "boot"),
            disk_of("data", "data"),
        ],
        ..Default::default()
    })
}

#[test]
fn a_standby_goes_on_with_the_machine_from_its_last_cut() {
    let mut state = waiting();
    has_regions(&mut state);
    gets(&mut state, "w2");
    let machine = machine_at(&state, "m1").expect("the machine");
    let standby_of = machine.standby.as_ref().expect("a standby");
    assert_eq!(standby_of.continues, machine.shape, "it is built like that");
    says_it_stands(&mut state, 1);

    let had = regions(&state);
    assert_eq!(had.len(), 2);
    done::<proto::Recovering>(apply(&mut state, goes_on("w2", "a1", its_cut())));
    assert_eq!(stands(&state, "m1"), "Stopped on w2, wanted Running");
    assert_eq!(closed_at(&state, "boot"), at("boot-live", 4096, 7));
    assert_eq!(closed_at(&state, "data"), at("data-live", 12288, 9));
    assert_eq!(
        regions(&state),
        had,
        "its memory lies on them on w2 as well"
    );

    closes_it(&mut state, "w2", "boot", "boot-2");
    closes_it(&mut state, "w2", "data", "data-2");
    becomes(&mut state, "w2", "m1", Phase::Running);
    done::<proto::Noted>(report(&mut state, "w2", waits("m1", 1)));
    gets(&mut state, "w3");
    assert_eq!(standby(&state), "w3 in 103 for w2, number 2");
}

/// Asked for again, as its answer was lost, it is the one it was.
#[test]
fn a_take_over_from_a_cut_that_is_asked_for_twice_is_answered_as_the_first() {
    let mut state = stood_by();
    let asked = goes_on("w2", "a1", its_cut());
    let first: proto::Recovering = done(apply(&mut state, asked.clone()));
    let before = state.encode_to_vec();
    let second: proto::Recovering = done(apply(&mut state, asked));
    assert_eq!(first, second);
    assert_eq!(before, state.encode_to_vec());
}

/// One disk closed at its end and another at the cut would be of two ages.
#[test]
fn a_standby_that_goes_on_names_the_cut_of_every_disk_and_of_nothing_else() {
    let mut state = stood_by();
    let [boot, data] = [log_at("boot-live", 1, 1), log_at("data-live", 2, 2)];
    let not_so = [
        vec![],
        vec![boot.clone()],
        vec![data.clone()],
        vec![boot.clone(), data.clone(), log_at("data-base", 3, 3)],
        vec![boot.clone(), data.clone(), data.clone()],
        vec![boot, log_at("data-base", 3, 3)],
    ];
    for at in not_so {
        assert_eq!(
            why(refused_whole(&mut state, goes_on("w2", "a1", at.clone()))),
            "the cut it would go on from is not one of its disks as they are",
            "{at:?}"
        );
    }

    // One that starts the machine anew has none, and nor has an operator.
    let mut state = super::stood_by().with_rules(CONTINUE);
    why(refused_whole(&mut state, goes_on("w2", "a1", its_cut())));
    let mut change = recovery(&state, machine("m1"), "w1", "w3", "a1");
    change.standby = Some(proto::JudgedWith {
        generation: 1,
        heard: crate::apply::recover::heard(&state, "w2"),
    });
    change.at = its_cut();
    why(refused_whole(&mut state, Change::Recover(change.clone())));
    change.at.clear();
    done::<proto::Recovering>(apply(&mut state, Change::Recover(change)));
    assert!(closed_at(&state, "boot").is_empty());
}

/// It died with only one of the disks closed: a third worker has the other one
/// as old as that, though its log goes on.
#[test]
fn whoever_closes_the_other_disk_closes_it_at_the_same_cut() {
    let mut state = stood_by();
    done::<proto::Recovering>(apply(&mut state, goes_on("w2", "a1", its_cut())));
    closes_it(&mut state, "w2", "boot", "boot-2");
    recovers(&mut state, machine("m1"), "w2", "w3", "a2");
    assert_eq!(stands(&state, "m1"), "Stopped on w3, wanted Running");
    assert_eq!(closed_at(&state, "data"), at("data-live", 12288, 9));
    assert!(
        closed_at(&state, "boot").is_empty(),
        "what w2 wrote since is all there is of it"
    );
}

#[test]
fn a_machine_gets_one_only_as_it_can_be_gone_on_with() {
    let mut state = super::waiting();
    assert_eq!(
        refused(refused_whole(&mut state, protects("m1", Level::Continue))),
        "Malformed",
        "the rules do not have it"
    );
    let mut state = state.with_rules(CONTINUE);
    changes_its_shape(&mut state, |shape| {
        shape.most = Some(model::Most {
            cpus: 16,
            memory: 4 * GIB + 1,
        });
    });
    let too_big = "level continue takes machines of at most 4 GiB of memory, and this one may be grown to more";
    let refusal = refused_whole(&mut state, protects("m1", Level::Continue));
    assert_eq!(why_none(refusal), too_big);
    changes_its_shape(&mut state, |shape| {
        shape.most = Some(model::Most {
            cpus: 16,
            memory: 4 * GIB,
        });
    });
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Continue)));

    // While a point of it is taken its disks go on in other layers.
    done::<model::Point>(apply(&mut state, captured("p1")));
    assert_eq!(
        why_none(refused_whole(&mut state, stand_by("w2"))),
        "a point of it is not ready yet (one that a power cut cut short never is: remove it)"
    );
    let removed = proto::RemovePoint {
        point: String::from("p1"),
    };
    agreed(&mut state, Change::RemovePoint(removed));
    gets(&mut state, "w2");
}

#[test]
fn a_machine_that_could_never_be_gone_on_with_is_not_created_at_that_level() {
    let mut state = super::waiting().with_rules(CONTINUE);
    done::<model::Network>(connected(&mut state, "far", Some("172.16.4.0/24"), 10042));
    for id in ["big", "small"] {
        disk(&mut state, id);
    }
    let create = |disk: &str, memory: u64| {
        let mut machine = to_create(&format!("of-{disk}"), "w1", &[disk]);
        machine.start = Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                architecture: None,
                disk: String::from(disk),
                size: Some(model::Size {
                    cpus: 2,
                    memory,
                    most: None,
                }),
            })),
        });
        proto::CreateProtected {
            machine: Some(machine),
            level: Level::Continue as i32,
        }
    };
    let big = Change::CreateProtected(create("big", 4 * GIB + 1));
    assert_eq!(
        why_none(refused_whole(&mut state, big)),
        "level continue takes machines of at most 4 GiB of memory"
    );
    let mut on_it = create("big", GIB);
    let machine = on_it.machine.as_mut().expect("what is created");
    machine.devices.push(net_named("eth0", "far"));
    assert_eq!(
        why_none(refused_whole(&mut state, Change::CreateProtected(on_it))),
        "level continue does not take machines with a net on a connected network"
    );
    let small = Change::CreateProtected(create("small", 4 * GIB));
    done::<proto::Placed>(apply(&mut state, small));
}

#[test]
fn whatever_makes_another_machine_of_it_or_has_it_stand_still_ends_the_standby() {
    type Does = fn(&mut State);
    let ends: [(&str, Does); 12] = [
        ("a point is taken", |state| {
            agreed(state, captured("p1"));
        }),
        ("a disk is copied", |state| {
            let copy = proto::CopyDisk {
                id: String::from("copy"),
                disk: String::from("data"),
                live: String::from("copy-live"),
                source_live: String::from("data-next"),
                ..Default::default()
            };
            agreed(state, Change::CopyDisk(copy));
        }),
        ("a disk goes on in another layer", |state| {
            let frozen = proto::reported::Frozen {
                frozen: String::from("data"),
                live: String::from("data-next"),
                ..Default::default()
            };
            done::<proto::Noted>(report(state, "w1", Reported::Frozen(frozen)));
        }),
        ("a disk is plugged", |state| {
            disk(state, "more");
            agreed(state, plug("m1", "more"));
        }),
        ("a disk is unplugged", |state| unplugs(state, "m1", "data")),
        ("it gets more memory", |state| {
            let resize = proto::ResizeMachine {
                machine: String::from("m1"),
                cpus: None,
                memory: Some(2 * GIB),
            };
            agreed(state, Change::ResizeMachine(resize));
        }),
        ("it is to pause", |state| {
            agreed(state, Change::PauseMachine(pause("m1")));
        }),
        ("it is to hibernate", |state| {
            agreed(state, hibernate("m1"));
        }),
        ("it is to stop", |state| {
            let stop = proto::StopMachine {
                machine: String::from("m1"),
                force: false,
                grace: 60,
            };
            agreed(state, Change::StopMachine(stop));
        }),
        ("it moves", |state| {
            let moves = proto::MoveMachine {
                machine: String::from("m1"),
                to: String::from("w3"),
                ..Default::default()
            };
            agreed(state, Change::MoveMachine(moves));
        }),
        ("level restart is enough", |state| {
            agreed(state, protects("m1", Level::Restart));
        }),
        ("the standby's program starts again", |state| {
            begins(state, "w2", 202);
        }),
    ];
    for (what, does) in ends {
        let mut state = waiting();
        changes_its_shape(&mut state, |shape| {
            shape.most = Some(model::Most {
                cpus: 16,
                memory: 4 * GIB,
            });
        });
        gets(&mut state, "w2");
        says_it_stands(&mut state, 1);
        does(&mut state);
        assert_eq!(standby(&state), "none, 1 so far", "{what}");
        assert_eq!(
            why(refused_whole(&mut state, goes_on("w2", "late", its_cut()))),
            "the machine does not have that standby any more",
            "{what}"
        );
    }
}

/// From level restart to continue the standby has no memory of the machine yet.
#[test]
fn a_machine_that_is_to_continue_from_now_on_gets_a_new_standby() {
    let mut state = super::stood_by().with_rules(CONTINUE);
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Continue)));
    assert_eq!(standby(&state), "none, 1 so far");
    gets(&mut state, "w2");
    assert_eq!(standby(&state), "w2 in 102 for w1, number 2");
    done::<proto::Placed>(apply(&mut state, protects("m1", Level::Continue)));
    assert_eq!(standby(&state), "w2 in 102 for w1, number 2");
}
