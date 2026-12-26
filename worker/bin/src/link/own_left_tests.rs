//! A volume this worker let go at a switch and has again, brought back, is
//! answered to the storage server with where this worker let it go, so that
//! a pool short of it is refused, as it is when the cluster still says it.

use super::*;
use crate::state::LiveLeft;

fn asked_for(live: &str, left: Option<wire::LiveLeft>) -> wire::Answered {
    wire::Answered {
        question: 3,
        to: Some(wire::answered::To::Volume(wire::VolumeAnswer {
            volume: Some(wire::Volume {
                name: "dsk_a".into(),
                size: 1 << 30,
                chain: vec![
                    wire::Layer {
                        layer: "dsk_a.frozen".into(),
                        is: wire::layer::Is::Frozen.into(),
                    },
                    wire::Layer {
                        layer: live.into(),
                        is: wire::layer::Is::Live.into(),
                    },
                ],
                open: Some("worker-0".into()),
                left,
                flushes_wait: false,
                gate: None,
                forget_first: false,
                lost: None,
            }),
            segments: Vec::new(),
        })),
    }
}

fn left_of(answered: &wire::Answered) -> Option<wire::LiveLeft> {
    match &answered.to {
        Some(wire::answered::To::Volume(answer)) => answer.volume.as_ref()?.left.clone(),
        _ => None,
    }
}

fn own(layer: &str) -> BTreeMap<VolumeName, LiveLeft> {
    BTreeMap::from([(
        VolumeName::from("dsk_a"),
        LiveLeft {
            layer: LayerName::from(layer),
            end: 9 * 4096,
            sequence: 7,
        },
    )])
}

#[test]
fn a_volume_the_record_says_nothing_of_is_answered_with_where_this_worker_let_it_go() {
    let heard = Hearing::default();
    heard.keep_left(own("dsk_a.live"));
    let answered = heard.with_own_left(asked_for("dsk_a.live", None));
    assert_eq!(
        left_of(&answered),
        Some(wire::LiveLeft {
            layer: "dsk_a.live".into(),
            end: 9 * 4096,
            sequence: 7,
        })
    );
}

#[test]
fn what_the_record_says_is_answered_as_it_is() {
    let heard = Hearing::default();
    heard.keep_left(own("dsk_a.live"));
    let said = wire::LiveLeft {
        layer: "dsk_a.live".into(),
        end: 12 * 4096,
        sequence: 9,
    };
    let answered = heard.with_own_left(asked_for("dsk_a.live", Some(said.clone())));
    assert_eq!(left_of(&answered), Some(said));
}

#[test]
fn a_release_point_of_another_live_layer_is_not_answered() {
    let heard = Hearing::default();
    heard.keep_left(own("dsk_a.older"));
    let answered = heard.with_own_left(asked_for("dsk_a.live", None));
    assert_eq!(left_of(&answered), None);
}

#[test]
fn a_volume_this_worker_no_longer_holds_is_answered_without_one() {
    let heard = Hearing::default();
    heard.keep_left(own("dsk_a.live"));
    heard.keep_left(BTreeMap::new());
    let answered = heard.with_own_left(asked_for("dsk_a.live", None));
    assert_eq!(left_of(&answered), None);
}

/// The log of a lost volume goes on to where the worker it was lost with
/// stopped, past where this one let it go for it.
#[test]
fn a_lost_volume_is_answered_with_what_is_lost_and_not_with_where_this_worker_let_it_go() {
    let heard = Hearing::default();
    heard.keep_left(own("dsk_a.live"));
    let lost = wire::Lost {
        attempt: "try-1".into(),
        layers: vec![wire::lost::Layer {
            layer: "dsk_a.live".into(),
            by: "worker-9".into(),
        }],
    };
    let mut asked = asked_for("dsk_a.live", None);
    let Some(wire::answered::To::Volume(answer)) = &mut asked.to else {
        panic!("a volume is answered");
    };
    answer.volume.as_mut().expect("the volume").lost = Some(lost.clone());
    let answered = heard.with_own_left(asked);
    assert_eq!(left_of(&answered), None);
    let Some(wire::answered::To::Volume(answer)) = answered.to else {
        panic!("a volume is answered");
    };
    assert_eq!(answer.volume.expect("the volume").lost, Some(lost));
}
