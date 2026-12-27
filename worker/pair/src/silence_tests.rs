use super::*;

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Looks every 20 ms from `from` to `to`; when it was first found silent.
fn looks(silence: &mut Silence, from: u64, to: u64) -> Option<u64> {
    (from..=to)
        .step_by(20)
        .find(|now| silence.is_silent(ms(*now), ms(300)))
}

#[test]
fn it_is_silent_once_nothing_was_heard_for_as_long_as_that() {
    let mut silence = Silence::from(ms(0));
    assert_eq!(looks(&mut silence, 0, 280), None);
    silence.heard(ms(290));
    assert_eq!(looks(&mut silence, 300, 1000), Some(600));
}

#[test]
fn a_listener_that_was_held_up_does_not_find_everybody_dead() {
    let mut silence = Silence::from(ms(0));
    silence.heard(ms(100));
    assert_eq!(looks(&mut silence, 0, 100), None);
    assert!(!silence.is_silent(ms(5000), ms(300)), "it slept itself");
    assert_eq!(looks(&mut silence, 5020, 6000), Some(5300));
    assert_eq!(silence.longest(), ms(100), "what it slept is not counted");
    silence.heard(ms(6010));
    silence.heard(ms(6030));
    assert_eq!(silence.longest(), ms(1010));
}

#[test]
fn a_worker_waits_less_than_its_standby() {
    for waits in [RESTARTS, CONTINUES] {
        assert!(waits.worker * 2 < waits.standby);
        assert!(BEATS_EVERY * 5 < waits.worker);
    }
}
