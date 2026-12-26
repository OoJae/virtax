//! Three machines on one switch, each a socket as a hypervisor would hold it.

mod common;

use std::io::ErrorKind;
use std::os::unix::net::UnixDatagram;
use std::time::Duration;

use common::Place;
use outlive_lab::wire::{Switch, enlarge};

const ALL: [u8; 6] = [0xff; 6];

struct Machine {
    socket: UnixDatagram,
    card: [u8; 6],
}

impl Machine {
    fn new(place: &Place, name: &str, last: u8) -> Self {
        let socket = UnixDatagram::bind(place.join(&format!("{name}.vm"))).unwrap();
        socket.connect(place.join(&format!("{name}.sw"))).unwrap();
        enlarge(&socket).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        Self {
            socket,
            card: [2, 0, 0, 0, 0, last],
        }
    }

    fn send(&self, to: [u8; 6], text: &str) {
        let mut frame = [to, self.card].concat();
        frame.extend([0x88, 0xb5]);
        frame.extend(text.as_bytes());
        self.socket.send(&frame).unwrap();
    }

    fn hears(&self) -> Option<String> {
        let mut frame = [0; 2000];
        match self.socket.recv(&mut frame) {
            Ok(length) => Some(String::from_utf8_lossy(&frame[14..length]).into_owned()),
            Err(error) => {
                assert!(
                    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
                    "{error}"
                );
                None
            }
        }
    }
}

#[test]
fn frames_go_where_they_belong_and_not_over_a_way_that_is_cut() {
    let place = Place::new("wire");
    let switch = Switch::start(place.path(), &["a", "b", "c"]).unwrap();
    let [a, b, c] =
        [("a", 1), ("b", 2), ("c", 3)].map(|(name, last)| Machine::new(&place, name, last));
    let say = |words: &str| switch.obey(&words.split(' ').collect::<Vec<_>>());

    a.send(ALL, "who");
    assert_eq!(
        (b.hears(), c.hears()),
        (Some("who".into()), Some("who".into()))
    );
    b.send(a.card, "me");
    assert_eq!(
        (a.hears(), c.hears()),
        (Some("me".into()), None),
        "a is known by now"
    );

    say("cut a b").unwrap();
    a.send(b.card, "lost");
    a.send(ALL, "all");
    assert_eq!((b.hears(), c.hears()), (None, Some("all".into())));
    b.send(a.card, "lost");
    assert_eq!(a.hears(), None);
    assert!(say("stat").unwrap().contains("cut a > b"));

    say("heal").unwrap();
    say("cut a > b").unwrap();
    a.send(b.card, "lost");
    b.send(a.card, "one way");
    assert_eq!((a.hears(), b.hears()), (Some("one way".into()), None));

    say("heal a b").unwrap();
    say("cut c").unwrap();
    a.send(ALL, "again");
    assert_eq!((b.hears(), c.hears()), (Some("again".into()), None));
    assert!(say("cut a d").is_err());
}

/// A machine that is off, or that does not read, holds up nobody else.
#[test]
fn a_dead_machine_holds_up_nobody() {
    let place = Place::new("dead");
    let switch = Switch::start(place.path(), &["a", "b", "c"]).unwrap();
    let (a, b) = (Machine::new(&place, "a", 1), Machine::new(&place, "b", 2));
    b.send(ALL, "here");
    assert_eq!(a.hears(), Some("here".into()));
    for n in 0..200 {
        a.send(b.card, &format!("{n:01400}"));
    }
    let heard = std::iter::from_fn(|| b.hears()).count();
    assert_eq!(
        heard,
        200,
        "a few hundred full frames fit: {}",
        switch.obey(&["stat"]).unwrap()
    );
}

/// Roles that share a machine can be cut off one by one.
#[test]
fn one_service_of_a_machine_is_cut_and_the_others_go_on() {
    let place = Place::new("service");
    let switch = Switch::start(place.path(), &["w1", "ctl"]).unwrap();
    let (w1, ctl) = (
        Machine::new(&place, "w1", 1),
        Machine::new(&place, "ctl", 2),
    );
    let say = |words: &str| switch.obey(&words.split(' ').collect::<Vec<_>>());
    // TCP over IPv4 with a header of 24 bytes, from one port to another.
    let frame = |to: [u8; 6], by: [u8; 6], ports: [u16; 2]| {
        let mut frame = [to, by].concat();
        frame.extend([0x08, 0x00, 0x46, 0, 0, 28, 0, 0, 0x40, 0, 64, 6]);
        frame.extend([0; 14]);
        frame.extend(ports.iter().flat_map(|port| port.to_be_bytes()));
        frame
    };
    let crosses = |from: &Machine, to: &Machine, ports: [u16; 2]| {
        from.socket.send(&frame(to.card, from.card, ports)).unwrap();
        to.hears().is_some()
    };
    say("cut w1 ctl port 4420").unwrap();
    assert!(!crosses(&w1, &ctl, [50000, 4420]) && !crosses(&ctl, &w1, [4420, 50000]));
    assert!(crosses(&w1, &ctl, [50000, 7401]) && crosses(&ctl, &w1, [7401, 50000]));
    w1.send(ctl.card, "no packet at all");
    assert!(ctl.hears().is_some());
    assert!(say("stat").unwrap().contains("cut ctl > w1 port 4420"));
    say("heal w1 ctl port 4420").unwrap();
    assert!(crosses(&w1, &ctl, [50000, 4420]));
}
