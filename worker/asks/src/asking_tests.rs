use std::panic::AssertUnwindSafe;
use std::sync::mpsc::channel;

use virtax_pair::Message;

use super::*;
use crate::gates::{StandsBy, Word};

const SOON: Duration = Duration::from_secs(30);

fn key() -> Key {
    Key::of(Some("a test node key"))
}

/// A standby's program, as far as a storage server sees it.
struct Standby {
    socket: UdpSocket,
}

impl Standby {
    fn at(address: &str) -> Self {
        let socket = UdpSocket::bind(address).expect("a socket");
        socket.set_read_timeout(Some(SOON)).expect("a limit");
        Self { socket }
    }

    fn hears(&self) -> (Message, SocketAddr) {
        let mut bytes = [0; 1024];
        let (long, from) = self.socket.recv_from(&mut bytes).expect("a datagram");
        let message = key().opens(&bytes[..long]).expect("one of ours");
        (message, from)
    }

    /// The next datagram that is a question.
    fn asked(&self) -> (Message, SocketAddr) {
        loop {
            let (message, from) = self.hears();
            if matches!(message, Message::Asks { .. }) {
                return (message, from);
            }
        }
    }

    fn word(&self) -> Word {
        Word {
            machine: String::from("db"),
            generation: 1,
            standby: Some(StandsBy {
                run: 7,
                at: self.socket.local_addr().expect("an address"),
                counts: true,
                goes_on: false,
                key: key(),
            }),
            agreed_to: 1,
        }
    }
}

fn asks_and_is_answered(standby: &Standby) {
    let gates = Arc::new(Gates::<String>::new(true));
    let (tells, told) = channel();
    let tells = std::sync::Mutex::new(tells);
    let beat = Beat {
        no_cluster: false,
        no_program: false,
        no_pool: true,
    };
    let lives = Lives {
        node: String::from("a"),
        beat: Box::new(move || beat),
    };
    let asking = Asking::begin(&gates, Some(lives), move |stands| {
        let _ = tells.lock().expect("the words").send(stands);
    })
    .expect("sockets");
    let volume = String::from("v");
    let gated = gates.opens(&volume, Some(standby.word()));
    let gated = gated.expect("a number");

    // The first question is lost: it comes again by itself.
    let (lost, _) = standby.asked();
    let (asks, from) = standby.asked();
    assert_eq!(lost, asks);
    let Message::Asks {
        machine,
        asker,
        question,
        ..
    } = asks
    else {
        unreachable!("a question");
    };
    let yes = Message::Yes {
        machine,
        asker,
        question,
    };
    let forged = [Key::of(Some("another key")), Key::of(None)].map(|key| key.seals(&yes));
    let [other, unmarked] = forged.map(|bytes| bytes.expect("a short name"));
    for noise in [
        &b"no message of ours"[..],
        &[0; 2000],
        &[],
        &other,
        &unmarked,
    ] {
        standby.socket.send_to(noise, from).expect("sent");
    }
    let again = standby.asked().0;
    assert_eq!(again, lost, "nobody has answered");
    let bytes = key().seals(&yes).expect("a short name");
    standby.socket.send_to(&bytes, from).expect("sent");
    let stands = told.recv_timeout(SOON).expect("its first yes");
    assert_eq!((stands.of, stands.pair), (volume, question.pair));

    // From here on it hears only that the server lives, and how it fares.
    let lives = Message::Lives {
        node: String::from("a"),
        beat,
    };
    while standby.hears().0 != lives {}
    let began = Instant::now();
    drop(asking);
    assert!(began.elapsed() < Duration::from_secs(2), "it ends soon");
    drop(gated);
}

#[test]
fn a_standby_is_asked_until_it_answers_and_hears_that_the_server_lives() {
    asks_and_is_answered(&Standby::at("127.0.0.1:0"));
}

#[test]
fn a_standby_is_asked_over_the_newer_addresses_too() {
    // A host may be without them.
    if UdpSocket::bind("[::1]:0").is_ok() {
        asks_and_is_answered(&Standby::at("[::1]:0"));
    }
}

/// Some systems tell the next one who listens on a socket that an earlier
/// datagram of it found nobody.
#[test]
fn a_standby_whose_program_is_not_there_yet_is_heard_once_it_is() {
    let gone = Standby::at("127.0.0.1:0");
    let word = gone.word();
    let at = word.standby.expect("a standby").at;
    drop(gone);
    let gates = Arc::new(Gates::<String>::new(true));
    let (tells, told) = channel();
    let tells = std::sync::Mutex::new(tells);
    let _asking = Asking::begin(&gates, None, move |stands| {
        let _ = tells.lock().expect("the words").send(stands);
    })
    .expect("sockets");
    let _gated = gates
        .opens(&String::from("v"), Some(word))
        .expect("a number");
    std::thread::sleep(Duration::from_millis(50));
    let standby = Standby::at(&at.to_string());
    let (asks, from) = standby.asked();
    let Message::Asks {
        machine,
        asker,
        question,
        ..
    } = asks
    else {
        unreachable!("a question");
    };
    let yes = Message::Yes {
        machine,
        asker,
        question,
    };
    let bytes = key().seals(&yes).expect("a short name");
    standby.socket.send_to(&bytes, from).expect("sent");
    told.recv_timeout(SOON).expect("its first yes");
}

/// What waited for the yes is done by the thread that hears it, and may have
/// had the last hold on all of this.
#[test]
fn the_thread_that_hears_a_yes_may_be_the_one_to_end_it() {
    let standby = Standby::at("127.0.0.1:0");
    let gates = Arc::new(Gates::<()>::new(false));
    let asking = Asking::begin(&gates, None, |_| {}).expect("sockets");
    let gated = gates.opens(&(), Some(standby.word())).expect("a number");
    let (ends, ended) = channel();
    gated.comes(Box::new(move |_| {
        let by = std::thread::current().name().map(str::to_owned);
        let ends_well = std::panic::catch_unwind(AssertUnwindSafe(|| drop(asking)));
        let _ = ends.send((by, ends_well.is_ok()));
    }));
    // One question is of the gate, and a later one of what waits.
    let (by, ends_well) = loop {
        if let Ok(ended) = ended.try_recv() {
            break ended;
        }
        let (asks, from) = standby.asked();
        let Message::Asks {
            machine,
            asker,
            question,
            ..
        } = asks
        else {
            unreachable!("a question");
        };
        let yes = Message::Yes {
            machine,
            asker,
            question,
        };
        let bytes = key().seals(&yes).expect("a short name");
        standby.socket.send_to(&bytes, from).expect("sent");
        if let Ok(ended) = ended.recv_timeout(Duration::from_secs(1)) {
            break ended;
        }
    };
    assert_eq!(by.as_deref(), Some("standby-answers"));
    assert!(ends_well, "it does not wait for itself");
}

/// The word that it is over may come just before a turn, when nothing is left
/// that would end the wait after it.
#[test]
fn it_ends_also_when_that_is_said_just_before_a_turn() {
    let gates = Arc::new(Gates::<()>::new(true));
    let (turns, turning) = channel();
    let beat = move || {
        let _ = turns.send(());
        std::thread::sleep(Duration::from_millis(300));
        Beat {
            no_cluster: false,
            no_program: false,
            no_pool: false,
        }
    };
    let lives = Lives {
        node: String::from("a"),
        beat: Box::new(beat),
    };
    let asking = Asking::begin(&gates, Some(lives), |_| {}).expect("sockets");
    turning.recv_timeout(SOON).expect("its first turn");
    let (ends, ended) = channel();
    std::thread::spawn(move || {
        drop(asking);
        let _ = ends.send(());
    });
    ended.recv_timeout(SOON).expect("it ends");
}
