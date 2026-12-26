use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::time::Duration;

use virtax_asks::StandsBy;
use virtax_pair::{Key, Message};

use super::*;

const RUN: u64 = 7;
const SOON: Duration = Duration::from_secs(30);

/// The machine's standby, which answers when a test says so.
struct Standby(UdpSocket);

impl Standby {
    fn new() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").expect("a socket");
        socket.set_read_timeout(Some(SOON)).expect("a limit");
        Self(socket)
    }

    /// The next question that is not `but`, and who asked.
    fn asked(&self, but: Option<&Message>) -> (Message, SocketAddr) {
        let mut bytes = [0; 1024];
        loop {
            let (long, from) = self.0.recv_from(&mut bytes).expect("a datagram");
            let message = Key::default().opens(&bytes[..long]).expect("one of ours");
            assert!(
                matches!(message, Message::Asks { lives: false, .. }),
                "a vmm asks, and does not speak for its worker: {message:?}"
            );
            if Some(&message) != but {
                return (message, from);
            }
        }
    }

    fn yes(&self, (asks, from): &(Message, SocketAddr)) {
        let Message::Asks {
            machine,
            asker,
            question,
            ..
        } = asks.clone()
        else {
            unreachable!("a question");
        };
        let yes = Message::Yes {
            machine,
            asker,
            question,
        };
        let bytes = Key::default().seals(&yes).expect("a short name");
        self.0.send_to(&bytes, from).expect("sent");
    }

    fn word(&self, generation: u64, counts: bool, agreed_to: u64) -> Word {
        Word {
            standby: Some(StandsBy {
                run: RUN,
                at: self.0.local_addr().expect("an address"),
                counts,
                key: Key::default(),
            }),
            ..alone(generation, agreed_to)
        }
    }
}

fn alone(generation: u64, agreed_to: u64) -> Word {
    Word {
        machine: String::from("db"),
        generation,
        standby: None,
        agreed_to,
    }
}

fn pair(generation: u64) -> Pair {
    Pair {
        generation,
        run: RUN,
    }
}

/// Something that is ready to leave: that it left.
fn sends(outlet: &Arc<Outlet>) -> Receiver<()> {
    let (sender, left) = channel();
    outlet.comes(move || {
        let _ = sender.send(());
    });
    left
}

fn waits(left: &Receiver<()>) -> bool {
    left.try_recv() == Err(TryRecvError::Empty)
}

fn nothing() -> anyhow::Result<()> {
    Ok(())
}

#[test]
fn all_leaves_at_once_from_a_machine_without_a_standby() {
    let outlet = Outlet::new();
    assert!(outlet.is_open() && !outlet.is_used());
    assert_eq!(sends(&outlet).try_recv(), Ok(()));
    let stands = outlet.hears(alone(4, 1), nothing).expect("heard");
    assert_eq!(stands, None);
    assert_eq!(sends(&outlet).try_recv(), Ok(()));
}

#[test]
fn a_machine_whose_standby_counts_sends_nothing_from_its_start_without_a_yes() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    let word = standby.word(1, true, 5);
    assert_eq!(outlet.hears(word, nothing).expect("heard"), None);
    assert!(outlet.is_used() && !outlet.is_open());
    let left = sends(&outlet);
    let first = standby.asked(None);
    let second = standby.asked(Some(&first.0));
    assert!(waits(&left));
    standby.yes(&second);
    left.recv_timeout(SOON).expect("it may leave");
    assert_eq!(outlet.stands(), Some(pair(1)));
    let again = outlet.hears(standby.word(1, true, 6), nothing);
    assert_eq!(again.expect("heard"), Some(pair(1)));
}

#[test]
fn a_new_standby_holds_what_is_sent_after_its_first_yes() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    outlet
        .hears(standby.word(1, false, 5), nothing)
        .expect("heard");
    let first = standby.asked(None);
    assert_eq!(sends(&outlet).try_recv(), Ok(()), "it was never heard");
    standby.yes(&first);
    while outlet.stands().is_none() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let left = sends(&outlet);
    let asks = standby.asked(Some(&first.0));
    assert!(waits(&left));
    standby.yes(&asks);
    left.recv_timeout(SOON).expect("it may leave");

    let left = sends(&outlet);
    assert!(waits(&left));
    outlet.hears(alone(1, 6), nothing).expect("heard");
    assert_eq!(left.try_recv(), Ok(()), "that standby has ended");
    let late = outlet.hears(standby.word(1, true, 5), nothing);
    assert_eq!(late.expect("passed over"), None);
    assert!(outlet.is_open() && !outlet.is_used());
}

/// The standby is not asked, and so not said to stand, before the nets go by
/// the outlet, and they go by it until it is open.
#[test]
fn the_nets_turn_before_the_outlet_shuts_and_after_it_opens() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    let turned = AtomicUsize::new(0);
    let word = standby.word(1, true, 5);
    let looks = || {
        assert!(outlet.is_used() && outlet.is_open());
        turned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    outlet.hears(word, looks).expect("heard");
    assert!(!outlet.is_open());
    let looks = || {
        assert!(!outlet.is_used() && outlet.is_open());
        turned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    outlet.hears(alone(1, 6), looks).expect("heard");
    assert_eq!(turned.load(Ordering::SeqCst), 2);
}

#[test]
fn a_machine_whose_nets_cannot_be_held_has_no_standby_that_stands() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    let word = || standby.word(1, false, 5);
    let fails = || Err(anyhow::anyhow!("no vhost"));
    assert!(matches!(
        outlet.hears(word(), fails),
        Err(Unheard::Unheld(_))
    ));
    assert!(outlet.is_open());
    assert_eq!(sends(&outlet).try_recv(), Ok(()));
    // The same word is no old one when it is said again.
    outlet.hears(word(), nothing).expect("heard");
    standby.yes(&standby.asked(None));
    while outlet.stands().is_none() {
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[tokio::test]
async fn a_task_waits_for_the_yes_as_well() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    outlet.passes().await;
    let word = standby.word(1, true, 5);
    outlet.hears(word, nothing).expect("heard");
    let first = standby.asked(None);
    let waits = tokio::spawn({
        let outlet = outlet.clone();
        async move { outlet.passes().await }
    });
    let answers = tokio::task::spawn_blocking(move || {
        let asks = standby.asked(Some(&first.0));
        standby.yes(&asks);
    });
    answers.await.expect("answered");
    waits.await.expect("it may leave");
}
