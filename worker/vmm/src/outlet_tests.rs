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
                goes_on: false,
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
    let stands = outlet.hears(alone(4, 1), false, nothing).expect("heard");
    assert_eq!(stands, None);
    assert_eq!(sends(&outlet).try_recv(), Ok(()));
}

#[test]
fn a_machine_whose_standby_counts_sends_nothing_from_its_start_without_a_yes() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    let word = standby.word(1, true, 5);
    assert_eq!(outlet.hears(word, false, nothing).expect("heard"), None);
    assert!(outlet.is_used() && !outlet.is_open());
    let left = sends(&outlet);
    let first = standby.asked(None);
    let second = standby.asked(Some(&first.0));
    assert!(waits(&left));
    standby.yes(&second);
    left.recv_timeout(SOON).expect("it may leave");
    assert_eq!(outlet.stands(), Some(pair(1)));
    let again = outlet.hears(standby.word(1, true, 6), false, nothing);
    assert_eq!(again.expect("heard"), Some(pair(1)));
}

#[test]
fn a_new_standby_holds_what_is_sent_after_its_first_yes() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    outlet
        .hears(standby.word(1, false, 5), false, nothing)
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
    outlet.hears(alone(1, 6), false, nothing).expect("heard");
    assert_eq!(left.try_recv(), Ok(()), "that standby has ended");
    let late = outlet.hears(standby.word(1, true, 5), false, nothing);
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
    outlet.hears(word, false, looks).expect("heard");
    assert!(!outlet.is_open());
    let looks = || {
        assert!(!outlet.is_used() && outlet.is_open());
        turned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    outlet.hears(alone(1, 6), false, looks).expect("heard");
    assert_eq!(turned.load(Ordering::SeqCst), 2);
}

#[test]
fn a_machine_whose_nets_cannot_be_held_has_no_standby_that_stands() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    let word = || standby.word(1, false, 5);
    let fails = || Err(anyhow::anyhow!("no vhost"));
    assert!(matches!(
        outlet.hears(word(), false, fails),
        Err(Unheard::Unheld(_))
    ));
    assert!(outlet.is_open());
    assert_eq!(sends(&outlet).try_recv(), Ok(()));
    // The same word is no old one when it is said again.
    outlet.hears(word(), false, nothing).expect("heard");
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
    outlet.hears(word, false, nothing).expect("heard");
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

/// Says that a standby that goes on from cuts stands by.
fn by_cuts(outlet: &Arc<Outlet>, standby: &Standby, generation: u64, counts: bool, at: u64) {
    let word = standby.word(generation, counts, at);
    outlet.hears(word, true, nothing).expect("heard");
}

#[test]
fn what_a_machine_sends_leaves_once_its_standby_has_a_later_cut() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    by_cuts(&outlet, &standby, 1, false, 5);
    assert!(outlet.is_used() && outlet.is_open());
    assert_eq!(sends(&outlet).try_recv(), Ok(()), "it was not cut yet");
    assert!(
        !outlet.is_held(pair(1), 1),
        "nor is a cut held that never was"
    );

    outlet.cut(pair(1), 1).expect("the first cut");
    assert!(!outlet.is_open() && outlet.stands().is_none());
    let second = sends(&outlet);
    assert!(outlet.is_held(pair(1), 1));
    assert_eq!(outlet.stands(), Some(pair(1)));
    assert!(waits(&second), "it is not in the first cut");

    outlet.cut(pair(1), 2).expect("the second cut");
    let third = sends(&outlet);
    assert!(waits(&second), "nobody has the second cut yet");
    assert!(outlet.is_held(pair(1), 2));
    assert_eq!(second.try_recv(), Ok(()));
    assert!(waits(&third));

    // Cuts nobody has are passed over by a later one.
    outlet.cut(pair(1), 3).expect("the third cut");
    let fourth = sends(&outlet);
    outlet.cut(pair(1), 7).expect("a later cut");
    assert!(outlet.is_held(pair(1), 7));
    assert_eq!((third.try_recv(), fourth.try_recv()), (Ok(()), Ok(())));
    // An older word that comes late takes nothing back.
    assert!(outlet.is_held(pair(1), 3));
    let fifth = sends(&outlet);
    assert!(outlet.is_held(pair(1), 7) && waits(&fifth));
    assert_eq!(outlet.begun(pair(1)), Some(7));
}

/// Whoever cuts the machine hears at once that something waits, whether it came
/// before the question or after it, and hears nothing of what is in a cut that
/// was begun.
#[tokio::test(start_paused = true)]
async fn whoever_cuts_hears_when_something_waits_for_the_next_cut() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    by_cuts(&outlet, &standby, 1, false, 5);
    let is_told = async |generation| {
        let waits = outlet.waits(pair(generation));
        tokio::time::timeout(Duration::from_secs(1), waits)
            .await
            .is_ok()
    };
    assert!(!is_told(1).await, "it was not cut yet");
    outlet.cut(pair(1), 1).expect("the first cut");
    assert!(!is_told(1).await, "it sent nothing");

    let _first = sends(&outlet);
    assert!(is_told(1).await && is_told(1).await);
    assert!(!is_told(2).await, "that is no standby of it");
    outlet.cut(pair(1), 2).expect("the second cut");
    assert!(!is_told(1).await, "it is in the cut that is under way");

    let later = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        sends(&outlet)
    };
    let (told, _second) = tokio::join!(is_told(1), later);
    assert!(told, "it came while somebody waited for it");
    assert!(outlet.is_held(pair(1), 2));
    assert!(is_told(1).await, "it is not in the cut that was held");
}

#[test]
fn a_cut_has_a_new_number_and_is_for_the_machines_standby() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    assert_eq!(outlet.cut(pair(1), 1), Err(NoCut::NoStandby));
    outlet
        .hears(standby.word(1, false, 5), false, nothing)
        .expect("heard");
    assert_eq!(
        outlet.cut(pair(1), 1),
        Err(NoCut::NoStandby),
        "this one is asked"
    );
    by_cuts(&outlet, &standby, 2, false, 6);
    assert_eq!(outlet.cut(pair(1), 1), Err(NoCut::NoStandby));
    outlet.cut(pair(2), 4).expect("a cut");
    assert_eq!(outlet.cut(pair(2), 4), Err(NoCut::Before(4)));
    assert_eq!(outlet.cut(pair(2), 3), Err(NoCut::Before(4)));
    let left = sends(&outlet);
    assert!(!outlet.is_held(pair(1), 4) && !outlet.is_held(pair(2), 5));
    assert!(waits(&left));
}

#[test]
fn what_waits_for_a_standby_that_ended_leaves() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    by_cuts(&outlet, &standby, 1, false, 5);
    outlet.cut(pair(1), 1).expect("a cut");
    let left = sends(&outlet);
    // The same standby is said again: nothing changes.
    by_cuts(&outlet, &standby, 1, true, 6);
    assert!(waits(&left));
    // An older word is none.
    outlet.hears(alone(1, 5), false, nothing).expect("heard");
    assert!(waits(&left));
    outlet.hears(alone(1, 7), false, nothing).expect("heard");
    assert_eq!(left.try_recv(), Ok(()));
    assert!(outlet.is_open() && !outlet.is_used());

    // Another one right after it: it was never cut for that one.
    by_cuts(&outlet, &standby, 2, false, 8);
    outlet.cut(pair(2), 1).expect("a cut");
    let left = sends(&outlet);
    by_cuts(&outlet, &standby, 3, false, 9);
    assert_eq!(left.try_recv(), Ok(()));
    assert!(outlet.is_open());
}

/// The vmm was started anew while the machine had a standby that may take it
/// over from a cut of the vmm before.
#[test]
fn a_machine_whose_standby_counts_sends_nothing_before_that_is_settled() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    by_cuts(&outlet, &standby, 1, true, 5);
    let left = sends(&outlet);
    assert!(!outlet.is_open() && waits(&left));
    assert_eq!(outlet.stands(), None);
    outlet.hears(alone(1, 6), false, nothing).expect("heard");
    assert_eq!(left.try_recv(), Ok(()));
}

/// The level changes, each time with a new standby.
#[test]
fn what_waits_goes_by_how_the_next_standby_is_told() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    outlet
        .hears(standby.word(1, true, 5), false, nothing)
        .expect("heard");
    let first = standby.asked(None);
    let left = sends(&outlet);
    assert!(waits(&left));
    by_cuts(&outlet, &standby, 2, false, 6);
    assert_eq!(left.try_recv(), Ok(()), "that standby has ended");
    standby.yes(&first);
    outlet.cut(pair(2), 1).expect("a cut");
    let left = sends(&outlet);
    assert!(waits(&left));

    // One that is asked and counts: what waited waits for its yes.
    outlet
        .hears(standby.word(3, true, 7), false, nothing)
        .expect("heard");
    assert!(waits(&left) && !outlet.is_open());
    let mut asks = standby.asked(Some(&first.0));
    while !matches!(asks.0, Message::Asks { question, .. } if question.pair == pair(3)) {
        asks = standby.asked(Some(&asks.0));
    }
    let asks = standby.asked(Some(&asks.0));
    standby.yes(&asks);
    left.recv_timeout(SOON).expect("it may leave");
}

/// Every frame goes in a cut that has it: with eight threads that send while
/// the machine is cut, none leaves with a cut that was begun before it came.
#[test]
fn nothing_leaves_with_a_cut_that_was_begun_before_it_came() {
    let (outlet, standby) = (Outlet::new(), Standby::new());
    by_cuts(&outlet, &standby, 1, false, 5);
    outlet.cut(pair(1), 1).expect("a cut");
    let (held, over) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let early = Arc::new(AtomicUsize::new(0));
    let left = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (outlet, over) = (outlet.clone(), over.clone());
            let (held, early, left) = (held.clone(), early.clone(), left.clone());
            std::thread::spawn(move || {
                let mut sent = 0;
                while !over.load(Ordering::SeqCst) {
                    let begun = outlet.begun(pair(1)).expect("a standby");
                    let (held, early, left) = (held.clone(), early.clone(), left.clone());
                    outlet.comes(move || {
                        let held = held.load(Ordering::SeqCst) as u64;
                        early.fetch_add(usize::from(held <= begun), Ordering::SeqCst);
                        left.fetch_add(1, Ordering::SeqCst);
                    });
                    sent += 1;
                    if sent % 64 == 0 {
                        std::thread::yield_now();
                    }
                }
                sent
            })
        })
        .collect();
    for number in 2..400 {
        outlet.cut(pair(1), number).expect("a cut");
        held.store(number as usize, Ordering::SeqCst);
        assert!(outlet.is_held(pair(1), number));
    }
    over.store(true, Ordering::SeqCst);
    let sent: usize = threads
        .into_iter()
        .map(|thread| thread.join().expect("no panic"))
        .sum();
    held.store(400, Ordering::SeqCst);
    outlet.cut(pair(1), 400).expect("a cut");
    assert!(outlet.is_held(pair(1), 400));
    assert_eq!(
        (left.load(Ordering::SeqCst), early.load(Ordering::SeqCst)),
        (sent, 0)
    );
}
