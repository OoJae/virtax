//! A disk whose machine has a standby: a flush is answered only once the
//! standby has said yes to a question that left after the pool had what was
//! written before the flush.

use std::net::SocketAddr;

use virtax_pair::{Key, Message, Pair};
use virtax_storage::engine::{Sends, Stands, StandsBy, Word};

use super::*;

/// The standby of a machine, which a test has answer or not.
#[derive(Default)]
struct Standby {
    asked: Mutex<Vec<Message>>,
    stands: Mutex<Vec<Pair>>,
}

impl Sends for Standby {
    fn send(&self, _: SocketAddr, datagram: &[u8]) {
        let message = Key::default().opens(datagram).expect("one of ours");
        if matches!(message, Message::Asks { .. }) {
            self.asked.lock().expect("asked").push(message);
        }
    }
}

impl Standby {
    /// The one `engine` asks from now on.
    fn of(engine: &Engine) -> Arc<Self> {
        let standby = Arc::new(Self::default());
        let hears = Arc::clone(&standby);
        let sends = Arc::clone(&standby) as Arc<dyn Sends>;
        engine.gates().go_by(sends, move |stands: Stands| {
            hears.stands.lock().expect("stands").push(stands.pair);
        });
        standby
    }

    fn asked(&self) -> Vec<Message> {
        std::mem::take(&mut *self.asked.lock().expect("asked"))
    }

    /// Says yes to each question that left since the last look.
    fn answers(&self, engine: &Engine) {
        let asked = self.asked();
        assert!(!asked.is_empty(), "it is asked");
        for asks in asked {
            engine.gates().hears(&yes_to(asks));
        }
    }
}

fn yes_to(asks: Message) -> Message {
    let Message::Asks {
        machine,
        asker,
        question,
        ..
    } = asks
    else {
        panic!("no question: {asks:?}");
    };
    Message::Yes {
        machine,
        asker,
        question,
    }
}

fn stands_by(generation: u64, agreed_to: u64, counts: bool) -> Word {
    Word {
        machine: String::from("db"),
        generation,
        standby: Some(StandsBy {
            run: 7,
            at: SocketAddr::from(([127, 0, 0, 1], 7000)),
            counts,
            goes_on: false,
            key: Key::default(),
        }),
        agreed_to,
    }
}

/// `v` with a standby that has answered once.
fn with_a_standby() -> (Written, Arc<Standby>) {
    let v = Written::new(true);
    let standby = Standby::of(&v.engine);
    v.engine
        .gates()
        .word(&volume(), stands_by(1, 1, false))
        .expect("a number");
    standby.answers(&v.engine);
    assert_eq!(standby.stands.lock().expect("stands").len(), 1);
    (v, standby)
}

#[test]
fn a_flush_asks_the_standby_only_once_the_pool_has_it_and_waits_for_its_yes() {
    let (mut v, standby) = with_a_standby();
    v.pushes.hold("v-0");
    v.write(0, 1);
    let flushed = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    v.pushes.let_one_go("v-0");
    v.pushes.until_held("v-0", Sent::Flush);
    assert_eq!(standby.asked(), [], "written there and not yet flushed");
    v.pushes.let_go("v-0");
    until("the standby is asked", || {
        !standby.asked.lock().expect("asked").is_empty()
    });
    assert!(waits(&flushed), "the pool has it, the standby said nothing");
    check_in_the_pool(&v.place, &v.model);
    standby.answers(&v.engine);
    answered(&flushed).expect("a flush");

    let nothing_new = flush(&v.disk);
    assert!(waits(&nothing_new), "the standby is asked for this one too");
    standby.answers(&v.engine);
    assert!(answered_at_once(&nothing_new));
}

#[test]
fn a_disk_opened_with_a_standby_that_counts_waits_for_it_from_its_first_flush() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    wish(&place, "v", true);
    {
        let mut state = place.record.state.lock().expect("record");
        let record = state.volumes.get_mut(&volume()).expect("the record");
        record.gate = Some(stands_by(1, 1, true));
    }
    let engine = place.worker("worker-0");
    let standby = Standby::of(&engine);
    let disk = engine.warm(&volume()).expect("warm");
    let flushed = flush(&disk);
    assert!(waits(&flushed));
    standby.answers(&engine);
    assert!(answered_at_once(&flushed));

    // It ends, and the disk goes on alone.
    let flushed = flush(&disk);
    let alone = Word {
        standby: None,
        ..stands_by(1, 2, true)
    };
    engine.gates().word(&volume(), alone).expect("a number");
    assert!(answered_at_once(&flushed));
    assert!(answered_at_once(&flush(&disk)));
}

#[test]
fn a_flush_that_waits_for_the_standby_is_let_go_of_with_the_disk() {
    let (mut v, standby) = with_a_standby();
    v.write(0, 1);
    let flushed = flush(&v.disk);
    until("the standby is asked", || {
        !standby.asked.lock().expect("asked").is_empty()
    });
    v.engine.release(&volume(), SOON).expect("a release");
    v.engine.give_up_volume(&volume()).expect("given up");
    assert!(waits(&flushed), "its standby has not said yes");
    let Written { disk, .. } = v;
    drop(disk);
    assert_eq!(
        flushed.recv_timeout(SOON).err(),
        Some(std::sync::mpsc::RecvTimeoutError::Disconnected),
        "neither answered nor failed: its vmm keeps it for the next start"
    );
}

/// How long the longest flush waits for the pool, as the server tells the
/// standby that it does: not the time it waits for the standby itself.
#[test]
fn a_flush_kept_by_the_pool_is_seen_and_one_kept_by_the_standby_is_not() {
    let (mut v, standby) = with_a_standby();
    assert_eq!(v.engine.longest_flush(), None);
    v.pushes.hold("v-0");
    v.write(0, 1);
    let first = flush(&v.disk);
    v.pushes.until_held("v-0", Sent::Write);
    thread::sleep(Duration::from_millis(30));
    let _second = flush(&v.disk);
    let long = v.engine.longest_flush().expect("one waits");
    assert!(
        long >= Duration::from_millis(30),
        "the first one's: {long:?}"
    );
    v.pushes.let_go("v-0");
    until("the standby is asked", || {
        !standby.asked.lock().expect("asked").is_empty()
    });
    until("the pool has both", || v.engine.longest_flush().is_none());
    assert!(waits(&first));
}
