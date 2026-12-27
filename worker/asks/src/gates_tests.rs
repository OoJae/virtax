use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::thread;

use super::*;

const MACHINE: &str = "db";
const NODE: &str = "a";
const SOON: Duration = Duration::from_secs(30);

fn volume(name: &str) -> String {
    name.to_owned()
}

fn address(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

/// What leaves, in order.
#[derive(Default)]
struct Sent(Mutex<Vec<(SocketAddr, Message)>>);

impl Sends for Sent {
    fn send(&self, to: SocketAddr, datagram: &[u8]) {
        let message = Key::default().opens(datagram).expect("one of ours");
        locked(&self.0).push((to, message));
    }
}

/// Gates whose datagrams and words a test sees.
struct Seen {
    gates: Arc<Gates<String>>,
    sent: Arc<Sent>,
    told: Receiver<Stands<String>>,
}

impl Seen {
    fn new() -> Self {
        Self::whose_questions_are_signs_of_life(true)
    }

    fn whose_questions_are_signs_of_life(lives: bool) -> Self {
        let (gates, sent) = (Arc::new(Gates::new(lives)), Arc::new(Sent::default()));
        let (tells, told) = channel();
        let tells = Mutex::new(tells);
        gates.go_by(Arc::clone(&sent) as Arc<dyn Sends>, move |stands| {
            let _ = locked(&tells).send(stands);
        });
        Self { gates, sent, told }
    }

    fn opens(&self, name: &str, word: Option<Word>) -> Arc<Gated<String>> {
        self.gates.opens(&volume(name), word).expect("a number")
    }

    fn word(&self, name: &str, word: Word) -> Option<Stands<String>> {
        self.gates.word(&volume(name), word).expect("a number")
    }

    /// The datagrams since the last look.
    fn sent(&self) -> Vec<(SocketAddr, Message)> {
        std::mem::take(&mut locked(&self.sent.0))
    }

    /// The one question that left since the last look.
    fn asked(&self) -> Message {
        let mut sent = self.sent();
        assert_eq!(sent.len(), 1, "one question: {sent:?}");
        let (_, message) = sent.remove(0);
        assert!(matches!(message, Message::Asks { .. }), "{message:?}");
        message
    }

    /// The standby says yes to `asks`.
    fn yes(&self, asks: &Message) {
        self.gates.hears(&yes_to(asks));
    }

    /// As the thread that asks again does, for a worker that is well.
    fn turn(&self, now: Instant) -> Option<Duration> {
        self.gates.turn(Some((NODE, Beat::default())), now)
    }

    fn told(&self) -> Vec<(String, Pair)> {
        let told = self.told.try_iter();
        told.map(|stands| (stands.of, stands.pair)).collect()
    }
}

fn yes_to(asks: &Message) -> Message {
    let Message::Asks {
        machine,
        asker,
        question,
        ..
    } = asks.clone()
    else {
        panic!("no question: {asks:?}");
    };
    Message::Yes {
        machine,
        asker,
        question,
    }
}

fn number(asks: &Message) -> u64 {
    match asks {
        Message::Asks { question, .. } => question.number,
        _ => panic!("no question: {asks:?}"),
    }
}

/// The machine's standby of `generation`, which answers at that port.
fn stands_by(generation: u64, agreed_to: u64) -> Word {
    Word {
        machine: MACHINE.to_owned(),
        generation,
        standby: Some(StandsBy {
            run: 70 + generation,
            at: address(7000 + u16::try_from(generation).expect("a small one")),
            counts: false,
            goes_on: false,
            key: Key::default(),
        }),
        agreed_to,
    }
}

fn counts(mut word: Word) -> Word {
    word.standby.as_mut().expect("a standby").counts = true;
    word
}

fn alone(generation: u64, agreed_to: u64) -> Word {
    Word {
        standby: None,
        ..stands_by(generation, agreed_to)
    }
}

fn pair(generation: u64) -> Pair {
    Pair {
        generation,
        run: 70 + generation,
    }
}

type Answer = Receiver<Passed>;

/// The pool has a flush: how it ends at `gated`.
fn flush(gated: &Gated<String>) -> Answer {
    let (sender, receiver) = channel();
    gated.comes(Box::new(move |how| {
        let _ = sender.send(how);
    }));
    receiver
}

fn waits(flush: &Answer) -> bool {
    matches!(flush.try_recv(), Err(TryRecvError::Empty))
}

fn went(flush: &Answer) -> bool {
    flush.try_recv() == Ok(Passed::Goes)
}

#[test]
fn a_disk_without_a_standby_holds_no_flush_and_asks_nobody() {
    let seen = Seen::new();
    let unknown = seen.opens("v", None);
    assert!(went(&flush(&unknown)));
    let known = seen.opens("w", Some(alone(3, 1)));
    assert!(went(&flush(&known)));
    assert_eq!(seen.turn(Instant::now()), None);
    assert_eq!(seen.sent(), []);
    assert_eq!(seen.gates.standing(), []);
}

#[test]
fn a_new_standby_is_asked_at_once_and_holds_a_flush_from_its_first_yes_on() {
    let seen = Seen::new();
    let gated = seen.opens("v", None);
    seen.word("v", stands_by(1, 5));
    let sent = seen.sent();
    let [(to, first)] = &sent[..] else {
        panic!("one question: {sent:?}");
    };
    assert_eq!(*to, address(7001));
    assert!(went(&flush(&gated)), "it was never heard");
    assert_eq!((seen.told(), seen.gates.standing()), (vec![], vec![]));

    seen.yes(first);
    assert_eq!(seen.told(), [(volume("v"), pair(1))]);
    assert_eq!(seen.gates.standing().len(), 1);
    let flushed = flush(&gated);
    assert!(waits(&flushed));
    seen.yes(first);
    assert!(waits(&flushed), "that was asked before the flush came");
    seen.yes(&seen.asked());
    assert!(went(&flushed));
    assert_eq!(seen.told(), [], "told once");
    let again = seen.word("v", stands_by(1, 5)).map(|stands| stands.pair);
    assert_eq!(again, Some(pair(1)), "and to a worker that asks again");
}

/// A disk that was closed lives on while something still uses it. Its gate
/// says nothing of the one that was opened since.
#[test]
fn a_yes_to_the_gate_of_a_disk_opened_before_is_not_told_as_the_new_ones() {
    let seen = Seen::new();
    let before = seen.opens("v", Some(counts(stands_by(1, 5))));
    let flushed = flush(&before);
    let (_, late) = seen.sent().pop().expect("a question");
    let _new = seen.opens("v", Some(stands_by(1, 5)));
    let asks = seen.asked();
    seen.yes(&late);
    assert!(went(&flushed), "what it was asked for was in the pool");
    assert_eq!(seen.told(), []);
    assert_eq!(seen.gates.standing(), []);
    seen.yes(&asks);
    assert_eq!(seen.told(), [(volume("v"), pair(1))]);
}

#[test]
fn a_yes_lets_go_of_what_came_before_its_question_and_of_nothing_later() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    seen.sent();
    let flushes: Vec<(Answer, Message)> = (0..3).map(|_| (flush(&gated), seen.asked())).collect();
    let [(first, _), (second, asks), (third, last)] = &flushes[..] else {
        unreachable!("three of them");
    };
    seen.yes(asks);
    assert!(went(first), "the later question covers it");
    assert!(went(second));
    assert!(waits(third));
    seen.yes(last);
    assert!(went(third));
}

#[test]
fn a_standby_that_counts_holds_the_first_flush_of_a_disk_just_opened() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    let opened = seen.asked();
    let flushed = flush(&gated);
    assert!(waits(&flushed));
    assert_eq!(
        seen.gates.standing(),
        [],
        "shut, but the standby was not heard"
    );
    seen.yes(&opened);
    assert!(waits(&flushed), "asked before the flush came");
    assert_eq!(seen.told(), [(volume("v"), pair(1))]);
    seen.yes(&seen.asked());
    assert!(went(&flushed));
}

#[test]
fn a_standby_that_begins_to_count_shuts_a_gate_it_has_not_answered() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(stands_by(1, 5)));
    assert!(went(&flush(&gated)));
    seen.word("v", counts(stands_by(1, 5)));
    let flushed = flush(&gated);
    assert!(waits(&flushed));
    seen.word("v", stands_by(1, 5));
    seen.word("v", stands_by(1, 9));
    assert!(waits(&flushed), "it does not begin to count and then not");
}

#[test]
fn a_yes_to_another_gate_or_for_another_machine_is_none() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    seen.sent();
    let flushed = flush(&gated);
    let asks = seen.asked();
    let Message::Asks {
        machine,
        asker,
        question,
        ..
    } = asks.clone()
    else {
        unreachable!("a question");
    };
    let others = [
        (machine.clone(), asker ^ 1, question),
        (String::from("web"), asker, question),
        (
            machine.clone(),
            asker,
            Question {
                pair: pair(2),
                ..question
            },
        ),
        (
            machine.clone(),
            asker,
            Question {
                pair: Pair {
                    run: 1,
                    ..question.pair
                },
                ..question
            },
        ),
        (
            machine,
            asker,
            Question {
                number: question.number + 1,
                ..question
            },
        ),
    ];
    for (machine, asker, question) in others {
        seen.gates.hears(&Message::Yes {
            machine,
            asker,
            question,
        });
    }
    seen.gates.hears(&asks);
    assert!(waits(&flushed));
    assert_eq!(seen.told(), []);
    seen.yes(&asks);
    assert!(went(&flushed));
}

#[test]
fn a_standby_that_is_none_any_more_holds_nothing() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    let flushed = flush(&gated);
    seen.word("v", alone(1, 4));
    assert!(waits(&flushed), "an older word");
    seen.word("v", alone(1, 6));
    assert!(went(&flushed));
    seen.sent();
    assert!(went(&flush(&gated)));
    seen.word("v", counts(stands_by(1, 5)));
    assert!(went(&flush(&gated)), "it does not come back");
    assert_eq!(seen.sent(), []);
}

#[test]
fn the_next_standby_is_asked_in_the_place_of_the_last() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    let flushed = flush(&gated);
    let to_the_last = seen.sent();
    seen.word("v", stands_by(2, 6));
    assert!(went(&flushed), "the last one takes nothing over any more");
    let sent = seen.sent();
    let [(to, asks)] = &sent[..] else {
        panic!("one question: {sent:?}");
    };
    assert_eq!(*to, address(7002));
    for (_, late) in &to_the_last {
        seen.yes(late);
    }
    assert_eq!(seen.told(), []);
    seen.yes(asks);
    assert_eq!(seen.told(), [(volume("v"), pair(2))]);

    // One that counts from the start: what waits for the last waits for it.
    let flushed = flush(&gated);
    seen.sent();
    seen.word("v", counts(stands_by(3, 7)));
    assert!(waits(&flushed));
    let sent = seen.sent();
    let (to, asks) = sent.last().expect("a question");
    assert_eq!(*to, address(7003));
    seen.yes(asks);
    assert!(went(&flushed));
}

#[test]
fn a_disk_another_machine_gets_fails_what_the_last_one_waits_for() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(9, 5))));
    let flushed = flush(&gated);
    let sent = seen.sent();
    let (_, late) = sent.last().expect("a question");
    let other = Word {
        machine: String::from("web"),
        ..counts(stands_by(1, 6))
    };
    seen.word("v", other);
    assert_eq!(flushed.try_recv(), Ok(Passed::GivenUp));
    let asks = seen.asked();
    let flushed = flush(&gated);
    seen.yes(late);
    assert_eq!(seen.told(), [], "that was the other machine's");
    seen.yes(&asks);
    assert_eq!(seen.told(), [(volume("v"), pair(1))]);
    assert!(waits(&flushed));
    seen.yes(&seen.asked());
    assert!(went(&flushed));
}

#[test]
fn what_is_said_of_a_volume_before_it_is_opened_counts_if_it_is_newer() {
    let seen = Seen::new();
    seen.word("v", alone(1, 8));
    let gated = seen.opens("v", Some(counts(stands_by(1, 7))));
    assert!(went(&flush(&gated)), "it ended while the record was read");

    seen.word("w", counts(stands_by(1, 7)));
    let gated = seen.opens("w", Some(alone(1, 8)));
    assert!(went(&flush(&gated)), "the record is newer");

    seen.word("x", counts(stands_by(1, 7)));
    let gated = seen.opens("x", None);
    assert!(waits(&flush(&gated)), "a record that says nothing");
    drop(gated);
    seen.gates.closed(&volume("x"));
    let gated = seen.opens("x", None);
    assert!(went(&flush(&gated)), "it was forgotten as the disk closed");
}

#[test]
fn a_disk_that_goes_lets_go_of_its_flushes_and_asks_no_more() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    let flushed = flush(&gated);
    let (_, asks) = seen.sent().pop().expect("a question");
    drop(gated);
    assert_eq!(flushed.try_recv().err(), Some(TryRecvError::Disconnected));
    seen.yes(&asks);
    let later = Instant::now() + SOON;
    assert_eq!(seen.turn(later), None);
    assert_eq!((seen.sent(), seen.told()), (vec![], vec![]));
}

/// How a lost question is asked again: soon, and less often while nobody
/// answers. A new one is asked at once and begins anew.
#[test]
fn what_is_not_answered_is_asked_again_and_less_and_less_often() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(stands_by(1, 5)));
    let first = seen.asked();
    let (began, _) = locked(&gated.state).asked.expect("asked");
    let questions_at = |at: Duration| -> Vec<u64> {
        seen.turn(began + at);
        let sent = seen.sent();
        let asks = sent
            .iter()
            .filter(|(_, message)| matches!(message, Message::Asks { .. }));
        asks.map(|(_, asks)| number(asks)).collect()
    };
    let mut asked_at = Vec::new();
    for ms in 0..=100 {
        let at = Duration::from_millis(ms);
        let asked = questions_at(at);
        assert!(asked.iter().all(|asked| *asked == number(&first)));
        asked_at.extend(asked.iter().map(|_| ms));
    }
    assert_eq!(asked_at, [2, 6, 14, 30, 50, 70, 90]);

    seen.yes(&first);
    assert_eq!(questions_at(Duration::from_millis(200)), [0_u64; 0]);
    let _waits = flush(&gated);
    let second = seen.asked();
    assert!(number(&second) > number(&first));
    assert_eq!(
        questions_at(Duration::from_millis(300)),
        [number(&second)],
        "a new question begins anew"
    );
}

#[test]
fn each_standby_hears_that_this_server_lives_whether_or_not_it_is_asked() {
    let seen = Seen::new();
    let gated = ["v", "w"].map(|name| seen.opens(name, Some(stands_by(1, 5))));
    let _other = seen.opens(
        "x",
        Some(Word {
            machine: String::from("web"),
            ..stands_by(2, 5)
        }),
    );
    for (_, asks) in seen.sent() {
        seen.yes(&asks);
    }
    let beat = Beat {
        no_cluster: false,
        no_program: false,
        no_pool: true,
    };
    let began = Instant::now() + SOON;
    let next = seen.gates.turn(Some((NODE, beat)), began);
    assert_eq!(next, Some(BEATS_EVERY));
    let lives = Message::Lives {
        node: NODE.to_owned(),
        beat,
    };
    assert_eq!(
        seen.sent(),
        [(address(7001), lives.clone()), (address(7002), lives)],
        "one for each standby, and not for each disk"
    );
    let later = began + Duration::from_millis(15);
    let next = seen.gates.turn(Some((NODE, beat)), later);
    assert_eq!(next, Some(Duration::from_millis(5)));
    assert_eq!(seen.sent(), []);
    seen.gates.turn(Some((NODE, beat)), began + BEATS_EVERY);
    assert_eq!(seen.sent().len(), 2);

    // A question that is not answered has the next turn come sooner.
    let _waits = flush(&gated[0]);
    let next = seen.gates.turn(Some((NODE, beat)), Instant::now());
    assert!(next.expect("a turn") <= ASKS_AGAIN_AFTER);
}

#[test]
fn who_waits_to_turn_is_woken_for_a_question_it_would_be_late_for() {
    let seen = Seen::new();
    let gated = seen.opens("v", None);
    seen.turn(Instant::now());
    let gates = &seen.gates;
    thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let began = Instant::now();
            gates.wait(None);
            gates.turn(Some((NODE, Beat::default())), Instant::now());
            // The question came while it slept, so it sleeps no longer than
            // that one may stay unanswered.
            gates.wait(Some(SOON));
            began.elapsed()
        });
        while !matches!(*locked(&seen.gates.common.turner), Turner::Sleeps(None)) {
            thread::sleep(Duration::from_millis(1));
        }
        seen.word("v", counts(stands_by(1, 5)));
        while !matches!(*locked(&seen.gates.common.turner), Turner::Sleeps(Some(_))) {
            thread::sleep(Duration::from_millis(1));
        }
        let _waits = flush(&gated);
        assert!(waiter.join().expect("the waiter") < SOON);
    });

    // A question between a turn and the wait after it is not slept over.
    seen.turn(Instant::now());
    let _waits = flush(&gated);
    let began = Instant::now();
    seen.gates.wait(Some(SOON));
    assert!(began.elapsed() < SOON);

    // Nor is a call to turn that comes before anybody waits.
    seen.turn(Instant::now());
    seen.gates.wake();
    let began = Instant::now();
    seen.gates.wait(None);
    assert!(began.elapsed() < SOON);
}

/// A machine that sends without a pause has a few questions on their way and
/// not one for each thing it sends: the next answer takes the rest in one.
#[test]
fn what_comes_while_enough_is_asked_goes_into_one_question() {
    let seen = Seen::new();
    let gated = seen.opens("v", Some(counts(stands_by(1, 5))));
    seen.yes(&seen.asked());
    let many: Vec<Answer> = (0..100).map(|_| flush(&gated)).collect();
    let asked = seen.sent();
    assert_eq!(asked.len() as u64, AT_ONCE);
    let (_, first) = &asked[0];
    seen.yes(first);
    assert_eq!(many.iter().filter(|one| went(one)).count(), 1);
    let rest = seen.asked();
    seen.yes(&rest);
    assert_eq!(many.iter().filter(|one| went(one)).count(), 99);
    assert_eq!(seen.sent(), [], "nothing is left to ask");

    // With no answer at all the rest does not wait for one for ever.
    let many: Vec<Answer> = (0..10).map(|_| flush(&gated)).collect();
    let (_, last) = seen.sent().pop().expect("a question");
    let (began, again) = locked(&gated.state).asked.expect("asked");
    assert_eq!(again, ASKS_AGAIN_AFTER);
    seen.turn(began + again);
    let rest = seen.sent().remove(0).1;
    assert_eq!(number(&rest), number(&last) + 1);
    seen.yes(&rest);
    assert!(many.iter().all(went));
}

#[test]
fn a_program_that_does_not_speak_for_the_worker_asks_and_says_nothing_more() {
    let seen = Seen::whose_questions_are_signs_of_life(false);
    let gated = seen.opens("v", Some(stands_by(1, 5)));
    let asks = seen.asked();
    assert!(matches!(asks, Message::Asks { lives: false, .. }));
    let (began, again) = locked(&gated.state).asked.expect("asked");
    assert_eq!(seen.gates.turn(None, began), Some(again));
    assert_eq!(seen.gates.turn(None, began + again), Some(again * 2));
    assert_eq!(seen.asked(), asks);
    seen.yes(&asks);
    assert_eq!(seen.gates.turn(None, began + SOON), None, "it may sleep");
    assert_eq!(seen.sent(), []);
}

/// Many disks, flushes and lost, late and doubled answers at once: every flush
/// goes in the end, and none before a yes to a question asked after it came.
#[test]
fn many_flushes_at_once_each_wait_for_a_yes_of_their_own_time() {
    struct Late {
        answers: Mutex<std::sync::mpsc::Sender<Message>>,
        asked: Mutex<HashMap<u64, u64>>,
    }
    impl Sends for Late {
        fn send(&self, _: SocketAddr, datagram: &[u8]) {
            let message = Key::default().opens(datagram).expect("one of ours");
            if let Message::Asks {
                asker, question, ..
            } = &message
            {
                let mut asked = locked(&self.asked);
                let before = asked.entry(*asker).or_default();
                *before = (*before).max(question.number);
                drop(asked);
                let _ = locked(&self.answers).send(yes_to(&message));
            }
        }
    }
    let gates = Arc::new(Gates::new(true));
    let (answers, to_answer) = channel::<Message>();
    let sends = Arc::new(Late {
        answers: Mutex::new(answers),
        asked: Mutex::default(),
    });
    gates.go_by(sends, |_| {});
    let disks: Vec<Arc<Gated<String>>> = (0..4)
        .map(|disk| {
            let word = Some(counts(stands_by(1, 5)));
            gates
                .opens(&volume(&format!("v{disk}")), word)
                .expect("a number")
        })
        .collect();
    let is_over = std::sync::atomic::AtomicBool::new(false);
    let over = || is_over.load(std::sync::atomic::Ordering::SeqCst);
    thread::scope(|scope| {
        scope.spawn(|| {
            while !over() {
                let next = gates.turn(Some((NODE, Beat::default())), Instant::now());
                gates.wait(next);
            }
        });
        let (gates, over) = (&gates, &over);
        scope.spawn(move || {
            let mut kept = Vec::new();
            let mut count = 0_u32;
            while !over() {
                let Ok(yes) = to_answer.recv_timeout(Duration::from_millis(5)) else {
                    continue;
                };
                count += 1;
                match count % 5 {
                    0 => {}
                    1 => kept.push(yes),
                    2 => (0..2).for_each(|_| gates.hears(&yes)),
                    _ => {
                        gates.hears(&yes);
                        kept.drain(..).for_each(|late| gates.hears(&late));
                    }
                }
            }
        });
        let writers: Vec<_> = (0..8)
            .map(|writer| {
                let gated = &disks[writer % disks.len()];
                scope.spawn(move || {
                    for _ in 0..200 {
                        let how = flush(gated).recv_timeout(SOON);
                        assert_eq!(how, Ok(Passed::Goes));
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().expect("a writer");
        }
        is_over.store(true, std::sync::atomic::Ordering::SeqCst);
        gates.wake();
    });
    assert!(disks.iter().all(|gated| gated.waiting() == 0));
}
