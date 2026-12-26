use super::*;

fn pair(generation: u64) -> Pair {
    Pair {
        generation,
        run: 70 + generation,
    }
}

fn new(generation: u64) -> Agreed {
    Agreed::Standby {
        pair: pair(generation),
        counts: false,
    }
}

fn that_counts(generation: u64) -> Agreed {
    Agreed::Standby {
        pair: pair(generation),
        counts: true,
    }
}

fn shut_for(generation: u64) -> Gate {
    let mut gate = Gate::new();
    assert!(gate.agreed(that_counts(generation)), "it shuts");
    gate
}

fn ticket(gate: &mut Gate) -> Ticket {
    gate.comes().expect("the gate is shut")
}

fn question(gate: &mut Gate) -> Question {
    gate.asks().expect("there is something to ask")
}

#[test]
fn an_open_gate_lets_everything_go_and_asks_nothing() {
    let mut gate = Gate::new();
    gate.agreed(Agreed::Alone { generation: 0 });
    assert_eq!(gate.comes(), None);
    assert_eq!(gate.asks(), None);
    assert_eq!(gate.stands(), None);
}

#[test]
fn what_came_before_the_question_goes_with_its_yes_and_what_came_after_waits() {
    let mut gate = shut_for(1);
    let before = ticket(&mut gate);
    let also_before = ticket(&mut gate);
    let first = question(&mut gate);
    let after = ticket(&mut gate);
    assert!(gate.has_new());
    gate.yes(first);
    assert_eq!(gate.passes(before), Passage::Goes);
    assert_eq!(gate.passes(also_before), Passage::Goes);
    assert_eq!(
        gate.passes(after),
        Passage::Waits,
        "nobody asked for it yet"
    );
    let second = question(&mut gate);
    assert!(second.number > first.number);
    gate.yes(second);
    assert_eq!(gate.passes(after), Passage::Goes);
    assert_eq!(gate.asks(), None, "nothing waits any more");
}

#[test]
fn a_question_is_asked_again_until_its_yes_comes_and_a_later_yes_covers_it() {
    let mut gate = shut_for(1);
    let first = ticket(&mut gate);
    let asked = question(&mut gate);
    assert_eq!(gate.asks(), Some(asked), "the same one");
    let second = ticket(&mut gate);
    let later = question(&mut gate);
    gate.yes(later);
    assert_eq!(gate.passes(first), Passage::Goes);
    assert_eq!(gate.passes(second), Passage::Goes);
    gate.yes(asked);
    assert_eq!(gate.asks(), None, "an old yes takes nothing back");
}

#[test]
fn a_yes_nobody_asked_for_counts_for_nothing() {
    let mut gate = shut_for(1);
    let waits = ticket(&mut gate);
    let asked = question(&mut gate);
    let later = ticket(&mut gate);
    gate.yes(Question {
        number: asked.number + 1,
        ..asked
    });
    assert_eq!(gate.passes(waits), Passage::Waits);
    assert_eq!(gate.passes(later), Passage::Waits);
    gate.yes(Question {
        pair: Pair {
            run: 5,
            ..asked.pair
        },
        ..asked
    });
    assert_eq!(
        gate.passes(waits),
        Passage::Waits,
        "another run of the program"
    );
    assert_eq!(gate.stands(), None);
}

#[test]
fn it_opens_only_when_the_standby_it_was_shut_for_is_none_any_more() {
    let mut gate = shut_for(2);
    let waits = ticket(&mut gate);
    assert!(
        !gate.agreed(Agreed::Alone { generation: 1 }),
        "that is how it was before the standby was agreed"
    );
    assert_eq!(gate.passes(waits), Passage::Waits);
    assert!(gate.agreed(Agreed::Alone { generation: 2 }));
    assert_eq!(gate.passes(waits), Passage::Goes);
    assert_eq!(gate.comes(), None);
    assert!(
        !gate.agreed(that_counts(2)),
        "one that has ended does not come back"
    );
    assert_eq!(gate.comes(), None);
}

#[test]
fn another_standby_is_asked_anew_for_what_waited_for_the_one_before() {
    let mut gate = shut_for(1);
    let waits = ticket(&mut gate);
    let asked = question(&mut gate);
    assert!(gate.agreed(that_counts(3)));
    assert_eq!(gate.passes(waits), Passage::Again);
    gate.yes(asked);
    assert_eq!(gate.stands(), None, "the one before says nothing here");
    let again = ticket(&mut gate);
    let anew = question(&mut gate);
    assert_eq!(anew.pair, pair(3));
    gate.yes(anew);
    assert_eq!(gate.passes(again), Passage::Goes);
    assert_eq!(gate.passes(waits), Passage::Again);
    assert_eq!(gate.stands(), Some(pair(3)));
}

#[test]
fn a_gate_that_shuts_asks_at_once_and_stands_with_the_first_yes() {
    let mut gate = shut_for(1);
    assert!(gate.has_new());
    assert_eq!(gate.stands(), None);
    let asked = question(&mut gate);
    gate.yes(asked);
    assert_eq!(gate.stands(), Some(pair(1)));
    assert!(!gate.agreed(that_counts(1)), "nothing new in that");
    assert_eq!(gate.stands(), Some(pair(1)));
}

#[test]
fn a_new_standby_holds_nothing_up_before_its_first_yes() {
    let mut gate = Gate::new();
    assert!(gate.agreed(new(1)));
    assert!(gate.has_new(), "it is asked at once");
    assert!(gate.is_unanswered());
    assert_eq!(gate.comes(), None);
    let asked = question(&mut gate);
    assert_eq!(gate.comes(), None);
    assert_eq!(gate.stands(), None);
    assert_eq!(gate.asks(), Some(asked), "until it answers");
    gate.yes(asked);
    assert_eq!(gate.stands(), Some(pair(1)));
    assert!(!gate.is_unanswered());
    let waits = ticket(&mut gate);
    assert!(gate.is_unanswered());
    assert_eq!(gate.passes(waits), Passage::Waits);
    assert!(!gate.agreed(new(1)), "nothing opens it for this one");
    assert_eq!(gate.passes(waits), Passage::Waits);
}

#[test]
fn a_gate_shuts_without_a_yes_when_the_cluster_may_think_that_its_standby_counts() {
    let mut gate = Gate::new();
    assert!(gate.agreed(new(1)));
    assert_eq!(gate.comes(), None);
    assert!(gate.agreed(that_counts(1)));
    let waits = ticket(&mut gate);
    assert_eq!(gate.passes(waits), Passage::Waits);
    assert_eq!(gate.stands(), None, "it has not answered here yet");
    let asked = question(&mut gate);
    gate.yes(asked);
    assert_eq!(gate.passes(waits), Passage::Goes);
    assert_eq!(gate.stands(), Some(pair(1)));
}

#[test]
fn what_waited_for_a_standby_that_ended_goes_when_the_next_has_not_answered_yet() {
    let mut gate = shut_for(1);
    let waits = ticket(&mut gate);
    let late = question(&mut gate);
    assert!(gate.agreed(new(2)));
    assert_eq!(gate.passes(waits), Passage::Goes);
    gate.yes(late);
    assert_eq!(gate.comes(), None, "that yes was the last one's");
    let asked = question(&mut gate);
    assert_eq!(asked.pair, pair(2));
    gate.yes(asked);
    assert_eq!(gate.passes(waits), Passage::Again);
}
