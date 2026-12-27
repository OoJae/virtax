use super::*;

const RUN: u64 = 7;

fn named(machine: &str, generation: u64, stands: bool) -> Named {
    Named {
        machine: String::from(machine),
        pair: Pair {
            generation,
            run: RUN,
        },
        stands,
    }
}

fn asked(generation: u64) -> Question {
    Question {
        pair: Pair {
            generation,
            run: RUN,
        },
        number: 1,
    }
}

#[test]
fn it_says_yes_for_the_machines_it_is_named_for_and_for_no_other() {
    let mut witness = Witness::new(RUN);
    assert!(!witness.says_yes("m1", asked(1)));
    witness.agreed([named("m1", 1, false)]);
    assert!(witness.says_yes("m1", asked(1)));
    assert!(!witness.says_yes("m2", asked(1)));
    assert!(!witness.says_yes("m1", asked(2)), "another generation");
    let another_run = Question {
        pair: Pair {
            generation: 1,
            run: 8,
        },
        number: 1,
    };
    assert!(!witness.says_yes("m1", another_run));
}

#[test]
fn once_it_has_begun_to_take_over_it_never_says_yes_again() {
    let mut witness = Witness::new(RUN);
    witness.agreed([named("m1", 1, true), named("m2", 4, true)]);
    let pair = witness.takes_over("m1").expect("it may");
    assert_eq!(pair, asked(1).pair);
    assert!(!witness.says_yes("m1", asked(1)));
    assert!(witness.says_yes("m2", asked(4)), "the other goes on");
    witness.agreed([named("m1", 1, true), named("m2", 4, true)]);
    assert!(
        !witness.says_yes("m1", asked(1)),
        "looking at the agreed state again changes no promise"
    );
    assert!(witness.has_begun("m1"));
    assert_eq!(witness.takes_over("m1"), Some(pair), "it asks again");
}

#[test]
fn a_new_generation_is_a_new_promise() {
    let mut witness = Witness::new(RUN);
    witness.agreed([named("m1", 1, true)]);
    witness.takes_over("m1");
    witness.agreed([named("m1", 2, false)]);
    assert!(witness.says_yes("m1", asked(2)));
    assert!(!witness.says_yes("m1", asked(1)));
    assert!(!witness.has_begun("m1"));
}

#[test]
fn nothing_is_taken_over_before_its_worker_has_shut_its_gates() {
    let mut witness = Witness::new(RUN);
    witness.agreed([named("m1", 1, false)]);
    assert_eq!(witness.takes_over("m1"), None);
    assert!(witness.says_yes("m1", asked(1)), "and nothing is promised");
}

#[test]
fn another_run_of_the_program_speaks_for_nothing_the_first_was_named_for() {
    let mut witness = Witness::new(8);
    witness.agreed([named("m1", 1, true)]);
    assert!(!witness.says_yes("m1", asked(1)));
    assert_eq!(witness.takes_over("m1"), None);
    assert_eq!(witness.machines().count(), 0);
}

#[test]
fn it_goes_on_from_the_last_cut_it_has_and_takes_none_once_it_has_begun() {
    let mut witness = Witness::new(RUN);
    let pair = |generation| asked(generation).pair;
    assert!(!witness.holds("m1", pair(1), 1), "it is nothing to it yet");
    witness.agreed([named("m1", 1, false)]);
    assert_eq!(witness.has_cut("m1"), None);
    assert!(witness.holds("m1", pair(1), 1));
    assert!(!witness.holds("m1", pair(1), 1), "it has that one");
    assert!(!witness.holds("m1", pair(2), 2), "another generation");
    let another_run = Pair {
        generation: 1,
        run: 8,
    };
    assert!(!witness.holds("m1", another_run, 2));
    assert_eq!(witness.has_cut("m1"), Some(1));

    // One may be missing: the next has what that one had.
    witness.agreed([named("m1", 1, true)]);
    assert!(witness.holds("m1", pair(1), 3));
    assert!(!witness.holds("m1", pair(1), 2), "it comes too late");
    witness.takes_over("m1").expect("it may");
    assert!(!witness.holds("m1", pair(1), 4), "the last one is settled");
    assert_eq!(witness.has_cut("m1"), Some(3));

    witness.agreed([named("m1", 2, false)]);
    assert_eq!(witness.has_cut("m1"), None, "of the next pair it has none");
    assert!(witness.holds("m1", pair(2), 1));
}
