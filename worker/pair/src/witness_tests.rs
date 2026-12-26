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
