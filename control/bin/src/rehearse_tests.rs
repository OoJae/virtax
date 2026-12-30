use std::sync::Mutex;

use virtax_cluster::proto::{self, NotRecovered, change::Change};

use super::*;
use crate::api::lagging::Lagging;
use crate::failure;
use crate::lost_world::{
    becomes, closes, done, goes_to_its_standby, m1_to_have_one, m1_to_have_one_at,
    m1_with_a_standby, m1_with_all_of_it_at_w2, stands,
};

type Does = Box<dyn Fn(&mut State) + Send + Sync>;

/// A standby that says `says`, and what becomes of the machine then, one step
/// after the other, each seen by who waits.
struct Standby<'a> {
    node: &'a Lagging,
    says: Said,
    then: Vec<Does>,
    told: Mutex<Vec<Pair>>,
}

impl<'a> Standby<'a> {
    fn that(node: &'a Lagging, says: Said, then: Vec<Does>) -> Self {
        Self {
            node,
            says,
            then,
            told: Mutex::default(),
        }
    }
}

impl Tells for Standby<'_> {
    async fn tell(&self, pair: &Pair) -> Said {
        self.told.lock().expect("told").push(pair.clone());
        for does in &self.then {
            does(&mut self.node.seen.lock().expect("seen"));
        }
        self.says.clone()
    }
}

fn runs_there(state: &mut State) {
    closes(state, "boot");
    closes(state, "data");
    becomes(state, "w2", "m1", Phase::Running);
}

fn is_given_up(state: &mut State) {
    let stand_down = proto::StandDown {
        machine: String::from("m1"),
        generation: 1,
    };
    done::<proto::Noted>(state, Change::StandDown(stand_down));
}

async fn rehearses(node: &Lagging, standby: &Standby<'_>) -> Result<RehearseAnswer, Status> {
    rehearsed(node, standby, &[], "ann", "m1").await
}

fn why(refused: &Status) -> String {
    let said: NotRecovered = failure::detail_of(refused).unwrap_or_else(|| panic!("{refused:?}"));
    assert_eq!(said.what, "m1");
    said.why
}

#[tokio::test(start_paused = true)]
async fn the_standby_is_told_and_the_answer_comes_once_the_machine_runs_there() {
    let mut state = m1_with_all_of_it_at_w2();
    stands(&mut state);
    let node = Lagging::level(state);
    let then: Vec<Does> = vec![Box::new(goes_to_its_standby), Box::new(runs_there)];
    let standby = Standby::that(&node, Said::Yes, then);
    let answer = rehearses(&node, &standby).await.expect("rehearsed");
    assert!(answer.went_on);
    assert_eq!((answer.from.as_str(), answer.on.as_str()), ("w1", "w2"));
    let machine = answer.machine.expect("the machine");
    assert_eq!(machine.on.as_deref(), Some("w2"));
    assert_eq!(machine.phase(), Phase::Running);
    let told = standby.told.lock().expect("told").clone();
    assert_eq!(told.len(), 1);
    assert_eq!((told[0].generation, told[0].run), (1, 2));
}

#[tokio::test(start_paused = true)]
async fn one_whose_standby_is_given_up_first_stays_and_the_answer_says_so() {
    let mut state = m1_with_all_of_it_at_w2();
    stands(&mut state);
    let node = Lagging::level(state);
    let standby = Standby::that(&node, Said::Yes, vec![Box::new(is_given_up)]);
    let answer = rehearses(&node, &standby).await.expect("an answer");
    assert!(!answer.went_on);
    let machine = answer.machine.expect("the machine");
    assert_eq!(machine.on.as_deref(), Some("w1"));
}

#[tokio::test(start_paused = true)]
async fn one_taken_over_that_does_not_run_yet_is_waited_for_and_not_taken_for_done() {
    for (says, waits) in [
        (Said::Yes, RUNS_WITHIN),
        (Said::Nothing, RUNS_WITHIN_UNHEARD),
    ] {
        let mut state = m1_with_all_of_it_at_w2();
        stands(&mut state);
        let node = Lagging::level(state);
        let standby = Standby::that(&node, says, vec![Box::new(goes_to_its_standby)]);
        let began = Instant::now();
        let refused = rehearses(&node, &standby).await.expect_err("not yet");
        assert_eq!(refused.code(), Code::Unavailable);
        assert!(began.elapsed() >= waits);
        assert!(began.elapsed() < waits + Duration::from_secs(1));
    }
}

#[tokio::test(start_paused = true)]
async fn nobody_is_told_anything_while_there_is_no_standby_that_has_all_of_it() {
    let not_ready = m1_with_all_of_it_at_w2();
    let at_restart = {
        let mut state = m1_with_a_standby().with_rules(rules::CONTINUE);
        stands(&mut state);
        state
    };
    let none_yet = m1_to_have_one_at(rules::CONTINUE, Level::Continue);
    for (state, says) in [
        (not_ready, "its standby w2 does not have all of it yet"),
        (
            at_restart,
            "at level restart it would lose its memory and boot again on its standby: only level continue is rehearsed",
        ),
        (none_yet, "it has no standby yet"),
    ] {
        let node = Lagging::level(state);
        let standby = Standby::that(&node, Said::Yes, Vec::new());
        let refused = rehearses(&node, &standby).await.expect_err("refused");
        assert_eq!(why(&refused), says);
        assert!(standby.told.lock().expect("told").is_empty());
    }

    let node = Lagging::level(m1_to_have_one());
    let standby = Standby::that(&node, Said::Yes, Vec::new());
    let refused = rehearses(&node, &standby).await.expect_err("older rules");
    assert_eq!(
        failure::detail_name(&refused).as_deref(),
        Some("virtax.control.machine.RulesNotAgreed")
    );
}

#[tokio::test(start_paused = true)]
async fn a_standby_that_says_no_changes_nothing_and_its_word_is_passed_on() {
    let mut state = m1_with_all_of_it_at_w2();
    stands(&mut state);
    let node = Lagging::level(state);
    let no = Said::No(String::from("nothing to go on from"));
    let standby = Standby::that(&node, no, Vec::new());
    let refused = rehearses(&node, &standby).await.expect_err("refused");
    assert_eq!(why(&refused), "its standby w2 says: nothing to go on from");
}
