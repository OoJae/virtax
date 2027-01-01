use virtax_cluster::proto::NotDrained;
use virtax_machine::proto::Phase;

use super::*;
use crate::api::lagging::Lagging;
use crate::lost_world::{
    Servers, becomes, begins, closes, dies, m1_on_w1, m1_with_a_standby, machine, recovers, safe,
    stands, writes_no_more,
};

const PERSON: &str = "per_1";
const OFF: &[There] = &[There::Silent];

fn request(on: Option<&str>, off: Option<&str>) -> RecoverRequest {
    RecoverRequest {
        machine: String::from("m1"),
        on: on.map(String::from),
        off: off.map(String::from),
        standby_off: None,
    }
}

async fn recover(
    node: &Lagging,
    servers: &Servers,
    on: Option<&str>,
    off: Option<&str>,
) -> Result<RecoverAnswer, Status> {
    recovered(node, servers, &[], PERSON, request(on, off)).await
}

/// The refusal, with nothing changed by what was asked for.
async fn refused(node: &Lagging, servers: &Servers, on: Option<&str>, off: Option<&str>) -> Status {
    let before = node.leader.lock().expect("leader").clone();
    let refused = recover(node, servers, on, off).await.expect_err("refused");
    assert!(
        *node.leader.lock().expect("leader") == before,
        "a refusal changes nothing"
    );
    refused
}

fn name(status: &Status) -> String {
    failure::detail_name(status).unwrap_or_else(|| status.to_string())
}

fn detail<T: Message + Default>(status: &Status) -> T {
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct Details {
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let details = Details::decode(status.details()).expect("the details read");
    T::decode(details.details[0].value.as_slice()).expect("the detail reads")
}

fn why(status: &Status) -> String {
    detail::<NotRecovered>(status).why
}

#[tokio::test]
async fn a_machine_goes_on_elsewhere_once_its_server_is_silent_and_said_to_be_off() {
    let node = Lagging::level(m1_on_w1());
    let servers = Servers::doing(&[("w1", OFF)]);
    let answer = recover(&node, &servers, Some("w2"), Some("w1"))
        .await
        .expect("recovered");
    assert_eq!(answer.from, "w1");
    assert_eq!(answer.on.as_deref(), Some("w2"));
    assert_eq!(answer.writes_may_be_missing, Some(true), "not protected");
    let placed = answer.machine.expect("the machine");
    assert_eq!(placed.on.as_deref(), Some("w2"));
    assert_eq!(placed.wanted(), Phase::Running);
    let recovery = placed.recovery.expect("what is still to be done");
    assert_eq!(recovery.disks, ["boot", "data"]);
    assert_eq!(recovery.from, ["w1"]);
    assert_eq!(servers.asked(), ["w1"]);
}

#[tokio::test]
async fn of_a_machine_that_was_safe_no_write_is_missing() {
    let mut state = m1_on_w1();
    safe(&mut state, "m1");
    let node = Lagging::level(state);
    let servers = Servers::doing(&[("w1", OFF)]);
    let unsaid: NotSaidOff = detail(&refused(&node, &servers, None, None).await);
    assert!(!unsaid.writes_may_be_missing);
    let answer = recover(&node, &servers, None, Some("w1"))
        .await
        .expect("recovered");
    assert_eq!(answer.writes_may_be_missing, Some(false));
}

#[tokio::test]
async fn without_a_word_that_the_server_is_off_the_answer_says_what_it_would_cost() {
    let mut state = m1_on_w1();
    let node = Lagging::level(state.clone());
    let servers = Servers::doing(&[("w1", OFF)]);
    let status = refused(&node, &servers, Some("w3"), None).await;
    assert_eq!(name(&status), "virtax.control.machine.NotSaidOff");
    assert_eq!(
        detail::<NotSaidOff>(&status),
        NotSaidOff {
            machine: String::from("m1"),
            worker: String::from("w1"),
            on: Some(String::from("w3")),
            writes_may_be_missing: true,
            heard: true,
            standby: None
        }
    );
    dies(&mut state, "w1");
    let status = refused(&Lagging::level(state), &servers, None, None).await;
    let unsaid: NotSaidOff = detail(&status);
    assert!(!unsaid.heard);
    assert!(unsaid.on.is_some_and(|on| on != "w1"));
}

/// Its standby takes it over by itself, so a word about its own worker alone
/// would have it run twice.
#[tokio::test]
async fn a_machine_with_a_standby_is_recovered_only_when_both_servers_are_silent_and_said_to_be_off()
 {
    let mut state = m1_with_a_standby();
    stands(&mut state);
    let node = Lagging::level(state);
    let word = |standby_off: Option<&str>| RecoverRequest {
        standby_off: standby_off.map(String::from),
        ..request(None, Some("w1"))
    };

    for (there, says) in [
        (
            There::Takes,
            "its standby w2 answers, and takes it over by itself once it hears nothing of w1",
        ),
        (
            There::Refuses,
            "its standby w2 does not take it over: that server is on, and its worker program does not answer. Start that program, which ends the standby, or switch that server off too and say so, then recover it again",
        ),
    ] {
        let servers = Servers::doing(&[("w1", OFF), ("w2", &[there])]);
        let refused = recovered(&node, &servers, &[], PERSON, word(Some("w2"))).await;
        assert_eq!(why(&refused.expect_err("its standby is there")), says);
    }
    let servers = Servers::doing(&[("w1", OFF), ("w2", &[There::Unknown])]);
    let unknown = recovered(&node, &servers, &[], PERSON, word(Some("w2"))).await;
    assert_eq!(
        unknown.expect_err("nobody can tell").code(),
        Code::Unavailable
    );

    let servers = Servers::doing(&[("w1", OFF), ("w2", OFF)]);
    for unsaid in [None, Some("w3")] {
        let refused = recovered(&node, &servers, &[], PERSON, word(unsaid)).await;
        let refused = refused.expect_err("nothing is said of w2");
        let refused: NotSaidOff = detail(&refused);
        assert_eq!(refused.worker, "w1");
        assert_eq!(refused.standby.as_deref(), Some("w2"));
    }
    let on_w3 = RecoverRequest {
        on: Some(String::from("w3")),
        ..word(Some("w2"))
    };
    let answer = recovered(&node, &servers, &[], PERSON, on_w3).await;
    let answer = answer.expect("both are said to be off");
    assert_eq!(answer.on.as_deref(), Some("w3"));
    assert_eq!(answer.writes_may_be_missing, Some(false));
    assert_eq!(answer.machine.expect("the machine").standby, None);
}

/// What the refusal promises of a standby whose program is started again.
#[tokio::test]
async fn a_standby_whose_program_starts_again_is_one_no_more_and_is_not_asked_about() {
    let mut state = m1_with_a_standby();
    stands(&mut state);
    begins(&mut state, "w2", 20);
    let node = Lagging::level(state);
    let servers = Servers::doing(&[("w1", OFF), ("w2", &[There::Takes])]);
    let answer = recover(&node, &servers, Some("w2"), Some("w1"))
        .await
        .expect("recovered");
    assert_eq!(answer.on.as_deref(), Some("w2"));
    assert_eq!(servers.asked(), ["w1"]);
}

#[tokio::test]
async fn a_standby_that_is_not_ready_yet_is_not_asked_about() {
    let node = Lagging::level(m1_with_a_standby());
    let servers = Servers::doing(&[("w1", OFF)]);
    let answer = recover(&node, &servers, Some("w3"), Some("w1"))
        .await
        .expect("recovered");
    assert_eq!(answer.on.as_deref(), Some("w3"));
    assert_eq!(servers.asked(), ["w1"]);
}

#[tokio::test]
async fn nothing_is_recovered_from_a_server_that_answers_whatever_is_said_of_it() {
    let node = Lagging::level(m1_on_w1());
    for (there, how) in [
        (There::Takes, "takes connections"),
        (There::Refuses, "refuses connections"),
    ] {
        for off in [None, Some("w1")] {
            let servers = Servers::doing(&[("w1", &[there])]);
            let status = refused(&node, &servers, None, off).await;
            assert_eq!(name(&status), "virtax.control.cluster.StillAnswers");
            assert_eq!(
                detail::<StillAnswers>(&status),
                StillAnswers {
                    worker: String::from("w1"),
                    at: String::from("w1.example"),
                    how: String::from(how),
                }
            );
        }
    }
    let servers = Servers::doing(&[("w1", &[There::Unknown])]);
    let status = refused(&node, &servers, None, Some("w1")).await;
    assert_eq!(status.code(), Code::Unavailable, "this node cannot tell");
    assert_eq!(failure::detail_name(&status), None);
}

#[tokio::test]
async fn a_word_about_another_server_is_worth_nothing() {
    let node = Lagging::level(m1_on_w1());
    let servers = Servers::doing(&[("w1", OFF), ("w2", OFF)]);
    let status = refused(&node, &servers, None, Some("w2")).await;
    assert_eq!(why(&status), "w2 has nothing of the machine");
    assert!(servers.asked().is_empty());
}

#[tokio::test]
async fn a_recovery_asked_for_again_is_answered_as_done() {
    let node = Lagging::level(m1_on_w1());
    let servers = Servers::doing(&[("w1", OFF)]);
    recover(&node, &servers, Some("w2"), Some("w1"))
        .await
        .expect("recovered");
    let before = node.leader.lock().expect("leader").clone();
    let again = recover(&node, &servers, None, Some("w1"))
        .await
        .expect("answered as done");
    assert_eq!(again.from, "w1");
    assert_eq!(again.on.as_deref(), Some("w2"));
    assert_eq!(
        again.writes_may_be_missing, None,
        "nobody knows any more what the machine was"
    );
    assert!(*node.leader.lock().expect("leader") == before);
    assert_eq!(servers.asked(), ["w1"], "nobody is asked the second time");

    // Once w1 has let go of all it had, nothing tells of the recovery.
    let mut state = before;
    closes(&mut state, "boot");
    closes(&mut state, "data");
    let layers = ["boot-base", "boot-live", "data-base", "data-live"];
    writes_no_more(&mut state, "w1", &layers);
    let status = refused(&Lagging::level(state), &servers, None, Some("w1")).await;
    assert_eq!(why(&status), "w1 has nothing of the machine");
}

#[tokio::test]
async fn a_recovery_nobody_can_take_is_refused_before_anybody_is_asked_for_a_word() {
    let node = Lagging::level(m1_on_w1());
    let servers = Servers::doing(&[("w1", OFF)]);
    let status = refused(&node, &servers, Some("w9"), None).await;
    assert_ne!(name(&status), "virtax.control.machine.NotSaidOff");
    let status = refused(&node, &servers, Some("w1"), Some("w1")).await;
    assert_eq!(
        why(&status),
        "it cannot go on at w1, which it is recovered from"
    );
}

#[tokio::test]
async fn a_machine_that_arrives_from_a_worker_that_lives_is_brought_back_and_not_recovered() {
    let mut state = m1_on_w1();
    crate::machines_held::change(&mut state, 0, |machine| {
        machine.on = Some(String::from("w2"));
        machine.arriving = Some(virtax_cluster::proto::Arriving {
            from: String::from("w1"),
        });
    });
    let servers = Servers::doing(&[("w1", OFF), ("w2", OFF)]);
    let node = Lagging::level(state.clone());
    let status = refused(&node, &servers, None, Some("w2")).await;
    assert_eq!(
        name(&status),
        "virtax.machine.WrongPhase",
        "w1 still has it, with its memory"
    );
    dies(&mut state, "w1");
    let status = refused(&Lagging::level(state), &servers, None, None).await;
    assert_ne!(name(&status), "virtax.machine.WrongPhase");
}

#[tokio::test]
async fn a_recovery_the_cluster_has_overtaken_is_looked_at_once_more() {
    let node = Lagging::level(m1_on_w1());
    // w1 freezes a layer that this node has not heard of.
    let mut times = 0;
    *node.crossing.lock().expect("crossing") = Box::new(move |state| {
        times += 1;
        if times == 1 {
            freezes(state, "boot-3");
        }
    });
    let servers = Servers::doing(&[("w1", OFF)]);
    let answer = recover(&node, &servers, Some("w2"), Some("w1"))
        .await
        .expect("the second time it is as it was looked at");
    assert_eq!(answer.on.as_deref(), Some("w2"));
    assert_eq!(servers.asked(), ["w1", "w1"], "the server is asked anew");

    // One that is overtaken each time is not tried for ever.
    let node = Lagging::level(m1_on_w1());
    let mut times = 0;
    *node.crossing.lock().expect("crossing") = Box::new(move |state| {
        times += 1;
        freezes(state, &format!("boot-{}", times + 2));
    });
    let status = recover(&node, &servers, Some("w2"), Some("w1"))
        .await
        .expect_err("overtaken");
    assert_eq!(name(&status), "virtax.cluster.NotRecovered");
}

/// w1 freezes the live layer of `boot`, and goes on in `live`.
fn freezes(state: &mut State, live: &str) {
    use virtax_cluster::proto::reported::{Frozen, Reported};
    let frozen = Frozen {
        frozen: String::from("boot"),
        live: String::from(live),
        ..Default::default()
    };
    crate::lost_world::reports::<virtax_cluster::proto::Noted>(
        state,
        "w1",
        Reported::Frozen(frozen),
    );
}

#[tokio::test]
async fn a_cluster_on_older_rules_recovers_nothing_and_lets_nobody_go_on_a_word() {
    let old = || m1_on_w1().with_rules(rules::NINTH);
    let servers = Servers::doing(&[("w1", OFF)]);
    let node = Lagging::level(old());
    let status = refused(&node, &servers, None, Some("w1")).await;
    assert_eq!(name(&status), "virtax.control.machine.RulesNotAgreed");
    let status = left_for_good(&node, &servers, &[], PERSON, "w1")
        .await
        .expect_err("refused");
    assert_eq!(name(&status), "virtax.control.machine.RulesNotAgreed");
    assert!(servers.asked().is_empty());
}

/// w1 is dead, and all it had is another's.
fn w1_has_nothing() -> State {
    let mut state = m1_on_w1();
    dies(&mut state, "w1");
    recovers(&mut state, "w1", "w2", "a1");
    closes(&mut state, "boot");
    closes(&mut state, "data");
    becomes(&mut state, "w2", "m1", Phase::Running);
    state
}

#[tokio::test(start_paused = true)]
async fn a_worker_that_is_off_for_good_leaves_once_nothing_it_sent_can_be_on_its_way() {
    let node = Lagging::level(w1_has_nothing());
    let servers = Servers::doing(&[("w1", OFF)]);
    let began = tokio::time::Instant::now();
    let left = left_for_good(&node, &servers, &[], PERSON, "w1")
        .await
        .expect("it leaves");
    assert_eq!(left.left, "w1");
    assert!(began.elapsed() >= LANDED);
    assert_eq!(servers.asked(), ["w1", "w1"]);
    let state = node.leader.lock().expect("leader").clone();
    assert!(state.table::<Members>().get(&String::from("w1")).is_none());
    assert_eq!(machine(&state, "m1").on.as_deref(), Some("w2"));
    assert!(crate::protected::fenced(&state).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_worker_that_answers_stays_a_member_even_when_it_is_back_only_after_the_wait() {
    for (does, asked) in [
        (&[There::Refuses][..], 1),
        (&[There::Silent, There::Takes][..], 2),
    ] {
        let node = Lagging::level(w1_has_nothing());
        let servers = Servers::doing(&[("w1", does)]);
        let status = left_for_good(&node, &servers, &[], PERSON, "w1")
            .await
            .expect_err("it answers");
        assert_eq!(name(&status), "virtax.control.cluster.StillAnswers");
        assert_eq!(servers.asked().len(), asked);
        let state = node.leader.lock().expect("leader").clone();
        assert!(state.table::<Members>().get(&String::from("w1")).is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn what_keeps_a_worker_that_is_off_is_said_at_once() {
    let servers = Servers::doing(&[("w1", OFF)]);
    let began = tokio::time::Instant::now();
    let leave = async |state: State| {
        left_for_good(&Lagging::level(state), &servers, &[], PERSON, "w1")
            .await
            .expect_err("refused")
    };
    let mut state = m1_on_w1();
    let status = leave(state.clone()).await;
    assert_eq!(name(&status), "virtax.cluster.NotOff", "it was just heard");
    dies(&mut state, "w1");
    let status = leave(state).await;
    assert_eq!(
        name(&status),
        <NotDrained as virtax_cluster::apply::Named>::NAME,
        "m1 is on it"
    );
    assert!(servers.asked().is_empty());
    assert_eq!(began.elapsed(), Duration::ZERO);
}
