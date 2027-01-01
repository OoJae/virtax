//! Protecting a machine, and recovering one whose server is lost.

#![allow(clippy::unwrap_used, clippy::panic)]

mod fake;

use std::time::Duration;

use fake::{Behaviour, Fake, placed};
use virtax::{Arrival, Bytes, Doing, Level, MachineId, NodeName, Phase, Size};
use virtax_client::api::cluster::{self as c, event::What};
use virtax_client::api::machine as m;
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

const WITHIN: Duration = Duration::from_secs(5);

type Waiting = tokio::task::JoinHandle<Result<Arrival, virtax::Error>>;

async fn ended(waiting: Waiting) -> Arrival {
    let ended = tokio::time::timeout(WITHIN, waiting).await;
    ended.expect("the wait ends").unwrap().unwrap()
}

/// The wait has read the machine this many times, and still waits.
async fn read(fake: &Fake, waiting: &Waiting, times: usize) {
    fake.seen(|fake| fake.asked::<m::GetRequest>("Machine.Get").len() >= times)
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "it waits on after read {times}");
}

/// Something of the machine changed that is not what a wait looks for.
fn changed(fake: &Fake) {
    fake.state.emit(What::Changed(c::Changed {
        of: c::changed::Of::Machine.into(),
        id: "mch_1".into(),
        gone: false,
    }));
}

fn a_machine(phase: model::Phase) -> cluster::Placed {
    placed("mch_1", phase)
}

#[tokio::test]
async fn a_machine_with_a_level_is_made_by_a_call_of_its_own() {
    let (fake, client) = Fake::start().await;
    let machines = client.machines();
    let made = machines
        .create_oci("dsk_1", Size::new(1, Bytes::gib(1)))
        .name("ledger")
        .protect(Level::Disk);
    let machine = made.clone().await.unwrap();
    let protection = machine.protection.unwrap();
    assert_eq!((protection.level, protection.safe), (Level::Disk, false));
    let arrival = tokio::time::timeout(WITHIN, made.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(arrival, Arrival::Arrived(_)), "{arrival:?}");
    assert!(fake.asked::<m::CreateRequest>("Machine.Create").is_empty());
    let asked = fake.asked::<m::CreateProtectedRequest>("Machine.CreateProtected");
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0].level, model::Level::Disk as i32);
    let described = asked[0].machine.clone().unwrap().described.unwrap();
    assert_eq!(described.name.as_deref(), Some("ledger"));
}

#[tokio::test]
async fn a_protection_that_is_waited_on_ends_once_the_machine_is_safe() {
    let (fake, client) = Fake::start().await;
    fake.state.put(a_machine(model::Phase::Running));
    let machine = client.machine("mch_1");
    let answered = machine.protect(Level::Disk).await.unwrap();
    assert!(!answered.protection.unwrap().safe, "it answers at once");
    machine.unprotect().await.unwrap();

    let waiting = tokio::time::timeout(WITHIN, machine.protect(Level::Disk).wait());
    let Arrival::Arrived(now) = waiting.await.unwrap().unwrap() else {
        panic!("it arrives");
    };
    assert!(now.protection.unwrap().safe);
    assert_eq!(machine.unprotect().await.unwrap().protection, None);
}

#[tokio::test]
async fn a_wait_ends_though_what_is_read_after_the_last_event_is_from_before_it() {
    let (fake, client) = Fake::start().await;
    fake.behave(Behaviour {
        quiet: true,
        ..Behaviour::default()
    });
    fake.state.put(a_machine(model::Phase::Running));
    let waiting = tokio::spawn(client.machine("mch_1").protect(Level::Disk).wait());
    read(&fake, &waiting, 1).await;
    changed(&fake);
    read(&fake, &waiting, 2).await;
    // The control node that is read gets there only now, and the event is over.
    let mut safe = fake.state.machine("mch_1").unwrap();
    safe.protection.as_mut().unwrap().safe = true;
    fake.state.put(safe);
    let arrival = ended(waiting).await;
    assert!(matches!(arrival, Arrival::Arrived(_)), "{arrival:?}");
}

#[tokio::test]
async fn a_protection_that_is_taken_back_ends_the_wait_as_overtaken() {
    let (fake, client) = Fake::start().await;
    fake.behave(Behaviour {
        quiet: true,
        ..Behaviour::default()
    });
    fake.state.put(a_machine(model::Phase::Running));
    let machine = client.machine("mch_1");
    let waiting = tokio::spawn(machine.protect(Level::Disk).wait());
    read(&fake, &waiting, 1).await;
    machine.unprotect().await.unwrap();
    let arrival = ended(waiting).await;
    assert!(matches!(arrival, Arrival::Overtaken(_)), "{arrival:?}");
}

fn at(level: model::Level) -> Option<model::Protection> {
    Some(model::Protection {
        level: level.into(),
        safe: true,
    })
}

/// A machine that goes from one level to another stays safe meanwhile, so a read from before it is no end.
#[tokio::test]
async fn a_wait_for_a_level_does_not_end_at_the_one_the_machine_had_before() {
    let (fake, client) = Fake::start().await;
    fake.behave(Behaviour {
        behind: true,
        ..Behaviour::default()
    });
    let mut machine = a_machine(model::Phase::Running);
    machine.protection = at(model::Level::Disk);
    fake.state.put(machine);
    let waiting = tokio::spawn(client.machine("mch_1").protect(Level::Continue).wait());
    read(&fake, &waiting, 1).await;
    fake.state.protection("mch_1", at(model::Level::Continue));
    read(&fake, &waiting, 2).await;
    let mut ready = fake.state.machine("mch_1").unwrap();
    ready.standby = Some(cluster::Standby {
        node: "worker-2".into(),
        stands: true,
        ..cluster::Standby::default()
    });
    fake.state.put(ready);
    changed(&fake);
    let arrival = ended(waiting).await;
    assert!(
        matches!(&arrival, Arrival::Arrived(now) if now.protection.unwrap().level == Level::Continue),
        "{arrival:?}"
    );
}

/// No read ever shows the level: only the events tell that the machine had it. The first one is from before it was asked
/// for.
#[tokio::test]
async fn a_level_that_only_an_event_named_is_overtaken_once_it_is_taken_away() {
    let (fake, client) = Fake::start().await;
    fake.behave(Behaviour {
        behind: true,
        ..Behaviour::default()
    });
    fake.state.put(a_machine(model::Phase::Running));
    let waiting = tokio::spawn(client.machine("mch_1").protect(Level::Continue).wait());
    read(&fake, &waiting, 1).await;
    fake.state.protection("mch_1", None);
    read(&fake, &waiting, 2).await;
    fake.state
        .emit(What::MachineProtection(c::MachineProtection {
            machine: "mch_1".into(),
            level: model::Level::Continue.into(),
            safe: true,
            standby: None,
        }));
    read(&fake, &waiting, 3).await;
    fake.state.protection("mch_1", None);
    let arrival = ended(waiting).await;
    assert!(matches!(arrival, Arrival::Overtaken(_)), "{arrival:?}");
}

#[tokio::test]
async fn a_recovery_sends_the_word_it_is_given_and_answers_what_it_cost() {
    let (fake, client) = Fake::start().await;
    fake.state.put(a_machine(model::Phase::Running));
    let machine = client.machine("mch_1");
    let answer = machine.recover().on("worker-3").off("worker-1").await;
    let answer = answer.unwrap();
    assert_eq!(answer.from.as_str(), "worker-1");
    assert_eq!(answer.on.as_ref().map(NodeName::as_str), Some("worker-3"));
    assert_eq!(answer.writes_may_be_missing, Some(true));
    let recovery = answer.machine.recovery.unwrap();
    assert_eq!(recovery.from, [NodeName::from("worker-1")]);
    assert_eq!(recovery.disks.len(), 1);
    machine.recover().await.unwrap();
    assert_eq!(
        fake.asked::<m::RecoverRequest>("Machine.Recover"),
        [
            m::RecoverRequest {
                machine: "mch_1".into(),
                on: Some("worker-3".into()),
                off: Some("worker-1".into()),
                standby_off: None
            },
            m::RecoverRequest {
                machine: "mch_1".into(),
                on: None,
                off: None,
                standby_off: None
            },
        ]
    );
}

#[tokio::test]
async fn a_recovery_that_is_waited_on_ends_when_the_machine_runs_elsewhere() {
    let (fake, client) = Fake::start().await;
    fake.state.put(a_machine(model::Phase::Running));
    let recovering = client.machine("mch_1").recover().off("worker-1").wait();
    let Arrival::Arrived(now) = ended(tokio::spawn(recovering)).await else {
        panic!("it arrives");
    };
    assert_eq!(now.on.as_ref().map(NodeName::as_str), Some("worker-2"));
    assert_eq!(now.phase, Phase::Running);
    assert!(now.recovery.unwrap().disks.is_empty());
}

/// A read from a control node that is behind the recovery shows the machine as it was: a running one on the worker that
/// is lost, a stopped one with nothing left to do. Neither ends the wait.
#[tokio::test]
async fn a_recovery_is_not_over_on_a_read_from_before_it() {
    for phase in [model::Phase::Running, model::Phase::Stopped] {
        let (fake, client) = Fake::start().await;
        fake.behave(Behaviour {
            behind: true,
            ..Behaviour::default()
        });
        fake.state.put(a_machine(phase));
        let recovering = client.machine("mch_1").recover().off("worker-1").wait();
        let waiting = tokio::spawn(recovering);
        read(&fake, &waiting, 1).await;
        changed(&fake);
        read(&fake, &waiting, 2).await;

        let mut now = a_machine(phase);
        now.phase = model::Phase::Stopped.into();
        now.on = now.on.is_some().then(|| "worker-2".into());
        now.recovery = Some(cluster::Recovery {
            from: vec!["worker-1".into()],
            on: Some("worker-2".into()),
            disks: vec!["dsk_boot".into()],
        });
        fake.state.recovering(&now, "worker-1");
        read(&fake, &waiting, 3).await;
        fake.state.recovered("mch_1");
        let arrival = ended(waiting).await;
        assert!(
            matches!(&arrival, Arrival::Arrived(machine) if machine.id == MachineId::from("mch_1")),
            "{arrival:?}"
        );
    }
}

fn called_off(doing: cluster::Doing, why: &str) -> Option<cluster::LastCalledOff> {
    Some(cluster::LastCalledOff {
        doing: doing.into(),
        why: why.to_owned(),
        at: None,
    })
}

#[tokio::test]
async fn only_a_start_called_off_after_the_recovery_ends_the_wait_for_it() {
    let (fake, client) = Fake::start().await;
    fake.behave(Behaviour {
        quiet: true,
        ..Behaviour::default()
    });
    let mut machine = a_machine(model::Phase::Running);
    machine.called_off = called_off(cluster::Doing::Start, "long ago");
    fake.state.put(machine);
    let recovering = client.machine("mch_1").recover().off("worker-1").wait();
    let waiting = tokio::spawn(recovering);
    read(&fake, &waiting, 1).await;

    let tells = |off| {
        let mut now = fake.state.machine("mch_1").unwrap();
        now.called_off = off;
        fake.state.put(now);
        changed(&fake);
    };
    let hibernation = "its worker was lost while it hibernated";
    tells(called_off(cluster::Doing::Hibernation, hibernation));
    read(&fake, &waiting, 2).await;
    tells(called_off(cluster::Doing::Start, "no worker has room"));
    match ended(waiting).await {
        Arrival::CalledOff { doing, why, .. } => {
            assert_eq!((doing, why.as_str()), (Doing::Start, "no worker has room"));
        }
        other => panic!("{other:?}"),
    }
}

/// A recovery that was agreed and done before is answered as done, and has no event any more.
#[tokio::test]
async fn a_recovery_that_was_over_before_it_was_asked_for_ends_at_once() {
    let (fake, client) = Fake::start().await;
    let mut done = a_machine(model::Phase::Running);
    done.on = Some("worker-2".into());
    fake.state.put(done.clone());
    fake.answer(
        "Machine.Recover",
        &m::RecoverAnswer {
            machine: Some(done),
            from: "worker-1".into(),
            on: Some("worker-2".into()),
            writes_may_be_missing: None,
        },
    );
    let recovering = client.machine("mch_1").recover().off("worker-1").wait();
    let arrival = ended(tokio::spawn(recovering)).await;
    assert!(matches!(arrival, Arrival::Arrived(_)), "{arrival:?}");
}

#[tokio::test]
async fn a_rehearsal_says_whether_the_machine_has_its_memory() {
    let (fake, client) = Fake::start().await;
    let mut now = a_machine(model::Phase::Running);
    now.on = Some("worker-2".to_owned());
    fake.answer(
        "Machine.Rehearse",
        &m::RehearseAnswer {
            machine: Some(now),
            from: "worker-1".to_owned(),
            on: "worker-2".to_owned(),
            went_on: true,
            after_ms: 412,
        },
    );
    let machine = client.machine("mch_1");
    let rehearsed = machine.rehearse().await.unwrap();
    assert_eq!(rehearsed.kept_memory, None, "no boot id could be read");
    assert_eq!(
        fake.asked::<m::RehearseRequest>("Machine.Rehearse"),
        [m::RehearseRequest {
            machine: "mch_1".to_owned(),
        }]
    );

    let boot = |id: &str| {
        let is = |what| virtax_client::api::fs::Read { read: Some(what) };
        [
            is(virtax_client::api::fs::read::Read::Bytes(
                id.as_bytes().to_vec(),
            )),
            is(virtax_client::api::fs::read::Read::End(
                virtax_client::api::fs::End::default(),
            )),
        ]
    };
    fake.stream("Fs.Read", &boot("one"));
    let rehearsed = machine.rehearse().await.unwrap();
    assert_eq!(rehearsed.kept_memory, Some(true));
    assert!(rehearsed.went_on);
    assert_eq!(rehearsed.from, NodeName::from("worker-1"));
    assert_eq!(rehearsed.on, NodeName::from("worker-2"));
    assert_eq!(rehearsed.after, Duration::from_millis(412));
}
