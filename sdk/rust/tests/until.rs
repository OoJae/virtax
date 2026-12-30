#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::Duration;

use fake::{Fake, lock, placed};
use virtax::{Error, Missing, Phase};
use virtax_client::api::cluster as c;
use virtax_machine::proto as model;

const WITHIN: Duration = Duration::from_secs(5);

fn changed(id: &str) -> c::event::What {
    c::event::What::Changed(c::Changed {
        of: c::changed::Of::Machine.into(),
        id: id.to_owned(),
        gone: false,
    })
}

#[tokio::test]
async fn until_waits_for_the_phase_however_the_machine_is_wanted_and_asks_nothing_of_it() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Running));
    fake.forget_calls();
    let waiting = tokio::spawn({
        let client = client.clone();
        async move { client.machine("mch_1").until(Phase::Stopped).await }
    });
    let reads = |fake: &Fake| {
        fake.methods()
            .iter()
            .filter(|method| *method == "Machine.Get")
            .count()
    };
    fake.seen(|fake| reads(fake) >= 1).await;
    fake.state.emit(changed("mch_1"));
    fake.seen(|fake| reads(fake) >= 2).await;
    assert!(
        !waiting.is_finished(),
        "a machine wanted running is still waited for until it stops"
    );
    fake.state.put(placed("mch_1", model::Phase::Stopped));
    fake.state.emit(changed("mch_1"));
    let stopped = tokio::time::timeout(WITHIN, waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(stopped.phase, Phase::Stopped);
    assert!(
        fake.methods()
            .iter()
            .all(|method| method == "Machine.Get" || method == "Cluster.Events"),
        "nothing is asked of the machine: {:?}",
        fake.methods()
    );
}

#[tokio::test]
async fn a_machine_removed_while_it_is_waited_for_ends_the_wait_with_no_such_machine() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Running));
    let waiting = tokio::spawn({
        let client = client.clone();
        async move { client.machine("mch_1").until(Phase::Hibernated).await }
    });
    fake.seen(|fake| fake.methods().iter().any(|method| method == "Machine.Get"))
        .await;
    lock(&fake.state.machines).remove("mch_1");
    fake.state
        .emit(c::event::What::MachineRemoved(c::MachineRemoved {
            machine: "mch_1".to_owned(),
        }));
    let ended = tokio::time::timeout(WITHIN, waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ended,
        Err(Error::Missing(Missing::NoSuchMachine { .. }))
    ));
}

/// What a machine looks like whose standby takes it over: at its new worker, stopped until its disks are closed.
#[tokio::test]
async fn a_machine_between_two_workers_has_not_stopped() {
    let (fake, client) = Fake::start().await;
    let reads = |fake: &Fake| {
        fake.methods()
            .iter()
            .filter(|method| *method == "Machine.Get")
            .count()
    };
    let mut lost = placed("mch_1", model::Phase::Stopped);
    lost.wanted = model::Phase::Running.into();
    let mut closing = lost.clone();
    closing.recovery = Some(virtax_cluster_proto::Recovery {
        from: vec!["worker-1".to_owned()],
        on: Some("worker-2".to_owned()),
        disks: vec!["dsk_1".to_owned()],
    });
    let runs = placed("mch_1", model::Phase::Running);
    // It is asked for while the machine runs, and while it is between the two already.
    for steps in [
        vec![runs.clone(), closing.clone(), lost.clone(), runs.clone()],
        vec![closing, lost, runs],
    ] {
        let mut steps = steps.into_iter();
        fake.state.put(steps.next().unwrap());
        fake.forget_calls();
        let waiting = tokio::spawn({
            let client = client.clone();
            async move { client.machine("mch_1").until(Phase::Stopped).await }
        });
        fake.seen(|fake| reads(fake) >= 1).await;
        for (step, now) in steps.enumerate() {
            fake.state.put(now);
            fake.state.emit(changed("mch_1"));
            fake.seen(|fake| reads(fake) >= step + 2).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!waiting.is_finished(), "it goes on elsewhere: {step}");
        }
        let mut stopped = placed("mch_1", model::Phase::Stopped);
        stopped.wanted = model::Phase::Stopped.into();
        fake.state.put(stopped);
        fake.state.emit(changed("mch_1"));
        let stopped = tokio::time::timeout(WITHIN, waiting).await.unwrap();
        assert_eq!(stopped.unwrap().unwrap().wanted, Phase::Stopped);
    }
}

/// Somebody who starts it again right after it stopped does not hide that it stopped.
#[tokio::test]
async fn a_machine_that_stopped_and_is_wanted_running_again_has_stopped() {
    let (fake, client) = Fake::start().await;
    let mut again = placed("mch_1", model::Phase::Stopped);
    again.wanted = model::Phase::Running.into();
    fake.state.put(again);
    let machine = client.machine("mch_1");
    let ended = tokio::time::timeout(WITHIN, machine.until(Phase::Stopped)).await;
    assert_eq!(ended.unwrap().unwrap().phase, Phase::Stopped);
}
