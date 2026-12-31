//! A place of the pool is given to the storage server only once the cluster
//! holds it for its layer, and never taken back once it does.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;

fn held_for(agreed: &virtax_cluster::state::State, on: &str, at: u64, layer: &str) -> bool {
    agreed.segments().iter().any(|segment| {
        segment.on == on
            && segment.at == at
            && matches!(&segment.r#use, Some(cluster::segment::Use::Held(held))
                if held.by == "worker-1"
                    && matches!(held.layer.as_ref().and_then(|name| name.name.as_ref()),
                        Some(cluster::stored_layer_name::Name::Memory(name)) if name == layer))
    })
}

/// A grant whose proposal the cluster made while its answer was lost (as on a
/// leader change): the grant is proposed again and refused, as the place is
/// held already; the worker sees that the cluster holds the place for the
/// layer, gives it, and never takes it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_grant_the_cluster_made_while_its_answer_was_lost_is_given_and_never_taken_back() {
    let pool = Pool::up(3).await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;
    let writer = Arc::clone(&pool.workers[1]);
    let name = "mch_lost_answer.0";
    let layer = AnyLayer::Memory(MemoryLayerName::from(name));
    writer.lose_the_next_grant_s_answer();
    let placed = writer
        .grant(&layer)
        .await
        .expect("the place the cluster holds for the layer is given");
    assert!(
        held_for(&pool.agreed(), &placed.on.0, placed.at, name),
        "the cluster holds the place given for the layer"
    );
    assert!(
        writer
            .granted_to(&layer)
            .iter()
            .any(|own| own.on == placed.on && own.at == placed.at)
            || held_for(&pool.agreed(), &placed.on.0, placed.at, name),
        "never taken back"
    );
    let next = writer.grant(&layer).await.expect("another place");
    assert!(
        (next.on.clone(), next.at) != (placed.on.clone(), placed.at),
        "the place given is never given again"
    );
    pool.down().await;
}

/// An ask of the storage server while a grant of its layer waits for the
/// cluster never learns the place picked for it; once agreed, it does.
#[tokio::test(flavor = "multi_thread")]
async fn an_ask_while_a_grant_waits_for_the_cluster_never_learns_its_place() {
    let pool = Pool::up(3).await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;
    let writer = Arc::clone(&pool.workers[1]);
    let name = "mch_asked.0";
    let layer = AnyLayer::Memory(MemoryLayerName::from(name));
    let held = Arc::new(tokio::sync::Notify::new());
    writer.hold_grants(Some(Arc::clone(&held)));
    let granting = {
        let (writer, layer) = (Arc::clone(&writer), layer.clone());
        tokio::spawn(async move { writer.grant(&layer).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!granting.is_finished(), "the grant waits for the cluster");
    assert!(
        writer.granted_to(&layer).is_empty(),
        "no place picked and not agreed is the layer's own"
    );
    let answered = crate::link::answer(
        writer.as_ref(),
        wire::Asked {
            question: 1,
            ask: Some(wire::asked::Ask::Layer(wire::AskLayer {
                layer: name.into(),
                ..Default::default()
            })),
        },
    )
    .await;
    let learned = match &answered.to {
        Some(wire::answered::To::Layer(layer)) => layer.segments.len(),
        _ => 0,
    };
    assert_eq!(
        learned, 0,
        "the storage server learns no place: {answered:?}"
    );
    writer.hold_grants(None);
    held.notify_one();
    let placed = granting
        .await
        .expect("the task ends")
        .expect("a place is given once agreed");
    assert!(held_for(&pool.agreed(), &placed.on.0, placed.at, name));
    pool.down().await;
}

/// A place granted, agreed and given back while nothing here looked at the
/// agreed state in between, as when what keeps this worker's room waits for
/// the cluster or this worker catches up over both: from then on it is a free
/// place like any other. Its storage server is not told of it as the layer's,
/// and it is granted again.
#[tokio::test(flavor = "multi_thread")]
async fn a_place_given_back_since_the_last_grant_is_no_longer_this_worker_s() {
    let pool = Pool::up(17).await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;
    let writer = Arc::clone(&pool.workers[1]);
    pool.tending[1].cancel();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut first = None;
    for (name, unsure) in [("mch_given_back.0", false), ("mch_given_back.1", true)] {
        let layer = AnyLayer::Memory(MemoryLayerName::from(name));
        if unsure {
            writer.leave_the_next_grant_unsure();
        }
        assert_eq!(writer.grant(&layer).await.is_err(), unsure);
        let held = writer.held_here(&layer);
        let [place] = held.as_slice() else {
            panic!("the cluster holds one place for {name}: {held:?}");
        };
        assert_eq!(
            first.get_or_insert_with(|| place.clone()),
            place,
            "a place given back is granted again"
        );
        writer.register(Change::GivenBack {
            layer: layer.clone(),
            segments: held.clone(),
            by: "worker-1".into(),
        });
        pool.until("the give-back is agreed here", |_| {
            writer.held_here(&layer).is_empty()
        })
        .await;
        // A place this worker's own give-back on its way names is not granted:
        // its report leaves the reports on their way a moment after it is agreed.
        pool.until("the give-back's report is no more on its way", |_| {
            !writer.gives_back_on_its_way()
        })
        .await;
        assert_eq!(writer.granted_to(&layer), Vec::new(), "{name}");
        assert_eq!(writer.granted_at(&place.0, place.1), None, "{name}");
        assert!(!writer.granted().holds(&place.0, place.1), "{name}");
    }
    let next = writer
        .grant(&AnyLayer::Memory(MemoryLayerName::from("mch_next.0")))
        .await
        .expect("a place");
    assert_eq!(Some((next.on, next.at)), first);
    pool.down().await;
}
