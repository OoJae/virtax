//! While this worker's reports pile up, a disk that exists already waits for
//! its next place of the pool; what a machine waits on does not. A layer the
//! cluster is only about to hear of waits as well.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;

/// A pool whose worker-1 has room and runs a machine with the disk `dsk-p`.
async fn with_a_disk(place: u8) -> Pool {
    let pool = Pool::up(place).await;
    pool.until(
        "worker-1, started with nothing, is handed a piece",
        |pool| pool.held("worker-1") == PIECE && pool.sees_its_room(1),
    )
    .await;
    pool.propose(cluster::change::Change::CreateDisk(cluster::CreateDisk {
        id: "dsk-p".into(),
        made: None,
        size: 8 << 30,
        described: None,
        live: "dsk-p-live".into(),
        base: "dsk-p-base".into(),
    }))
    .await;
    pool.until("the disk is made", |pool| {
        let agreed = pool.agreed();
        agreed
            .table::<virtax_cluster::state::Makings>()
            .get(&String::from("dsk-p"))
            .is_none()
            && agreed
                .table::<virtax_cluster::state::Volumes>()
                .get(&String::from("dsk-p"))
                .is_some()
    })
    .await;
    pool.machine_on("worker-1", "dsk-p").await;
    pool
}

#[tokio::test(flavor = "multi_thread")]
async fn while_reports_pile_up_a_disk_s_writes_wait_and_a_machine_s_memory_does_not() {
    let pool = with_a_disk(4).await;
    let writer = Arc::clone(&pool.workers[1]);
    writer.hold_reports_back(true);
    for at in 0..=crate::real::PILE {
        writer.register(crate::state::Change::Here {
            layer: MemoryLayerName::from(format!("mch_pile.here.{at}")),
            on: "worker-1".into(),
        });
    }
    let memory = AnyLayer::Memory(MemoryLayerName::from("mch_pile.1"));
    let placed = tokio::time::timeout(Duration::from_secs(30), writer.grant(&memory))
        .await
        .expect("a machine's memory is not held back behind the reports")
        .expect("a place for a machine's memory");
    assert!(
        pool.agreed()
            .segments()
            .iter()
            .any(|segment| segment.on == placed.on.0
                && segment.at == placed.at
                && matches!(segment.r#use, Some(cluster::segment::Use::Held(_)))),
        "given only once the cluster holds it"
    );
    let disk = AnyLayer::Disk(LayerName::from("dsk-p-live"));
    let waiting = {
        let writer = Arc::clone(&writer);
        tokio::spawn(async move { writer.grant(&disk).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !waiting.is_finished(),
        "a disk that exists already waits while more than {} reports are on their way",
        crate::real::PILE
    );
    writer.hold_reports_back(false);
    tokio::time::timeout(Duration::from_secs(120), waiting)
        .await
        .expect("the disk's writes go on once the reports are agreed")
        .expect("the task ends")
        .expect("the disk is granted its place");
    pool.down().await;
}

/// A freeze puts a new layer in place and says so. The first write to it can
/// ask for a place before that is agreed: the question waits for the cluster
/// to know the layer, and is not refused as one for a layer no disk has.
#[tokio::test(flavor = "multi_thread")]
async fn a_layer_a_freeze_has_just_made_gets_its_place_once_the_cluster_knows_it() {
    let pool = with_a_disk(19).await;
    let writer = Arc::clone(&pool.workers[1]);
    writer.hold_reports_back(true);
    writer.register(crate::state::Change::Frozen {
        volume: "dsk-p".into(),
        live: "dsk-p-next".into(),
        was: None,
    });
    let next = AnyLayer::Disk(LayerName::from("dsk-p-next"));
    let waiting = {
        let writer = Arc::clone(&writer);
        tokio::spawn(async move { writer.grant(&next).await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !waiting.is_finished(),
        "the cluster does not know the layer yet, and was asked for a place for it"
    );
    writer.hold_reports_back(false);
    let placed = tokio::time::timeout(Duration::from_secs(30), waiting)
        .await
        .expect("it goes on once the cluster knows the layer")
        .expect("the task ends")
        .expect("the new layer is given its place");
    assert!(
        pool.agreed().segments().iter().any(|segment| {
            segment.on == placed.on.0
                && segment.at == placed.at
                && matches!(&segment.r#use, Some(cluster::segment::Use::Held(held))
                    if matches!(held.layer.as_ref().and_then(|name| name.name.as_ref()),
                        Some(cluster::stored_layer_name::Name::Disk(name)) if name == "dsk-p-next"))
        }),
        "the cluster holds the place for the new layer"
    );
    pool.down().await;
}
