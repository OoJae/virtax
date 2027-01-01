//! The link to the storage server never holds an order behind an answer that
//! is slow to make.

use std::sync::Arc;

use tokio_stream::StreamExt;
use virtax_storage::storage_link_server::{StorageLink, StorageLinkServer};

use super::*;
use crate::cluster::Local;
use crate::state::State;

/// A cluster whose view is slow to make whenever the storage server is
/// answered from it.
struct SlowToAnswer {
    local: Local,
    slow: Slow,
    granted: Vec<(AnyLayer, crate::state::Placed)>,
    giving_back: Vec<(AnyLayer, crate::state::Placed)>,
}

/// How slow a view is to make: a while, or until a test opens a gate, at
/// most [`HELD_AT_MOST`], saying when it starts to be made.
enum Slow {
    For(Duration),
    Until {
        making: Arc<tokio::sync::Notify>,
        gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    },
}

const HELD_AT_MOST: Duration = Duration::from_secs(5);

fn open(gate: &(std::sync::Mutex<bool>, std::sync::Condvar)) {
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
}

impl Cluster for SlowToAnswer {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        match &self.slow {
            Slow::For(slow) => std::thread::sleep(*slow),
            Slow::Until { making, gate } => {
                making.notify_one();
                let (opened, opening) = &**gate;
                drop(
                    opening
                        .wait_timeout_while(opened.lock().unwrap(), HELD_AT_MOST, |opened| !*opened)
                        .unwrap(),
                );
            }
        }
        self.local.state()
    }

    fn granted_to(&self, layer: &AnyLayer) -> Vec<crate::state::Placed> {
        self.granted
            .iter()
            .filter(|(to, _)| to == layer)
            .map(|(_, placed)| placed.clone())
            .collect()
    }

    fn giving_back(&self, layer: &AnyLayer) -> crate::state::Places {
        let mut places = crate::state::Places::default();
        for (of, placed) in &self.giving_back {
            if of == layer {
                places.insert(placed.on.clone(), placed.at);
            }
        }
        places
    }

    fn granted_at(&self, on: &PoolVolumeName, at: u64) -> Option<AnyLayer> {
        self.granted
            .iter()
            .find(|(_, placed)| placed.on == *on && placed.at == at)
            .map(|(layer, _)| layer.clone())
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<crate::state::Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }
}

/// What the storage server sent or was sent, in the order it did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arrived {
    Asked(u64),
    Ordered,
    Answered(u64),
}

/// A storage server that asks the worker about a volume the moment the
/// worker talks to it, and `more` times again, `apart` apart, and says when
/// each ask leaves and each order and answer arrives. `asked` is the last
/// question it has asked.
struct Asking {
    arrived: mpsc::UnboundedSender<(Arrived, Instant)>,
    asked: Arc<std::sync::atomic::AtomicU64>,
    more: u64,
    apart: Duration,
}

#[tonic::async_trait]
impl StorageLink for Asking {
    async fn talk(
        &self,
        request: tonic::Request<tonic::Streaming<wire::TalkRequest>>,
    ) -> Result<tonic::Response<tonic::codegen::BoxStream<wire::TalkAnswer>>, tonic::Status> {
        let mut from_worker = request.into_inner();
        let (to_worker, for_worker) = mpsc::channel(8);
        self.asked.store(1, std::sync::atomic::Ordering::SeqCst);
        to_worker
            .send(Ok(wire::TalkAnswer {
                said: Some(wire::talk_answer::Said::Asked(wire::Asked {
                    question: 1,
                    ask: Some(wire::asked::Ask::Volume(wire::AskVolume {
                        volume: "dsk_a".into(),
                    })),
                })),
            }))
            .await
            .expect("the worker listens");
        let arrived = self.arrived.clone();
        let _ = arrived.send((Arrived::Asked(1), Instant::now()));
        let (more, apart) = (self.more, self.apart);
        let (asking, asked, asked_said) = (to_worker.clone(), self.asked.clone(), arrived.clone());
        tokio::spawn(async move {
            for question in 2..2 + more {
                tokio::time::sleep(apart).await;
                let ask = wire::TalkAnswer {
                    said: Some(wire::talk_answer::Said::Asked(wire::Asked {
                        question,
                        ask: Some(wire::asked::Ask::Volume(wire::AskVolume {
                            volume: "dsk_a".into(),
                        })),
                    })),
                };
                asked.store(question, std::sync::atomic::Ordering::SeqCst);
                if asking.send(Ok(ask)).await.is_err() {
                    return;
                }
                let _ = asked_said.send((Arrived::Asked(question), Instant::now()));
            }
        });
        tokio::spawn(async move {
            let _keep = to_worker;
            while let Some(Ok(said)) = from_worker.next().await {
                let what = match said.from_worker {
                    Some(wire::talk_request::FromWorker::Ordered(_)) => Arrived::Ordered,
                    Some(wire::talk_request::FromWorker::Answered(answered)) => {
                        Arrived::Answered(answered.question)
                    }
                    _ => continue,
                };
                let _ = arrived.send((what, Instant::now()));
            }
        });
        Ok(tonic::Response::new(Box::pin(ReceiverStream::new(
            for_worker,
        ))))
    }
}

struct Served {
    arrivals: mpsc::UnboundedReceiver<(Arrived, Instant)>,
    asked: Arc<std::sync::atomic::AtomicU64>,
    stop: tokio_util::sync::CancellationToken,
}

fn serve(at: &std::path::Path, more: u64, apart: Duration) -> Served {
    let (arrived, arrivals) = mpsc::unbounded_channel();
    let asked = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let stop = tokio_util::sync::CancellationToken::new();
    let (at, serving, asking) = (at.to_owned(), stop.clone(), asked.clone());
    tokio::spawn(async move {
        virtax_program::serve_unix(
            tonic::transport::Server::builder().add_service(StorageLinkServer::new(Asking {
                arrived,
                asked: asking,
                more,
                apart,
            })),
            &at,
            serving,
        )
        .await
    });
    Served {
        arrivals,
        asked,
        stop,
    }
}

fn slow_cluster(directory: &std::path::Path, slow: Slow) -> SlowToAnswer {
    SlowToAnswer {
        local: Local::open("worker-0".into(), directory.join("record.json"), || {
            State::new(64 << 20, Vec::new())
        })
        .unwrap(),
        slow,
        granted: Vec::new(),
        giving_back: Vec::new(),
    }
}

async fn next(arrivals: &mut mpsc::UnboundedReceiver<(Arrived, Instant)>) -> (Arrived, Instant) {
    tokio::time::timeout(Duration::from_secs(10), arrivals.recv())
        .await
        .expect("something arrives")
        .expect("the storage server runs")
}

/// The next order or answer to arrive, past the asks that left meanwhile.
async fn next_sent(
    arrivals: &mut mpsc::UnboundedReceiver<(Arrived, Instant)>,
) -> (Arrived, Instant) {
    loop {
        match next(arrivals).await {
            (Arrived::Asked(_), _) => continue,
            sent => return sent,
        }
    }
}

/// An order made while an answer is being made, from a view that is slow to
/// make, reaches the storage server while that answer is still being made:
/// the answer is let through only once the order has arrived, or after
/// [`HELD_AT_MOST`], when the order held behind it arrives after it.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_goes_to_the_storage_server_at_once_while_an_answer_is_slow_to_make() {
    let directory = tempfile::tempdir().unwrap();
    let at = directory.path().join("storage.sock");
    let mut served = serve(&at, 0, Duration::ZERO);
    let (making, gate) = (Arc::new(tokio::sync::Notify::new()), Arc::default());
    let link = Link::open(
        at,
        Arc::new(slow_cluster(
            directory.path(),
            Slow::Until {
                making: Arc::clone(&making),
                gate: Arc::clone(&gate),
            },
        )),
    );
    tokio::time::timeout(Duration::from_secs(10), making.notified())
        .await
        .expect("the storage server's question is being answered");
    link.order(Order::Warm(VolumeName::from("dsk_b")));
    let first = next_sent(&mut served.arrivals).await.0;
    open(&gate);
    assert_eq!(
        first,
        Arrived::Ordered,
        "the order arrives while the slow answer is still being made, not behind it"
    );
    assert_eq!(
        next_sent(&mut served.arrivals).await.0,
        Arrived::Answered(1)
    );
    served.stop.cancel();
}

/// Orders made while the storage server asks two hundred times a second, each
/// answer taking a few milliseconds to make, are not held behind the answers
/// to what it asks after them.
#[tokio::test(flavor = "multi_thread")]
async fn orders_go_through_within_milliseconds_while_the_storage_server_asks_two_hundred_times_a_second()
 {
    const ASKS: u64 = 400;
    let directory = tempfile::tempdir().unwrap();
    let at = directory.path().join("storage.sock");
    let mut served = serve(&at, ASKS, Duration::from_millis(5));
    let link = Link::open(
        at,
        Arc::new(slow_cluster(
            directory.path(),
            Slow::For(Duration::from_millis(5)),
        )),
    );
    assert_eq!(next(&mut served.arrivals).await.0, Arrived::Asked(1));
    let (mut longest, mut answered, mut overtaken, mut most) = (Duration::ZERO, 0, 0, 0);
    for round in 0..100 {
        let asked_before = served.asked.load(std::sync::atomic::Ordering::SeqCst);
        let ordered_at = Instant::now();
        link.order(Order::Warm(VolumeName::from(format!("dsk_{round}"))));
        let mut after = 0;
        loop {
            match next_sent(&mut served.arrivals).await {
                (Arrived::Ordered, at) => {
                    longest = longest.max(at.duration_since(ordered_at));
                    break;
                }
                (Arrived::Answered(question), _) => {
                    answered += 1;
                    if question > asked_before {
                        after += 1;
                    }
                }
                (Arrived::Asked(_), _) => unreachable!(),
            }
        }
        overtaken += after;
        most = most.max(after);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    println!(
        "virtax-try: 100 orders among {answered} answers to 200 asks a second: {overtaken} answers to asks made after their order arrived before it, at most {most} for one order; the longest order took {longest:?}"
    );
    assert!(answered > 50, "the storage server was answered meanwhile");
    assert_eq!(
        overtaken, 0,
        "orders arrived behind answers to what was asked after them, at most {most} for one order"
    );
    served.stop.cancel();
}

#[tokio::test]
async fn a_layer_whose_only_trace_is_a_grant_of_this_worker_on_its_way_is_answered_with_it() {
    let directory = tempfile::tempdir().unwrap();
    let layer = MemoryLayerName::from("mch_a.18ed");
    let placed = crate::state::Placed {
        on: PoolVolumeName::from("storage-1"),
        at: 64 << 20,
        by: NodeName::from("worker-0"),
    };
    let cluster = SlowToAnswer {
        granted: vec![(AnyLayer::Memory(layer.clone()), placed.clone())],
        ..slow_cluster(directory.path(), Slow::For(Duration::ZERO))
    };
    let asked = |layer: &MemoryLayerName| wire::Asked {
        question: 3,
        ask: Some(wire::asked::Ask::Layer(wire::AskLayer {
            layer: layer.0.clone(),
            ..Default::default()
        })),
    };
    let answered = answer(&cluster, asked(&layer)).await;
    let Some(wire::answered::To::Layer(found)) = answered.to else {
        panic!("not answered with the layer: {:?}", answered.to);
    };
    assert_eq!(found.segments.len(), 1);
    assert_eq!(
        (found.segments[0].on.as_str(), found.segments[0].at),
        ("storage-1", 64 << 20)
    );
    let other = answer(&cluster, asked(&MemoryLayerName::from("mch_b.18ed"))).await;
    assert!(
        matches!(other.to, Some(wire::answered::To::MissingLayer(_))),
        "a layer with no trace at all is still missing: {:?}",
        other.to
    );
}

/// A place whose give-back is on its way is in no answer about its layer,
/// though the agreed state still has it as the layer's, or this worker's grant
/// of it is on its way too: a storage server started again meanwhile does not
/// take it back. A place of the same number that another worker holds for the
/// layer is no one's to leave out, nor is one given back of another layer.
#[tokio::test]
async fn a_place_on_its_way_back_is_in_no_answer_about_its_layer() {
    let directory = tempfile::tempdir().unwrap();
    let live = LayerName::from("dsk-a.live");
    let of = AnyLayer::Disk(live.clone());
    let placed = |at: u64, by: &str| crate::state::Placed {
        on: PoolVolumeName::from("storage-1"),
        at: at << 26,
        by: NodeName::from(by),
    };
    let cluster = SlowToAnswer {
        granted: vec![
            (of.clone(), placed(4, "worker-0")),
            (of.clone(), placed(5, "worker-0")),
        ],
        giving_back: vec![
            (of.clone(), placed(2, "worker-0")),
            (of.clone(), placed(3, "worker-0")),
            (of, placed(5, "worker-0")),
            (
                AnyLayer::Disk(LayerName::from("dsk-b.live")),
                placed(1, "worker-0"),
            ),
        ],
        ..slow_cluster(directory.path(), Slow::For(Duration::ZERO))
    };
    cluster
        .local
        .change(|state| {
            state.volumes.insert(
                VolumeName::from("dsk-a"),
                crate::state::Volume {
                    size: 1 << 30,
                    frozen: Vec::new(),
                    live: Some(live.clone()),
                    open: Some("worker-0".into()),
                    held: None,
                    left: None,
                },
            );
            state.layers.insert(
                live.clone(),
                crate::state::Layer {
                    is: crate::state::LayerIs::Live { pushed: 0 },
                    segments: vec![
                        placed(1, "worker-0"),
                        placed(2, "worker-0"),
                        placed(3, "worker-1"),
                    ],
                },
            );
        })
        .unwrap();
    for ask in [
        wire::asked::Ask::Volume(wire::AskVolume {
            volume: "dsk-a".into(),
        }),
        wire::asked::Ask::Layer(wire::AskLayer {
            any: Some(wire::AnyLayer {
                kind: Some(wire::any_layer::Kind::Disk(live.0.clone())),
            }),
            ..Default::default()
        }),
    ] {
        let asked = wire::Asked {
            question: 7,
            ask: Some(ask.clone()),
        };
        let segments = match answer(&cluster, asked).await.to {
            Some(wire::answered::To::Volume(found)) => found.segments,
            Some(wire::answered::To::Layer(found)) => found.segments,
            other => panic!("not answered: {other:?}"),
        };
        let mut at: Vec<u64> = segments.iter().map(|segment| segment.at >> 26).collect();
        at.sort_unstable();
        assert_eq!(at, vec![1, 3, 4], "{ask:?}");
    }
}

/// The storage server asks for a layer by its kind, as it does to fetch a
/// pinned layer whole: a disk layer the view has is answered with its places,
/// and one it has not is answered as unknown, never as a layer with none.
#[tokio::test]
async fn any_layer_s_places_are_answered_and_one_the_view_has_not_is_unknown() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = slow_cluster(directory.path(), Slow::For(Duration::ZERO));
    cluster
        .local
        .change(|state| {
            state.layers.insert(
                LayerName::from("image"),
                crate::state::Layer {
                    is: crate::state::LayerIs::Frozen { whole: true },
                    segments: vec![crate::state::Placed {
                        on: PoolVolumeName::from("storage-1"),
                        at: 128 << 20,
                        by: NodeName::from("worker-0"),
                    }],
                },
            );
        })
        .unwrap();
    let asked = |kind: wire::any_layer::Kind| wire::Asked {
        question: 5,
        ask: Some(wire::asked::Ask::Layer(wire::AskLayer {
            any: Some(wire::AnyLayer { kind: Some(kind) }),
            ..Default::default()
        })),
    };
    let answered = answer(&cluster, asked(wire::any_layer::Kind::Disk("image".into()))).await;
    let Some(wire::answered::To::Layer(found)) = answered.to else {
        panic!("not answered with the layer: {:?}", answered.to);
    };
    assert_eq!(found.layer, "image");
    assert_eq!(
        found
            .segments
            .iter()
            .map(|segment| (segment.on.as_str(), segment.at))
            .collect::<Vec<_>>(),
        vec![("storage-1", 128 << 20)]
    );
    for unknown in [
        wire::any_layer::Kind::Disk("gone".into()),
        wire::any_layer::Kind::Memory("mch_gone.1".into()),
        wire::any_layer::Kind::State("gone".into()),
    ] {
        let answered = answer(&cluster, asked(unknown.clone())).await;
        assert!(
            matches!(answered.to, Some(wire::answered::To::MissingLayer(_))),
            "{unknown:?} is unknown, not a layer with no places: {:?}",
            answered.to
        );
    }
}

/// A cluster whose view has not yet applied a report of this worker's
/// program, as right after the worker started, until `caught` says it has.
struct Behind {
    local: Local,
    caught: watch::Receiver<bool>,
    held: watch::Receiver<Option<String>>,
}

impl Cluster for Behind {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        self.local.state()
    }

    fn granted_to(&self, _: &AnyLayer) -> Vec<crate::state::Placed> {
        Vec::new()
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<crate::state::Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }

    fn held(&self) -> Option<String> {
        self.held.borrow().clone()
    }

    fn caught_up(&self) -> impl std::future::Future<Output = ()> + Send {
        let mut caught = self.caught.clone();
        async move {
            let _ = caught.wait_for(|caught| *caught).await;
        }
    }

    fn follows(&self) -> impl std::future::Future<Output = ()> + Send {
        let (mut caught, mut held) = (self.caught.clone(), self.held.clone());
        async move {
            loop {
                let _ = caught.wait_for(|caught| *caught).await;
                if held.borrow().is_none() {
                    return;
                }
                let _ = held.changed().await;
            }
        }
    }
}

type Behinds = (Behind, watch::Sender<bool>, watch::Sender<Option<String>>);

/// A worker's cluster behind, not caught up and not held, with a volume
/// `dsk_a`.
async fn behind(directory: &std::path::Path) -> Behinds {
    let local = Local::open("worker-0".into(), directory.join("record.json"), || {
        State::new(
            64 << 20,
            vec![crate::state::Stretch {
                on: PoolVolumeName::from("storage-1"),
                from: 0,
                to: 1 << 30,
            }],
        )
    })
    .unwrap();
    crate::control::answer(
        &local,
        crate::control::Request::Volume {
            volume: "dsk_a".into(),
            size: 64 << 20,
            over: Vec::new(),
        },
    )
    .await
    .unwrap();
    let (catch_up, caught) = watch::channel(false);
    let (hold, held) = watch::channel(None);
    (
        Behind {
            local,
            caught,
            held,
        },
        catch_up,
        hold,
    )
}

fn volume_asked(volume: &str) -> wire::Asked {
    wire::Asked {
        question: 9,
        ask: Some(wire::asked::Ask::Volume(wire::AskVolume {
            volume: volume.to_owned(),
        })),
    }
}

/// A storage server opening a volume, asked of a view that lacks the
/// segments an earlier run of this worker granted its live layer, is not
/// answered until the view has caught up, and then with those segments: it
/// never opens the layer fresh while the cluster has segments for it.
#[tokio::test]
async fn a_volume_is_answered_only_once_this_workers_view_has_caught_up_and_then_with_its_segments()
{
    let directory = tempfile::tempdir().unwrap();
    let (cluster, catch_up, _hold) = behind(directory.path()).await;
    let live = cluster.local.state().volumes[&VolumeName::from("dsk_a")]
        .live
        .clone()
        .expect("a new volume has a live layer");
    let answering = answer_when_known(&cluster, volume_asked("dsk_a"));
    tokio::pin!(answering);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut answering)
            .await
            .is_err(),
        "a volume is not answered from a view that has not caught up"
    );
    let placed = cluster
        .local
        .grant(&AnyLayer::Disk(live.clone()))
        .await
        .expect("a segment for the live layer");
    catch_up.send(true).unwrap();
    let answered = tokio::time::timeout(Duration::from_secs(5), answering)
        .await
        .expect("answered once the view caught up");
    let Some(wire::answered::To::Volume(volume)) = answered.to else {
        panic!("a volume's answer: {answered:?}");
    };
    assert!(
        volume
            .segments
            .iter()
            .any(|segment| segment.on == placed.on.0 && segment.at == placed.at),
        "the answer has the live layer's segment the view lacked before"
    );
}

/// A held worker, whose view lacks for good what the cluster agreed after it,
/// answers no volume's question, however caught up it was: the open waits
/// until the worker follows the cluster again.
#[tokio::test]
async fn a_held_worker_answers_no_volumes_question_until_it_follows_again() {
    let directory = tempfile::tempdir().unwrap();
    let (cluster, catch_up, hold) = behind(directory.path()).await;
    catch_up.send(true).unwrap();
    hold.send(Some(String::from(
        "a change of a kind its build does not know",
    )))
    .unwrap();
    let answering = answer_when_known(&cluster, volume_asked("dsk_a"));
    tokio::pin!(answering);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut answering)
            .await
            .is_err(),
        "a held worker answers no volume's question"
    );
    hold.send(None).unwrap();
    let answered = tokio::time::timeout(Duration::from_secs(5), answering)
        .await
        .expect("answered once the worker follows the cluster again");
    assert!(matches!(answered.to, Some(wire::answered::To::Volume(_))));
}

/// Who holds a place is answered from the view, with this worker's grant of
/// it on its way added only where the view has no holder there: a place
/// granted here and not in the view yet is this worker's, and a view that
/// has a holder is not overruled by a grant on its way.
#[tokio::test]
async fn a_place_is_answered_with_a_grant_on_its_way_only_where_the_view_has_no_holder() {
    let directory = tempfile::tempdir().unwrap();
    let (behind, _catch_up, _hold) = behind(directory.path()).await;
    let live = behind.local.state().volumes[&VolumeName::from("dsk_a")]
        .live
        .clone()
        .expect("a new volume has a live layer");
    let placed = behind
        .local
        .grant(&AnyLayer::Disk(live.clone()))
        .await
        .expect("a segment for the live layer");
    let on = placed.on.clone();
    let elsewhere = (placed.at + (64 << 20)) % (1 << 30);
    let memory = |name: &str| AnyLayer::Memory(name.into());
    let on_its_way = |at: u64| crate::state::Placed {
        on: on.clone(),
        at,
        by: NodeName::from("worker-0"),
    };
    let cluster = SlowToAnswer {
        local: behind.local,
        slow: Slow::For(Duration::ZERO),
        granted: vec![
            (memory("m-1"), on_its_way(elsewhere)),
            (memory("m-2"), on_its_way(placed.at)),
        ],
        giving_back: Vec::new(),
    };
    let held_for = |segments: &[wire::Segment]| -> Vec<(String, Option<wire::AnyLayer>)> {
        segments
            .iter()
            .map(|segment| match &segment.r#use {
                Some(wire::segment::Use::Held(held)) => (held.by.clone(), held.layer.clone()),
                other => panic!("held: {other:?}"),
            })
            .collect()
    };
    assert_eq!(
        held_for(&at_place(&cluster, &on, elsewhere)),
        vec![(
            String::from("worker-0"),
            Some(crate::state::wire_layer(&memory("m-1")))
        )],
        "the grant on its way, where the view has nothing"
    );
    assert_eq!(
        held_for(&at_place(&cluster, &on, placed.at)),
        vec![(
            String::from("worker-0"),
            Some(crate::state::wire_layer(&AnyLayer::Disk(live)))
        )],
        "the view's holder alone, the grant on its way not added"
    );
    let answered = answer(
        &cluster,
        wire::Asked {
            question: 3,
            ask: Some(wire::asked::Ask::Place(wire::AskPlace {
                on: on.0.clone(),
                at: elsewhere,
            })),
        },
    )
    .await;
    assert!(
        matches!(&answered.to, Some(wire::answered::To::Place(place)) if place.segments.len() == 1),
        "{answered:?}"
    );
}

/// A cluster that takes this worker's grant of a place into its agreed state
/// between two of the reads an answer is made of: just before the read
/// numbered `at`. Up to there the place is a grant on its way, and from there
/// on it is in the state, or given back again already.
struct Agreeing {
    local: Local,
    at: usize,
    reads: std::sync::atomic::AtomicUsize,
    /// The view up to that read and from it on, and whether the view last read
    /// was the later one.
    views: [Arc<State>; 2],
    later: std::sync::atomic::AtomicBool,
    layer: AnyLayer,
    placed: crate::state::Placed,
}

impl Agreeing {
    fn agreed(&self) -> bool {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= self.at
    }
}

impl Cluster for Agreeing {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        let agreed = self.agreed();
        self.later
            .store(agreed, std::sync::atomic::Ordering::SeqCst);
        Arc::clone(&self.views[usize::from(agreed)])
    }

    fn granted_to(&self, layer: &AnyLayer) -> Vec<crate::state::Placed> {
        match !self.agreed() && *layer == self.layer {
            true => vec![self.placed.clone()],
            false => Vec::new(),
        }
    }

    fn granted_at(&self, on: &PoolVolumeName, at: u64) -> Option<AnyLayer> {
        (!self.agreed() && self.placed.on == *on && self.placed.at == at)
            .then(|| self.layer.clone())
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<crate::state::Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }
}

/// Whenever a grant is agreed while an answer is made, the answer has its
/// place, once; and a place given back by the time the view is read is in no
/// answer made from that view.
#[tokio::test]
async fn a_grant_agreed_while_an_answer_is_made_is_never_missing_from_it() {
    let live = LayerName::from("dsk-a.live");
    let memory = MemoryLayerName::from("mch_a.18ed");
    let placed = crate::state::Placed {
        on: PoolVolumeName::from("storage-1"),
        at: 64 << 20,
        by: NodeName::from("worker-0"),
    };
    let mut before = State::new(64 << 20, Vec::new());
    before.volumes.insert(
        VolumeName::from("dsk-a"),
        crate::state::Volume {
            size: 1 << 30,
            frozen: Vec::new(),
            live: Some(live.clone()),
            open: Some("worker-0".into()),
            held: None,
            left: None,
        },
    );
    before.layers.insert(
        live.clone(),
        crate::state::Layer {
            is: crate::state::LayerIs::Live { pushed: 0 },
            segments: Vec::new(),
        },
    );
    let mut has_disk = before.clone();
    let mut has_memory = before.clone();
    has_disk
        .layers
        .get_mut(&live)
        .expect("just put")
        .segments
        .push(placed.clone());
    has_memory.memory.insert(
        memory.clone(),
        crate::state::MemoryLayer {
            size: 1 << 30,
            segments: vec![placed.clone()],
            whole: false,
            here: Default::default(),
        },
    );
    let any = |kind| wire::AskLayer {
        any: Some(wire::AnyLayer { kind: Some(kind) }),
        ..Default::default()
    };
    let place = || {
        wire::asked::Ask::Place(wire::AskPlace {
            on: placed.on.0.clone(),
            at: placed.at,
        })
    };
    let disk = || (AnyLayer::Disk(live.clone()), &has_disk);
    let of_memory = || (AnyLayer::Memory(memory.clone()), &has_memory);
    let asks = [
        (
            disk(),
            wire::asked::Ask::Volume(wire::AskVolume {
                volume: "dsk-a".into(),
            }),
        ),
        (
            disk(),
            wire::asked::Ask::Layer(any(wire::any_layer::Kind::Disk(live.0.clone()))),
        ),
        (disk(), place()),
        (
            of_memory(),
            wire::asked::Ask::Layer(any(wire::any_layer::Kind::Memory(memory.0.clone()))),
        ),
        (
            of_memory(),
            wire::asked::Ask::Layer(wire::AskLayer {
                layer: memory.0.clone(),
                ..Default::default()
            }),
        ),
        (of_memory(), place()),
    ];
    let directory = tempfile::tempdir().unwrap();
    for ((layer, has_it), ask) in asks {
        for given_back in [false, true] {
            // Past the last read, the grant is on its way all through.
            for at in 0..10 {
                let cluster = Agreeing {
                    local: Local::open("worker-0".into(), directory.path().join("record"), || {
                        State::new(64 << 20, Vec::new())
                    })
                    .unwrap(),
                    at,
                    reads: Default::default(),
                    views: [
                        Arc::new(before.clone()),
                        Arc::new(match given_back {
                            true => before.clone(),
                            false => has_it.clone(),
                        }),
                    ],
                    later: Default::default(),
                    layer: layer.clone(),
                    placed: placed.clone(),
                };
                let asked = wire::Asked {
                    question: 1,
                    ask: Some(ask.clone()),
                };
                let segments = match answer(&cluster, asked).await.to {
                    Some(wire::answered::To::Volume(found)) => found.segments,
                    Some(wire::answered::To::Layer(found)) => found.segments,
                    Some(wire::answered::To::Place(found)) => found.segments,
                    _ => Vec::new(),
                };
                let gone = given_back && cluster.later.load(std::sync::atomic::Ordering::SeqCst);
                assert_eq!(
                    segments
                        .iter()
                        .map(|segment| (segment.on.as_str(), segment.at))
                        .collect::<Vec<_>>(),
                    match gone {
                        true => Vec::new(),
                        false => vec![("storage-1", 64 << 20)],
                    },
                    "{ask:?}, agreed before read {at}, given back: {given_back}"
                );
            }
        }
    }
}
