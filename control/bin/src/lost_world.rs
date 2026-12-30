//! A cluster on Outlive's rules, its worker w1 with a machine that may be
//! lost with it: for the tests, every state made by agreed changes.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message;
use virtax_cluster::apply::recover::{heard, takes};
use virtax_cluster::apply::{Outcome, apply_noting};
use virtax_cluster::proto::change::Change;
use virtax_cluster::proto::recover::What;
use virtax_cluster::proto::reported::{self, Reported};
use virtax_cluster::proto::{self, Placed, new_device};
use virtax_cluster::state::{Machines, Since, State, Touched, Volumes};
use virtax_machine::proto::{self as model, Level, Phase};

use crate::reach::{Asks, There};

/// The places of the pool are this far apart.
const PLACE: u64 = 64 << 20;

thread_local! {
    /// What each change of this test touched.
    static TOUCHED: RefCell<Vec<Arc<Touched>>> = const { RefCell::new(Vec::new()) };
}

pub fn done<M: Message + Default>(state: &mut State, change: Change) -> M {
    let change = proto::Change {
        change: Some(change),
    };
    let noted = apply_noting(state, change);
    TOUCHED.with_borrow_mut(|touched| touched.push(Arc::new(noted.touched)));
    match noted.outcome {
        Outcome::Done(answer) => answer.decode().expect("the answer reads"),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

/// What `changes` touch of `state`, in all of them together.
pub fn touched_by(state: &mut State, changes: impl FnOnce(&mut State)) -> Since {
    TOUCHED.take();
    changes(state);
    Since::of(TOUCHED.take())
}

/// What `by` reports next.
pub fn reports<M: Message + Default>(state: &mut State, by: &str, reported: Reported) -> M {
    static SEQUENCE: AtomicU64 = AtomicU64::new(1);
    let reported = proto::Reported {
        reported: Some(reported),
        by: by.to_owned(),
        incarnation: 1,
        sequence: SEQUENCE.fetch_add(1, Ordering::Relaxed),
        made_of: None,
    };
    done(state, Change::Reported(reported))
}

pub fn cluster(rules: u32) -> State {
    let mut state = State::default().with_rules(rules);
    for name in ["w1", "w2", "w3"] {
        let join = proto::JoinNode {
            name: name.to_owned(),
            at: format!("{name}.example"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(virtax_cluster::APPLIES),
            has: Some(model::Has {
                architecture: model::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        };
        done::<proto::Member>(&mut state, Change::Join(join));
    }
    state
}

pub fn disk(state: &mut State, id: &str) {
    let create = proto::CreateDisk {
        id: id.to_owned(),
        size: 1 << 30,
        live: format!("{id}-live"),
        base: format!("{id}-base"),
        ..Default::default()
    };
    done::<model::Disk>(state, Change::CreateDisk(create));
    let ready = proto::ReadyDisk {
        disk: id.to_owned(),
        size: 0,
        says: None,
    };
    reports::<model::Disk>(state, "w3", Reported::Ready(ready));
}

pub fn becomes(state: &mut State, by: &str, machine: &str, to: Phase) {
    let transition = proto::Transition {
        machine: machine.to_owned(),
        to: to as i32,
        on: by.to_owned(),
    };
    reports::<Placed>(state, by, Reported::Transition(transition));
}

fn write_one(state: &mut State, by: &str, layer: &str) {
    let place = proto::Segment {
        on: String::from("pool"),
        at: state.segments().len() * PLACE,
        r#use: None,
    };
    let granted = reported::Granted {
        granted: Some(place),
        to: Some(disk_layer(layer)),
        by: by.to_owned(),
        also: Vec::new(),
        runs: Vec::new(),
    };
    // The room for a disk's writes is told without a sequence of its own.
    let reported = proto::Reported {
        reported: Some(Reported::Granted(granted)),
        ..Default::default()
    };
    done::<proto::Noted>(state, Change::Reported(reported));
}

fn disk_layer(layer: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(layer.to_owned())),
    }
}

/// The machine m1 runs on w1 from the disk `boot` with `data` besides, and
/// has written to both.
pub fn m1_on_w1() -> State {
    let mut state = cluster(virtax_cluster::rules::OUTLIVE);
    disk(&mut state, "boot");
    disk(&mut state, "data");
    let size = model::Size {
        cpus: 2,
        memory: 1 << 30,
        most: None,
    };
    let from = model::FromEfi {
        architecture: None,
        disk: String::from("boot"),
        size: Some(size),
    };
    let data = model::BlockDevice {
        name: String::from("data"),
        disk: String::from("data"),
        mount_at: None,
    };
    let create = proto::CreateMachine {
        id: String::from("m1"),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(from)),
        }),
        described: None,
        devices: vec![proto::NewDevice {
            kind: Some(new_device::Kind::Block(data)),
        }],
        on: String::from("w1"),
    };
    done::<Placed>(&mut state, Change::CreateMachine(create));
    becomes(&mut state, "w1", "m1", Phase::Running);
    for disk in ["boot", "data"] {
        write_one(&mut state, "w1", &format!("{disk}-live"));
    }
    state
}

pub fn machine(state: &State, id: &str) -> Placed {
    let machines = state.table::<Machines>();
    machines.get(&id.to_owned()).expect("the machine").clone()
}

/// `machine` holds level disk, and is safe.
pub fn safe(state: &mut State, id: &str) {
    safe_at(state, id, Level::Disk);
}

/// `machine` holds `level`, and is safe.
pub fn safe_at(state: &mut State, id: &str, level: Level) {
    let protect = proto::Protect {
        machine: id.to_owned(),
        level: level as i32,
    };
    let Placed { on, wish, .. } = done(state, Change::Protect(protect));
    let waits = proto::FlushesWait {
        machine: id.to_owned(),
        wish,
    };
    let on = on.expect("it is on a worker");
    reports::<proto::Noted>(state, &on, Reported::FlushesWait(waits));
}

/// m1 at level restart, with nobody to stand by for it yet.
pub fn m1_to_have_one() -> State {
    m1_to_have_one_at(virtax_cluster::rules::STANDBY, Level::Restart)
}

/// m1 at `level`, with nobody to stand by for it yet.
pub fn m1_to_have_one_at(rules: u32, level: Level) -> State {
    let mut state = m1_on_w1().with_rules(rules);
    for (run, node) in (1..).zip(["w1", "w2", "w3"]) {
        begins(&mut state, node, run);
    }
    safe_at(&mut state, "m1", level);
    state
}

/// The program of `node` has started, and drew the number `run`.
pub fn begins(state: &mut State, node: &str, run: u64) {
    let node = node.to_owned();
    let began = proto::Began {
        node: node.clone(),
        run,
    };
    reports::<proto::Noted>(state, &node, Reported::Began(began));
}

/// m1 at level restart, with w2 named to stand by for it. [`stands`] has it
/// ready.
pub fn m1_with_a_standby() -> State {
    let mut state = m1_to_have_one();
    let stand_by = proto::StandBy {
        machine: String::from("m1"),
        node: String::from("w2"),
    };
    done::<Placed>(&mut state, Change::StandBy(stand_by));
    state
}

/// The worker of m1 has said that nothing leaves without a yes of its standby.
pub fn stands(state: &mut State) {
    let machine = machine(state, "m1");
    let stands = proto::Stands {
        machine: machine.id,
        generation: machine.generation,
    };
    let on = machine.on.expect("it is on a worker");
    reports::<proto::Noted>(state, &on, Reported::Stands(stands));
}

/// What `worker` had of m1 goes to `on`.
pub fn recovers(state: &mut State, worker: &str, on: &str, attempt: &str) {
    let what = What::Machine(String::from("m1"));
    let recover = proto::Recover {
        from: worker.to_owned(),
        on: on.to_owned(),
        attempt: attempt.to_owned(),
        taken: takes(state, worker, &what),
        heard: heard(state, worker),
        what: Some(what),
        ..Default::default()
    };
    done::<proto::Recovering>(state, Change::Recover(recover));
}

/// The worker that has the lost `disk` has closed it.
pub fn closes(state: &mut State, disk: &str) {
    use proto::segment::Use;
    let volumes = state.table::<Volumes>();
    let volume = volumes.get(&disk.to_owned()).expect("the volume").clone();
    let lost = volume.lost.expect("it is lost");
    let by = volume.held.expect("a worker has it");
    let mut layers = Vec::new();
    for layer in lost.layers {
        let name = disk_layer(&layer.layer);
        if state.segments().on_layer(&name).next().is_some() {
            write_one(state, &by, &layer.layer);
        }
        let of_the_layer = state.segments().on_layer(&name);
        let runs = of_the_layer
            .filter(|(_, place)| !matches!(place.r#use, Some(Use::Free(_)) | None))
            .map(|(_, place)| proto::PlaceRun {
                on: String::from("pool"),
                at: place.at,
                length: 1,
            })
            .collect();
        layers.push(proto::recovered::Layer {
            layer: layer.layer,
            runs,
        });
    }
    let recovered = proto::Recovered {
        volume: disk.to_owned(),
        attempt: lost.attempt,
        layers,
        live: format!("{disk}-2"),
    };
    reports::<proto::Noted>(state, &by, Reported::Recovered(recovered));
}

/// `worker` says that it writes no more to any of `layers`.
pub fn writes_no_more(state: &mut State, worker: &str, layers: &[&str]) {
    let word = proto::WritesNoMore {
        node: worker.to_owned(),
        layers: layers.iter().map(|layer| String::from(*layer)).collect(),
    };
    reports::<proto::Noted>(state, worker, Reported::WritesNoMore(word));
}

/// The cluster has not heard `worker` for long.
pub fn dies(state: &mut State, worker: &str) {
    let found = proto::FoundHealth {
        node: worker.to_owned(),
        found: proto::Found::Dead as i32,
    };
    done::<proto::Member>(state, Change::Health(found));
}

/// Servers that do what a test says when they are asked for a connection: in
/// turn, the last for good. One it says nothing of takes connections.
#[derive(Default)]
pub struct Servers {
    does: Mutex<BTreeMap<String, Vec<There>>>,
    asked: Mutex<Vec<String>>,
}

impl Servers {
    pub fn doing(does: &[(&str, &[There])]) -> Self {
        let does = does
            .iter()
            .map(|(worker, does)| {
                (
                    String::from(*worker),
                    does.iter().rev().copied().collect::<Vec<_>>(),
                )
            })
            .collect();
        Self {
            does: Mutex::new(does),
            asked: Mutex::default(),
        }
    }

    /// The workers whose servers were asked, in order.
    pub fn asked(&self) -> Vec<String> {
        self.asked.lock().expect("asked").clone()
    }
}

impl Asks for Servers {
    async fn there(&self, worker: &str) -> There {
        self.asked.lock().expect("asked").push(worker.to_owned());
        let mut does = self.does.lock().expect("does");
        match does.get_mut(worker) {
            Some(left) if left.len() > 1 => left.pop().expect("more than one"),
            Some(last) => last[0],
            None => There::Takes,
        }
    }
}

/// w2, which stands by for m1 with its memory, has taken it over from w1.
pub fn goes_to_its_standby(state: &mut State) {
    let recover = proto::Recover {
        from: String::from("w1"),
        on: String::from("w2"),
        attempt: String::from("standby-m1-1"),
        what: Some(What::Machine(String::from("m1"))),
        over: Some(proto::Over {
            generation: 1,
            run: 2,
        }),
        at: ["boot-live", "data-live"]
            .map(|layer| proto::LogAt {
                layer: String::from(layer),
                ..Default::default()
            })
            .to_vec(),
        ..Default::default()
    };
    done::<proto::Recovering>(state, Change::Recover(recover));
}

/// w2 stands by for m1 at level continue.
pub fn m1_with_all_of_it_at_w2() -> State {
    let mut state = m1_to_have_one_at(virtax_cluster::rules::CONTINUE, Level::Continue);
    let stand_by = proto::StandBy {
        machine: String::from("m1"),
        node: String::from("w2"),
    };
    done::<Placed>(&mut state, Change::StandBy(stand_by));
    state
}
