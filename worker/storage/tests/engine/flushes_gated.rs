//! A disk whose flushes wait, written through the gate of the block server as
//! a machine writes it, its log cleaned meanwhile and its pool slow.

use std::sync::mpsc::Sender;

use virtax_storage::room::{BUDGET, Free, Room, Waiting, Watcher};

use super::*;

/// How much of the disk may be on its way to the pool.
const ON_THE_WAY: u64 = 16 * MIB;

struct Plenty;

impl Room for Plenty {
    fn free(&self) -> std::io::Result<Free> {
        Ok(Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

type Done = Box<dyn FnOnce() + Send>;

/// A write of the machine, carried out on one of the block server's threads.
struct Request {
    at: u64,
    data: Arc<[u8]>,
    io: Sender<(Box<Request>, Done)>,
    answered: Sender<()>,
}

impl Waiting for Request {
    fn flush(&self) -> bool {
        false
    }

    fn bytes(&self) -> u64 {
        (self.data.len() as u64).next_multiple_of(4096) + 4096
    }

    fn go(self: Box<Self>, done: Done) {
        let io = self.io.clone();
        io.send((self, done)).expect("the server's threads");
    }

    fn drop_unanswered(self: Box<Self>) {
        unreachable!("no session ends here");
    }
}

/// How a machine that wrote through the gate went.
struct Went {
    /// The most of the disk that was on its way to the pool at any look.
    most: u64,
    /// The longest a flush took.
    slowest: Duration,
    took: Duration,
}

/// Has `machines` queues write `each` of `len` bytes at random over `disk`,
/// eight at a time, through a gate as the block server has it, and one more
/// thread flush every 20 ms.
fn written_through_the_gate(
    engine: &Arc<Engine>,
    disk: &Arc<Disk>,
    queues: u64,
    each: u64,
    len: impl Fn(u64) -> u64 + Sync,
) -> Went {
    let watcher = Watcher::start(Arc::new(Plenty), BUDGET).expect("a watcher");
    let pushed = Arc::downgrade(&watcher);
    engine.on_push(move || {
        if let Some(watcher) = pushed.upgrade() {
            watcher.pushed();
        }
    });
    let gate = {
        let (unpushed, on_the_way) = (Arc::clone(disk), Arc::clone(disk));
        watcher.gate_of(
            String::from("v"),
            move || unpushed.unpushed(),
            move || on_the_way.on_the_way(),
        )
    };
    let (io, requests) = std::sync::mpsc::channel::<(Box<Request>, Done)>();
    let requests = Mutex::new(requests);
    let writing = AtomicBool::new(true);
    let began = Instant::now();
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                loop {
                    let next = requests.lock().expect("requests").recv();
                    let Ok((request, done)) = next else { return };
                    disk.write(request.at, &request.data).expect("a write");
                    let _ = request.answered.send(());
                    done();
                }
            });
        }
        let most = scope.spawn(|| {
            let mut most = 0;
            while writing.load(Ordering::SeqCst) {
                most = most.max(disk.on_the_way().unwrap_or(0));
                thread::sleep(Duration::from_micros(200));
            }
            most
        });
        let slowest = scope.spawn(|| {
            let mut slowest = Duration::ZERO;
            while writing.load(Ordering::SeqCst) {
                let asked = Instant::now();
                disk.flush().expect("a flush");
                slowest = slowest.max(asked.elapsed());
                thread::sleep(Duration::from_millis(20));
            }
            slowest
        });
        let machines: Vec<_> = (0..queues)
            .map(|queue| {
                let (io, gate, len) = (io.clone(), &gate, &len);
                scope.spawn(move || {
                    let (answered, answers) = std::sync::mpsc::channel();
                    let mut seed = 31 + queue;
                    for index in 0..each {
                        if index >= 8 {
                            answers.recv().expect("an answer");
                        }
                        seed = next(seed);
                        let len = len(seed >> 32);
                        let at = (seed >> 12) % ((disk.size() - len) / 4096 + 1) * 4096;
                        let request = Box::new(Request {
                            at,
                            data: pattern(seed, len as usize).into(),
                            io: io.clone(),
                            answered: answered.clone(),
                        });
                        if let Some(request) = gate.admit(request) {
                            request.go(Box::new(|| {}));
                        }
                    }
                    for _ in 0..each.min(8) {
                        answers.recv().expect("an answer");
                    }
                })
            })
            .collect();
        for machine in machines {
            machine.join().expect("a machine");
        }
        let took = began.elapsed();
        drop(io);
        writing.store(false, Ordering::SeqCst);
        Went {
            most: most.join().expect("the looks"),
            slowest: slowest.join().expect("the flushes"),
            took,
        }
    })
}

fn opened(place: &Place, size: u64) -> (Arc<Engine>, Arc<Disk>) {
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    wish(place, "v", true);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume()).expect("warm");
    (engine, disk)
}

#[test]
fn a_disk_written_over_and_over_goes_on_beside_its_cleaner_with_little_on_the_way() {
    let place = Place::small();
    let (engine, disk) = opened(&place, 48 * MIB);
    place.set_delay(Duration::from_millis(2));
    let watching = watch(
        "a gated disk written over",
        Duration::from_secs(120),
        &place,
        &[(&engine, "v-0")],
    );
    let went = written_through_the_gate(&engine, &disk, 4, 700, |seed| 4096 * (seed % 32 + 1));
    drop(watching);
    let log = stats(&engine, "v-0");
    println!(
        "{} MiB of log in {:?}, at most {} KiB on the way, the slowest flush {:?}, {} segments given back, spent {:?}",
        log.end / MIB,
        went.took,
        went.most >> 10,
        went.slowest,
        log.given_back.len(),
        log.spent
    );
    assert!(!log.given_back.is_empty(), "the log was cleaned: {log:?}");
    assert!(
        went.most <= ON_THE_WAY + MIB,
        "{} bytes were on the way at once",
        went.most
    );
    assert!(engine.stop(), "every thread ends");
}

#[test]
fn writes_larger_than_all_that_may_be_on_the_way_go_one_after_the_other() {
    let place = Place::small();
    let (engine, disk) = opened(&place, 64 * MIB);
    place.set_delay(Duration::from_millis(1));
    let watching = watch(
        "a gated disk of large writes",
        Duration::from_secs(120),
        &place,
        &[(&engine, "v-0")],
    );
    let large = 20 * MIB;
    let went = written_through_the_gate(&engine, &disk, 2, 12, |seed| match seed % 3 {
        0 => 64 << 10,
        _ => large,
    });
    drop(watching);
    println!(
        "in {:?}, at most {} KiB on the way, the slowest flush {:?}",
        went.took,
        went.most >> 10,
        went.slowest
    );
    assert!(
        went.most <= ON_THE_WAY + large + MIB,
        "{} bytes were on the way at once",
        went.most
    );
    assert!(engine.stop(), "every thread ends");
}
