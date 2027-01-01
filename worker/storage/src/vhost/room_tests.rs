//! The gate of a disk whose flushes wait: what of its writes goes, and when.
//! Nothing here knows vhost, so this runs where there is none.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::*;

const MIB: u64 = 1 << 20;

struct Plenty;

impl Room for Plenty {
    fn free(&self) -> std::io::Result<Free> {
        Ok(Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

/// A disk whose log only grows and whose pushes are the test's: what was
/// appended and is not in the pool, whether its flushes wait, and the writes
/// it was sent and has not carried out.
#[derive(Default)]
struct Log {
    on_the_way: AtomicU64,
    waits: AtomicBool,
    most: AtomicU64,
    written: Mutex<Vec<u32>>,
    dropped: Mutex<Vec<u32>>,
}

impl Log {
    fn grows(&self, bytes: u64) {
        let now = self.on_the_way.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.most.fetch_max(now, Ordering::SeqCst);
    }

    fn pushed(&self, bytes: u64) {
        self.on_the_way.fetch_sub(bytes, Ordering::SeqCst);
    }

    fn written(&self) -> Vec<u32> {
        locked(&self.written).clone()
    }
}

/// A write that is carried out as it goes, or a flush.
struct Write {
    log: Arc<Log>,
    number: u32,
    bytes: u64,
    flush: bool,
}

impl Waiting for Write {
    fn flush(&self) -> bool {
        self.flush
    }

    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn go(self: Box<Self>, done: Box<dyn FnOnce() + Send>) {
        self.log.grows(self.bytes);
        locked(&self.log.written).push(self.number);
        done();
    }

    fn drop_unanswered(self: Box<Self>) {
        locked(&self.log.dropped).push(self.number);
    }
}

struct Served {
    watcher: Arc<Watcher>,
    log: Arc<Log>,
    gate: Arc<Gate>,
    next: std::cell::Cell<u32>,
}

impl Served {
    fn new(waits: bool) -> Self {
        let watcher = Watcher::start(Arc::new(Plenty), BUDGET).expect("a watcher");
        let log = Arc::new(Log::default());
        log.waits.store(waits, Ordering::SeqCst);
        let on_the_way = Arc::clone(&log);
        let gate = watcher.gate_of(
            String::from("v"),
            || 0,
            move || {
                on_the_way
                    .waits
                    .load(Ordering::SeqCst)
                    .then(|| on_the_way.on_the_way.load(Ordering::SeqCst))
            },
        );
        // The look every gate begins with is over, so that none comes between.
        std::thread::sleep(Duration::from_millis(20));
        Self {
            watcher,
            log,
            gate,
            next: std::cell::Cell::new(0),
        }
    }

    /// Whether a write of `bytes` goes at once.
    fn write(&self, bytes: u64) -> bool {
        self.ask(bytes, false)
    }

    fn ask(&self, bytes: u64, flush: bool) -> bool {
        let number = self.next.get();
        self.next.set(number + 1);
        let request = Box::new(Write {
            log: Arc::clone(&self.log),
            number,
            bytes,
            flush,
        });
        match self.gate.admit(request) {
            Some(request) => {
                request.go(Box::new(|| {}));
                true
            }
            None => false,
        }
    }

    /// The pool took `bytes`, and the watcher is told as a push tells it:
    /// how long until `count` writes in all are carried out.
    fn pushed(&self, bytes: u64, count: usize) -> Duration {
        self.log.pushed(bytes);
        let began = Instant::now();
        self.watcher.pushed();
        self.until_written(count);
        began.elapsed()
    }

    fn until_written(&self, count: usize) {
        let until = Instant::now() + Duration::from_secs(10);
        while self.log.written().len() < count {
            assert!(
                Instant::now() < until,
                "{count} writes are not carried out: {:?}",
                self.log.written()
            );
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

#[test]
fn small_writes_go_until_sixteen_mib_are_on_the_way_and_then_wait_for_a_push() {
    let served = Served::new(true);
    let bytes = 8192;
    let fit = ON_THE_WAY / bytes;
    for write in 0..fit {
        assert!(served.write(bytes), "write {write} has room");
    }
    assert_eq!(served.log.on_the_way.load(Ordering::SeqCst), ON_THE_WAY);
    for _ in 0..3 {
        assert!(!served.write(bytes), "nothing more has room");
    }
    // Nor does a look at the room on this worker's disk send them.
    std::thread::sleep(2 * LOOK);
    assert_eq!(served.log.written().len() as u64, fit);
    // One push makes room for two.
    served.pushed(2 * bytes, fit as usize + 2);
    std::thread::sleep(2 * LOOK);
    assert_eq!(served.log.written().len() as u64, fit + 2);
    served.pushed(4 * MIB, fit as usize + 3);
    let written = served.log.written();
    assert!(written.is_sorted(), "in the order they came: {written:?}");
    assert_eq!(served.log.most.load(Ordering::SeqCst), ON_THE_WAY);
}

/// The push wakes the writes itself: they do not wait for the next look, which
/// comes every 100 ms.
#[test]
fn a_write_that_waits_goes_on_as_soon_as_a_push_has_ended() {
    let served = Served::new(true);
    assert!(served.write(6 * MIB) && served.write(6 * MIB) && served.write(4 * MIB));
    let mut took: Vec<Duration> = (0..20)
        .map(|round| {
            assert!(!served.write(4 * MIB), "round {round}");
            served.pushed(4 * MIB, 4 + round)
        })
        .collect();
    took.sort_unstable();
    assert!(
        took[10] < LOOK / 4,
        "half of them took longer than {:?}",
        took[10]
    );
}

#[test]
fn a_write_larger_than_all_that_may_be_on_the_way_goes_once_seven_mib_are_free() {
    let served = Served::new(true);
    served.log.grows(9 * MIB + 1);
    assert!(!served.write(32 * MIB));
    served.pushed(1, 1);
    assert_eq!(
        served.log.on_the_way.load(Ordering::SeqCst),
        41 * MIB,
        "one goes over, and nothing goes with it"
    );
    assert!(!served.write(4096));
    served.pushed(41 * MIB, 2);
}

/// The cleaner copies on its own whenever half of the way is free: what it
/// leaves is enough for a write of any size, so it never keeps one waiting for
/// good.
#[test]
fn a_cleaner_that_fills_its_half_of_the_way_does_not_keep_a_large_write_waiting() {
    let served = Served::new(true);
    let (half, step) = (8 * MIB, 256 * 1024 + 4096);
    let copies = |log: &Log| {
        while log.on_the_way.load(Ordering::SeqCst) <= half {
            log.grows(step);
        }
    };
    served.log.grows(ON_THE_WAY);
    assert!(!served.write(32 * MIB));
    // A push takes what is there, and the cleaner is quicker than the gate.
    served.log.pushed(ON_THE_WAY);
    copies(&served.log);
    served.watcher.pushed();
    served.until_written(1);
}

#[test]
fn a_write_sent_and_not_yet_written_counts_as_on_the_way() {
    let served = Served::new(true);
    let sent = served
        .gate
        .admit(Box::new(Write {
            log: Arc::clone(&served.log),
            number: 100,
            bytes: 7 * MIB,
            flush: false,
        }))
        .expect("it has room");
    assert_eq!(served.log.on_the_way.load(Ordering::SeqCst), 0);
    assert!(served.write(7 * MIB));
    assert!(!served.write(4 * MIB), "14 MiB are on the way");
    sent.go(Box::new(|| {}));
    assert_eq!(served.log.written(), vec![0, 100]);
    served.pushed(2 * MIB, 3);
}

#[test]
fn the_writes_that_wait_go_on_when_the_flushes_of_the_disk_wait_no_longer() {
    let served = Served::new(true);
    served.log.grows(ON_THE_WAY);
    assert!(!served.write(4096) && !served.write(32 * MIB));
    served.log.waits.store(false, Ordering::SeqCst);
    served.pushed(0, 2);
    assert!(served.write(32 * MIB), "as on any other disk");
}

#[test]
fn a_disk_whose_flushes_do_not_wait_has_no_such_bound() {
    let served = Served::new(false);
    for _ in 0..40 {
        assert!(served.write(4 * MIB));
    }
    assert_eq!(locked(&served.gate.holding).sent, 0, "nothing is counted");
}

/// A machine that writes and asks for no flush is told apart by this from one
/// whose pool takes what it is sent.
#[test]
fn a_write_that_waits_for_the_pool_says_since_when_and_one_that_waits_here_does_not() {
    let wait = Duration::from_millis(60);
    let served = Served::new(true);
    assert!(served.write(4096), "it has room");
    assert_eq!(served.watcher.longest_wait(), None);
    served.log.grows(ON_THE_WAY);
    assert!(!served.write(4 * MIB) && !served.write(4 * MIB));
    std::thread::sleep(wait);
    assert!(served.watcher.longest_wait().is_some_and(|its| its >= wait));
    // The pool takes some, and the one that is next then begins anew.
    served.pushed(4 * MIB + 4096, 2);
    let next = served.watcher.longest_wait().expect("one waits still");
    assert!(next < wait, "{next:?}");
    // This worker's own disk may be short too, as its logs grow while the pool
    // takes nothing: the write waits for the pool all the same.
    let short = Short::Local {
        free: 0,
        reserve: 1,
    };
    locked(&served.gate.holding).short = Some(short);
    assert!(served.watcher.longest_wait().is_some());
    // Once the pool has everything it waits for want of room here alone, and no
    // standby would be asked about that.
    served.log.pushed(ON_THE_WAY);
    assert_eq!(served.watcher.longest_wait(), None);
    locked(&served.gate.holding).short = None;
    served.pushed(0, 3);
    assert_eq!(served.watcher.longest_wait(), None);
}

/// The vmm stops the disk's queues and expects every request answered.
#[test]
fn writes_that_wait_for_a_push_go_when_the_vmm_stops_the_queues() {
    let served = Served::new(true);
    served.log.grows(ON_THE_WAY);
    for _ in 0..5 {
        assert!(!served.write(4 * MIB));
    }
    assert!(!served.ask(0, true), "a flush waits behind them");
    served.gate.force();
    assert_eq!(served.log.written(), vec![0, 1, 2, 3, 4, 5]);
    assert_eq!(locked(&served.gate.holding).sent, 0);
    assert!(!served.write(4096), "the bound holds again after it");
}

#[test]
fn writes_that_wait_for_a_push_are_let_go_unanswered_once_the_vmm_is_gone() {
    let served = Served::new(true);
    served.log.grows(ON_THE_WAY);
    assert!(!served.write(4096) && !served.write(4096));
    served.gate.abandon();
    assert_eq!(*locked(&served.log.dropped), vec![0, 1]);
    served.log.pushed(ON_THE_WAY);
    served.watcher.pushed();
    assert!(!served.write(4096), "nor is one that comes after");
    std::thread::sleep(2 * LOOK);
    assert!(served.log.written().is_empty());
    assert_eq!(*locked(&served.log.dropped), vec![0, 1, 2]);
}

/// Many threads write and one pushes, as fast as they can: never more on the
/// way than there may be, and every write is carried out.
#[test]
fn never_more_than_sixteen_mib_are_on_the_way_however_many_write() {
    let served = Served::new(true);
    let (threads, each) = (8u32, 400u32);
    let over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for thread in 0..threads {
            let (gate, log) = (&served.gate, &served.log);
            scope.spawn(move || {
                for index in 0..each {
                    let request = Box::new(Write {
                        log: Arc::clone(log),
                        number: thread * each + index,
                        bytes: u64::from(index % 7 + 1) * 128 * 1024,
                        flush: false,
                    });
                    if let Some(request) = gate.admit(request) {
                        request.go(Box::new(|| {}));
                    }
                }
            });
        }
        let until = Instant::now() + Duration::from_secs(30);
        while served.log.written().len() < (threads * each) as usize {
            assert!(Instant::now() < until, "not every write is carried out");
            let there = served.log.on_the_way.load(Ordering::SeqCst);
            if there > ON_THE_WAY {
                over.store(true, Ordering::SeqCst);
            }
            served.log.pushed(there);
            served.watcher.pushed();
            std::thread::sleep(Duration::from_micros(300));
        }
    });
    assert!(!over.load(Ordering::SeqCst));
    assert!(served.log.most.load(Ordering::SeqCst) <= ON_THE_WAY);
    let mut written = served.log.written();
    written.sort_unstable();
    assert!(written.into_iter().eq(0..threads * each));
}
