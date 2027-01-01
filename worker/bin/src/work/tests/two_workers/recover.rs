//! A worker is lost while its machine writes and flushes, and the machine goes
//! on elsewhere from what the pool has: nothing the guest was told is safe is
//! missing, and the worker that comes back takes nothing of it away.

use virtax_cluster::apply::recover::{heard, takes};
use virtax_cluster::proto::recover::What;

use super::power::Disk;
use super::*;

/// How many writes a guest hands over between two flushes.
pub(super) const FLUSHES: u64 = 64;
/// How long a write is on its way to the pool from a worker whose pool is
/// slow: what it writes is long answered before the pool has it.
pub(super) const SLOW: Duration = Duration::from_millis(50);
/// How many blocks a second a guest writes whose worker is cut off: a place of
/// the pool then lasts it far longer than the other worker needs.
pub(super) const PACE_CUT_OFF: u64 = 128;

/// A machine that writes and flushes on worker-0.
pub(super) struct Flushing {
    pub(super) bench: Bench,
    pub(super) machine: String,
    pub(super) disk: String,
    pub(super) writing: Writing,
    /// How many starts from its disk alone the test has looked at.
    pub(super) looked: usize,
    /// How many times it went on from a cut, as far as looked at.
    pub(super) went_on: usize,
    /// How many points were taken of it.
    pub(super) points: usize,
    /// Hears what it sends, once it has a standby.
    pub(super) visitor: Option<visitor::Visitor>,
}

impl Flushing {
    /// The bench at `place` with such a machine, protected or not, whose first
    /// leg is written.
    pub(super) async fn up(place: u8, tag: &str, protected: bool) -> Self {
        Self::up_on(place, tag, protected, &[0, 1]).await
    }

    /// As [`Self::up`], with a guest that writes only while the machine runs on
    /// one of `sides`.
    pub(super) async fn up_on(place: u8, tag: &str, protected: bool, sides: &[usize]) -> Self {
        let bench = Bench::up(place, None).await;
        Self::up_in(bench, tag, protected, sides).await
    }

    /// As [`Self::up_on`], in this bench.
    pub(super) async fn up_in(bench: Bench, tag: &str, protected: bool, sides: &[usize]) -> Self {
        static MACHINES: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
        let machine = format!("mch-{tag}");
        // What is told of a machine is kept for the whole process (`flips`).
        let is_new = MACHINES.lock().unwrap().insert(machine.clone());
        assert!(is_new, "another test has a machine {machine}");
        let disk = format!("dsk-{machine}");
        let net = cluster::new_device::Kind::Net(cluster::NewNet {
            name: String::from("eth0"),
            network: String::from("net-0"),
            // Another one in each test, as the places are.
            address: format!("10.64.1.{}", 2 + bench.place),
            ..Default::default()
        });
        let devices = vec![cluster::NewDevice { kind: Some(net) }];
        bench.machine_with(&machine, "worker-0", devices).await;
        let serves: Vec<Serves> = bench
            .serves()
            .into_iter()
            .enumerate()
            .filter_map(|(at, serves)| sides.contains(&at).then_some(serves))
            .collect();
        let like = Like {
            flushes: Some(FLUSHES),
            after: None,
        };
        let writing = Writing::start_like(like, &machine, &disk, &serves);
        if protected {
            bench.protect(&machine).await;
        }
        bench.ok("the first writes", writing.until_written(LEG).await);
        bench.ok("the first read back", writing.read_back().await);
        bench.check("the first writes", &[]);
        Self {
            bench,
            machine,
            disk,
            writing,
            looked: 0,
            went_on: 0,
            points: 0,
            visitor: None,
        }
    }

    fn what(&self) -> What {
        What::Machine(self.machine.clone())
    }

    /// Writes on for a while with a pool that is slow for side `side`, where the
    /// machine runs, and cuts its power in the middle.
    pub(super) async fn cut_while_written(&mut self, side: usize, own: Disk) {
        self.bench.sides[side].line.slow(SLOW);
        self.bench.ok(
            "the writes to a slow pool",
            self.writing.until_written(8 * FLUSHES).await,
        );
        self.bench.cut_power(side, own).await;
    }

    /// The machine started from its disk alone on side `side`, and nothing its
    /// guest had flushed is missing.
    pub(super) async fn has_all_it_flushed_on(&mut self, side: usize, step: &str) {
        self.bench
            .until_on(
                &self.machine,
                &self.bench.sides[side].name,
                model::Phase::Running,
            )
            .await;
        assert!(self.writing.flushed().len() > 1000, "much was flushed");
        let looked = self.writing.stock(self.looked).await;
        self.looked += 1;
        match looked {
            Ok((through, lost)) => {
                assert_eq!(through, self.bench.sides[side].name);
                self.nothing_lost(step, &lost);
            }
            Err(why) => self.bench.fail(&format!("{step}: {why}")),
        }
    }

    pub(super) fn nothing_lost(&self, step: &str, lost: &[Lost]) {
        if !lost.is_empty() {
            self.bench.fail(&format!(
                "after {step}, {} slots lost what was flushed (slot, flushed, held): {:?}",
                lost.len(),
                &lost[..lost.len().min(20)]
            ));
        }
    }

    /// The machine writes `more` on where it is, and its disk holds what it
    /// wrote.
    pub(super) async fn writes_on(&self, step: &str, more: u64) {
        self.bench.ok(
            &format!("the writes after {step}"),
            self.writing.until_written(more).await,
        );
        self.bench.ok(
            &format!("the read back after {step}"),
            self.writing.read_back().await,
        );
        self.bench.check(step, &[]);
    }

    /// The machine and its disk are removed, and nothing is left of them.
    pub(super) async fn down(self) {
        let Self {
            mut bench,
            machine,
            disk,
            writing,
            looked,
            went_on,
            points: _,
            visitor,
        } = self;
        if let Some(visitor) = visitor {
            visitor.heard_no_two("all of it");
        }
        let said = writing.end();
        assert_eq!(
            said.stock.len(),
            looked,
            "the machine started from its disk only as often as the test had it"
        );
        assert_eq!(said.went_on.len(), went_on, "and it went on from a cut so");
        tracing::info!(sessions = ?said.sessions, "the bench's writes are done");
        bench.remove(&machine, &disk).await;
        bench.check("the removal", &[]);
        bench.down().await;
    }
}

impl Bench {
    /// Protects the disks of `machine`, and waits until they are.
    async fn protect(&self, machine: &str) {
        self.propose(cluster::change::Change::Protect(cluster::Protect {
            machine: machine.into(),
            level: model::Level::Disk as i32,
        }))
        .await;
        self.until_safe(machine).await;
    }

    pub(super) async fn until_safe(&self, machine: &str) {
        self.until(&format!("{machine} is protected"), |bench| {
            bench
                .placed(machine)
                .and_then(|placed| placed.protection)
                .is_some_and(|protection| protection.safe)
        })
        .await;
    }

    /// Gives what side `from` had of `what` to side `to`, as an operator does
    /// who knows that `from` is gone.
    async fn recover(&self, what: What, from: usize, to: usize) -> cluster::Recovering {
        self.try_recover(what, from, to)
            .await
            .unwrap_or_else(|why| self.fail(&format!("the recovery is refused: {why}")))
    }

    async fn try_recover(
        &self,
        what: What,
        from: usize,
        to: usize,
    ) -> Result<cluster::Recovering, String> {
        static ATTEMPTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let attempt = ATTEMPTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let agreed = self.agreed();
        let (from, to) = (&self.sides[from].name, &self.sides[to].name);
        let answer = self
            .try_propose(cluster::change::Change::Recover(cluster::Recover {
                from: from.clone(),
                on: to.clone(),
                attempt: format!("attempt-{attempt}"),
                taken: takes(&agreed, from, &what),
                heard: heard(&agreed, from),
                what: Some(what),
                ..Default::default()
            }))
            .await?;
        Ok(cluster::Recovering::decode(answer.as_slice()).expect("the answer to a recovery"))
    }

    /// The disk is lost, and nobody has closed it yet.
    fn is_lost(&self, disk: &str) -> bool {
        self.agreed()
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from(disk))
            .is_some_and(|volume| volume.lost.is_some())
    }

    /// The layers side `side` may still write to, though it lost them.
    pub(super) fn fences_of(&self, side: usize) -> Vec<String> {
        self.agreed()
            .table::<virtax_cluster::state::Fences>()
            .in_order()
            .filter(|fence| fence.node == self.sides[side].name)
            .map(|fence| fence.layer.clone())
            .collect()
    }

    /// Until side `side` was given a new place for `layers`: a guest that
    /// writes slowly has room there for a while without the cluster. With its
    /// last place full it writes nothing more until the cluster gives another.
    pub(super) async fn until_given_a_place(&self, side: usize, layers: &[String]) {
        // One given back and given again looks as it did before: only between
        // the two is it seen to be new.
        let before = Mutex::new(self.held_by(side, layers));
        self.until("it is given a new place", |bench| {
            let now = bench.held_by(side, layers);
            let before = std::mem::replace(&mut *before.lock().unwrap(), now.clone());
            now.iter().any(|held| !before.contains(held))
        })
        .await;
    }

    /// The places side `side` holds of `layers`.
    fn held_by(&self, side: usize, layers: &[String]) -> Vec<String> {
        let by = format!("held by {} ", self.sides[side].name);
        self.held_for(layers)
            .into_iter()
            .filter(|held| held.contains(&by))
            .collect()
    }

    /// Side `side` has power again. It never runs `machine`, which is not
    /// there any more, and has soon let go of `layers`, which were the machine's.
    pub(super) async fn comes_back_without(
        &mut self,
        side: usize,
        machine: &str,
        layers: &[String],
    ) {
        self.power_on(side).await;
        self.until_let_go(side, machine, layers).await;
    }

    pub(super) async fn until_let_go(&self, side: usize, machine: &str, layers: &[String]) {
        let name = &self.sides[side].name;
        self.until(&format!("{name} has let go of what it lost"), |bench| {
            let runs = bench.sides[side].processes.runs(machine);
            assert!(
                runs.is_none(),
                "{name} runs {machine}, which is not there any more: {runs:?}"
            );
            bench.sides[side].real.is_current()
                && bench.fences_of(side).is_empty()
                && bench.held_by(side, layers).is_empty()
        })
        .await;
    }
}

/// The power of the worker goes while its machine writes and flushes and the
/// pool is slow. The machine is given to the other worker, has every write it
/// flushed there, and writes on. The first worker comes back, runs nothing of
/// it, and lets go of all it had of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_protected_machine_whose_worker_dies_goes_on_elsewhere_with_every_flushed_write() {
    let mut test = Flushing::up(0, "ra", true).await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    let on = test.bench.recover(test.what(), 0, 1).await;
    assert_eq!(on.on, "worker-1");
    assert_eq!(on.volumes, [test.disk.as_str()]);
    assert!(!test.bench.fences_of(0).is_empty(), "what it had is fenced");
    test.has_all_it_flushed_on(1, "the recovery").await;
    test.bench.until_safe(&test.machine).await;
    test.writes_on("the recovery", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.writes_on("the return of worker-0", LEG).await;
    test.down().await;
}

/// The control of the test above: the same without protection. The guest is
/// told that its writes are safe before the pool has them, and the test sees
/// that they are gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_that_is_not_protected_loses_flushed_writes_with_its_worker() {
    let mut test = Flushing::up(1, "rb", false).await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.bench.recover(test.what(), 0, 1).await;
    let (through, lost) = test.writing.stock(0).await.expect("it reads its disk");
    test.looked = 1;
    assert_eq!(through, "worker-1");
    assert!(!lost.is_empty(), "nothing that was flushed is missing");
    tracing::info!(lost = lost.len(), "slots without what was flushed");
    // What is left is a disk all the same.
    test.writes_on("the recovery", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The power goes and comes back, and what the worker had not synced to its own
/// disk may be gone. The worker starts its machine again by itself, from the
/// pool.
#[tokio::test(flavor = "multi_thread")]
async fn a_protected_machine_whose_worker_comes_back_has_every_flushed_write_from_the_pool() {
    let mut test = Flushing::up(3, "rc", true).await;
    for (cut, own) in [Disk::Torn, Disk::Whole].into_iter().enumerate() {
        let step = format!("power cut {cut}");
        test.cut_while_written(0, own).await;
        test.bench.power_on(0).await;
        test.has_all_it_flushed_on(0, &step).await;
        test.bench.until_safe(&test.machine).await;
        test.writes_on(&step, LEG).await;
        test.bench
            .until("nothing is fenced", |bench| bench.fences_of(0).is_empty())
            .await;
    }
    test.down().await;
}

/// The operator is wrong: the worker is only cut off from the cluster, and its
/// machine runs on there. The other worker closes the disk under its writes
/// and has every write flushed before; what the first one writes on, and a
/// write of it that was on its way all along, reaches nothing the machine has
/// now. Once it hears of it, it ends its machine, but says that it writes no
/// more only when that last write has landed.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_is_only_cut_off_writes_on_and_harms_nothing_of_the_machine_elsewhere() {
    let mut test = Flushing::up_on(5, "rd", true, &[0]).await;
    let layers = test.bench.layers_of(&test.disk);
    test.bench.sides[0].line.slow(SLOW);
    test.bench.until_given_a_place(0, &layers).await;
    test.writing.pace(PACE_CUT_OFF);
    test.bench.cut_off(0);
    let flushed = test.writing.flushed();
    test.bench.recover(test.what(), 0, 1).await;
    let like = Like {
        flushes: Some(FLUSHES),
        after: Some((flushed, (1 << 40) / SLOTS * SLOTS)),
    };
    let elsewhere = Writing::start_like(like, &test.machine, &test.disk, &test.bench.serves()[1..]);
    let (_, lost) = elsewhere.stock(0).await.expect("it reads its disk");
    test.nothing_lost("the recovery", &lost);
    test.bench.ok(
        "the writes of the machine where it was",
        test.writing.until_written(4 * FLUSHES).await,
    );
    test.bench
        .ok("the writes elsewhere", elsewhere.until_written(LEG).await);
    test.bench.sides[0].line.stop();
    tokio::time::sleep(SLOW * 4).await;
    test.bench.cut_off_no_more(0).await;
    test.bench
        .until("worker-0 ends its machine", |bench| {
            bench.sides[0].real.is_current()
                && bench.sides[0].processes.runs(&test.machine).is_none()
        })
        .await;
    // Far longer than it takes when no write is on its way.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !test.bench.fences_of(0).is_empty(),
        "a write of worker-0 is still on its way, and what it can land on is given away"
    );
    test.bench
        .ok("the writes elsewhere", elsewhere.until_written(LEG).await);
    test.bench.sides[0].line.go_on();
    test.bench.until_let_go(0, &test.machine, &layers).await;
    let kept = test.bench.sides[0].real.granted();
    assert!(
        kept.0.values().all(BTreeSet::is_empty),
        "worker-0 never grants these again, though they are free: {kept:?}"
    );
    test.bench
        .ok("the read back elsewhere", elsewhere.read_back().await);
    test.bench.check("the return of worker-0", &[]);
    test.writing.end();
    test.writing = elsewhere;
    test.looked = 1;
    test.writes_on("the return of worker-0", LEG).await;
    test.down().await;
}

/// The program of the worker that closes the lost disk is killed while it does,
/// and then the power of its host goes as well: the next one takes up what is
/// left, on the worker the machine came from.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_cut_short_is_taken_up_by_the_next_program_and_by_the_next_worker() {
    let mut test = Flushing::up(7, "re", true).await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    // So slow that the close takes a while.
    test.bench.sides[1].line.slow(Duration::from_millis(600));
    test.bench.recover(test.what(), 0, 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(test.bench.is_lost(&test.disk), "the close is under way");
    test.bench.kill_program(1).await;
    assert!(test.bench.is_lost(&test.disk), "the close was cut short");
    test.has_all_it_flushed_on(1, "the program's end").await;
    test.writes_on("the program's end", 8 * FLUSHES).await;

    // Both are off: worker-1 while it closes the disk again.
    test.bench.sides[1].line.slow(Duration::ZERO);
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(1, Disk::Whole).await;
    test.bench.sides[0].line.slow(Duration::from_millis(600));
    test.bench.recover(test.what(), 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(test.bench.is_lost(&test.disk), "the close is under way");
    test.bench.cut_power(0, Disk::Torn).await;
    test.bench.power_on(1).await;
    test.bench.recover(test.what(), 0, 1).await;
    test.has_all_it_flushed_on(1, "the loss of both").await;
    test.writes_on("the loss of both", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.bench
        .until("worker-1 has let go of what it had before", |bench| {
            bench.fences_of(1).is_empty()
        })
        .await;
    test.down().await;
}

/// A worker that has power again while the cluster does not answer starts
/// nothing: its machine may be elsewhere by now.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_comes_back_to_no_cluster_starts_nothing_until_it_hears() {
    let mut test = Flushing::up(9, "rf", true).await;
    test.cut_while_written(0, Disk::Whole).await;
    test.bench.stop_control().await;
    test.bench.power_on(0).await;
    for _ in 0..60 {
        let runs = test.bench.sides[0].processes.runs(&test.machine);
        assert!(runs.is_none(), "it runs on nobody's word: {runs:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!test.bench.sides[0].real.is_current());
    test.bench.start_control_again().await;
    test.has_all_it_flushed_on(0, "the cluster's return").await;
    test.writes_on("the cluster's return", LEG).await;
    test.down().await;
}

/// One life of a machine after the other, at random: moves, power cuts in the
/// middle of anything, worn disks, programs killed, a pool now fast and now
/// slow. `OUTLIVE_SEED` and `OUTLIVE_ROUNDS` have it live another life, or a
/// longer one.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_lives_through_whatever_happens_to_its_workers() {
    let from_environment =
        |name: &str, or: u64| std::env::var(name).map_or(or, |set| set.parse().expect("a number"));
    let mut random = Random(from_environment("OUTLIVE_SEED", 1));
    let mut test = Flushing::up(11, "rh", true).await;
    let mut on = 0;
    for round in 0..from_environment("OUTLIVE_ROUNDS", 12) {
        let other = 1 - on;
        let slow = SLOW * u32::try_from(random.below(3)).expect("small") / 2;
        test.bench.sides[on].line.slow(slow);
        let mut when = format!("round {round}, a write on its way for {slow:?}");
        if random.below(3) == 0 {
            let name = test.bench.sides[other].name.clone();
            let taken = test.bench.move_to(&test.machine, &name).await;
            when.push_str(&format!(", moving to {name} ({taken:?})"));
        }
        if random.below(4) == 0 {
            let killed = random.below(2) as usize;
            test.bench.kill_program(killed).await;
            when.push_str(&format!(
                ", the program of {} killed",
                test.bench.sides[killed].name
            ));
        }
        let wait = random.below(400);
        when.push_str(&format!(", {wait} ms later"));
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let cut = random.below(2) as usize;
        let own = match random.below(2) {
            0 => Disk::Whole,
            _ => Disk::Torn,
        };
        test.lives_through_a_cut(cut, own, &when).await;
        on = 1 - cut;
    }
    test.nothing_is_left_behind().await;
    test.down().await;
}

/// Numbers that are the same for the same seed.
pub(super) struct Random(pub(super) u64);

impl Random {
    pub(super) fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (mixed ^ (mixed >> 31)) % end
    }
}

/// The power goes at any moment of a move, of the worker the machine leaves or
/// of the one it goes to: the machine goes on on the other, with its memory
/// and every write when the move was done, or from its disk with every flushed
/// one. Most of the time the next move goes to a worker that has not yet let go
/// of what it had before.
#[tokio::test(flavor = "multi_thread")]
async fn a_power_cut_in_the_middle_of_a_move_loses_no_flushed_write() {
    let mut test = Flushing::up(10, "rg", true).await;
    let mut on = 0;
    let after = [0, 10, 25, 40, 60, 90, 130, 180, 250, 400];
    for (round, after) in after.into_iter().enumerate() {
        let to = 1 - on;
        let cut = if round % 3 == 2 { to } else { on };
        let name = test.bench.sides[to].name.clone();
        test.bench.sides[on].line.slow(SLOW / 10);
        test.bench
            .move_to(&test.machine, &name)
            .await
            .expect("the move is taken");
        tokio::time::sleep(Duration::from_millis(after)).await;
        test.lives_through_a_cut(
            cut,
            Disk::Torn,
            &format!("round {round}, {after} ms into a move to {name}"),
        )
        .await;
        on = 1 - cut;
        if round % 5 == 4 {
            test.nothing_is_left_behind().await;
        }
    }
    test.down().await;
}

/// The worker a machine moves to loses its power once the machine is agreed to
/// be there and before it ran it: the machine is recovered to the worker it just
/// left, whose storage server still has the disk as it was let go for the
/// switch, and whose program may have been killed meanwhile and know nothing of
/// that.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_new_worker_dies_before_it_ran_it_goes_on_where_it_came_from() {
    use std::sync::atomic::Ordering::SeqCst;

    let mut test = Flushing::up(12, "ri", true).await;
    for killed in [false, true] {
        test.bench.holds.for_good.store(true, SeqCst);
        test.bench.holds.armed.store(true, SeqCst);
        test.bench
            .move_to(&test.machine, "worker-1")
            .await
            .expect("the move is taken");
        test.bench
            .until("the switch is agreed", |bench| {
                let placed = bench.placed(&test.machine).expect("placed");
                placed.on.as_deref() == Some("worker-1") && placed.arriving.is_some()
            })
            .await;
        if killed {
            test.bench.kill_program(0).await;
        }
        assert_eq!(
            test.bench.sides[1]
                .processes
                .runs(&test.machine)
                .map(|runs| runs.anew),
            None,
            "worker-1 never ran it"
        );
        let when = format!("switched, the program it left killed: {killed}");
        test.lives_through_a_cut(1, Disk::Whole, &when).await;
        test.nothing_is_left_behind().await;
    }
    test.down().await;
}

/// A machine runs where it moved to and writes, and it ends there with the
/// worker's program, or with its host, before the cluster heard that it runs
/// there. For the cluster it is still on its way. It is not given back to the
/// worker it left, as what it wrote may have been answered: it starts from its
/// disk where it had moved to.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_that_ran_where_it_moved_before_it_was_heard_starts_there_from_its_disk() {
    use std::sync::atomic::Ordering::SeqCst;

    let mut test = Flushing::up(17, "rn", true).await;
    for (to, power) in [(1, true), (0, false)] {
        let name = test.bench.sides[to].name.clone();
        test.bench.holds.for_good.store(true, SeqCst);
        test.bench.holds.armed.store(true, SeqCst);
        test.bench
            .move_to(&test.machine, &name)
            .await
            .expect("the move is taken");
        let arrives = |bench: &Bench| {
            let placed = bench.placed(&test.machine).expect("placed");
            placed.on.as_deref() == Some(&name) && placed.arriving.is_some()
        };
        test.bench.until("the switch is agreed", arrives).await;
        test.bench.sides[to].real.hold_reports_back(true);
        test.bench.holds.for_good.store(false, SeqCst);
        let held = test.bench.holds.last.lock().unwrap().take();
        held.expect("its pass is held").released.cancel();
        test.bench
            .until("it has a place of its own there", |bench| {
                virtax_cluster::apply::wrote_since(&bench.agreed(), &test.machine)
            })
            .await;
        test.bench.ok(
            "the writes nobody knows of",
            test.writing.until_written(4 * FLUSHES).await,
        );
        assert!(arrives(&test.bench), "the cluster heard that it runs there");
        if power {
            test.bench.cut_power(to, Disk::Whole).await;
            test.bench.power_on(to).await;
        } else {
            test.bench.sides[to].vmms_end();
            test.bench.kill_program(to).await;
        }
        let step = format!("the end of it on {name}, with the power: {power}");
        test.has_all_it_flushed_on(to, &step).await;
        test.bench.until_safe(&test.machine).await;
        test.writes_on(&step, 16 * FLUSHES).await;
        test.nothing_is_left_behind().await;
    }
    test.down().await;
}

/// The worker a machine leaves loses its power as the machine is agreed to be
/// elsewhere, before it let go of the disk. When it is back, its storage server
/// does not serve that disk: what it has of it may lack what was written before
/// the cut. The machine is on its way back there as the worker it went to dies,
/// and is recovered to the one it left: what that one has of the disk is no
/// reason to wait, as the pool has every write.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_goes_on_where_it_was_before_with_a_copy_of_its_disk_from_before_a_power_cut() {
    let mut test = Flushing::up(13, "rj", true).await;
    for own in [Disk::Whole, Disk::Torn] {
        test.leaves_as_the_power_goes(0, own).await;
        // It gets no further than its rounds while the disk cannot be read
        // where it goes.
        let line = Arc::clone(&test.bench.sides[0].line);
        line.stop_reads();
        let moved = test.bench.move_to(&test.machine, "worker-0").await;
        moved.expect("the move back is taken");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let placed = test.bench.placed(&test.machine).expect("placed");
        assert_eq!(placed.moving.as_deref(), Some("worker-0"), "on its way");
        // Nothing more comes from the worker it runs on by then.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            line.go_on();
        });
        let when = format!("back on a worker that has it from before, {own:?}");
        test.lives_through_a_cut(1, Disk::Whole, &when).await;
        test.nothing_is_left_behind().await;
    }
    test.down().await;
}

/// The same worker, and the move back there ends: the machine goes on in it
/// without a start from its disk, as in any other move, and runs on as the
/// worker's program is started again.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_moves_live_to_a_worker_with_a_copy_of_its_disk_from_before_a_power_cut() {
    let mut test = Flushing::up(14, "rk", true).await;
    for own in [Disk::Whole, Disk::Torn] {
        test.leaves_as_the_power_goes(0, own).await;
        let moved = test.bench.move_to(&test.machine, "worker-0").await;
        moved.expect("the move back is taken");
        test.bench
            .until_on(&test.machine, "worker-0", model::Phase::Running)
            .await;
        test.writes_on("the move back", 16 * FLUSHES).await;
        let starts = test.writing.said.lock().unwrap().stock.len();
        assert_eq!(starts, 0, "it never started from its disk");
        test.nothing_is_left_behind().await;
    }
    test.bench.kill_program(0).await;
    test.bench
        .until("its program is back", |bench| {
            bench.sides[0].real.is_current()
        })
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    test.writes_on("the program was started again", 16 * FLUSHES)
        .await;
    test.down().await;
}

/// The machine is stopped, and its worker loses its power before it let go of
/// the disk. Asked for on the other worker, the machine waits; once the first
/// one is back it closes the disk for itself, from what the pool has, and lets
/// go of it. The machine starts where it was asked for, and not where its disk
/// was, with every write it flushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_asked_for_elsewhere_goes_there_once_its_worker_is_back_from_a_power_cut() {
    let mut test = Flushing::up(15, "rl", true).await;
    for (from, own) in [(0, Disk::Torn), (1, Disk::Whole)] {
        let to = 1 - from;
        test.stops_as_the_power_goes(from, own).await;
        let name = test.bench.sides[to].name.clone();
        test.bench
            .propose(cluster::change::Change::StartMachine(
                cluster::StartMachine {
                    machine: test.machine.clone(),
                    on: name.clone(),
                },
            ))
            .await;
        let placed = test.bench.placed(&test.machine).expect("placed");
        assert_eq!(placed.on, None, "it waits for its disk: {placed:?}");
        test.bench.power_on(from).await;
        let step = format!("the start on {name}, {own:?}");
        test.has_all_it_flushed_on(to, &step).await;
        test.bench.until_safe(&test.machine).await;
        test.writes_on(&step, 16 * FLUSHES).await;
        test.nothing_is_left_behind().await;
    }
    test.down().await;
}

/// The machine is stopped and removed as its worker loses its power, and
/// another one is made with its disk on the other worker. That one runs once
/// the first worker is back and has let go of the disk: nobody else has to say
/// a word for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_made_elsewhere_with_a_disk_from_before_a_power_cut_gets_it() {
    let mut test = Flushing::up(16, "rm", true).await;
    let (other, boot) = ("mch-rm-other", "dsk-rm-other");
    test.bench.disk(boot, DISK).await;
    test.stops_as_the_power_goes(0, Disk::Whole).await;
    let Flushing {
        mut bench,
        machine,
        disk,
        writing,
        ..
    } = test;
    writing.end();
    bench
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine { machine },
        ))
        .await;
    let device = cluster::new_device::Kind::Block(model::BlockDevice {
        name: String::from("data"),
        disk: disk.clone(),
        mount_at: None,
    });
    bench
        .propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: other.into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        architecture: None,
                        disk: boot.into(),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 64 << 20,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: vec![cluster::NewDevice { kind: Some(device) }],
                on: String::from("worker-1"),
            },
        ))
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let placed = bench.placed(other).expect("placed");
    assert_eq!(
        placed.phase(),
        model::Phase::Stopped,
        "it waits: {placed:?}"
    );
    bench.power_on(0).await;
    bench
        .until_on(other, "worker-1", model::Phase::Running)
        .await;
    bench
        .until("nothing is fenced", |bench| bench.fences_of(0).is_empty())
        .await;
    bench.remove(other, &disk).await;
    bench.down().await;
}

impl Flushing {
    /// Stops the machine on side `from` while the pool is slow for it, and cuts
    /// that side's power before it let go of the disk. That can come at once,
    /// when the last flush left nothing to push: then the machine is started
    /// there again, and stopped once more.
    async fn stops_as_the_power_goes(&mut self, from: usize, own: Disk) {
        let name = self.bench.sides[from].name.clone();
        let since = std::time::Instant::now();
        loop {
            self.bench.sides[from].line.slow(SLOW);
            self.bench.ok(
                "the writes to a slow pool",
                self.writing.until_written(8 * FLUSHES).await,
            );
            self.bench
                .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
                    machine: self.machine.clone(),
                    force: true,
                    grace: 0,
                }))
                .await;
            self.bench
                .until("the machine stops", |bench| {
                    bench
                        .placed(&self.machine)
                        .is_some_and(|placed| placed.phase() == model::Phase::Stopped)
                })
                .await;
            self.bench.sides[from].real.hold_reports_back(true);
            // A report proposed just before is agreed by then.
            tokio::time::sleep(Duration::from_millis(100)).await;
            if self.holds_the_disk(&name) {
                break;
            }
            assert!(
                since.elapsed() < PATIENCE,
                "{name} never has the disk a moment longer than the machine"
            );
            self.bench.sides[from].real.hold_reports_back(false);
            self.bench
                .propose(cluster::change::Change::StartMachine(
                    cluster::StartMachine {
                        machine: self.machine.clone(),
                        on: name.clone(),
                    },
                ))
                .await;
            self.has_all_it_flushed_on(from, "a stop").await;
        }
        self.bench.cut_power(from, own).await;
        assert!(self.holds_the_disk(&name), "it has not let go of the disk");
    }

    /// Whether the cluster has the disk as held by worker `name`.
    fn holds_the_disk(&self, name: &str) -> bool {
        self.bench
            .agreed()
            .table::<virtax_cluster::state::Volumes>()
            .get(&self.disk)
            .and_then(|volume| volume.held.clone())
            .is_some_and(|held| held == *name)
    }

    /// Moves the machine from side `leaves` to the other, and cuts the power of
    /// `leaves` once the machine is the other's and before the disk is let go
    /// of. Answers once `leaves` is back and was told that what it has of the
    /// disk is not served.
    async fn leaves_as_the_power_goes(&mut self, leaves: usize, own: Disk) {
        use std::sync::atomic::Ordering::SeqCst;

        let holds = &self.bench.holds;
        holds.for_good.store(true, SeqCst);
        holds.armed.store(true, SeqCst);
        let name = self.bench.sides[1 - leaves].name.clone();
        let moved = self.bench.move_to(&self.machine, &name).await;
        moved.expect("the move is taken");
        self.bench
            .until("the switch is agreed", |bench| {
                let placed = bench.placed(&self.machine).expect("placed");
                placed.on.as_deref() == Some(&name) && placed.arriving.is_some()
            })
            .await;
        // It lets go of the disk once the other runs the machine.
        self.bench.cut_power(leaves, own).await;
        let held = self.bench.holds.last.lock().unwrap().take();
        held.expect("the other is held").released.cancel();
        self.bench
            .until_on(&self.machine, &name, model::Phase::Running)
            .await;
        self.writes_on("the worker it left lost its power", 4 * FLUSHES)
            .await;
        self.bench.power_on(leaves).await;
        self.bench
            .until("the worker it left is back", |bench| {
                bench.sides[leaves].real.is_current()
            })
            .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    /// Cuts the power of side `cut`, has the machine go on on the other side, and
    /// turns the power on again: nothing that was flushed is missing, and nothing
    /// at all if the machine never stopped.
    async fn lives_through_a_cut(&mut self, cut: usize, own: Disk, when: &str) {
        self.bench.cut_power(cut, own).await;
        let other = 1 - cut;
        let placed = self.bench.placed(&self.machine).expect("placed");
        let step = format!(
            "{when}, {} cut, {own:?}, with the machine {:?} on {:?}, moving to {:?}, arriving: {}",
            self.bench.sides[cut].name,
            placed.phase(),
            placed.on,
            placed.moving,
            placed.arriving.is_some(),
        );
        tracing::info!(step, "the bench cuts a worker's power");
        self.recover_all(cut, other, &step).await;
        self.bench
            .until_on(
                &self.machine,
                &self.bench.sides[other].name,
                model::Phase::Running,
            )
            .await;
        self.writes_on(&step, 16 * FLUSHES).await;
        let starts = self.writing.said.lock().unwrap().stock.clone();
        for (_, lost) in &starts[self.looked..] {
            self.nothing_lost(&step, lost);
        }
        self.looked = starts.len();
        self.bench.power_on(cut).await;
        self.bench
            .until(&format!("{step}: it is back"), |bench| {
                let runs = bench.sides[cut].processes.runs(&self.machine);
                assert!(runs.is_none(), "{step}: it runs the machine: {runs:?}");
                bench.sides[cut].real.is_current()
            })
            .await;
    }

    /// Waits until both workers have let go of all they lost, and no place is
    /// held for a layer the disk no longer has.
    pub(super) async fn nothing_is_left_behind(&self) {
        self.bench
            .until("both have let go of what they lost", |bench| {
                bench.fences_of(0).is_empty()
                    && bench.fences_of(1).is_empty()
                    && bench.held_for_old_layers(&self.disk).is_empty()
            })
            .await;
    }

    /// Gives to side `other` all that side `cut` had of the machine, as often as
    /// what is agreed changes under the operator's hands.
    async fn recover_all(&self, cut: usize, other: usize, step: &str) {
        let cut_name = &self.bench.sides[cut].name;
        let since = std::time::Instant::now();
        loop {
            let agreed = self.bench.agreed();
            let placed = self.bench.placed(&self.machine).expect("placed");
            if placed.on.as_deref() != Some(cut_name.as_str())
                && takes(&agreed, cut_name, &self.what()).is_empty()
            {
                return;
            }
            match self.bench.try_recover(self.what(), cut, other).await {
                Ok(on) => tracing::info!(?on, "the bench recovers"),
                Err(why) => {
                    tracing::info!(why, "a recovery is refused");
                    if since.elapsed() > PATIENCE {
                        self.bench.fail(&format!("{step}: {why}"));
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    }
}
