//! A machine at level restart, whose standby takes it over by itself: nobody
//! says a word to the cluster but the two workers. The leading control node's
//! part, naming a standby where one is missing, is the test's.

use std::sync::atomic::Ordering::SeqCst;
use std::time::Instant;

use super::power::Disk;
use super::recover::{FLUSHES, Flushing, PACE_CUT_OFF, Random, SLOW};
use super::*;

impl Bench {
    pub(super) fn standby_of(&self, machine: &str) -> Option<cluster::Standby> {
        self.placed(machine)?.standby
    }

    /// The points of `machine` that are neither ready nor failed.
    fn unfinished_points(&self, machine: &str) -> Vec<String> {
        self.agreed()
            .table::<virtax_cluster::state::Points>()
            .in_order()
            .filter(|point| point.of == machine && !point.ready && point.failed.is_none())
            .map(|point| point.id.clone())
            .collect()
    }

    /// Names side `side` the standby of `machine`, as often as it takes: the
    /// cluster takes none whose program it does not know yet, and none of a
    /// machine while a point of it is not ready. One that a power cut cut short
    /// never is, so what is not ready after a while is removed, as the answer
    /// tells whoever asks to.
    pub(super) async fn name_standby(&self, machine: &str, side: usize) {
        let since = Instant::now();
        loop {
            let named = self
                .try_propose(cluster::change::Change::StandBy(cluster::StandBy {
                    machine: machine.into(),
                    node: self.sides[side].name.clone(),
                }))
                .await;
            match named {
                Ok(_) => return,
                Err(why) if since.elapsed() > PATIENCE => {
                    self.fail(&format!("no standby for {machine}: {why}"));
                }
                Err(_) if since.elapsed() > PATIENCE / 2 => {
                    for point in self.unfinished_points(machine) {
                        tracing::info!(machine, point, "a point that is not ready is removed");
                        let remove = cluster::RemovePoint { point };
                        let _ = self
                            .try_propose(cluster::change::Change::RemovePoint(remove))
                            .await;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    /// Until side `side` stands by for `machine` and may take it over. One that
    /// ends before it does is named again, as the control nodes do: a worker
    /// whose program has just started is named by its run before, and stands
    /// by for nobody once the cluster hears of the new one.
    pub(super) async fn gives_a_standby(&self, machine: &str, side: usize) -> cluster::Standby {
        const TRIES: usize = 4;
        for _ in 0..TRIES {
            self.name_standby(machine, side).await;
            self.until(&format!("the standby of {machine} stands"), |bench| {
                let standby = bench.standby_of(machine);
                standby.is_none_or(|standby| standby.stands)
            })
            .await;
            if let Some(standby) = self.standby_of(machine) {
                return standby;
            }
            tracing::info!(machine, side, "the standby ended before it stood");
        }
        self.fail(&format!("no standby of {machine} lasts"))
    }

    pub(super) fn deafens(&self, side: usize, is_deaf: bool) {
        self.sides[side].is_deaf.store(is_deaf, SeqCst);
    }
}

impl Flushing {
    /// The bench at `place` with a machine on worker-0 that is at level restart
    /// and has worker-1 for a standby. Its guest writes only on `sides`.
    pub(super) async fn with_standby(place: u8, tag: &str, sides: &[usize]) -> Self {
        let mut test = Self::up_on(place, tag, true, sides).await;
        test.bench
            .propose(cluster::change::Change::Protect(cluster::Protect {
                machine: test.machine.clone(),
                level: model::Level::Restart as i32,
            }))
            .await;
        test.bench.until_safe(&test.machine).await;
        test.visitor = Some(visitor::Visitor::of(&test.machine, &test.bench));
        test.gets_a_standby(1).await;
        test
    }

    /// The machine is heard from side `side` by whoever talks to it, and from no
    /// other.
    pub(super) async fn is_heard_from(&self, side: usize, step: &str) {
        let visitor = self.visitor.as_ref().expect("it has a standby");
        visitor.hears_from(side, &self.bench).await;
        visitor.heard_no_two(step);
        visitor.heard_no_step_back(step);
    }

    pub(super) async fn gets_a_standby(&self, side: usize) -> cluster::Standby {
        let standby = self.bench.gives_a_standby(&self.machine, side).await;
        assert_eq!(standby.node, self.bench.sides[side].name);
        standby
    }

    /// The machine never stopped.
    pub(super) fn never_started_again(&self, step: &str) {
        let starts = self.writing.said.lock().unwrap().stock.len();
        assert_eq!(starts, self.looked, "{step}: it started from its disk");
    }
}

/// The power goes while the machine writes and flushes, again and again, and
/// nobody recovers anything: the standby takes it over with every write that was
/// flushed. The worker that comes back is the next standby.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_is_taken_over_by_its_standby_as_the_power_of_its_worker_goes() {
    let mut test = Flushing::with_standby(18, "sa", &[0, 1]).await;
    for (from, own) in [(0, Disk::Whole), (1, Disk::Torn), (0, Disk::Torn)] {
        let to = 1 - from;
        let layers = test.bench.layers_of(&test.disk);
        test.cut_while_written(from, own).await;
        let cut = Instant::now();
        let step = format!("the power cut of worker-{from}");
        let name = test.bench.sides[to].name.clone();
        test.bench
            .until_on(&test.machine, &name, model::Phase::Running)
            .await;
        tracing::info!(took = ?cut.elapsed(), step, "the machine runs again");
        test.has_all_it_flushed_on(to, &step).await;
        test.is_heard_from(to, &step).await;
        let gap = test.visitor.as_ref().map(visitor::Visitor::gap);
        tracing::info!(?gap, step, "how long nobody heard the machine");
        let placed = test.bench.placed(&test.machine).expect("placed");
        assert_eq!(placed.standby, None, "it has none any more: {placed:?}");
        test.bench.until_safe(&test.machine).await;
        test.writes_on(&step, LEG).await;
        test.bench
            .comes_back_without(from, &test.machine, &layers)
            .await;
        test.gets_a_standby(from).await;
        test.writes_on("the next standby", 16 * FLUSHES).await;
    }
    test.down().await;
}

/// Only what the machine's worker says to the standby is lost: the machine goes
/// on where it is, without one, and has one again later.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_standby_does_not_hear_its_worker_goes_on_where_it_is() {
    let test = Flushing::with_standby(19, "sb", &[0, 1]).await;
    for round in 0..3 {
        let step = format!("cut {round} between the two");
        test.bench.deafens(1, true);
        test.bench
            .until("it goes on alone", |bench| {
                bench.standby_of(&test.machine).is_none()
            })
            .await;
        test.writes_on(&step, 16 * FLUSHES).await;
        // Far longer than a standby waits.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let placed = test.bench.placed(&test.machine).expect("placed");
        assert_eq!(placed.on.as_deref(), Some("worker-0"), "{step}");
        test.never_started_again(&step);
        test.bench.deafens(1, false);
        test.gets_a_standby(1).await;
        test.writes_on(&step, 16 * FLUSHES).await;
    }
    test.down().await;
}

/// The program of the standby is killed: its next run knows nothing of what
/// that one promised, so the machine goes on without a standby until it is given
/// one. The program of the machine's own worker is killed: the standby stays,
/// as the storage server there goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_starts_again_takes_no_machine_over_and_loses_none() {
    let mut test = Flushing::with_standby(20, "sc", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine).expect("it has one");
    test.bench.kill_program(1).await;
    test.bench
        .until("it goes on alone", |bench| {
            bench
                .standby_of(&test.machine)
                .is_none_or(|standby| standby.run != first.run)
        })
        .await;
    test.writes_on("the end of the standby's program", 16 * FLUSHES)
        .await;
    let second = test.gets_a_standby(1).await;
    assert!(second.generation > first.generation);
    assert_ne!(second.run, first.run);

    test.bench.kill_program(0).await;
    test.bench
        .until("the program of worker-0 is back", |bench| {
            bench.sides[0].real.is_current()
        })
        .await;
    test.writes_on("the end of the worker's program", 16 * FLUSHES)
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        test.bench.standby_of(&test.machine),
        Some(second),
        "the same standby all along"
    );
    test.never_started_again("two programs that started again");

    // And it is still one that takes the machine over.
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.has_all_it_flushed_on(1, "the power cut").await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The worker is neither off nor heard: its machine runs on there, and the
/// standby has taken it over. Nothing the guest there flushes is answered from
/// then on, so nobody is told that something is safe that the machine elsewhere
/// does not have. And nothing it sends leaves, so nobody hears two of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_is_cut_off_and_alive_is_not_heard_after_the_take_over() {
    let mut test = Flushing::with_standby(21, "sd", &[0]).await;
    let layers = test.bench.layers_of(&test.disk);
    test.bench.sides[0].line.slow(SLOW / 10);
    test.bench.until_given_a_place(0, &layers).await;
    test.writing.pace(PACE_CUT_OFF);
    test.bench.cut_off(0);
    test.bench
        .ok("the writes of a worker without the cluster", {
            test.writing.until_written(2 * FLUSHES).await
        });
    test.bench.deafens(1, true);
    test.bench
        .until("the standby takes it over", |bench| {
            let placed = bench.placed(&test.machine).expect("placed");
            placed.on.as_deref() == Some("worker-1")
        })
        .await;
    let flushed = test.writing.flushed();
    test.is_heard_from(1, "the take-over").await;
    let heard = |test: &Flushing| test.visitor.as_ref().and_then(|visitor| visitor.last_of(0));
    let last = heard(&test);
    // It is heard again, by the standby alone.
    test.bench.deafens(1, false);
    let like = Like {
        flushes: Some(FLUSHES),
        after: Some((flushed.clone(), (1 << 40) / SLOTS * SLOTS)),
    };
    let elsewhere = Writing::start_like(like, &test.machine, &test.disk, &test.bench.serves()[1..]);
    let (_, lost) = elsewhere.stock(0).await.expect("it reads its disk");
    test.nothing_lost("the take-over", &lost);
    test.bench
        .ok("the writes elsewhere", elsewhere.until_written(LEG).await);
    assert!(
        test.bench.sides[0].processes.runs(&test.machine).is_some(),
        "it still runs where it was"
    );
    assert_eq!(
        test.writing.flushed(),
        flushed,
        "a flush was answered after the take-over"
    );
    assert_eq!(heard(&test), last, "its machine there answers still");
    test.bench.cut_off_no_more(0).await;
    test.bench
        .until("worker-0 ends its machine", |bench| {
            bench.sides[0].real.is_current()
                && bench.sides[0].processes.runs(&test.machine).is_none()
        })
        .await;
    test.bench.until_let_go(0, &test.machine, &layers).await;
    test.bench
        .ok("the read back elsewhere", elsewhere.read_back().await);
    assert_eq!(test.writing.flushed(), flushed, "nor as it ended");
    assert_eq!(heard(&test), last, "nor does the machine there");
    test.bench.check("the return of worker-0", &[]);
    test.writing.end();
    test.writing = elsewhere;
    test.looked = 1;
    test.gets_a_standby(0).await;
    test.writes_on("the return of worker-0", LEG).await;
    test.down().await;
}

/// The worker's program and the machine's vmm die together, and nothing else.
/// The machine starts again where it is, in a new vmm, while the cluster counts
/// on its standby: that vmm knows of it before the machine runs, so the standby
/// may take it over at any time.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_vmm_knows_of_the_standby_that_counts_before_its_machine_runs() {
    let mut test = Flushing::with_standby(28, "sh", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine);
    test.bench.kill_program_and_vmms(0).await;
    test.has_all_it_flushed_on(0, "the end of its vmm").await;
    assert_eq!(test.bench.standby_of(&test.machine), first, "the same one");
    let ran_with_one = {
        let vmms = test.bench.sides[0].processes.running.lock().unwrap();
        let of_it = vmms.values().map(|(_, vmm)| vmm.0.lock().unwrap());
        let of_it = of_it.filter(|held| held.began.is_some());
        of_it.map(|held| held.ran_with_one).collect::<Vec<_>>()
    };
    assert_eq!(ran_with_one, [true], "it sent what it liked at first");
    test.is_heard_from(0, "the end of its vmm").await;
    test.writes_on("the end of its vmm", 16 * FLUSHES).await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.has_all_it_flushed_on(1, "the power cut").await;
    test.is_heard_from(1, "the power cut").await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The machine's vmm is killed and nothing else dies: the machine starts again
/// on its worker, with every write that was flushed, and nobody takes it over.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_vmm_dies_starts_again_where_it_is_and_keeps_its_standby() {
    let mut test = Flushing::with_standby(31, "sm", &[0, 1]).await;
    let standby = test.bench.standby_of(&test.machine);
    // The second is soon after the first: it starts a little later.
    for step in ["its vmm died", "another one did"] {
        test.bench.kill_vmms(0);
        test.has_all_it_flushed_on(0, step).await;
        test.writes_on(step, 16 * FLUSHES).await;
        test.is_heard_from(0, step).await;
        assert_eq!(test.bench.standby_of(&test.machine), standby, "{step}");
    }

    // The next vmm waits for the standby as the first one did.
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Torn).await;
    test.has_all_it_flushed_on(1, "the power cut").await;
    test.is_heard_from(1, "the power cut").await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// A machine that is not at level restart is stopped then, as in virtax.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_at_level_disk_whose_vmm_dies_is_stopped() {
    let test = Flushing::up(32, "sn", true).await;
    test.bench.kill_vmms(0);
    test.until_stopped().await;
    let placed = test.bench.placed(&test.machine).expect("placed");
    assert_eq!(placed.wanted(), model::Phase::Stopped);
    test.down().await;
}

/// The machine's vmm is from before there were standbys and holds nothing back:
/// no standby of it ever counts, so none takes it over, and it goes on as one at
/// level disk does.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_in_an_older_vmm_has_no_standby_that_takes_it_over() {
    let mut test = Flushing::up_on(29, "si", true, &[0, 1]).await;
    test.bench.sides[0].processes.starts.old.store(true, SeqCst);
    test.bench
        .propose(cluster::change::Change::Protect(cluster::Protect {
            machine: test.machine.clone(),
            level: model::Level::Restart as i32,
        }))
        .await;
    test.bench.until_safe(&test.machine).await;
    test.bench.name_standby(&test.machine, 1).await;
    test.writes_on("a standby that does not count", 16 * FLUSHES)
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let stands = |test: &Flushing| {
        let standby = test.bench.standby_of(&test.machine);
        standby.map(|standby| standby.stands)
    };
    assert_ne!(stands(&test), Some(true));
    test.cut_while_written(0, Disk::Whole).await;
    // Three times as long as a standby waits.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let placed = test.bench.placed(&test.machine).expect("placed");
    assert_eq!(placed.on.as_deref(), Some("worker-0"));
    test.bench.power_on(0).await;
    test.has_all_it_flushed_on(0, "the return of the power")
        .await;
    test.writes_on("the return of the power", LEG).await;
    test.down().await;
}

/// The worker loses its way to the pool and nothing else: its machine stands
/// still at the next flush, and the standby, which reaches the pool, takes it
/// over. What was on its way lands late, and on nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_worker_alone_lost_the_pool_goes_on_at_its_standby() {
    let mut test = Flushing::with_standby(23, "sf", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    let line = Arc::clone(&test.bench.sides[0].line);
    line.stop();
    let stopped = Instant::now();
    test.has_all_it_flushed_on(1, "the loss of the pool").await;
    let after = stopped.elapsed();
    assert!(after > Duration::from_secs(15), "too soon: {after:?}");
    test.writes_on("the loss of the pool", LEG).await;
    assert!(
        !test.bench.fences_of(0).is_empty(),
        "its writes are still on their way"
    );
    line.go_on();
    test.bench.until_let_go(0, &test.machine, &layers).await;
    test.gets_a_standby(0).await;
    test.writes_on("the return of the pool", LEG).await;
    test.down().await;
}

/// Nobody reaches the pool for longer than a standby waits for one that does
/// not: nobody is better off, and the machine goes on where it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_that_nobody_reaches_for_a_while_is_no_reason_to_take_over() {
    let test = Flushing::with_standby(24, "sg", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine).expect("it has one");
    for side in &test.bench.sides {
        side.line.stop();
    }
    tokio::time::sleep(Duration::from_secs(25)).await;
    for side in &test.bench.sides {
        side.line.go_on();
    }
    test.writes_on("the return of the pool", LEG).await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    test.never_started_again("the return of the pool");
    assert_eq!(test.bench.standby_of(&test.machine), Some(first));
    test.down().await;
}

/// What may happen to a worker, or between the two.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    Power(usize, Disk),
    Program(usize),
    /// Its vmms die with it.
    ProgramAndVmms(usize),
    /// They die alone.
    Vmms(usize),
    /// It hears nothing of the other one's machines and standbys.
    Deaf(usize),
    /// It neither hears of the cluster nor is heard.
    CutOff(usize),
    /// Nor of the other worker.
    Alone(usize),
    Move,
    /// People stop it, by force or not, and start it again once all is mended.
    Stop(bool),
    /// They put it to sleep, and wake it once all is mended.
    Sleep,
    /// A point is taken of it.
    Capture,
    /// Nothing is agreed.
    NoControl,
}

impl Fault {
    /// Most of the time one that hits side `on`, where the machine is.
    fn drawn(random: &mut Random, on: usize) -> Self {
        let side = match random.below(3) {
            0 => 1 - on,
            _ => on,
        };
        match random.below(20) {
            0..=2 => Self::Power(side, Disk::Whole),
            3 | 4 => Self::Power(side, Disk::Torn),
            5 | 6 => Self::Program(side),
            7 => Self::Deaf(side),
            8 => Self::CutOff(side),
            9 => Self::Alone(side),
            10 => Self::Move,
            11 => Self::Stop(random.below(2) == 0),
            12 | 13 => Self::Capture,
            14 => Self::ProgramAndVmms(side),
            15 | 16 => Self::Sleep,
            17 | 18 => Self::Vmms(side),
            _ => Self::NoControl,
        }
    }
}

/// What does not work at the moment.
#[derive(Default)]
struct Broken {
    is_off: [bool; 2],
    is_cut_off: [bool; 2],
    is_stopped: bool,
    is_put_to_sleep: bool,
    no_control: bool,
}

impl Flushing {
    /// Lets `fault` happen, unless what it needs is gone already.
    async fn suffers(&mut self, fault: Fault, broken: &mut Broken) -> bool {
        let is_there =
            |side: usize, broken: &Broken| !broken.is_off[side] && !broken.is_cut_off[side];
        match fault {
            Fault::Power(side, own) if is_there(side, broken) => {
                self.bench.cut_power(side, own).await;
                broken.is_off[side] = true;
            }
            Fault::Program(side) if is_there(side, broken) => {
                self.bench.kill_program(side).await;
            }
            Fault::ProgramAndVmms(side) if is_there(side, broken) => {
                self.bench.kill_program_and_vmms(side).await;
            }
            Fault::Vmms(side) if !broken.is_off[side] => self.bench.kill_vmms(side),
            Fault::Deaf(side) => self.bench.deafens(side, true),
            Fault::CutOff(side) | Fault::Alone(side) if is_there(side, broken) => {
                if fault == Fault::Alone(side) {
                    self.bench.deafens(0, true);
                    self.bench.deafens(1, true);
                }
                self.bench.cut_off(side);
                broken.is_cut_off[side] = true;
            }
            Fault::Move if !broken.no_control => {
                let placed = self.bench.placed(&self.machine).expect("placed");
                let to = match placed.on.as_deref() {
                    Some("worker-0") => "worker-1",
                    _ => "worker-0",
                };
                let moves = self.bench.move_to(&self.machine, to).await;
                tracing::info!(?moves, to, "the bench asked for a move");
            }
            Fault::Stop(force) if !broken.no_control => {
                self.is_told_to_stop(force).await;
                broken.is_stopped = true;
            }
            Fault::Sleep if !broken.no_control && !broken.is_stopped => {
                let sleeps = self.is_told_to_sleep().await;
                tracing::info!(?sleeps, "the bench asked for a sleep");
                broken.is_put_to_sleep |= sleeps.is_ok();
            }
            Fault::Capture if !broken.no_control && !broken.is_stopped => {
                self.points += 1;
                let point = format!("pnt-{}-{}", self.machine, self.points);
                let taken = self.is_captured(&point).await;
                tracing::info!(?taken, point, "the bench asked for a point");
            }
            Fault::NoControl if !broken.no_control => {
                self.bench.stop_control().await;
                broken.no_control = true;
            }
            _ => return false,
        }
        true
    }

    /// Everything works again.
    async fn is_mended(&mut self, broken: &mut Broken) {
        for side in 0..2 {
            self.bench.deafens(side, false);
            if std::mem::take(&mut broken.is_cut_off[side]) {
                self.bench.cut_off_no_more(side).await;
            }
            if std::mem::take(&mut broken.is_off[side]) {
                self.bench.power_on(side).await;
            }
        }
        if std::mem::take(&mut broken.no_control) {
            self.bench.start_control_again().await;
        }
        if std::mem::take(&mut broken.is_stopped) {
            broken.is_put_to_sleep = false;
            self.until_stopped().await;
            self.is_started_by_somebody().await;
        }
        if std::mem::take(&mut broken.is_put_to_sleep) {
            self.is_woken().await;
        }
    }

    /// The machine runs and writes, without a word of anybody, and nothing it
    /// was told is safe was lost on the way.
    async fn lives_on(&mut self, step: &str) {
        self.bench
            .until(&format!("{step}: it runs"), |bench| {
                let placed = bench.placed(&self.machine).expect("placed");
                let on = placed.on.as_deref();
                let side = bench.sides.iter().find(|side| on == Some(&side.name));
                placed.phase() == model::Phase::Running
                    && placed.moving.is_none()
                    && placed.arriving.is_none()
                    && side.is_some_and(|side| side.processes.runs(&self.machine).is_some())
            })
            .await;
        self.writes_on(step, 8 * FLUSHES).await;
        let on = self.bench.placed(&self.machine).expect("placed").on;
        let on = usize::from(on.as_deref() == Some("worker-1"));
        self.is_heard_from(on, step).await;
        let starts = self.writing.said.lock().unwrap().stock.clone();
        for (_, lost) in &starts[self.looked..] {
            self.nothing_lost(step, lost);
        }
        self.looked = starts.len();
        let went_on = self.writing.said.lock().unwrap().went_on.clone();
        for (through, wrong) in &went_on[self.went_on..] {
            assert!(
                wrong.is_empty(),
                "{step}: {} places of its disk are not as they were in the cut it went on from at {through} (place, written, held): {:?}",
                wrong.len(),
                &wrong[..wrong.len().min(20)]
            );
        }
        self.went_on = went_on.len();
    }
}

/// One life of a machine with a standby after the other, at random: one to
/// three faults that overlap, and nobody recovers anything. `OUTLIVE_SEED` and
/// `OUTLIVE_ROUNDS` have it live another life, or a longer one.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_with_a_standby_lives_through_whatever_happens_and_nobody_helps() {
    let test = Flushing::with_standby(22, "se", &[0, 1]).await;
    test.lives_at_random(1).await.down().await;
}

impl Flushing {
    /// Lives the life `seed` draws, unless `OUTLIVE_SEED` names another.
    pub(super) async fn lives_at_random(self, seed: u64) -> Self {
        let from_environment = |name: &str, or: u64| {
            std::env::var(name).map_or(or, |set| set.parse().expect("a number"))
        };
        let mut random = Random(from_environment("OUTLIVE_SEED", seed));
        let mut test = self;
        let (mut elsewhere, mut generation) = (0, 1);
        for round in 0..from_environment("OUTLIVE_ROUNDS", 12) {
            let slow = SLOW * u32::try_from(random.below(3)).expect("small") / 2;
            let mut when = format!("round {round}, a write on its way for {slow:?}");
            for side in &test.bench.sides {
                side.line.slow(slow);
            }
            let mut broken = Broken::default();
            let before = test.bench.placed(&test.machine).expect("placed");
            when.push_str(&format!(
                ", on {:?}, its standby stands: {:?}",
                before.on,
                before.standby.as_ref().map(|standby| standby.stands)
            ));
            let on = usize::from(before.on.as_deref() == Some("worker-1"));
            for _ in 0..=random.below(3) {
                let fault = Fault::drawn(&mut random, on);
                if test.suffers(fault, &mut broken).await {
                    when.push_str(&format!(", {fault:?}"));
                }
                let wait = random.below(4) * random.below(500);
                when.push_str(&format!(", {wait} ms"));
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
            // Longer than a standby waits, half of the time.
            let wait = random.below(2) * (1000 + random.below(2000));
            when.push_str(&format!(", {wait} ms more"));
            tokio::time::sleep(Duration::from_millis(wait)).await;
            tracing::info!(when, "the bench mends everything");
            test.is_mended(&mut broken).await;
            test.lives_on(&when).await;
            let after = test.bench.placed(&test.machine).expect("placed");
            if after.on != before.on {
                elsewhere += 1;
            }
            tracing::info!(round, on = ?after.on, elsewhere, "the machine lives");
            if after.standby.is_none() && random.below(4) > 0 {
                let other = usize::from(after.on.as_deref() == Some("worker-0"));
                test.bench.until_safe(&test.machine).await;
                match random.below(4) {
                    0 => test.bench.name_standby(&test.machine, other).await,
                    _ => {
                        let standby = test.bench.gives_a_standby(&test.machine, other).await;
                        assert!(standby.generation > generation, "never the same twice");
                        generation = standby.generation;
                    }
                }
            }
        }
        test.nothing_is_left_behind().await;
        tracing::info!(elsewhere, "how often it was elsewhere after a round");
        test
    }
}
