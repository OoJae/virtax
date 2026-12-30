//! What people ask of a machine that has a standby is done as without one, and
//! the standby neither holds it up nor takes a machine over that is to stand
//! still.

use std::time::Instant;

use super::power::Disk;
use super::recover::{FLUSHES, Flushing, SLOW};
use super::*;

/// Longer than a standby waits for a worker that says nothing, and than any
/// control node needs to agree to what it asks then.
const LONGER_THAN_IT_WAITS: Duration = Duration::from_millis(1500);

impl Flushing {
    async fn asks(&self, change: cluster::change::Change) {
        self.bench.propose(change).await;
    }

    pub(super) async fn is_told_to_stop(&self, force: bool) {
        self.asks(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: self.machine.clone(),
            force,
            grace: 0,
        }))
        .await;
    }

    pub(super) async fn is_told_to_start(&self) {
        self.asks(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: self.machine.clone(),
                on: String::new(),
            },
        ))
        .await;
    }

    /// Starts it as somebody does who reads what came of it. The first start after
    /// a stop within a sleep is called off: the machine was to carry on from what
    /// that sleep did not finish.
    pub(super) async fn is_started_by_somebody(&self) {
        self.is_told_to_start().await;
        let is_called_off = async {
            loop {
                let placed = self.bench.placed(&self.machine).expect("placed");
                if placed.wanted() == model::Phase::Stopped {
                    return true;
                }
                if placed.phase() == model::Phase::Running {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let within = Duration::from_secs(5);
        if let Ok(true) = tokio::time::timeout(within, is_called_off).await {
            tracing::info!("the start was called off: the bench asks again");
            self.is_told_to_start().await;
        }
    }

    pub(super) async fn until_stopped(&self) {
        self.bench
            .until("the machine stops", |bench| {
                bench
                    .placed(&self.machine)
                    .is_some_and(|placed| placed.phase() == model::Phase::Stopped)
            })
            .await;
    }

    /// Refused while the machine is on its way somewhere.
    pub(super) async fn is_told_to_sleep(&self) -> Result<(), String> {
        let asked = self
            .bench
            .try_propose(cluster::change::Change::HibernateMachine(
                cluster::HibernateMachine {
                    machine: self.machine.clone(),
                },
            ))
            .await;
        asked.map(drop)
    }

    /// Wakes the machine once it sleeps. One whose worker died before it slept
    /// has lost its memory: it starts from its disk by itself, or is started where
    /// it was said to be stopped.
    pub(super) async fn is_woken(&self) {
        let is_still = |bench: &Bench| {
            let placed = bench.placed(&self.machine).expect("placed");
            placed.wanted() == model::Phase::Running
                || matches!(
                    placed.phase(),
                    model::Phase::Hibernated | model::Phase::Stopped
                )
        };
        self.bench.until("the machine sleeps", is_still).await;
        let placed = self.bench.placed(&self.machine).expect("placed");
        if placed.wanted() == model::Phase::Running {
            tracing::info!(called_off = ?placed.called_off, "its sleep was called off");
            return;
        }
        if placed.phase() == model::Phase::Stopped {
            return self.is_told_to_start().await;
        }
        self.asks(cluster::change::Change::WakeMachine(cluster::WakeMachine {
            machine: self.machine.clone(),
            on: String::new(),
        }))
        .await;
    }

    /// Takes the point `point` of the machine as it runs, with a frozen copy of
    /// each of its disks.
    pub(super) async fn is_captured(&self, point: &str) -> Result<(), String> {
        let placed = self.bench.placed(&self.machine).expect("placed");
        let devices = placed.shape.expect("its shape").devices;
        let disks = devices
            .into_iter()
            .filter_map(|device| match device.kind? {
                model::device::Kind::Block(block) => Some(cluster::CapturedDisk {
                    disk: format!("dsk-{point}-{}", block.name),
                    live: format!("lyr-{point}-{}", block.name),
                    name: block.name,
                }),
                model::device::Kind::Net(_) => None,
            })
            .collect();
        let asked = self
            .bench
            .try_propose(cluster::change::Change::CaptureMachine(
                cluster::CaptureMachine {
                    machine: self.machine.clone(),
                    point: point.into(),
                    made: None,
                    described: None,
                    disks,
                },
            ))
            .await;
        asked.map(drop)
    }

    async fn until_captured(&self, point: &str) {
        self.bench
            .until(&format!("the point {point} is ready"), |bench| {
                bench
                    .agreed()
                    .table::<virtax_cluster::state::Points>()
                    .in_order()
                    .any(|found| found.id == point && found.ready)
            })
            .await;
    }
}

/// The machine is stopped, by force and by its guest, and started again: it
/// stops as fast as any, its standby starts nothing, and it has the next one as
/// it runs again.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_with_a_standby_stops_and_stays_so_until_it_is_started() {
    let mut test = Flushing::with_standby(25, "ta", &[0, 1]).await;
    for force in [true, false] {
        let step = format!("a stop, by force: {force}");
        let asked = Instant::now();
        test.is_told_to_stop(force).await;
        test.until_stopped().await;
        let took = asked.elapsed();
        assert!(took < Duration::from_secs(3), "{step} took {took:?}");
        assert_eq!(test.bench.standby_of(&test.machine), None, "{step}");
        tokio::time::sleep(LONGER_THAN_IT_WAITS).await;
        test.until_stopped().await;
        for side in &test.bench.sides {
            assert_eq!(side.processes.runs(&test.machine), None, "{step}");
        }
        test.is_told_to_start().await;
        test.bench
            .until("it runs again", |bench| {
                bench
                    .placed(&test.machine)
                    .is_some_and(|placed| placed.phase() == model::Phase::Running)
            })
            .await;
        let placed = test.bench.placed(&test.machine).expect("placed");
        let on = usize::from(placed.on.as_deref() == Some("worker-1"));
        test.has_all_it_flushed_on(on, &step).await;
        test.bench.until_safe(&test.machine).await;
        test.gets_a_standby(1 - on).await;
        test.writes_on(&step, 16 * FLUSHES).await;
    }
    test.down().await;
}

/// The machine is put to sleep, also as its standby has just died, and woken: it
/// goes on with its memory, and nobody starts it from its disk meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_with_a_standby_sleeps_until_it_is_woken() {
    let mut test = Flushing::with_standby(30, "td", &[0, 1]).await;
    for standby_dies in [false, true] {
        let step = format!("a sleep, its standby dies: {standby_dies}");
        if standby_dies {
            test.bench.cut_power(1, Disk::Whole).await;
        }
        let asked = Instant::now();
        test.is_told_to_sleep().await.expect("it runs");
        test.bench
            .until(&format!("{step}: it sleeps"), |bench| {
                bench
                    .placed(&test.machine)
                    .is_some_and(|placed| placed.phase() == model::Phase::Hibernated)
            })
            .await;
        let took = asked.elapsed();
        assert!(took < Duration::from_secs(3), "{step} took {took:?}");
        assert_eq!(test.bench.standby_of(&test.machine), None, "{step}");
        if standby_dies {
            test.bench.power_on(1).await;
        }
        tokio::time::sleep(LONGER_THAN_IT_WAITS).await;
        for side in &test.bench.sides {
            assert_eq!(side.processes.runs(&test.machine), None, "{step}");
        }
        test.is_woken().await;
        test.bench
            .until_on(&test.machine, "worker-0", model::Phase::Running)
            .await;
        test.writes_on(&step, 16 * FLUSHES).await;
        test.never_started_again(&step);
        test.bench.until_safe(&test.machine).await;
        test.gets_a_standby(1).await;
        test.writes_on(&step, 16 * FLUSHES).await;
    }
    test.down().await;
}

/// The power goes as the machine goes to sleep, after its memory was taken and
/// before the pool has it. That memory is gone, and so is the sleep: the machine
/// starts from its disks as soon as its worker is back, with every write that
/// was flushed, and nobody has to start it.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_worker_loses_its_power_within_a_sleep_starts_from_its_disks() {
    let mut test = Flushing::with_standby(45, "te", &[0, 1]).await;
    for own in [Disk::Whole, Disk::Torn] {
        let step = format!("a power cut within a sleep, its own disk {own:?}");
        test.bench.sides[0].line.slow(SLOW * 6);
        test.is_told_to_sleep().await.expect("it runs");
        test.bench
            .until(&format!("{step}: its memory is taken"), |bench| {
                bench
                    .agreed()
                    .table::<virtax_cluster::state::Taken>()
                    .in_order()
                    .any(|point| point.taken.is_some() && !point.kept)
            })
            .await;
        test.bench.cut_power(0, own).await;
        test.bench.power_on(0).await;
        test.has_all_it_flushed_on(0, &step).await;
        let placed = test.bench.placed(&test.machine).expect("placed");
        assert_eq!(placed.wanted(), model::Phase::Running, "{step}: {placed:?}");
        test.writes_on(&step, 16 * FLUSHES).await;
        test.bench.until_safe(&test.machine).await;
        test.gets_a_standby(1).await;
    }
    test.down().await;
}

/// Points are taken of the machine while it writes, and another disk is plugged
/// in: its standby stays the one it was, and takes it over with every write
/// that was flushed, over all the layers its disk has by then.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_is_taken_over_with_the_points_taken_of_it_and_the_disks_plugged_in() {
    let mut test = Flushing::with_standby(26, "tb", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine);
    for point in ["pnt-tb-0", "pnt-tb-1"] {
        test.is_captured(point).await.expect("it is taken");
        test.until_captured(point).await;
        test.writes_on(point, 16 * FLUSHES).await;
    }
    assert_eq!(test.bench.standby_of(&test.machine), first, "the same one");

    test.bench.disk("dsk-tb-data", 64 << 20).await;
    test.asks(cluster::change::Change::PlugDevice(cluster::PlugDevice {
        machine: test.machine.clone(),
        device: Some(cluster::NewDevice {
            kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                name: "data".into(),
                disk: "dsk-tb-data".into(),
                mount_at: None,
            })),
        }),
    }))
    .await;
    test.writes_on("the plug", 16 * FLUSHES).await;
    test.bench.until_safe(&test.machine).await;
    if test.bench.standby_of(&test.machine).is_none() {
        test.gets_a_standby(1).await;
    }

    // One more is under way as the power goes.
    let layers = test.bench.layers_of(&test.disk);
    test.is_captured("pnt-tb-2").await.expect("it is taken");
    test.cut_while_written(0, Disk::Torn).await;
    test.has_all_it_flushed_on(1, "the power cut").await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.gets_a_standby(0).await;
    test.writes_on("the next standby", 16 * FLUSHES).await;
    test.down().await;
}

/// The power of both goes at once, or of the standby in the middle of its take
/// over, and nobody recovers anything: the machine starts again on whichever
/// has it, as soon as that one is back, with every write that was flushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_starts_by_itself_after_both_its_workers_lost_their_power() {
    let mut test = Flushing::with_standby(27, "tc", &[0, 1]).await;
    // How long the standby has its power longer than the worker, and which of
    // the two is back first.
    for (longer, first) in [(0, 0), (0, 1), (950, 0), (1050, 1), (1500, 0)] {
        let step = format!("both cuts, the standby's {longer} ms later, {first} back first");
        let placed = test.bench.placed(&test.machine).expect("placed");
        let on = usize::from(placed.on.as_deref() == Some("worker-1"));
        test.cut_while_written(on, Disk::Torn).await;
        tokio::time::sleep(Duration::from_millis(longer)).await;
        test.bench.cut_power(1 - on, Disk::Whole).await;
        let back = [on, 1 - on][first];
        test.bench.power_on(back).await;
        tokio::time::sleep(LONGER_THAN_IT_WAITS).await;
        test.bench.power_on(1 - back).await;
        test.bench
            .until(&format!("{step}: it runs"), |bench| {
                let placed = bench.placed(&test.machine).expect("placed");
                placed.phase() == model::Phase::Running
                    && placed.on.as_ref().is_some_and(|on| {
                        bench.sides.iter().any(|side| {
                            side.name == *on && side.processes.runs(&test.machine).is_some()
                        })
                    })
            })
            .await;
        let placed = test.bench.placed(&test.machine).expect("placed");
        let on = usize::from(placed.on.as_deref() == Some("worker-1"));
        test.bench
            .ok("the writes after it", test.writing.until_written(LEG).await);
        let starts = test.writing.said.lock().unwrap().stock.clone();
        for (_, lost) in &starts[test.looked..] {
            test.nothing_lost(&step, lost);
        }
        test.looked = starts.len();
        test.writes_on(&step, 16 * FLUSHES).await;
        tracing::info!(step, on, "the machine lives");
        test.bench.until_safe(&test.machine).await;
        test.gets_a_standby(1 - on).await;
    }
    test.down().await;
}
