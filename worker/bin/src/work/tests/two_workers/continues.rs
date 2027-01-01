//! A machine at level continue, whose standby goes on with it from its last cut:
//! its memory, its disk and what it knows are as they were at one moment, and
//! nobody ever heard anything of it that came after that.

use std::time::Instant;

use super::power::Disk;
use super::recover::{FLUSHES, Flushing, PACE_CUT_OFF, SLOW};
use super::*;
use crate::work::connected::stand_in;
use crate::work::redirect::flips;

impl Flushing {
    /// The bench at `place` with a machine on worker-0 that is at level continue
    /// and has worker-1 for a standby. Its guest writes only on `sides`.
    async fn continues(place: u8, tag: &str, sides: &[usize]) -> Self {
        let bench = Bench::up(place, None).await;
        for side in &bench.sides {
            side.memories.live();
        }
        let mut test = Self::up_in(bench, tag, true, sides).await;
        test.bench
            .propose(cluster::change::Change::Protect(cluster::Protect {
                machine: test.machine.clone(),
                level: model::Level::Continue as i32,
            }))
            .await;
        test.bench.until_safe(&test.machine).await;
        let visitor = visitor::Visitor::of(&test.machine, &test.bench);
        test.writing.asked.lock().unwrap().told = Some(visitor.told_safe());
        test.visitor = Some(visitor);
        let standby = test.gets_a_standby(1).await;
        assert!(standby.continues.is_some(), "it goes on from cuts");
        test
    }

    /// The machine went on from a cut on side `side`, and its disk was as it was
    /// in that cut.
    async fn went_on_at(&mut self, side: usize, step: &str) {
        let name = &self.bench.sides[side].name;
        self.bench
            .until_on(&self.machine, name, model::Phase::Running)
            .await;
        let looked = self
            .writing
            .until_said("the guest goes on from a cut", |said| {
                said.went_on.get(self.went_on).cloned()
            })
            .await;
        self.went_on += 1;
        let (through, wrong) = looked.unwrap_or_else(|why| self.bench.fail(&why));
        assert_eq!(&through, name, "{step}");
        assert!(
            wrong.is_empty(),
            "{step}: {} places of its disk are not as they were in the cut (place, written, held): {:?}",
            wrong.len(),
            &wrong[..wrong.len().min(20)]
        );
        self.never_started_again(step);
        self.is_heard_from(side, step).await;
        let here = format!("{name}: {} {} here", self.machine, self.address());
        // A worker it ran on before may forget its connections there at any time.
        let points = flips::of(&self.machine);
        let last = points.iter().rfind(|point| point.ends_with(" here"));
        assert_eq!(last, Some(&here), "{step}: its packets");
    }

    fn address(&self) -> std::net::Ipv4Addr {
        let shape = self.bench.placed(&self.machine).expect("placed").shape;
        let mut kinds = shape.expect("its shape").devices.into_iter();
        let net = kinds.find_map(|device| match device.kind? {
            model::device::Kind::Net(net) => net.address?.parse().ok(),
            model::device::Kind::Block(_) => None,
        });
        net.expect("it has a net")
    }

    /// Somebody connects to the machine from `port` through an ingress node.
    fn is_called(&self, side: usize, port: u16) -> virtax_network::PublicFlow {
        let public = virtax_network::PublicFlow {
            flow: virtax_network::Flow {
                machine: self.address(),
                machine_port: 80,
                other: "192.0.2.7".parse().unwrap(),
                other_port: port,
                transport: virtax_network::Transport::Tcp,
            },
            ingress: "10.0.0.9".parse().unwrap(),
            answers: None,
        };
        stand_in::adds(&NodeName(self.bench.sides[side].name.clone()), public);
        public
    }

    /// Whether side `side` knows of the connection.
    fn knows(&self, side: usize, public: &virtax_network::PublicFlow) -> bool {
        let node = NodeName(self.bench.sides[side].name.clone());
        stand_in::at(&node, &[public.flow.machine]).contains(public)
    }
}

/// The power goes while the machine writes and flushes, again and again, and
/// nobody does anything: it goes on at its standby from its last cut. The worker
/// that comes back is the next standby.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_goes_on_from_its_last_cut_as_the_power_of_its_worker_goes() {
    let mut test = Flushing::continues(33, "ca", &[0, 1]).await;
    for (from, own, port) in [
        (0, Disk::Whole, 1001),
        (1, Disk::Torn, 1002),
        (0, Disk::Torn, 1003),
    ] {
        let to = 1 - from;
        // What the machine says after somebody called leaves only once the
        // standby knows of the call.
        let call = test.is_called(from, port);
        test.is_heard_from(from, "the call").await;
        assert!(test.knows(to, &call), "the call from port {port}");
        let layers = test.bench.layers_of(&test.disk);
        test.cut_while_written(from, own).await;
        let cut = Instant::now();
        let step = format!("the power cut of worker-{from}");
        test.went_on_at(to, &step).await;
        let gap = test.visitor.as_ref().map(visitor::Visitor::gap);
        tracing::info!(took = ?cut.elapsed(), ?gap, step, "the machine goes on");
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

/// The server is there again before the cluster has agreed that the standby goes
/// on with the machine, as when the leading control node went down with it. Its
/// worker has nothing of the machine, whose memory is at the standby alone, and
/// leaves it to that one for as long as it takes.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_is_back_early_leaves_its_machine_to_the_standby() {
    let mut test = Flushing::continues(43, "ch", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    let first = test.bench.standby_of(&test.machine).expect("it has one");
    test.bench.sides[1].real.hold_reports_back(true);
    test.cut_while_written(0, Disk::Whole).await;
    test.bench.power_on(0).await;
    test.bench
        .until("worker-0 is back", |bench| bench.sides[0].real.is_current())
        .await;
    // Longer than a standby may be silent that has nothing to go on from.
    let is_back = Instant::now();
    while is_back.elapsed() < Duration::from_secs(4) {
        let placed = test.bench.placed(&test.machine).expect("placed");
        assert_eq!(placed.on.as_deref(), Some("worker-0"));
        let standby = placed.standby.map(|standby| standby.generation);
        assert_eq!(standby, Some(first.generation), "its standby is ended");
        assert!(test.bench.sides[0].processes.runs(&test.machine).is_none());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    test.bench.sides[1].real.hold_reports_back(false);
    let step = "the early return of worker-0";
    test.went_on_at(1, step).await;
    test.writes_on(step, LEG).await;
    test.bench.until_let_go(0, &test.machine, &layers).await;
    test.gets_a_standby(0).await;
    test.down().await;
}

/// The worker is neither off nor heard: its machine runs on there, and the
/// standby has gone on with it. Nothing that one sends leaves from then on.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_is_cut_off_is_not_heard_once_its_machine_went_on_elsewhere() {
    let mut test = Flushing::continues(34, "cb", &[0]).await;
    let layers = test.bench.layers_of(&test.disk);
    test.bench.sides[0].line.slow(SLOW / 10);
    test.bench.until_given_a_place(0, &layers).await;
    test.writing.pace(PACE_CUT_OFF);
    test.bench.cut_off(0);
    test.bench.deafens(1, true);
    test.bench
        .until("the standby takes it over", |bench| {
            let placed = bench.placed(&test.machine).expect("placed");
            placed.on.as_deref() == Some("worker-1")
        })
        .await;
    test.is_heard_from(1, "the take-over").await;
    let heard = |test: &Flushing| test.visitor.as_ref().and_then(|visitor| visitor.last_of(0));
    let last = heard(&test);
    test.bench.deafens(1, false);
    // Longer than its cuts may fail before it asks for the standby's end.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(heard(&test), last, "its machine there answers still");
    test.bench.cut_off_no_more(0).await;
    test.bench
        .until("worker-0 ends its machine", |bench| {
            bench.sides[0].real.is_current()
                && bench.sides[0].processes.runs(&test.machine).is_none()
        })
        .await;
    test.bench.until_let_go(0, &test.machine, &layers).await;
    assert_eq!(heard(&test), last, "nor as it ended");
    test.is_heard_from(1, "the return of worker-0").await;
    test.never_started_again("the return of worker-0");
    test.down().await;
}

/// The standby is told to go on with the machine while its worker is well and
/// hears everybody, as in a rehearsal, and while the machine writes and flushes.
/// That is the take-over a power cut brings, only that the worker sees it: it
/// ends its own machine, is not heard any more, and is the next standby.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_goes_on_at_its_standby_as_that_is_told_to_and_its_worker_is_well() {
    let mut test = Flushing::continues(46, "ck", &[0, 1]).await;
    for (from, port) in [(0, 1001), (1, 1002), (0, 1003), (1, 1004)] {
        let to = 1 - from;
        let step = format!("the word to worker-{to}");
        let call = test.is_called(from, port);
        test.is_heard_from(from, "the call").await;
        assert!(test.knows(to, &call), "the call from port {port}");
        let layers = test.bench.layers_of(&test.disk);
        let written = test.writing.until_written(8 * FLUSHES).await;
        test.bench.ok("the writes before it", written);

        let standby = test.bench.standby_of(&test.machine).expect("it has one");
        let name = NodeName(test.bench.sides[to].name.clone());
        let peer = test.bench.sides[from].real.peer(&name);
        let told = Instant::now();
        let does = peer
            .expect("a way to it")
            .go_on(crate::proto::GoOnRequest {
                machine: test.machine.clone(),
                standby: Some(crate::proto::StandsBy {
                    generation: standby.generation,
                    run: standby.run,
                }),
            })
            .await;
        does.expect("it goes on with the machine");
        test.went_on_at(to, &step).await;
        let gap = test.visitor.as_ref().map(visitor::Visitor::gap);
        tracing::info!(took = ?told.elapsed(), ?gap, step, "the machine goes on");

        let heard = |test: &Flushing| test.visitor.as_ref().and_then(|its| its.last_of(from));
        let last = heard(&test);
        test.bench
            .until(&format!("worker-{from} ends its machine"), |bench| {
                bench.sides[from].processes.runs(&test.machine).is_none()
            })
            .await;
        test.bench.until_let_go(from, &test.machine, &layers).await;
        test.bench.until_safe(&test.machine).await;
        test.writes_on(&step, LEG).await;
        assert_eq!(heard(&test), last, "{step}: its old worker is heard");
        test.never_started_again(&step);
        test.gets_a_standby(from).await;
        test.writes_on("the next standby", 16 * FLUSHES).await;
    }
    test.down().await;
}

/// A program that starts again ends the pair, on either side: that of the
/// standby has nothing of the machine any more, and that of the machine's
/// worker does not know what was written since the last cut. The machine runs on
/// all the while, and gets another standby.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_starts_again_ends_the_standby_and_the_machine_gets_another() {
    let mut test = Flushing::continues(35, "cc", &[0, 1]).await;
    for side in [1, 0] {
        let step = format!("the end of the program of worker-{side}");
        let first = test.bench.standby_of(&test.machine).expect("it has one");
        test.bench.kill_program(side).await;
        test.bench
            .until("that standby ends", |bench| {
                bench
                    .standby_of(&test.machine)
                    .is_none_or(|standby| standby.generation != first.generation)
            })
            .await;
        test.writes_on(&step, 16 * FLUSHES).await;
        let second = test.gets_a_standby(1).await;
        assert!(second.generation > first.generation);
        test.is_heard_from(0, &step).await;
        test.never_started_again(&step);
    }
    // And it is still one that goes on with the machine.
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.went_on_at(1, "the power cut").await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The program of the machine's worker ends and is not started again, and all
/// else there lives: the machine, which nobody cuts any more and so nobody hears,
/// and the storage server, by which its standby hears that the worker lives. The
/// standby goes on with it all the same, and when that program is there again it
/// ends what is left there.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_worker_s_program_stays_away_goes_on_at_its_standby() {
    let mut test = Flushing::continues(42, "cg", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    test.writing.pace(PACE_CUT_OFF);
    let (ends, step) = (Instant::now(), "the program of worker-0 stays away");
    test.bench.ends_program(0).await;
    test.bench
        .until("the standby takes it over", |bench| {
            let placed = bench.placed(&test.machine).expect("placed");
            placed.on.as_deref() == Some("worker-1")
        })
        .await;
    let took = ends.elapsed();
    assert!(took >= virtax_pair::silence::NO_PROGRAM_AFTER, "{took:?}");
    test.is_heard_from(1, step).await;
    let heard = |test: &Flushing| test.visitor.as_ref().and_then(|visitor| visitor.last_of(0));
    let last = heard(&test);
    // Until then the guest of the old one waits there for its flush.
    test.bench.starts_program(0).await;
    test.went_on_at(1, step).await;
    test.writes_on(step, 16 * FLUSHES).await;
    test.bench.until_let_go(0, &test.machine, &layers).await;
    assert_eq!(heard(&test), last, "nothing of the old one was heard");
    test.gets_a_standby(0).await;
    test.down().await;
}

/// The machine's vmm dies and nothing else does: its worker says so to the
/// standby, again if the first words are lost, and that one goes on with the
/// machine. When the standby's program
/// has just started again and has nothing of the machine, that starts where it
/// is, with every write that was flushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_vmm_dies_goes_on_at_its_standby_or_starts_from_its_disks_where_it_is() {
    let mut test = Flushing::continues(36, "cd", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    let lost_calls = &test.bench.holds.lost_calls;
    lost_calls.store(4, std::sync::atomic::Ordering::SeqCst);
    test.bench.kill_vmms(0);
    let died = Instant::now();
    test.went_on_at(1, "its vmm died").await;
    let gap = test.visitor.as_ref().map(visitor::Visitor::gap);
    tracing::info!(took = ?died.elapsed(), ?gap, "the machine goes on, and its worker lives");
    test.writes_on("its vmm died", LEG).await;
    test.bench.until_let_go(0, &test.machine, &layers).await;
    let first = test.gets_a_standby(0).await;

    test.bench.kill_program(0).await;
    test.bench.kill_vmms(1);
    let step = "its vmm died, and its standby had nothing of it";
    test.has_all_it_flushed_on(1, step).await;
    test.writes_on(step, 16 * FLUSHES).await;
    test.is_heard_from(1, step).await;
    let second = test.gets_a_standby(0).await;
    assert!(second.generation > first.generation);
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(1, Disk::Whole).await;
    test.went_on_at(0, "the power cut").await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(1, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The machine begins to run virtual machines of its own, which are in no cut of
/// it: it runs on without a standby and is heard, and says why. Nothing of it is
/// copied meanwhile. Once they have ended it has a standby again that goes on with
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_has_no_standby_while_it_runs_virtual_machines_of_its_own_and_says_so() {
    use crate::waiting::{Source, reason};

    let mut test = Flushing::continues(50, "cn", &[0, 1]).await;
    let machine = MachineId(test.machine.clone());
    assert_eq!(reason(&machine, Source::OwnMachines), None);
    test.bench.sides[0].processes.run_machines_themselves(true);
    test.bench
        .until("its standby is given up", |bench| {
            bench.standby_of(&machine.0).is_none()
        })
        .await;
    test.bench.name_standby(&test.machine, 1).await;
    test.bench
        .until("it says why it has none", |_| {
            reason(&machine, Source::OwnMachines).is_some()
        })
        .await;
    let step = "it runs virtual machines of its own";
    test.writes_on(step, 16 * FLUSHES).await;
    test.is_heard_from(0, step).await;
    test.never_started_again(step);
    let why = reason(&machine, Source::OwnMachines).expect("it runs them still");
    assert!(why.contains("virtual machines of its own"), "{why}");
    let standby = test.bench.standby_of(&test.machine).expect("it is named");
    assert!(!standby.stands, "it has nothing to go on with: {standby:?}");

    test.bench.sides[0].processes.run_machines_themselves(false);
    test.gets_a_standby(1).await;
    assert_eq!(reason(&machine, Source::OwnMachines), None);
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.went_on_at(1, "the power cut").await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The machine's vmm dies, and its standby says that it goes on with the machine
/// and then never does. Its worker leaves it to that one for a while, as all of
/// its memory is there, and for no longer: then it asks for the standby's end, and
/// the machine starts where it was, with every write that was flushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_is_not_left_for_ever_to_a_standby_that_only_says_that_it_goes_on() {
    let mut test = Flushing::continues(47, "co", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine).expect("it has one");
    test.bench.sides[1].real.hold_reports_back(true);
    test.bench.kill_vmms(0);
    let died = Instant::now();
    test.bench
        .until("its worker asks for that standby's end", |bench| {
            let ours = bench.standby_of(&test.machine);
            ours.is_none_or(|standby| standby.generation != first.generation)
        })
        .await;
    let waited = died.elapsed();
    // `HANDED_FOR` of the cuts.
    assert!(
        waited >= Duration::from_secs(10),
        "it was ended after {waited:?}"
    );
    let step = "its standby only said that it goes on";
    test.has_all_it_flushed_on(0, step).await;
    test.writes_on(step, 16 * FLUSHES).await;
    test.is_heard_from(0, step).await;

    // What that one asked for meanwhile names a pair that is no more.
    test.bench.sides[1].real.hold_reports_back(false);
    test.gets_a_standby(1).await;
    let placed = test.bench.placed(&test.machine).expect("placed");
    assert_eq!(placed.on.as_deref(), Some("worker-0"));
    test.is_heard_from(0, "the next standby").await;
    test.down().await;
}

/// Both servers lose their power, and only the machine's own is back. Its worker
/// asks the standby for a while, which may have all of the memory still, and then
/// starts the machine from its disks without it, with every write that was
/// flushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_is_back_alone_waits_for_the_standby_and_then_starts_its_machine() {
    let mut test = Flushing::continues(48, "cp", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine).expect("it has one");
    test.cut_while_written(0, Disk::Torn).await;
    test.bench.cut_power(1, Disk::Whole).await;
    let back = Instant::now();
    test.bench.power_on(0).await;
    test.bench
        .until("its worker asks for that standby's end", |bench| {
            let ours = bench.standby_of(&test.machine);
            ours.is_none_or(|standby| standby.generation != first.generation)
        })
        .await;
    let waited = back.elapsed();
    // `REACHED_WITHIN` of the cuts.
    assert!(
        waited >= Duration::from_secs(15),
        "it was ended after {waited:?}"
    );
    let step = "worker-0 is back alone";
    test.has_all_it_flushed_on(0, step).await;
    test.writes_on(step, 16 * FLUSHES).await;
    test.is_heard_from(0, step).await;
    test.bench.power_on(1).await;
    test.gets_a_standby(1).await;
    test.down().await;
}

/// The machine's vmm and its worker's program die together, and the server lives:
/// the next program finds nothing of the machine, and its standby goes on with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_vmm_and_program_die_together_goes_on_at_its_standby() {
    let mut test = Flushing::continues(44, "cj", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    test.bench.kill_program_and_vmms(0).await;
    let step = "its vmm and its worker's program died together";
    test.went_on_at(1, step).await;
    test.writes_on(step, LEG).await;
    test.bench.until_let_go(0, &test.machine, &layers).await;
    test.gets_a_standby(0).await;
    test.down().await;
}

/// The same, and the program of the standby has just started again and has
/// nothing of the machine: nobody saw that run of the machine end, and its
/// memory is still there. The machine starts from its disks with a memory of its
/// own and none beside it, at the first attempt.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_vmm_and_program_die_together_starts_with_one_memory() {
    let mut test = Flushing::continues(41, "ci", &[0, 1]).await;
    let module = test.bench.sides[0].memories.living().cloned();
    let module = module.expect("it keeps every page");
    test.bench.kill_program(1).await;
    test.bench.kill_program_and_vmms(0).await;
    let step = "its vmm and its worker's program died together";
    test.has_all_it_flushed_on(0, step).await;
    test.is_heard_from(0, step).await;
    assert_eq!(
        module.was_in_the_way(),
        0,
        "a second memory was made for it"
    );
    let regions = module.regions().expect("they can be told").expect("all");
    assert_eq!(regions.len(), 1, "{regions:?}");
    test.writes_on(step, 16 * FLUSHES).await;

    // What its next standby gets is that one.
    test.gets_a_standby(1).await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.went_on_at(1, "the power cut").await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The standby said that it has a cut and could not lay it into the memory it
/// keeps, and then it has to go on: the machine starts there from its disks,
/// which have all that anybody ever heard is on them.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_that_lost_the_memory_starts_the_machine_from_its_disks() {
    let mut test = Flushing::continues(37, "ce", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    let module = test.bench.sides[1].memories.living().cloned();
    let module = module.expect("it keeps every page");
    module.lays_nothing(true);
    test.bench
        .until("a cut is not laid", |_| module.has_failed())
        .await;
    test.bench.cut_power(0, Disk::Whole).await;
    module.lays_nothing(false);
    test.has_all_it_flushed_on(1, "the power cut").await;
    test.is_heard_from(1, "the power cut").await;
    test.bench.until_safe(&test.machine).await;
    test.writes_on("the power cut", LEG).await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.gets_a_standby(0).await;
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(1, Disk::Whole).await;
    test.went_on_at(0, "the next power cut").await;
    test.bench
        .comes_back_without(1, &test.machine, &layers)
        .await;
    test.down().await;
}

/// The worker loses its way to the pool and nothing else. No cut of the machine
/// is whole from then on, and nothing it does is heard. The standby, which
/// reaches the pool, goes on from the last one that was.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_worker_alone_lost_the_pool_goes_on_from_its_last_cut() {
    let mut test = Flushing::continues(39, "cl", &[0, 1]).await;
    let layers = test.bench.layers_of(&test.disk);
    let line = Arc::clone(&test.bench.sides[0].line);
    line.stop();
    let stopped = Instant::now();
    test.went_on_at(1, "the loss of the pool").await;
    let after = stopped.elapsed();
    assert!(after > Duration::from_secs(15), "too soon: {after:?}");
    test.bench.until_safe(&test.machine).await;
    test.writes_on("the loss of the pool", LEG).await;
    line.go_on();
    test.bench.until_let_go(0, &test.machine, &layers).await;
    test.gets_a_standby(0).await;
    test.writes_on("the return of the pool", LEG).await;
    test.down().await;
}

/// Nobody reaches the pool for a while. The machine waits for it, and keeps its
/// standby: without one it would wait as long, and would then have all of its
/// memory sent anew.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_keeps_the_standby_that_has_its_memory_while_nobody_reaches_the_pool() {
    let mut test = Flushing::continues(40, "cm", &[0, 1]).await;
    let first = test.bench.standby_of(&test.machine).expect("it has one");
    for side in &test.bench.sides {
        side.line.stop();
    }
    tokio::time::sleep(Duration::from_secs(15)).await;
    for side in &test.bench.sides {
        side.line.go_on();
    }
    test.writes_on("the return of the pool", LEG).await;
    test.is_heard_from(0, "the return of the pool").await;
    test.never_started_again("the return of the pool");
    assert_eq!(test.bench.standby_of(&test.machine), Some(first));
    // And that one has what it needs.
    let layers = test.bench.layers_of(&test.disk);
    test.cut_while_written(0, Disk::Whole).await;
    test.went_on_at(1, "the power cut").await;
    test.bench
        .comes_back_without(0, &test.machine, &layers)
        .await;
    test.down().await;
}

/// As at level restart: one life after the other, at random. It goes on from a
/// cut or boots, and either way nobody ever heard anything that it does not know
/// of any more. The life it lives unless another is asked for is one in which it
/// goes on from a cut several times: one that only ever boots says nothing of
/// this level.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_memory_is_kept_lives_through_whatever_happens_and_nobody_helps() {
    let test = Flushing::continues(38, "cf", &[0, 1]).await;
    let test = test.lives_at_random(8).await;
    tracing::info!(test.went_on, "how often it went on from a cut");
    let asked_for = |name: &str| std::env::var_os(name).is_some();
    if !asked_for("OUTLIVE_SEED") && !asked_for("OUTLIVE_ROUNDS") {
        assert!(test.went_on > 0, "it went on from a cut at least once");
    }
    test.down().await;
}
