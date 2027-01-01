use virtax_machine::proto as model;

use virtax_pair::Beat;

use super::*;

const RUN: u64 = 77;
const OTHER_RUN: u64 = 88;
const ASKER: u64 = 5;

fn key() -> Key {
    Key::of(Some("a test node key"))
}

fn ms(many: u64) -> Duration {
    Duration::from_millis(many)
}

fn worker(name: &str, at: &str, run: Option<u64>) -> cluster::Member {
    cluster::Member {
        node: Some(cluster::Learner {
            kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                name: name.into(),
                at: at.into(),
            })),
        }),
        run,
        ..Default::default()
    }
}

fn standby(generation: u64, stands: bool) -> cluster::Standby {
    cluster::Standby {
        node: "b".into(),
        run: OTHER_RUN,
        from: "a".into(),
        generation,
        wish: 1,
        stands,
        continues: None,
        lives: Vec::new(),
    }
}

/// Machine `id` on worker a, with a disk `d` and one `e` named after it.
fn machine(id: &str, generation: u64, standby: Option<cluster::Standby>) -> cluster::Placed {
    let disk = |of: &str| model::Device {
        kind: Some(model::device::Kind::Block(model::BlockDevice {
            disk: format!("{of}-{id}"),
            ..Default::default()
        })),
    };
    cluster::Placed {
        id: id.into(),
        on: Some("a".into()),
        phase: model::Phase::Running.into(),
        shape: Some(model::Shape {
            devices: vec![disk("d"), disk("e")],
            ..Default::default()
        }),
        standby,
        generation,
        ..Default::default()
    }
}

/// What the cluster has agreed.
struct Rows {
    members: Vec<cluster::Member>,
    machines: Vec<cluster::Placed>,
    volumes: Vec<cluster::Volume>,
}

impl Rows {
    fn agreed(self) -> Arc<Agreed> {
        let rest = cluster::State {
            rules: virtax_cluster::rules::STANDBY,
            ..Default::default()
        };
        let mut agreed = crate::machines_held::with(rest, self.machines);
        let Ok(()) = agreed.put_many::<Members>(self.members);
        let Ok(()) = agreed.put_many::<Volumes>(self.volumes);
        Arc::new(agreed)
    }
}

/// A cluster of workers a and b, whose programs drew [`RUN`] and
/// [`OTHER_RUN`], with `machines`.
fn state(machines: Vec<cluster::Placed>) -> Rows {
    Rows {
        members: vec![
            worker("a", "10.0.0.1", Some(RUN)),
            worker("b", "10.0.0.2", Some(OTHER_RUN)),
        ],
        machines,
        volumes: Vec::new(),
    }
}

fn reaches(node: &str) -> Option<SocketAddr> {
    let address: IpAddr = node.parse().ok()?;
    Some(SocketAddr::new(address, 7403))
}

fn pair(generation: u64) -> Pair {
    Pair {
        generation,
        run: OTHER_RUN,
    }
}

/// The logic of one worker, its copy and its clock.
struct Seen {
    core: Core,
    copies: u64,
    now: Duration,
}

impl Seen {
    fn new(node: &str, run: u64) -> Self {
        Self {
            core: Core::new(node, key(), run, ASKER),
            copies: 0,
            now: ms(1000),
        }
    }

    /// Worker a, whose storage server takes words about gates.
    fn a(first: Rows) -> Self {
        let mut seen = Self::new("a", RUN);
        seen.core.storage.takes = true;
        seen.has(first);
        seen
    }

    fn b(first: Rows) -> Self {
        let mut seen = Self::new("b", OTHER_RUN);
        seen.has(first);
        seen
    }

    fn has(&mut self, state: Rows) {
        self.copies += 1;
        let copy = (self.copies, state.agreed());
        self.core.takes(copy, self.now);
    }

    fn turn(&mut self) -> Vec<Does> {
        self.core.turn(self.now, &reaches)
    }

    /// Turns every 20 ms until `long` has passed, and what was asked of the
    /// cluster at which of these.
    fn turns_for(&mut self, long: Duration) -> Vec<(Duration, cluster::change::Change)> {
        let since = self.now;
        let mut asked = Vec::new();
        while self.now < since + long {
            self.now += ms(20);
            for does in self.turn() {
                if let Does::AsksFor(change) = does {
                    asked.push((self.now - since, change));
                }
            }
        }
        asked
    }

    fn words(&mut self) -> Vec<(VolumeName, wire::Gate)> {
        let ordered = |does| match does {
            Does::Orders(Order::Gate { volume, word }) => Some((volume, word)),
            _ => None,
        };
        self.turn().into_iter().filter_map(ordered).collect()
    }

    fn says(&mut self) -> Vec<Change> {
        let said = |does| match does {
            Does::Says(change) => Some(change),
            _ => None,
        };
        self.turn().into_iter().filter_map(said).collect()
    }

    /// The standby of `machine` says yes to what this worker itself asks.
    fn hears_yes(&mut self, machine: &str, generation: u64) {
        let yes = Message::Yes {
            machine: machine.into(),
            asker: ASKER,
            question: Question {
                pair: pair(generation),
                number: 1,
            },
        };
        assert_eq!(self.core.hears(yes, self.now), None);
    }

    fn hears_life(&mut self) {
        self.hears_beat(false);
    }

    fn hears_beat(&mut self, no_pool: bool) {
        self.hears(Beat {
            no_pool,
            ..Beat::default()
        });
    }

    fn hears(&mut self, beat: Beat) {
        let lives = Message::Lives {
            node: "a".into(),
            beat,
        };
        assert_eq!(self.core.hears(lives, self.now), None);
    }

    /// Whether this worker says yes for `m`.
    fn says_yes(&mut self, generation: u64) -> bool {
        let question = Question {
            pair: pair(generation),
            number: 9,
        };
        let asks = Message::Asks {
            machine: "m".into(),
            asker: 3,
            question,
            lives: true,
        };
        let answer = self.core.hears(asks, self.now);
        let yes = Message::Yes {
            machine: "m".into(),
            asker: 3,
            question,
        };
        assert!(answer.as_ref().is_none_or(|answer| *answer == yes));
        answer.is_some()
    }

    /// The gate of `disk` is shut and had its yes.
    fn gate_stands(&mut self, disk: &str, machine: &str, generation: u64) {
        self.core
            .storage
            .stand
            .insert(disk.into(), (machine.into(), pair(generation)));
    }

    /// What was said to vmms, each at the path of its machine's name.
    fn told_vmms(&mut self) -> Vec<wire::Gate> {
        let told = |does| match does {
            Does::Tells {
                machine, vmm, word, ..
            } => {
                assert_eq!((vmm.to_str(), &word.machine), (Some(&*machine), &machine));
                Some(word)
            }
            _ => None,
        };
        self.turn().into_iter().filter_map(told).collect()
    }

    /// `machine` runs in a vmm here.
    fn runs(&mut self, machine: &str) {
        let sockets = BTreeMap::from([(machine.into(), machine.into())]);
        self.core.vmms.run_in(&sockets);
    }

    /// `machine` runs here, and nothing it sends leaves without a yes of its
    /// standby.
    fn vmm_waits(&mut self, machine: &str, generation: u64) {
        self.runs(machine);
        let word = self.told_vmms().pop().expect("told");
        self.vmm_answers(machine, &word, Some(generation));
    }

    /// The vmm of `machine` answers `word`: nothing leaves without a yes of the
    /// standby `stands`.
    fn vmm_answers(&mut self, machine: &str, word: &wire::Gate, stands: Option<u64>) {
        let answer = Answer::Stands(stands.map(pair));
        let (vmm, word) = (Path::new(machine), word.clone());
        self.core.vmms.answers(machine, vmm, word, answer, self.now);
    }
}

fn counts(word: &wire::Gate) -> Option<bool> {
    word.standby.as_ref().map(|standby| standby.counts)
}

fn stand_down(machine: &str, generation: u64) -> cluster::change::Change {
    cluster::change::Change::StandDown(cluster::StandDown {
        machine: machine.into(),
        generation,
    })
}

#[test]
fn the_storage_server_is_told_once_who_stands_by_for_each_disk() {
    let mut a = Seen::a(state(vec![machine("m", 0, None)]));
    assert_eq!(a.words(), [], "a machine that never had one has open gates");

    a.has(state(vec![machine("m", 1, Some(standby(1, false)))]));
    let words = a.words();
    let of: Vec<&str> = words.iter().map(|(volume, _)| volume.0.as_str()).collect();
    assert_eq!(of, ["d-m", "e-m"]);
    for (_, word) in &words {
        assert_eq!((word.machine.as_str(), word.generation), ("m", 1));
        assert_eq!(word.agreed_to, 2);
        let by = word.standby.as_ref().expect("it has one");
        assert_eq!((by.run, by.at.as_str()), (OTHER_RUN, "10.0.0.2:7403"));
        assert!(!by.counts, "nothing was said of it yet");
        assert_eq!(by.key, key().to_bytes());
    }
    assert_eq!(a.words(), []);
    a.has(state(vec![machine("m", 1, Some(standby(1, false)))]));
    assert_eq!(a.words(), [], "the same again");

    a.has(state(vec![machine("m", 1, Some(standby(1, true)))]));
    let stands: Vec<_> = a.words().iter().map(|(_, word)| counts(word)).collect();
    assert_eq!(stands, [Some(true), Some(true)]);

    a.has(state(vec![machine("m", 1, None)]));
    let ended: Vec<_> = a.words().iter().map(|(_, word)| counts(word)).collect();
    assert_eq!(ended, [None, None], "its gates are to open");
    assert_eq!(a.words(), []);
}

#[test]
fn what_is_not_known_or_not_taken_is_not_said_to_the_storage_server() {
    let protected = || state(vec![machine("m", 1, Some(standby(1, false)))]);
    let mut a = Seen::new("a", RUN);
    a.has(protected());
    assert_eq!(a.words(), [], "it takes no such word");

    let mut a = Seen::new("a", RUN);
    a.core.storage.takes = true;
    let mut old = protected();
    old.members[0].run = Some(RUN + 1);
    a.has(old);
    assert_eq!(a.words(), [], "that copy is from before this run");
    a.has(protected());
    assert_eq!(a.words().len(), 2);
}

#[test]
fn a_gate_that_is_made_anew_is_told_of_again() {
    let protected = || state(vec![machine("m", 1, Some(standby(1, false)))]);
    let mut a = Seen::a(state(vec![machine("m", 0, None)]));
    a.has(protected());
    assert_eq!(a.words().len(), 2);
    a.vmm_waits("m", 1);
    a.gate_stands("d-m", "m", 1);
    a.gate_stands("e-m", "m", 1);
    a.hears_yes("m", 1);

    // The storage server asks for the record of a disk it opens again.
    let answered = a.core.opens(&"d-m".into(), &reaches).expect("a word");
    assert_eq!(counts(&answered), Some(false));
    assert_eq!(a.says(), [], "one of its disks has no gate that is shut");
    a.gate_stands("d-m", "m", 1);
    assert_eq!(a.says().len(), 1);

    // Another conversation: nothing told and nothing heard is left.
    a.core.talks_anew();
    a.core.storage.takes = true;
    let again: Vec<_> = a.words().iter().map(|(_, word)| counts(word)).collect();
    assert_eq!(
        again,
        [Some(true), Some(true)],
        "the cluster was told that it stands"
    );
}

#[test]
fn a_disk_that_is_elsewhere_or_lost_gets_no_word_and_a_gate_that_is_shut_stays_so() {
    let mut a = Seen::a(state(vec![machine("m", 0, None)]));
    a.has(state(vec![machine("m", 1, Some(standby(1, true)))]));
    assert_eq!(a.words().len(), 2);
    a.gate_stands("d-m", "m", 1);

    let mut taken = machine("m", 1, None);
    taken.on = Some("b".into());
    a.has(state(vec![taken]));
    assert_eq!(a.words(), []);
    assert_eq!(a.core.opens(&"d-m".into(), &reaches), None);

    // Back here, and still to be closed from what the pool has.
    let mut lost = state(vec![machine("m", 1, None)]);
    lost.volumes = vec![cluster::Volume {
        name: "e-m".into(),
        lost: Some(cluster::Lost::default()),
        ..Default::default()
    }];
    a.has(lost);
    assert_eq!(a.words(), []);
    assert_eq!(a.core.opens(&"d-m".into(), &reaches), None);

    a.gate_stands("d-m", "m", 1);
    a.has(state(vec![machine("m", 1, None)]));
    let open: Vec<_> = a
        .words()
        .into_iter()
        .map(|(volume, word)| (volume.0, counts(&word)))
        .collect();
    assert_eq!(open, [(String::from("d-m"), None)], "it is closed: go on");
}

/// Before a copy has this run, and for what the first such copy has, an
/// earlier run may have said that the standby stands.
#[test]
fn a_new_run_shuts_the_gates_for_what_its_last_one_may_have_said() {
    let mut old = state(vec![machine("m", 1, Some(standby(1, false)))]);
    old.members[0].run = Some(RUN + 1);
    let mut a = Seen::new("a", RUN);
    a.core.storage.takes = true;
    a.has(old);
    let first = a.core.opens(&"d-m".into(), &reaches).expect("a word");
    assert_eq!(counts(&first), Some(true));

    a.has(state(vec![machine("m", 2, Some(standby(2, false)))]));
    let known: Vec<_> = a.words().iter().map(|(_, word)| counts(word)).collect();
    assert_eq!(known, [Some(true), Some(true)]);
    a.has(state(vec![machine("m", 3, Some(standby(3, false)))]));
    let newer: Vec<_> = a.words().iter().map(|(_, word)| counts(word)).collect();
    assert_eq!(newer, [Some(false), Some(false)], "only this run saw it");
}

#[test]
fn the_cluster_is_told_that_it_stands_once_every_disk_waits_and_it_was_heard() {
    let protected = |stands| state(vec![machine("m", 1, Some(standby(1, stands)))]);
    let mut a = Seen::a(state(vec![machine("m", 0, None)]));
    a.has(protected(false));
    a.gate_stands("d-m", "m", 1);
    a.hears_yes("m", 1);
    assert_eq!(a.says(), [], "its other disk does not wait");
    a.gate_stands("e-m", "m", 7);
    assert_eq!(a.says(), [], "it waits for another standby");
    a.gate_stands("e-m", "m", 1);
    assert_eq!(a.says(), [], "no vmm of it is known");
    a.runs("m");
    let word = a.told_vmms().pop().expect("told");
    assert_eq!(counts(&word), Some(false));
    assert_eq!(a.says(), [], "its vmm has not answered");
    a.vmm_answers("m", &word, None);
    assert_eq!(a.says(), [], "what it sends still leaves");
    a.now += BEATS_EVERY;
    assert_eq!(a.told_vmms(), std::slice::from_ref(&word));
    a.vmm_answers("m", &word, Some(1));
    let said = Change::Stands {
        machine: "m".into(),
        generation: 1,
    };
    assert_eq!(a.says(), std::slice::from_ref(&said));
    a.now += ms(1000);
    let words = a.told_vmms();
    let counted: Vec<_> = words.iter().map(counts).collect();
    assert_eq!(counted, [Some(true)], "the cluster may count on it by now");
    a.vmm_answers("m", &words[0], Some(1));
    a.now += ms(4000);
    assert_eq!(a.says(), [], "it is on its way");
    a.now += ms(5000);
    assert_eq!(a.says(), [said], "nothing came of it");
    a.has(protected(true));
    a.now += SAID_AGAIN;
    assert_eq!(a.says(), [], "it is agreed");

    // The next one, whose worker this one has not heard.
    a.has(state(vec![machine("m", 2, Some(standby(2, false)))]));
    a.gate_stands("d-m", "m", 2);
    a.gate_stands("e-m", "m", 2);
    a.hears_yes("m", 1);
    let words = a.told_vmms();
    assert_eq!(words.len(), 1);
    a.vmm_answers("m", &words[0], Some(2));
    assert_eq!(a.says(), [], "a yes of the last one is none of this one");
    a.hears_yes("m", 2);
    assert_eq!(a.says().len(), 1);
}

/// It may be on another worker by now, where a standby of its own is asked: one
/// that is shut here stays so until its vmm ends.
#[test]
fn the_vmm_of_a_machine_that_is_elsewhere_hears_nothing_more() {
    let mut a = Seen::a(state(vec![machine("m", 1, Some(standby(1, true)))]));
    a.runs("m");
    let words = a.told_vmms();
    assert_eq!(words.iter().map(counts).collect::<Vec<_>>(), [Some(true)]);
    a.vmm_answers("m", &words[0], Some(1));
    let mut gone = machine("m", 2, None);
    gone.on = Some("b".into());
    a.has(state(vec![gone]));
    a.now += ms(5000);
    assert_eq!(a.told_vmms(), []);
    a.has(state(vec![machine("m", 3, None)]));
    assert_eq!(a.told_vmms().iter().map(counts).collect::<Vec<_>>(), [None]);
}

#[test]
fn a_standby_is_asked_all_the_time() {
    let machines = ["m", "n"].map(|id| machine(id, 1, Some(standby(1, false))));
    let mut a = Seen::a(state(machines.into()));
    let mut asked = Vec::new();
    for _ in 0..50 {
        for does in a.turn() {
            let Does::Sends(to, message) = does else {
                continue;
            };
            assert_eq!(Some(to), reaches("10.0.0.2"));
            let Message::Asks {
                machine,
                asker,
                question,
                lives: true,
            } = message
            else {
                panic!("a question: {message:?}");
            };
            assert_eq!((asker, question.pair), (ASKER, pair(1)));
            asked.push((machine, question.number));
        }
        a.now += ms(10);
    }
    assert_eq!(asked.len(), 50, "for each of both every 20 ms");
    asked.sort();
    asked.dedup();
    assert_eq!(asked.len(), 50, "no question twice");
}

#[test]
fn a_standby_that_is_silent_is_to_end() {
    let protected = || state(vec![machine("m", 1, Some(standby(1, false)))]);
    let mut a = Seen::a(protected());
    let asked = a.turns_for(ms(1700));
    assert_eq!(
        asked,
        [
            (ms(1000), stand_down("m", 1)),
            (ms(1500), stand_down("m", 1))
        ],
        "one that never answered is given longer"
    );

    let mut a = Seen::a(protected());
    for _ in 0..100 {
        assert_eq!(a.turns_for(ms(100)), []);
        a.hears_yes("m", 1);
    }
    let asked = a.turns_for(ms(600));
    assert_eq!(asked, [(ms(300), stand_down("m", 1))]);

    // One that lives and says no yes, or yes for another, is as silent.
    let mut a = Seen::a(protected());
    a.hears_yes("m", 1);
    for _ in 0..3 {
        assert_eq!(a.turns_for(ms(80)), []);
        a.hears_life();
        a.hears_yes("m", 2);
        a.hears_yes("n", 1);
    }
    assert_eq!(a.turns_for(ms(100)), [(ms(60), stand_down("m", 1))]);

    // The next one starts anew.
    a.has(state(vec![machine("m", 2, Some(standby(2, false)))]));
    assert_eq!(a.turns_for(ms(980)), []);
    assert_eq!(a.turns_for(ms(20)), [(ms(20), stand_down("m", 2))]);
}

#[test]
fn a_standby_takes_over_what_waits_for_it_once_the_worker_is_silent_and_says_no_yes_again() {
    let agreed = |stands| {
        state(vec![
            machine("m", 1, Some(standby(1, stands))),
            machine("n", 1, Some(standby(1, false))),
        ])
    };
    let mut b = Seen::b(agreed(false));
    assert!(b.says_yes(1));
    assert!(!b.says_yes(2));
    assert_eq!(b.turns_for(ms(3000)), [], "nothing waits for it yet");
    assert!(b.says_yes(1));

    b.has(agreed(true));
    b.hears_life();
    for _ in 0..30 {
        assert_eq!(b.turns_for(ms(980)), []);
        b.hears_life();
        assert_eq!(b.turns_for(ms(980)), []);
        assert!(b.says_yes(1), "who asks lives as well");
    }
    assert_eq!(b.turns_for(ms(20)), []);
    assert!(!b.says_yes(2), "and who asks for another standby is nobody");
    let asked = b.turns_for(ms(1580));
    let at: Vec<Duration> = asked.iter().map(|(at, _)| *at).collect();
    assert_eq!(at, [ms(980), ms(1480)]);
    for (_, change) in asked {
        let cluster::change::Change::Recover(recover) = change else {
            panic!("a take-over: {change:?}");
        };
        assert_eq!((recover.from.as_str(), recover.on.as_str()), ("a", "b"));
        assert_eq!(
            recover.what,
            Some(cluster::recover::What::Machine("m".into()))
        );
        assert_eq!(recover.attempt, "standby-m-1");
        let over = recover.over.expect("whose place it takes");
        assert_eq!((over.generation, over.run), (1, OTHER_RUN));
    }
    assert!(!b.says_yes(1), "it has begun");

    // The worker is back, and nothing is decided.
    b.hears_life();
    assert!(!b.says_yes(1));
    assert_eq!(b.turns_for(ms(500)).len(), 1, "it cannot go back");
    b.has(agreed(true));
    assert!(!b.says_yes(1));

    // The machine goes on without it, and then with it once more.
    b.has(state(vec![machine("m", 1, None)]));
    b.hears_life();
    assert_eq!(b.turns_for(ms(2000)), []);
    assert!(!b.says_yes(1));
    b.has(state(vec![machine("m", 2, Some(standby(2, true)))]));
    assert!(b.says_yes(2));
    assert!(!b.says_yes(1));
}

#[test]
fn a_standby_goes_on_at_once_with_a_machine_whose_vmm_ended_and_only_with_a_cut_of_it() {
    let agreed = |stands| {
        let its = cluster::Standby {
            continues: Some(model::Shape::default()),
            ..standby(1, stands)
        };
        state(vec![machine("m", 1, Some(its))])
    };
    let its = |generation, run| Pair { generation, run };
    let end = || cluster::LogAt {
        layer: String::from("l"),
        end: 7,
        sequence: 3,
    };
    let holds = |b: &mut Seen| {
        assert!(b.core.witness.holds("m", its(1, OTHER_RUN), 1));
        b.core.cuts.insert(String::from("m"), (vec![end()], b.now));
    };
    let is_handed = |b: &mut Seen, pair| b.core.is_handed(&String::from("m"), pair);

    let mut b = Seen::b(agreed(true));
    assert!(!is_handed(&mut b, its(1, OTHER_RUN)), "it has no cut");
    holds(&mut b);
    assert!(!is_handed(&mut b, its(2, OTHER_RUN)), "another standby");
    assert!(!is_handed(&mut b, its(1, OTHER_RUN + 1)), "another run");
    assert_eq!(b.turns_for(ms(20)), []);
    b.hears_life();
    assert!(is_handed(&mut b, its(1, OTHER_RUN)));
    let asked = b.turns_for(ms(20));
    let [(_, cluster::change::Change::Recover(recover))] = asked.as_slice() else {
        panic!("a take-over, though its worker lives: {asked:?}");
    };
    assert_eq!(recover.at, [end()]);
    assert!(!b.says_yes(1), "it has begun");

    // Its worker knew before this one that the pair stands.
    let mut b = Seen::b(agreed(false));
    holds(&mut b);
    assert!(is_handed(&mut b, its(1, OTHER_RUN)));
    assert_eq!(b.turns_for(ms(20)), [], "nothing waits for it yet");
    assert!(b.says_yes(1));
    b.has(agreed(true));
    let asked = b.turns_for(ms(20));
    assert!(
        matches!(
            asked.as_slice(),
            [(_, cluster::change::Change::Recover(recover))] if recover.at == [end()]
        ),
        "it goes on once it has heard that: {asked:?}"
    );
}

/// One worker has both kinds of machine. The one that goes on where it was does
/// not wait for as long as the one that is started again.
#[test]
fn a_machine_that_goes_on_is_taken_over_sooner_than_one_that_starts_again() {
    let agreed = || {
        let its = cluster::Standby {
            continues: Some(model::Shape::default()),
            ..standby(1, true)
        };
        state(vec![
            machine("m", 1, Some(its)),
            machine("n", 1, Some(standby(1, true))),
        ])
    };
    let mut b = Seen::b(agreed());
    b.hears_life();
    assert!(b.core.witness.holds("m", pair(1), 1));
    b.core.cuts.insert(String::from("m"), (Vec::new(), b.now));
    let taken = takes_over(b.turns_for(ms(1100)));
    let (m, n) = (String::from("m"), String::from("n"));
    assert_eq!(
        taken,
        [(ms(320), m.clone()), (ms(820), m), (ms(1000), n)],
        "asked again where the cluster does not show it"
    );

    let mut a = Seen::a(agreed());
    a.runs("m");
    a.hears_yes("m", 1);
    a.hears_yes("n", 1);
    let ended = a.turns_for(ms(340));
    assert_eq!(
        ended,
        [(ms(160), stand_down("m", 1)), (ms(300), stand_down("n", 1))]
    );
}

#[test]
fn a_worker_that_comes_back_leaves_the_machine_to_the_standby_that_has_its_memory() {
    let agreed = |stands| {
        let its = cluster::Standby {
            continues: Some(model::Shape::default()),
            ..standby(1, stands)
        };
        state(vec![
            machine("m", 1, Some(its)),
            machine("n", 1, Some(standby(1, true))),
        ])
    };
    let ends = |a: &mut Seen, long| {
        let mut ended = BTreeMap::new();
        for (at, change) in a.turns_for(long) {
            if let cluster::change::Change::StandDown(ends) = change {
                ended.entry(ends.machine).or_insert(at);
            }
        }
        ended
    };
    let (m, n) = (String::from("m"), String::from("n"));

    // The server was off: neither runs here, and both standbys are silent, as
    // each is from when it begins to take over. What is in the memory of n is
    // lost anyhow.
    let mut a = Seen::a(agreed(true));
    let ended = ends(&mut a, ms(75_100));
    assert_eq!(
        ended,
        [(m.clone(), ms(75_000)), (n.clone(), ms(1000))].into(),
        "and not for ever"
    );

    // Only the program was: the machine runs, and is mute without a standby.
    let mut a = Seen::a(agreed(true));
    a.runs("m");
    let ended = ends(&mut a, ms(1100));
    assert_eq!(ended, [(m.clone(), ms(1000)), (n.clone(), ms(1000))].into());

    // Its vmm ended, and its standby said that it goes on with it: it has the time
    // for that, though the list of what runs here still has the machine. Whoever
    // asked it may give it up sooner.
    let mut a = Seen::a(agreed(true));
    a.runs("m");
    a.core.left_to.insert((m.clone(), 1));
    let ended = ends(&mut a, ms(5_000));
    assert_eq!(ended, [(n.clone(), ms(1000))].into());
    a.core.given_up.insert((m.clone(), 1));
    assert!(ends(&mut a, ms(100)).contains_key(&m), "it is given up");

    // The cluster does not count on it yet, so it takes nothing over.
    let mut a = Seen::a(agreed(false));
    let ended = ends(&mut a, ms(1100));
    assert_eq!(ended, [(m, ms(1000)), (n, ms(1000))].into());
}

/// The machines that are taken over by what the cluster was asked, and when.
fn takes_over(asked: Vec<(Duration, cluster::change::Change)>) -> Vec<(Duration, String)> {
    let machine = |(at, change)| match change {
        cluster::change::Change::Recover(recover) => match recover.what {
            Some(cluster::recover::What::Machine(id)) => Some((at, id)),
            _ => None,
        },
        _ => None,
    };
    asked.into_iter().filter_map(machine).collect()
}

/// The worker's program is gone, or stuck, and its storage server lives on. Who
/// is cut by nobody any more is mute, and goes on at its standby. The other
/// machine needs that program for nothing while it runs, and stays.
#[test]
fn a_machine_that_nobody_cuts_any_more_goes_on_at_its_standby_though_its_worker_lives() {
    let begin = || {
        let its = cluster::Standby {
            continues: Some(model::Shape::default()),
            ..standby(1, true)
        };
        let mut b = Seen::b(state(vec![
            machine("m", 1, Some(its)),
            machine("n", 1, Some(standby(1, true))),
        ]));
        assert!(b.core.witness.holds("m", pair(1), 1));
        b.core.cuts.insert(String::from("m"), (Vec::new(), b.now));
        b
    };
    // Who is taken over, and when first, while its worker says `beat`.
    let lives = |b: &mut Seen, long: Duration, beat: Beat| {
        let (since, mut taken) = (b.now, BTreeMap::new());
        while b.now < since + long {
            b.hears(beat);
            for (_, id) in takes_over(b.turns_for(ms(20))) {
                taken.entry(id).or_insert(b.now - since);
            }
        }
        taken
    };
    let well = Beat::default();
    let gone = Beat {
        no_program: true,
        ..well
    };
    let m = |at| BTreeMap::from([(String::from("m"), at)]);

    let mut b = begin();
    assert_eq!(lives(&mut b, ms(4_900), gone), BTreeMap::new());
    assert_eq!(
        lives(&mut b, ms(4_900), well),
        BTreeMap::new(),
        "it is back"
    );
    assert_eq!(lives(&mut b, ms(8_000), gone), m(NO_PROGRAM_AFTER));

    let mut b = begin();
    assert_eq!(lives(&mut b, ms(59_000), well), BTreeMap::new());
    b.core.cuts.insert(String::from("m"), (Vec::new(), b.now));
    assert_eq!(
        lives(&mut b, ms(75_000), well),
        m(NO_CUT_AFTER),
        "the program is there, and does not cut it"
    );
}

impl Seen {
    /// A beat and a turn every 20 ms until `long` has passed, with the machine's
    /// worker off the pool, and this one's pools answering at once what `answer`
    /// has them: when this one took over, and how often its pools were asked.
    fn stands_by_an_ailing(
        &mut self,
        long: Duration,
        answer: impl Fn(Duration) -> Option<bool>,
    ) -> (Option<Duration>, usize) {
        let since = self.now;
        let (mut taken, mut asked) = (None, 0);
        while self.now < since + long {
            self.now += ms(20);
            self.hears_beat(true);
            for does in self.turn() {
                match does {
                    Does::AsksFor(_) => taken = taken.or(Some(self.now - since)),
                    Does::Orders(Order::Reach(number)) => {
                        asked += 1;
                        if let Some(reached) = answer(self.now - since) {
                            self.core.pools_answer(number, reached, self.now);
                        }
                    }
                    _ => {}
                }
            }
        }
        (taken, asked)
    }
}

#[test]
fn a_worker_that_does_not_reach_the_pool_is_replaced_by_one_that_does() {
    let agreed = || state(vec![machine("m", 1, Some(standby(1, true)))]);
    let begin = || {
        let mut b = Seen::b(agreed());
        b.core.storage.takes = true;
        b.hears_life();
        b
    };
    let (taken, asked) = begin().stands_by_an_ailing(ms(12_000), |_| Some(true));
    assert_eq!(taken, Some(ms(10_020)), "both for ten seconds");
    assert_eq!(asked, 12, "once a second");

    let (taken, _) = begin().stands_by_an_ailing(ms(60_000), |_| Some(false));
    assert_eq!(taken, None, "it is no better off");
    let (taken, asked) = begin().stands_by_an_ailing(ms(60_000), |_| None);
    assert_eq!((taken, asked), (None, 1), "nor when nothing answers");

    // All are off the pool, and back at about the same time.
    let back = |at: Duration| Some(at > ms(30_000));
    let mut b = begin();
    assert_eq!(b.stands_by_an_ailing(ms(39_000), back).0, None);
    b.hears_beat(false);
    assert_eq!(b.turns_for(ms(20)), []);
    assert!(b.says_yes(1));
    let (taken, _) = b.stands_by_an_ailing(ms(12_000), |_| Some(true));
    assert_eq!(taken, Some(ms(10_020)), "from the start once more");
    assert!(!b.says_yes(1));

    // Its own storage server starts again meanwhile, with a question on its
    // way.
    let mut b = begin();
    assert_eq!(b.stands_by_an_ailing(ms(9_000), |_| None).0, None);
    b.core.talks_anew();
    b.core.storage.takes = true;
    let (taken, _) = b.stands_by_an_ailing(ms(12_000), |_| Some(true));
    assert_eq!(taken, Some(ms(10_020)));
}

/// The storage server of the worker is gone for good, and with it every disk
/// there. The machines ask on, so that the worker is not silent.
#[test]
fn a_worker_whose_storage_server_is_gone_is_replaced_by_one_that_reaches_the_pool() {
    let agreed = || state(vec![machine("m", 1, Some(standby(1, true)))]);
    // A question of the machine every 20 ms until `long` has passed, with this
    // one's pools within reach or not, and when this one took over.
    let asked_on = |b: &mut Seen, long: Duration, reaches: bool| {
        let (since, mut taken) = (b.now, None);
        while b.now < since + long {
            b.now += ms(20);
            b.says_yes(1);
            for does in b.turn() {
                match does {
                    Does::AsksFor(_) => taken = taken.or(Some(b.now - since)),
                    Does::Orders(Order::Reach(number)) => {
                        b.core.pools_answer(number, reaches, b.now);
                    }
                    _ => {}
                }
            }
        }
        taken
    };
    let begin = || {
        let mut b = Seen::b(agreed());
        b.core.storage.takes = true;
        b
    };
    let long = ms(60_000);

    let mut b = begin();
    b.hears_life();
    let after = NO_BEAT_FOR + AILS_AFTER;
    let taken = asked_on(&mut b, long, true).expect("nobody else can help it");
    assert!((after..after + ms(100)).contains(&taken), "{taken:?}");

    let mut b = begin();
    b.hears_life();
    assert_eq!(asked_on(&mut b, long, false), None, "it is no better off");

    let mut b = begin();
    assert_eq!(
        asked_on(&mut b, long, true),
        None,
        "nothing ever came from there, and what that means is not known"
    );

    // It was only started again, more than once.
    let mut b = begin();
    for _ in 0..3 {
        b.hears_life();
        assert_eq!(asked_on(&mut b, NO_BEAT_FOR + ms(5_000), true), None);
    }

    // It has a gate for this worker no more, and so nothing to say to it, until
    // the machine has a standby here again.
    let mut b = begin();
    b.hears_life();
    b.has(state(vec![machine("m", 1, None)]));
    b.now += ms(1_000);
    b.turn();
    b.has(state(vec![machine("m", 1, Some(standby(1, false)))]));
    b.has(agreed());
    assert_eq!(asked_on(&mut b, long, true), None);
}

/// Its memory is on its way to the pool, and then it is nowhere. A standby that
/// took it over within that would find it wanted asleep with nothing to wake.
#[test]
fn a_machine_that_goes_to_sleep_has_no_standby_from_then_on() {
    let mut asleep = machine("m", 1, Some(standby(1, true)));
    asleep.set_wanted(model::Phase::Hibernated);
    let mut a = Seen::a(state(vec![asleep, machine("n", 1, Some(standby(1, true)))]));
    a.hears_yes("m", 1);
    a.hears_yes("n", 1);
    assert_eq!(a.turns_for(ms(20)), [(ms(20), stand_down("m", 1))]);
}

/// Another run of the program stood by, and this one knows nothing of what it
/// promised.
#[test]
fn a_new_run_is_no_standby_of_the_machines_of_its_last_one() {
    let mut b = Seen::new("b", OTHER_RUN + 1);
    b.has(state(vec![machine("m", 1, Some(standby(1, true)))]));
    assert!(!b.says_yes(1));
    assert_eq!(b.turns_for(ms(3000)), []);
    assert!(!b.core.is_busy());
}

#[test]
fn a_worker_that_was_held_up_itself_judges_nobody_by_it() {
    let agreed = || state(vec![machine("m", 1, Some(standby(1, true)))]);
    let mut b = Seen::b(agreed());
    b.hears_life();
    assert_eq!(b.turns_for(ms(500)), []);
    b.now += ms(40_000);
    assert_eq!(b.turns_for(ms(980)), []);
    let mut a = Seen::a(agreed());
    a.hears_yes("m", 1);
    assert_eq!(a.turns_for(ms(200)), []);
    a.now += ms(40_000);
    assert_eq!(a.turns_for(ms(280)), []);
}

#[test]
fn a_worker_whose_name_is_not_looked_up_yet_is_named_all_the_same() {
    let mut named = state(vec![machine("m", 1, Some(standby(1, false)))]);
    named.members[1] = worker("b", "b.example", Some(OTHER_RUN));
    let mut a = Seen::a(named);
    let words = a.words();
    assert_eq!(words.len(), 2);
    let at = &words[0].1.standby.as_ref().expect("it has one").at;
    assert_eq!(at, "0.0.0.0:0", "the gate knows whom to wait for");
    let knows = |node: &str| (node == "b.example").then(|| reaches("10.0.0.9")).flatten();
    let does = a.core.turn(a.now + ms(20), &knows);
    let ordered = does.iter().filter(|does| matches!(does, Does::Orders(_)));
    assert_eq!(ordered.count(), 2, "and is told where it is: {does:?}");
}

/// Real sockets: a standby answers who asks, and takes nothing else for a
/// question.
#[test]
fn a_question_that_comes_by_the_network_is_answered_there() {
    let agreed = state(vec![machine("m", 1, Some(standby(1, false)))]).agreed();
    let standbys = Standbys {
        run: OTHER_RUN,
        began: Instant::now(),
        copy: Box::new(move || (1, Arc::clone(&agreed))),
        core: Mutex::new(Core::new("b", key(), OTHER_RUN, 1)),
        orders: Mutex::default(),
        sockets: Mutex::default(),
        left_behind: Mutex::default(),
        woken: tokio::sync::Notify::new(),
        names: Arc::default(),
        key: key(),
    };
    standbys.looks(&mut lock(&standbys.core));
    let voice = Voice::at((Ipv4Addr::LOCALHOST, 0).into()).expect("a socket");
    let at = voice.socket.local_addr().expect("its address");
    let is_over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| voice.hears(&standbys, &is_over));
        let asks = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        asks.set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set");
        let question = |generation| Message::Asks {
            machine: "m".into(),
            asker: 4,
            question: Question {
                pair: pair(generation),
                number: generation,
            },
            lives: true,
        };
        for sent in [
            b"nonsense".to_vec(),
            vec![0; 2000],
            key().seals(&question(2)).expect("short"),
            question(1).to_bytes().expect("short"),
            key().seals(&question(1)).expect("short"),
        ] {
            asks.send_to(&sent, at).expect("sent");
        }
        let mut bytes = [0; 2000];
        let (long, from) = asks.recv_from(&mut bytes).expect("an answer");
        assert_eq!(from, at);
        assert_eq!(
            key().opens(&bytes[..long]),
            Some(Message::Yes {
                machine: "m".into(),
                asker: 4,
                question: Question {
                    pair: pair(1),
                    number: 1,
                },
            })
        );
        asks.set_read_timeout(Some(ms(50))).expect("set");
        assert!(asks.recv_from(&mut bytes).is_err(), "one answer");
        is_over.store(true, Ordering::SeqCst);
    });
}
