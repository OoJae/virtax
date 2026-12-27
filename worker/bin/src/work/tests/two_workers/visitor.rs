//! Whoever hears what a bench machine sends, from outside of both workers.
//!
//! At every moment each vmm that runs the machine sends something, wherever the
//! cluster has the machine by then, through the outlet a real vmm has. A worker
//! that is cut off is not gone: its vmm sends on, and only the outlet keeps
//! that from the world. So once the machine runs elsewhere, nothing may be
//! heard that was sent after its start there.
//!
//! What it sends is how many times it has sent something. A machine that goes
//! on elsewhere from a state of its own counts on from there: when that state is
//! older than something that was heard, whoever heard it knows more than the
//! machine.

use super::*;

/// How often the machine sends something.
const EVERY: Duration = Duration::from_millis(1);

/// The vmm of a machine: its worker's place in the bench, and its socket.
type Vmm = (usize, PathBuf);

#[derive(Default)]
struct Heard {
    /// Since when each vmm ran the machine, and how often it had sent something
    /// by then.
    began: BTreeMap<Vmm, (Instant, u64)>,
    /// What left, and when it was ready to.
    left: Vec<Left>,
    /// What the last one that was heard knew to be safe on its disk.
    told: Told,
    /// Memories that were not as the machine had left them when it went on.
    wrong: Vec<String>,
}

#[derive(Clone)]
struct Left {
    vmm: Vmm,
    ready: Instant,
    left: Instant,
    sent: u64,
}

pub(super) struct Visitor {
    heard: Arc<Mutex<Heard>>,
    is_over: Arc<std::sync::atomic::AtomicBool>,
    hearing: Option<std::thread::JoinHandle<()>>,
}

impl FakeProcesses {
    /// Has each of its vmms that runs `machine` now send something, and what
    /// comes of it told to `heard`.
    fn sends(&self, side: usize, machine: &str, memories: &Memories, heard: &Arc<Mutex<Heard>>) {
        // Held for as long as this takes: a vmm that is ended, or pauses its
        // machine, sends nothing after that.
        for (at, (_, vmm)) in &*self.running.lock().unwrap() {
            let mut held = vmm.0.lock().unwrap();
            let runs = held.holding.as_ref().is_some_and(|(holding, phase)| {
                holding.id == machine && *phase == i32::from(machine::Phase::Running)
            });
            let runs = runs && held.standing == living::Standing::Runs;
            let Some(began) = held.began.filter(|_| runs) else {
                continue;
            };
            let vmm = (side, at.clone());
            let memory = memory_name(&machine.into());
            {
                let mut heard = heard.lock().unwrap();
                let is_new = !heard.began.contains_key(&vmm);
                let since = held.came.sent;
                heard.began.insert(vmm.clone(), (began, since));
                if let Some(module) = memories.living().filter(|_| is_new && since > 0) {
                    let wrong = held.life.misses(module, &memory);
                    if !wrong.is_empty() {
                        heard.wrong.push(format!(
                            "{vmm:?} goes on after {since} from {} pages that are not as they were (page, from when it was, from when it is): {:?}",
                            wrong.len(),
                            &wrong[..wrong.len().min(8)]
                        ));
                    }
                }
            }
            match memories.living() {
                Some(module) => held.life.sends(module, &memory),
                None => held.life.sent += 1,
            }
            let (sent, flushed) = (held.life.sent, Arc::clone(&held.life.flushed));
            let (heard, ready) = (Arc::clone(heard), Instant::now());
            held.outlet().comes(move || {
                let mut heard = heard.lock().unwrap();
                let left = Instant::now();
                heard.left.push(Left {
                    vmm,
                    ready,
                    left,
                    sent,
                });
                *heard.told.lock().unwrap() = flushed;
            });
        }
    }
}

impl Visitor {
    pub(super) fn of(machine: &str, bench: &Bench) -> Self {
        let processes: Vec<_> = bench
            .sides
            .iter()
            .map(|side| (Arc::clone(&side.processes), side.memories.clone()))
            .collect();
        let (heard, is_over) = (Arc::<Mutex<Heard>>::default(), Arc::default());
        let hearing = {
            let (heard, is_over) = (Arc::clone(&heard), Arc::clone(&is_over));
            let machine = machine.to_owned();
            std::thread::spawn(move || {
                let is_over: &std::sync::atomic::AtomicBool = &is_over;
                while !is_over.load(std::sync::atomic::Ordering::SeqCst) {
                    for (side, (processes, memories)) in processes.iter().enumerate() {
                        processes.sends(side, &machine, memories, &heard);
                    }
                    std::thread::sleep(EVERY);
                }
            })
        };
        Self {
            heard,
            is_over,
            hearing: Some(hearing),
        }
    }

    /// Nothing was heard that a vmm of the machine sent after a later one ran
    /// it.
    pub(super) fn heard_no_two(&self, step: &str) {
        let heard = self.heard.lock().unwrap();
        let mut late = Vec::new();
        for one in &heard.left {
            let (began, _) = heard.began[&one.vmm];
            for (other, (since, _)) in &heard.began {
                if *since > began && one.ready > *since {
                    late.push((one, other, one.ready - *since));
                }
            }
        }
        if let Some((one, other, after)) = late.first() {
            panic!(
                "{step}: {} answers of a machine that ran elsewhere already, the first from {:?} {after:?} after {other:?} ran it",
                late.len(),
                one.vmm
            );
        }
    }

    /// Nobody heard anything that the machine did not know of any more when it
    /// went on elsewhere, and it had its memory as it was then. Of one that
    /// booted since, nothing is asked: it began anew.
    pub(super) fn heard_no_step_back(&self, step: &str) {
        let heard = self.heard.lock().unwrap();
        assert!(heard.wrong.is_empty(), "{step}: {:?}", heard.wrong);
        let mut heard_of = BTreeMap::<&Vmm, u64>::new();
        for one in &heard.left {
            let most = heard_of.entry(&one.vmm).or_default();
            assert!(one.sent > *most, "{step}: {} after {most}", one.sent);
            *most = one.sent;
        }
        let mut vmms: Vec<_> = heard.began.iter().collect();
        vmms.sort_by_key(|(_, (began, _))| *began);
        let mut last: Option<(&Vmm, u64)> = None;
        for (vmm, (_, since)) in vmms {
            if *since == 0 {
                last = None;
            }
            if let Some((before, most)) = last.filter(|(_, most)| since < most) {
                panic!(
                    "{step}: {before:?} was heard to say {most}, and {vmm:?} went on from {since}"
                );
            }
            if let Some(most) = heard_of.get(vmm) {
                last = Some((vmm, *most));
            }
        }
    }

    /// What of its disk somebody was told is safe, as that goes on.
    pub(super) fn told_safe(&self) -> Told {
        Arc::clone(&self.heard.lock().unwrap().told)
    }

    /// Until something is heard that a vmm of side `side` sent from now on.
    pub(super) async fn hears_from(&self, side: usize, bench: &Bench) {
        let since = Instant::now();
        bench
            .until(&format!("worker-{side} is heard"), |_| {
                let heard = self.heard.lock().unwrap();
                heard
                    .left
                    .iter()
                    .rev()
                    .any(|one| one.vmm.0 == side && one.ready > since)
            })
            .await;
    }

    /// How long nothing was heard before the last vmm that was heard first was.
    pub(super) fn gap(&self) -> Duration {
        let heard = self.heard.lock().unwrap();
        let last = heard.left.last().expect("something was heard");
        let first = heard.left.iter().filter(|one| one.vmm == last.vmm);
        let first = first.map(|one| one.left).min().expect("it was heard");
        let before = heard.left.iter().filter(|one| one.vmm != last.vmm);
        let before = before.map(|one| one.left).max().expect("another was");
        first.saturating_duration_since(before)
    }

    /// The last thing heard from side `side`.
    pub(super) fn last_of(&self, side: usize) -> Option<Instant> {
        let heard = self.heard.lock().unwrap();
        let of_it = heard.left.iter().filter(|one| one.vmm.0 == side);
        of_it.map(|one| one.left).max()
    }
}

impl Drop for Visitor {
    fn drop(&mut self) {
        self.is_over
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(hearing) = self.hearing.take() {
            let _ = hearing.join();
        }
    }
}
