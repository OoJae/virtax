//! Where what a machine is told waits for the machine's standby, once it is
//! ready.
//!
//! Each gate ([`virtax_pair::Gate`]) is for one thing the program has by a name
//! `N`: a disk open in the storage server, the machine of a monitor. The worker
//! says which machine that is or belongs to, and who stands by for it
//! ([`Word`]). What a gate asks leaves on the thread that brought what waits,
//! so that nothing waits for a thread to wake; [`Gates::turn`] asks again for
//! what is not answered, and says to each standby that this program lives.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::Hash;
use std::net::SocketAddr;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use virtax_pair::silence::{ASKS_AGAIN_AFTER, BEATS_EVERY};
use virtax_pair::{Agreed, Beat, Gate, Key, Message, Pair, Passage, Question, Ticket};

/// How many questions of one gate may be on their way at once. What comes while
/// they are waits for the next answer, or for the time a question is asked
/// again, and all of it goes into one question then: a machine that sends
/// without a pause has a few questions asked for each time a datagram takes
/// there and back, and not one for each thing it sends.
const AT_ONCE: u64 = 4;

/// How a wait at a gate ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Passed {
    /// It may go.
    Goes,
    /// What the gate is for is another machine's by now: nobody will say yes to
    /// it any more.
    GivenUp,
}

/// Called once, with how the wait ended: on whatever thread ends it, and with
/// no lock of a gate held.
pub type Then = Box<dyn FnOnce(Passed) + Send>;

/// What the worker says of the machine that has what a gate is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Word {
    /// The machine: its standbys are counted for it alone. Empty for what no
    /// machine has.
    pub machine: String,
    /// How many standbys the machine was given.
    pub generation: u64,
    pub standby: Option<StandsBy>,
    /// How far the worker's copy of the agreed state was as it said so: an
    /// older word may come after a newer one, and is none any more.
    pub agreed_to: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StandsBy {
    /// The run of its program that may say yes.
    pub run: u64,
    /// Where that program takes questions.
    pub at: SocketAddr,
    /// See [`Agreed::Standby`].
    pub counts: bool,
    /// It has the machine's memory and goes on from its last cut, so what a
    /// disk keeps for that is kept as long as the standby is agreed.
    pub goes_on: bool,
    /// What its datagrams are marked with, the same for all of a cluster.
    pub key: Key,
}

impl Word {
    fn agreed(&self) -> Agreed {
        let generation = self.generation;
        match self.standby {
            None => Agreed::Alone { generation },
            Some(StandsBy { run, counts, .. }) => Agreed::Standby {
                pair: Pair { generation, run },
                counts,
            },
        }
    }
}

/// What leaves for a standby. It may be lost, and does not wait.
pub trait Sends: Send + Sync {
    fn send(&self, to: SocketAddr, datagram: &[u8]);
}

/// A gate has had its standby's first yes, and is shut from there on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stands<N> {
    pub of: N,
    pub machine: String,
    pub pair: Pair,
}

type Tells<N> = Box<dyn Fn(Stands<N>) + Send + Sync>;

/// What every gate needs, and none keeps for itself.
struct Common<N> {
    /// Whether a question here is a sign of life of the worker.
    lives: bool,
    sends: OnceLock<Arc<dyn Sends>>,
    /// As the worker last said it.
    key: Mutex<Key>,
    tells: OnceLock<Tells<N>>,
    turner: Mutex<Turner>,
    turns: Condvar,
}

/// What the thread that asks again ([`Gates::turn`]) does. It is woken only
/// for a question it would come too late for: with many flushes a second it
/// turns every `ASKS_AGAIN_AFTER`, and not for each.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Turner {
    /// It looks at the gates, or is about to.
    #[default]
    Turns,
    /// So, and a question left that it may have looked past.
    TurnsAgainSoon,
    /// It sleeps until then, or until it is woken.
    Sleeps(Option<Instant>),
}

/// One gate, and what waits at it.
pub struct Gated<N> {
    of: N,
    common: Arc<Common<N>>,
    state: Mutex<State>,
}

struct State {
    word: Word,
    gate: Gate,
    /// Drawn for this gate: a yes to another one's question is none to its own.
    asker: u64,
    waiting: VecDeque<(Ticket, Then)>,
    /// When the last question left, and how long after that it is asked again.
    asked: Option<(Instant, Duration)>,
    /// The standby it was said of that it has said yes.
    told: Option<Pair>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A number nobody else has: the operating system's, as a yes to it is worth
/// a write.
fn drawn() -> Result<u64, getrandom::Error> {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes)?;
    Ok(u64::from_ne_bytes(bytes))
}

impl State {
    fn new(asker: u64) -> Self {
        Self {
            word: Word {
                machine: String::new(),
                generation: 0,
                standby: None,
                agreed_to: 0,
            },
            gate: Gate::new(),
            asker,
            waiting: VecDeque::new(),
            asked: None,
            told: None,
        }
    }

    /// The datagram to send now, if the gate has something to ask: at once
    /// what came since it last asked, and what is not answered yet once that
    /// has had its time.
    fn asks(&mut self, lives: bool, now: Instant) -> Option<(SocketAddr, Message)> {
        let to = self.word.standby?.at;
        let is_new = self.asks_new();
        if self.due(now) != Some(Duration::ZERO) {
            return None;
        }
        let question = self.gate.asks()?;
        let again = match self.asked {
            Some((_, before)) if !is_new => (before * 2).min(BEATS_EVERY),
            _ => ASKS_AGAIN_AFTER,
        };
        self.asked = Some((now, again));
        let message = Message::Asks {
            machine: self.word.machine.clone(),
            asker: self.asker,
            question,
            lives,
        };
        Some((to, message))
    }

    /// Whether a question leaves now for what came since the last one.
    fn asks_new(&self) -> bool {
        self.gate.has_new() && self.gate.on_their_way() < AT_ONCE
    }

    /// How long until the last question is asked again, or one that also covers
    /// what came since; none when nothing is to be asked.
    fn due(&self, now: Instant) -> Option<Duration> {
        if self.asks_new() {
            return Some(Duration::ZERO);
        }
        let (at, again) = self.asked.filter(|_| self.gate.is_unanswered())?;
        Some((at + again).saturating_duration_since(now))
    }

    /// What may go by now, in the order it came.
    fn passes(&mut self) -> Vec<Then> {
        let mut go = Vec::new();
        for (ticket, then) in std::mem::take(&mut self.waiting) {
            match self.gate.passes(ticket) {
                Passage::Goes => go.push(then),
                Passage::Waits => self.waiting.push_back((ticket, then)),
                Passage::Again => match self.gate.comes() {
                    None => go.push(then),
                    Some(ticket) => self.waiting.push_back((ticket, then)),
                },
            }
        }
        go
    }
}

impl<N: Clone> Gated<N> {
    /// What `then` is about is ready: calls it once the machine's standby has
    /// said yes to a question from after now, or at once when there is none
    /// that counts. It is dropped uncalled with the gate. What came first is
    /// called first, unless two threads bring something at the same time.
    pub fn comes(&self, then: Then) {
        let asks = {
            let mut state = locked(&self.state);
            let Some(ticket) = state.gate.comes() else {
                drop(state);
                return then(Passed::Goes);
            };
            state.waiting.push_back((ticket, then));
            state.asks(self.common.lives, Instant::now())
        };
        self.common.asks(asks);
    }

    /// What the worker last said of the machine.
    pub fn word(&self) -> Word {
        locked(&self.state).word.clone()
    }

    /// Whether what is ready now may go now. [`Gated::comes`] says the same, and
    /// needs no call back where the answer is yes.
    pub fn is_open(&self) -> bool {
        locked(&self.state).gate.shut_for().is_none()
    }

    /// Takes in what the worker says. What another machine has by now gets
    /// another gate: what waits for the last one is given up. The number of the
    /// new gate, if there is one.
    fn takes(&self, word: Word) -> Result<Option<u64>, getrandom::Error> {
        let (lost, go, asks, asker) = {
            let mut state = locked(&self.state);
            if word.agreed_to < state.word.agreed_to {
                return Ok(None);
            }
            let is_anothers = word.machine != state.word.machine;
            let lost = match is_anothers {
                true => {
                    let new = State::new(drawn()?);
                    std::mem::replace(&mut *state, new).waiting
                }
                false => VecDeque::new(),
            };
            let agreed = word.agreed();
            state.word = word;
            state.gate.agreed(agreed);
            let go = state.passes();
            let asks = state.asks(self.common.lives, Instant::now());
            (lost, go, asks, is_anothers.then_some(state.asker))
        };
        self.common.asks(asks);
        for (_, then) in lost {
            then(Passed::GivenUp);
        }
        for then in go {
            then(Passed::Goes);
        }
        Ok(asker)
    }

    /// The standby said yes to `question`: which one the gate is shut for by
    /// now, the first time it is.
    fn yes(&self, machine: &str, asker: u64, question: Question) -> Option<Stands<N>> {
        let (go, stands, asks) = {
            let mut state = locked(&self.state);
            if state.asker != asker || state.word.machine != machine {
                return None;
            }
            state.gate.yes(question);
            let go = state.passes();
            let asks = state.asks(self.common.lives, Instant::now());
            (go, self.stands_anew(&mut state), asks)
        };
        for then in go {
            then(Passed::Goes);
        }
        self.common.asks(asks);
        stands
    }

    /// The standby the gate is shut for, if that has said yes.
    pub fn stands(&self) -> Option<Stands<N>> {
        let state = locked(&self.state);
        let pair = state.gate.stands()?;
        Some(self.stands_with(&state, pair))
    }

    /// The same, but only the first time.
    fn stands_anew(&self, state: &mut State) -> Option<Stands<N>> {
        let pair = state.gate.stands()?;
        if state.told == Some(pair) {
            return None;
        }
        state.told = Some(pair);
        Some(self.stands_with(state, pair))
    }

    fn stands_with(&self, state: &State, pair: Pair) -> Stands<N> {
        Stands {
            of: self.of.clone(),
            machine: state.word.machine.clone(),
            pair,
        }
    }

    /// How many wait for a yes.
    #[cfg(test)]
    pub fn waiting(&self) -> usize {
        locked(&self.state).waiting.len()
    }
}

impl<N> Common<N> {
    fn new(lives: bool) -> Self {
        Self {
            lives,
            sends: OnceLock::new(),
            key: Mutex::default(),
            tells: OnceLock::new(),
            turner: Mutex::default(),
            turns: Condvar::new(),
        }
    }

    fn send(&self, to: SocketAddr, message: &Message) {
        if let Some(sends) = self.sends.get() {
            let key = *locked(&self.key);
            if let Some(datagram) = key.seals(message) {
                sends.send(to, &datagram);
            }
        }
    }

    /// Sends a question, and sees to it that it is asked again in time.
    fn asks(&self, asks: Option<(SocketAddr, Message)>) {
        let Some((to, message)) = asks else {
            return;
        };
        self.send(to, &message);
        let again_at = Instant::now() + ASKS_AGAIN_AFTER;
        let mut turner = locked(&self.turner);
        match *turner {
            Turner::Sleeps(until) if until.is_none_or(|until| until > again_at) => {
                *turner = Turner::TurnsAgainSoon;
                self.turns.notify_all();
            }
            Turner::Turns => *turner = Turner::TurnsAgainSoon,
            Turner::Sleeps(_) | Turner::TurnsAgainSoon => {}
        }
    }

    fn tell(&self, stands: Option<Stands<N>>) {
        if let (Some(stands), Some(tells)) = (stands, self.tells.get()) {
            tells(stands);
        }
    }
}

/// The gates of all this program has.
pub struct Gates<N> {
    common: Arc<Common<N>>,
    known: Mutex<Known<N>>,
}

struct Known<N> {
    /// The newest word of each name, also of what is about to be opened: it was
    /// looked up before, maybe.
    words: HashMap<N, Word>,
    gates: HashMap<N, Weak<Gated<N>>>,
    askers: HashMap<u64, Weak<Gated<N>>>,
    beats_at: Option<Instant>,
}

impl<N: Clone + Eq + Hash> Gates<N> {
    /// None yet. `lives` is whether a question here is a sign of life of the
    /// worker, as those of its storage server are. A machine's monitor may
    /// outlive both that and the worker's program, and its are none.
    #[must_use]
    pub fn new(lives: bool) -> Self {
        Self {
            common: Arc::new(Common::new(lives)),
            known: Mutex::new(Known {
                words: HashMap::new(),
                gates: HashMap::new(),
                askers: HashMap::new(),
                beats_at: None,
            }),
        }
    }

    /// Where what is asked goes, and who hears that a gate has had its first
    /// yes: said once, before the first gate of a machine with a standby.
    pub fn go_by(&self, sends: Arc<dyn Sends>, tells: impl Fn(Stands<N>) + Send + Sync + 'static) {
        let _ = self.common.sends.set(sends);
        let _ = self.common.tells.set(Box::new(tells));
    }

    /// A gate for `of`, which is opened now, with what was said of its machine
    /// for that.
    ///
    /// # Errors
    ///
    /// When the system gives no number for it.
    pub fn opens(&self, of: &N, word: Option<Word>) -> Result<Arc<Gated<N>>, getrandom::Error> {
        let asker = drawn()?;
        let gated = Arc::new(Gated {
            of: of.clone(),
            common: Arc::clone(&self.common),
            state: Mutex::new(State::new(asker)),
        });
        let since = {
            let mut known = locked(&self.known);
            known.gates.retain(|_, gated| gated.strong_count() > 0);
            known.askers.retain(|_, gated| gated.strong_count() > 0);
            known.gates.insert(of.clone(), Arc::downgrade(&gated));
            known.askers.insert(asker, Arc::downgrade(&gated));
            known.words.get(of).cloned()
        };
        for word in word.into_iter().chain(since) {
            self.is_told(&gated, word)?;
        }
        Ok(gated)
    }

    fn is_told(&self, gated: &Arc<Gated<N>>, word: Word) -> Result<(), getrandom::Error> {
        if let Some(standby) = &word.standby {
            *locked(&self.common.key) = standby.key;
        }
        if let Some(asker) = gated.takes(word)? {
            let mut known = locked(&self.known);
            known.askers.insert(asker, Arc::downgrade(gated));
        }
        Ok(())
    }

    /// The worker says which machine has `of` and who stands by for that one.
    /// The standby its gate is shut for by then, if it had its yes before: the
    /// worker may ask because it does not know.
    ///
    /// # Errors
    ///
    /// When the system gives no number for the gate of another machine.
    pub fn word(&self, of: &N, word: Word) -> Result<Option<Stands<N>>, getrandom::Error> {
        let gated = {
            let mut known = locked(&self.known);
            match known.words.get_mut(of) {
                Some(before) if before.agreed_to > word.agreed_to => {}
                Some(before) => before.clone_from(&word),
                None => drop(known.words.insert(of.clone(), word.clone())),
            }
            known.gates.get(of).and_then(Weak::upgrade)
        };
        let Some(gated) = gated else {
            return Ok(None);
        };
        self.is_told(&gated, word)?;
        Ok(gated.stands())
    }

    /// `of` was closed here: who opens it again asks for its word first, and
    /// that has all that was said before.
    pub fn closed(&self, of: &N) {
        locked(&self.known).words.remove(of);
    }

    /// A datagram came: what is not of this cluster is passed over.
    pub fn hears_datagram(&self, datagram: &[u8]) {
        let key = *locked(&self.common.key);
        if let Some(message) = key.opens(datagram) {
            self.hears(&message);
        }
    }

    /// Somebody answers.
    pub fn hears(&self, message: &Message) {
        let Message::Yes {
            machine,
            asker,
            question,
        } = message
        else {
            return;
        };
        let (gated, is_the_open_one) = {
            let known = locked(&self.known);
            let Some(gated) = known.askers.get(asker).and_then(Weak::upgrade) else {
                return;
            };
            let its = known.gates.get(&gated.of);
            let is_the_open_one = its.is_some_and(|its| its.as_ptr() == Arc::as_ptr(&gated));
            (gated, is_the_open_one)
        };
        let stands = gated.yes(machine, *asker, *question);
        // What was closed may live on for a while: the worker hears of the gate
        // of what is open.
        if is_the_open_one {
            self.common.tell(stands);
        }
    }

    /// Every gate that is shut and has had its standby's yes: for a worker
    /// that has forgotten what it was told.
    pub fn standing(&self) -> Vec<Stands<N>> {
        self.all()
            .iter()
            .filter_map(|gated| gated.stands())
            .collect()
    }

    fn all(&self) -> Vec<Arc<Gated<N>>> {
        let known = locked(&self.known);
        known.gates.values().filter_map(Weak::upgrade).collect()
    }

    /// Asks again what is due, and lets each standby know every `BEATS_EVERY`
    /// that the worker of that name lives, and how, if this program speaks for
    /// it. How long until the next turn is due; none while there is nothing to
    /// say.
    pub fn turn(&self, lives: Option<(&str, Beat)>, now: Instant) -> Option<Duration> {
        *locked(&self.common.turner) = Turner::Turns;
        let mut next: Option<Duration> = None;
        let mut standbys = BTreeMap::new();
        for gated in self.all() {
            let (asks, due) = {
                let mut state = locked(&gated.state);
                let Some(standby) = state.word.standby else {
                    continue;
                };
                standbys.insert(standby.at, ());
                (state.asks(self.common.lives, now), state.due(now))
            };
            if let Some((to, message)) = asks {
                self.common.send(to, &message);
            }
            next = next.into_iter().chain(due).min();
        }
        let Some((node, beat)) = lives.filter(|_| !standbys.is_empty()) else {
            return next;
        };
        let beats_in = {
            let mut known = locked(&self.known);
            let due = known
                .beats_at
                .map_or(Duration::ZERO, |at| at.saturating_duration_since(now));
            if due.is_zero() {
                known.beats_at = Some(now + BEATS_EVERY);
            }
            due
        };
        if beats_in.is_zero() {
            let lives = Message::Lives {
                node: node.to_owned(),
                beat,
            };
            for at in standbys.keys() {
                self.common.send(*at, &lives);
            }
        }
        let beats_in = match beats_in.is_zero() {
            true => BEATS_EVERY,
            false => beats_in,
        };
        Some(next.map_or(beats_in, |next| next.min(beats_in)))
    }

    /// Waits for `long`, or without an end, and less long once a question left
    /// that is to be asked again before.
    pub fn wait(&self, long: Option<Duration>) {
        let mut turner = locked(&self.common.turner);
        let long = match *turner {
            Turner::TurnsAgainSoon => {
                Some(long.map_or(ASKS_AGAIN_AFTER, |long| long.min(ASKS_AGAIN_AFTER)))
            }
            Turner::Turns | Turner::Sleeps(_) => long,
        };
        *turner = Turner::Sleeps(long.map(|long| Instant::now() + long));
        let sleeps = |turner: &mut Turner| matches!(turner, Turner::Sleeps(_));
        match long {
            Some(long) => drop(self.common.turns.wait_timeout_while(turner, long, sleeps)),
            None => drop(self.common.turns.wait_while(turner, sleeps)),
        }
    }

    /// Has who waits turn now, or as soon as it waits.
    pub fn wake(&self) {
        *locked(&self.common.turner) = Turner::TurnsAgainSoon;
        self.common.turns.notify_all();
    }
}

#[cfg(test)]
#[path = "gates_tests.rs"]
mod tests;
