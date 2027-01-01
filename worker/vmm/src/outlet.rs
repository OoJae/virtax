//! Where all that a machine sends waits for the machine's standby.
//!
//! A machine at level restart has a standby: a second worker that starts it
//! from the pool when this one is gone. This one may be cut off and not gone.
//! Then the machine still runs here, and whoever still reaches it would get
//! answers from what the machine on the other worker no longer knows of. So
//! nothing the machine sends leaves without a yes of the standby that was asked
//! for once it was ready, and the standby says yes no more once it has begun to
//! take the machine over ([`virtax_pair`]).
//!
//! The worker's program says who stands by ([`Outlet::hears`]). The vmm asks by
//! itself, as the storage server does for the machine's flushes, so that a
//! worker whose program starts again holds nothing up. A machine without a
//! standby has an outlet that is open, and its frames leave as if there were
//! none.
//!
//! What waits: the frames of the machine's nets, what it sends to the worker
//! (a command's output, an answer of its init), and what it writes to its
//! console.
//!
//! At level continue the standby goes on from the last cut it has whole: the
//! machine's memory, its state and its disks as they were at one moment. What
//! the machine sent before that moment is known there too, and what it sent
//! after it is not. So what is ready waits for the next cut and for the word
//! that the standby has that one ([`Outlet::cut`], [`Outlet::is_held`]), and
//! nobody is asked.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;
use virtax_asks::{Asking, Gated, Gates, Passed, Word};
use virtax_pair::Pair;

/// The machine's one outlet: a vmm has one machine at most.
pub struct Outlet {
    gates: Arc<Gates<()>>,
    gated: Arc<Gated<()>>,
    /// Whether the machine has a standby, so that each net's frames are to come
    /// here before they leave.
    is_used: AtomicBool,
    heard: Mutex<Heard>,
    /// Only while the machine's standby goes on from cuts: the gate above is
    /// open then.
    cuts: Mutex<Option<Cuts>>,
    /// Said each time something begins to wait for a cut.
    comes: Notify,
}

/// What waits for a standby that goes on from cuts.
struct Cuts {
    pair: Pair,
    /// The number of the last cut that was begun. What is ready now is in the
    /// next one at the latest.
    begun: u64,
    /// The newest one that the standby has.
    held: u64,
    /// From the first cut on.
    is_shut: bool,
    /// Each with the number of the cut that has it, in the order it came.
    waiting: VecDeque<(u64, Box<dyn FnOnce() + Send>)>,
}

impl Cuts {
    fn new(pair: Pair, is_shut: bool) -> Self {
        Self {
            pair,
            begun: 0,
            held: 0,
            is_shut,
            waiting: VecDeque::new(),
        }
    }

    /// Whether what is ready has to wait. With the feature `leaks` it never
    /// does, and all else goes its way: a client then knows of answers that the
    /// standby's last cut has not got, and whoever judges a power cut has to
    /// find that.
    fn holds(&self) -> bool {
        self.is_shut && !cfg!(feature = "leaks")
    }
}

#[derive(Default)]
struct Heard {
    /// How far the worker's copy of the agreed state went with its last word.
    agreed_to: u64,
    /// Asks the standbys: begun with the first one the machine has.
    asking: Option<Asking<()>>,
}

#[derive(Debug, thiserror::Error)]
pub enum Unheard {
    #[error("the machine's standby cannot be asked: {0}")]
    Asking(#[from] io::Error),
    #[error("the operating system gives no random number: {0}")]
    NoNumber(#[from] virtax_asks::NoNumber),
    #[error("what the machine sends cannot be held for its standby: {0:#}")]
    Unheld(anyhow::Error),
}

/// Why a cut has no number here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NoCut {
    #[error("the machine has no such standby that goes on from cuts")]
    NoStandby,
    #[error("the machine was cut as number {0} before")]
    Before(u64),
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Outlet {
    /// One that is open, for a machine nothing was said of yet.
    ///
    /// # Panics
    ///
    /// When the operating system gives no random number, which it does from its
    /// start on.
    #[must_use]
    pub fn new() -> Arc<Self> {
        if cfg!(feature = "leaks") {
            tracing::error!(
                "this vmm is the control of a proof: at level continue it holds nothing back of what its machine sends, and a power cut takes back what clients were told"
            );
        }
        // A vmm may outlive its worker's program and its storage server, and
        // the machine's disks need both: its questions are no sign of life.
        let gates = Arc::new(Gates::new(false));
        let gated = gates.opens(&(), None);
        Arc::new(Self {
            gates,
            gated: gated.expect("the operating system gives a random number"),
            is_used: AtomicBool::new(false),
            heard: Mutex::default(),
            cuts: Mutex::default(),
            comes: Notify::new(),
        })
    }

    /// Whether the frames of the machine's nets are to come here. A net looks
    /// as it starts, and again each time [`Outlet::hears`] says so.
    pub fn is_used(&self) -> bool {
        self.is_used.load(Ordering::SeqCst)
    }

    /// Whether what is ready now may leave now.
    pub fn is_open(&self) -> bool {
        let waits_for_cuts = locked(&self.cuts).as_ref().is_some_and(Cuts::holds);
        !waits_for_cuts && self.gated.is_open()
    }

    /// Something of the machine is ready to leave: `leaves` is called once it
    /// may, at once on this thread or later on another one. Late, or never,
    /// when the machine's standby does not answer: with no lock held, and by
    /// whoever may be waited for by it.
    pub fn comes(self: &Arc<Self>, leaves: impl FnOnce() + Send + 'static) {
        {
            let mut cuts = locked(&self.cuts);
            if let Some(cuts) = cuts.as_mut().filter(|cuts| cuts.holds()) {
                let number = cuts.begun + 1;
                cuts.waiting.push_back((number, Box::new(leaves)));
                self.comes.notify_waiters();
                return;
            }
        }
        let outlet = Arc::clone(self);
        self.gated.comes(Box::new(move |passed| match passed {
            Passed::Goes => leaves(),
            // The machine is known by another name since: it is the same one.
            Passed::GivenUp => outlet.comes(leaves),
        }));
    }

    /// Waits until what is ready now may leave.
    pub async fn passes(self: &Arc<Self>) {
        let (sender, may) = tokio::sync::oneshot::channel();
        self.comes(move || {
            let _ = sender.send(());
        });
        // It is not dropped unsent: the outlet is still there.
        let _ = may.await;
    }

    /// Waits until something is ready that is in no cut yet, so that the sooner
    /// the next one is begun, the sooner it leaves. For ever, when nothing comes
    /// or this standby does not go on from cuts.
    pub async fn waits(&self, pair: Pair) {
        loop {
            let comes = self.comes.notified();
            tokio::pin!(comes);
            // From here on none is missed.
            comes.as_mut().enable();
            let waits = locked(&self.cuts).as_ref().is_some_and(|cuts| {
                let last = cuts.waiting.back();
                cuts.pair == pair && last.is_some_and(|(number, _)| *number > cuts.begun)
            });
            if waits {
                return;
            }
            comes.await;
        }
    }

    /// The machine stands still, and all that it sent until now is in the cut
    /// of this number: what is ready from now on is in the next one. With the
    /// first one the outlet shuts.
    ///
    /// Called while no processor of the machine runs and nobody writes to its
    /// memory: what came before and says so only now gets the next number,
    /// which is late and never wrong.
    pub fn cut(&self, pair: Pair, number: u64) -> Result<(), NoCut> {
        let mut cuts = locked(&self.cuts);
        let cuts = cuts.as_mut().filter(|cuts| cuts.pair == pair);
        let cuts = cuts.ok_or(NoCut::NoStandby)?;
        if number <= cuts.begun {
            return Err(NoCut::Before(cuts.begun));
        }
        cuts.begun = number;
        cuts.is_shut = true;
        Ok(())
    }

    /// The machine's standby has the cut of this number whole: what is in it
    /// may leave. False when it is another standby's, or none that was begun.
    pub fn is_held(&self, pair: Pair, number: u64) -> bool {
        let leaves = {
            let mut cuts = locked(&self.cuts);
            let Some(cuts) = cuts.as_mut().filter(|cuts| cuts.pair == pair) else {
                return false;
            };
            if number > cuts.begun {
                return false;
            }
            cuts.held = cuts.held.max(number);
            let held = cuts.held;
            let still = cuts.waiting.partition_point(|(number, _)| *number <= held);
            cuts.waiting.drain(..still).collect::<Vec<_>>()
        };
        for (_, leaves) in leaves {
            leaves();
        }
        true
    }

    /// The last cut that was begun for this standby, 0 when there was none.
    pub fn begun(&self, pair: Pair) -> Option<u64> {
        let cuts = locked(&self.cuts);
        let cuts = cuts.as_ref().filter(|cuts| cuts.pair == pair)?;
        Some(cuts.begun)
    }

    /// Whoever stands by now goes on from cuts, or does not (none). What waited
    /// for the cuts of an earlier one is nobody's any more: that one has ended,
    /// and with it all that it could take over.
    fn goes_by_cuts(self: &Arc<Self>, by: Option<Cuts>) {
        let before = {
            let mut cuts = locked(&self.cuts);
            if let (Some(before), Some(by)) = (cuts.as_mut(), &by)
                && before.pair == by.pair
            {
                before.is_shut |= by.is_shut;
                return;
            }
            std::mem::replace(&mut *cuts, by)
        };
        for (_, leaves) in before.into_iter().flat_map(|before| before.waiting) {
            self.comes(leaves);
        }
    }

    /// The worker says who stands by for the machine, and whether that one goes
    /// on from cuts (`by_cuts`). `nets_look` has each net of the machine that
    /// runs look at [`Outlet::is_used`] again. The standby without whose yes
    /// nothing leaves by now, if it has said one, or has its first cut.
    ///
    /// The outlet is asked for a yes only once every net goes by it, and the
    /// nets go by it no more only once it is open. So whenever a standby is
    /// answered here, nothing passes beside it.
    pub fn hears(
        self: &Arc<Self>,
        word: Word,
        by_cuts: bool,
        nets_look: impl FnOnce() -> anyhow::Result<()>,
    ) -> Result<Option<Pair>, Unheard> {
        let mut heard = locked(&self.heard);
        if word.agreed_to < heard.agreed_to {
            return Ok(self.stands());
        }
        if let Some(standby) = word.standby.filter(|_| by_cuts) {
            // An earlier one that was asked has ended.
            let alone = Word {
                standby: None,
                ..word.clone()
            };
            self.gates.word(&(), alone)?;
            self.is_used.store(true, Ordering::SeqCst);
            // One that counts may take the machine over by now, from a cut that
            // nobody here knows of: then nothing leaves until this is settled.
            let pair = Pair {
                generation: word.generation,
                run: standby.run,
            };
            self.goes_by_cuts(Some(Cuts::new(pair, standby.counts)));
            nets_look().map_err(Unheard::Unheld)?;
        } else if word.standby.is_none() {
            self.gates.word(&(), word.clone())?;
            self.goes_by_cuts(None);
            self.is_used.store(false, Ordering::SeqCst);
            // A net that cannot be set going the plain way goes on by here.
            if let Err(error) = nets_look() {
                tracing::warn!(
                    error = format!("{error:#}"),
                    "a net still goes by the machine's outlet"
                );
            }
        } else {
            if heard.asking.is_none() {
                let tells = |stands: virtax_asks::Stands<()>| {
                    tracing::info!(
                        machine = stands.machine,
                        generation = stands.pair.generation,
                        "nothing the machine sends leaves without a yes of its standby any more"
                    );
                };
                heard.asking = Some(Asking::begin(&self.gates, None, tells)?);
            }
            self.is_used.store(true, Ordering::SeqCst);
            nets_look().map_err(Unheard::Unheld)?;
            self.gates.word(&(), word.clone())?;
            self.goes_by_cuts(None);
        }
        heard.agreed_to = word.agreed_to;
        Ok(self.stands())
    }

    /// The standby without whose yes nothing leaves, once it has said one, or
    /// has its first cut.
    pub fn stands(&self) -> Option<Pair> {
        if let Some(cuts) = &*locked(&self.cuts) {
            return (cuts.is_shut && cuts.held > 0).then_some(cuts.pair);
        }
        self.gated.stands().map(|stands| stands.pair)
    }
}

#[cfg(test)]
#[path = "outlet_tests.rs"]
mod tests;
