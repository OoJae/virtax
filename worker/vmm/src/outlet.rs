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

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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
        // A vmm may outlive its worker's program and its storage server, and
        // the machine's disks need both: its questions are no sign of life.
        let gates = Arc::new(Gates::new(false));
        let gated = gates.opens(&(), None);
        Arc::new(Self {
            gates,
            gated: gated.expect("the operating system gives a random number"),
            is_used: AtomicBool::new(false),
            heard: Mutex::default(),
        })
    }

    /// Whether the frames of the machine's nets are to come here. A net looks
    /// as it starts, and again each time [`Outlet::hears`] says so.
    pub fn is_used(&self) -> bool {
        self.is_used.load(Ordering::SeqCst)
    }

    /// Whether what is ready now may leave now.
    pub fn is_open(&self) -> bool {
        self.gated.is_open()
    }

    /// Something of the machine is ready to leave: `leaves` is called once it
    /// may, at once on this thread or later on another one. Late, or never,
    /// when the machine's standby does not answer: with no lock held, and by
    /// whoever may be waited for by it.
    pub fn comes(self: &Arc<Self>, leaves: impl FnOnce() + Send + 'static) {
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

    /// The worker says who stands by for the machine. `nets_look` has each net
    /// of the machine that runs look at [`Outlet::is_used`] again. The standby
    /// without whose yes nothing leaves by now, if it has said one.
    ///
    /// The outlet is asked for a yes only once every net goes by it, and the
    /// nets go by it no more only once it is open. So whenever a standby is
    /// answered here, nothing passes beside it.
    pub fn hears(
        &self,
        word: Word,
        nets_look: impl FnOnce() -> anyhow::Result<()>,
    ) -> Result<Option<Pair>, Unheard> {
        let mut heard = locked(&self.heard);
        if word.agreed_to < heard.agreed_to {
            return Ok(self.stands());
        }
        if word.standby.is_none() {
            self.gates.word(&(), word.clone())?;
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
        }
        heard.agreed_to = word.agreed_to;
        Ok(self.stands())
    }

    /// The standby without whose yes nothing leaves, once it has said one.
    pub fn stands(&self) -> Option<Pair> {
        self.gated.stands().map(|stands| stands.pair)
    }
}

#[cfg(test)]
#[path = "outlet_tests.rs"]
mod tests;
