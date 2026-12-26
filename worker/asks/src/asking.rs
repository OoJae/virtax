//! The questions of the gates here to the standbys, and their answers: one
//! small datagram each ([`virtax_pair::Message`], marked with [`Key`]).
//!
//! A question leaves on the thread that has it. Two threads do the rest: one
//! waits for answers, the other asks again and lets each standby know that the
//! worker lives. Both are of the program that has the gates, the storage server
//! or a monitor, and not of the worker's: a worker whose program starts again
//! keeps its machines' standbys.

use std::hash::Hash;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use virtax_pair::{Beat, Key};

use crate::gates::{Gates, Sends, Stands};

/// How often the thread that waits for answers looks whether it is to stop.
const LOOKS_UP_EVERY: Duration = Duration::from_millis(200);
/// How long a datagram may wait for room to leave. Then it is lost, as any
/// datagram may be.
const LEAVES_WITHIN: Duration = Duration::from_millis(1);

/// A socket for each family of addresses the host has.
struct Sockets {
    v4: Option<UdpSocket>,
    v6: Option<UdpSocket>,
}

impl Sockets {
    fn open() -> io::Result<Self> {
        let bound = |at: SocketAddr| {
            let socket = UdpSocket::bind(at)?;
            socket.set_read_timeout(Some(LOOKS_UP_EVERY))?;
            socket.set_write_timeout(Some(LEAVES_WITHIN))?;
            Ok::<_, io::Error>(socket)
        };
        let v4 = bound((Ipv4Addr::UNSPECIFIED, 0).into());
        let v6 = bound((Ipv6Addr::UNSPECIFIED, 0).into()).ok();
        match (v4, v6) {
            (Err(error), None) => Err(error),
            (v4, v6) => Ok(Self { v4: v4.ok(), v6 }),
        }
    }
}

impl Sends for Sockets {
    fn send(&self, to: SocketAddr, datagram: &[u8]) {
        let socket = match to {
            SocketAddr::V4(_) => &self.v4,
            SocketAddr::V6(_) => &self.v6,
        };
        // Lost is lost: it is asked again.
        if let Some(socket) = socket {
            let _ = socket.send_to(datagram, to);
        }
    }
}

/// The worker a program speaks for, and how that fares.
pub struct Lives {
    pub node: String,
    pub beat: Box<dyn Fn() -> Beat + Send>,
}

/// The threads, for as long as this is kept.
pub struct Asking<N: Clone + Eq + Hash> {
    gates: Arc<Gates<N>>,
    is_over: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl<N: Clone + Eq + Hash + Send + Sync + 'static> Asking<N> {
    /// Has `gates` ask over the network from now on. `lives` is of the worker
    /// this program speaks for, if it does, and `tells` hears of each gate that
    /// shuts.
    ///
    /// # Errors
    ///
    /// When a socket or a thread cannot be had.
    pub fn begin(
        gates: &Arc<Gates<N>>,
        lives: Option<Lives>,
        tells: impl Fn(Stands<N>) + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let sockets = Arc::new(Sockets::open()?);
        gates.go_by(Arc::clone(&sockets) as Arc<dyn Sends>, tells);
        let mut asking = Self {
            gates: Arc::clone(gates),
            is_over: Arc::default(),
            threads: Vec::new(),
        };
        for socket in [&sockets.v4, &sockets.v6].into_iter().flatten() {
            let (gates, socket) = (Arc::clone(gates), socket.try_clone()?);
            asking.runs("standby-answers", move |is_over| {
                hears(&gates, &socket, is_over);
            })?;
        }
        let gates = Arc::clone(gates);
        asking.runs("standby-asks", move |is_over| {
            while !is_over.load(Ordering::SeqCst) {
                let lives = lives.as_ref();
                let lives = lives.map(|lives| (lives.node.as_str(), (lives.beat)()));
                let next = gates.turn(lives, Instant::now());
                // A turn forgets who woke it before it began.
                if !is_over.load(Ordering::SeqCst) {
                    gates.wait(next);
                }
            }
        })?;
        Ok(asking)
    }

    fn runs(
        &mut self,
        name: &str,
        does: impl FnOnce(&AtomicBool) + Send + 'static,
    ) -> io::Result<()> {
        let is_over = Arc::clone(&self.is_over);
        let thread = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || does(&is_over))?;
        self.threads.push(thread);
        Ok(())
    }
}

impl<N: Clone + Eq + Hash> Drop for Asking<N> {
    fn drop(&mut self) {
        self.is_over.store(true, Ordering::SeqCst);
        self.gates.wake();
        let this = std::thread::current().id();
        for thread in self.threads.drain(..) {
            // What it just let go of may have been the last to keep this.
            if thread.thread().id() != this {
                let _ = thread.join();
            }
        }
    }
}

fn hears<N: Clone + Eq + Hash>(gates: &Gates<N>, socket: &UdpSocket, is_over: &AtomicBool) {
    // One byte more than the longest: a longer one is seen to be none of ours.
    let mut bytes = [0; Key::LONGEST + 1];
    while !is_over.load(Ordering::SeqCst) {
        match socket.recv_from(&mut bytes) {
            Ok((long, _)) => gates.hears_datagram(&bytes[..long]),
            Err(error) => match error.kind() {
                // Nothing came. Or the word that an earlier one of ours found
                // nobody, which some systems give to the next who asks.
                io::ErrorKind::WouldBlock
                | io::ErrorKind::TimedOut
                | io::ErrorKind::Interrupted
                | io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionReset => {}
                _ => std::thread::sleep(LOOKS_UP_EVERY),
            },
        }
    }
}

#[cfg(test)]
#[path = "asking_tests.rs"]
mod tests;
