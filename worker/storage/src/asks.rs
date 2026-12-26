//! The questions of the gates here to the standbys, and their answers: one
//! small datagram each ([`virtax_pair::Message`]).
//!
//! A question leaves on the thread that has it. Two threads do the rest: one
//! waits for answers, the other asks again and lets each standby know that
//! this server lives. Both are of the storage server and not of the worker, so
//! that a worker whose program starts again keeps its machines' standbys.

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use virtax_pair::{Beat, Message};

use crate::engine::{Gates, Sends, Stands};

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
    fn send(&self, to: SocketAddr, message: &Message) {
        let socket = match to {
            SocketAddr::V4(_) => &self.v4,
            SocketAddr::V6(_) => &self.v6,
        };
        // Lost is lost: it is asked again.
        if let (Some(socket), Some(bytes)) = (socket, message.to_bytes()) {
            let _ = socket.send_to(&bytes, to);
        }
    }
}

/// The threads, for as long as this is kept.
pub struct Asking {
    gates: Arc<Gates>,
    is_over: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl Asking {
    /// Has `gates` ask over the network from now on. `node` is this worker,
    /// `beat` how it fares, and `tells` hears of each gate that shuts.
    pub fn begin(
        gates: &Arc<Gates>,
        node: &str,
        beat: impl Fn() -> Beat + Send + 'static,
        tells: impl Fn(Stands) + Send + Sync + 'static,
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
        let (gates, node) = (Arc::clone(gates), node.to_owned());
        asking.runs("standby-asks", move |is_over| {
            while !is_over.load(Ordering::SeqCst) {
                let next = gates.turn(&node, beat(), Instant::now());
                gates.wait(next);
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

impl Drop for Asking {
    fn drop(&mut self) {
        self.is_over.store(true, Ordering::SeqCst);
        self.gates.wake();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn hears(gates: &Gates, socket: &UdpSocket, is_over: &AtomicBool) {
    // One byte more than the longest: a longer one is seen to be none of ours.
    let mut bytes = [0; Message::LONGEST + 1];
    while !is_over.load(Ordering::SeqCst) {
        match socket.recv_from(&mut bytes) {
            Ok((long, _)) => {
                if let Some(message) = Message::from_bytes(&bytes[..long]) {
                    gates.hears(&message);
                }
            }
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
#[path = "asks_tests.rs"]
mod tests;
