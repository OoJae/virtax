//! The network between the virtual machines: one switch in one process,
//! without root. A machine's card is a unix datagram socket, one datagram one
//! Ethernet frame: `VZFileHandleNetworkDeviceAttachment` on a Mac,
//! `-netdev dgram` with QEMU.
//!
//! For the port NAME the switch has `DIR/NAME.sw` and the machine binds
//! `DIR/NAME.vm` and connects to it.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

type Card = [u8; 6];

/// What a socket holds before it drops: a few hundred full frames.
const BUFFER: i32 = 4 << 20;

pub struct Switch {
    ports: Vec<Port>,
    /// Behind which port a card was last heard.
    cards: RwLock<HashMap<Card, usize>>,
    /// The ways that are cut.
    cut: RwLock<BTreeSet<Way>>,
}

/// From one port of the switch to another: all of it, or what goes to or
/// comes from one TCP or UDP port.
type Way = (usize, usize, Option<u16>);

struct Port {
    name: String,
    socket: UnixDatagram,
    machine: PathBuf,
    came: AtomicU64,
    went: AtomicU64,
    /// Frames a cut way swallowed.
    stopped: AtomicU64,
    /// Frames nobody took: the machine is off, or its socket is full.
    dropped: AtomicU64,
}

impl Switch {
    /// Makes the switch's end of every port in `at` and starts to pass frames.
    pub fn start(at: &Path, names: &[&str]) -> io::Result<Arc<Self>> {
        let mut ports = Vec::new();
        for name in names {
            let path = at.join(format!("{name}.sw"));
            let _ = std::fs::remove_file(&path);
            let socket = UnixDatagram::bind(&path)?;
            enlarge(&socket)?;
            // On Linux a full receiver makes the sender wait. One slow machine
            // must not hold up the others.
            socket.set_write_timeout(Some(Duration::from_millis(1)))?;
            ports.push(Port {
                name: (*name).to_owned(),
                socket,
                machine: at.join(format!("{name}.vm")),
                came: AtomicU64::new(0),
                went: AtomicU64::new(0),
                stopped: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
            });
        }
        let switch = Arc::new(Self {
            ports,
            cards: RwLock::default(),
            cut: RwLock::default(),
        });
        for from in 0..switch.ports.len() {
            let switch = switch.clone();
            std::thread::spawn(move || switch.pass(from));
        }
        Ok(switch)
    }

    fn pass(&self, from: usize) {
        let mut frame = vec![0; 65536];
        loop {
            let Ok(length) = self.ports[from].socket.recv(&mut frame) else {
                continue;
            };
            self.ports[from].came.fetch_add(1, Ordering::Relaxed);
            if length < 14 {
                continue;
            }
            self.frame(from, &frame[..length]);
        }
    }

    fn frame(&self, from: usize, frame: &[u8]) {
        let card = |at: usize| -> Card {
            let mut card = [0; 6];
            card.copy_from_slice(&frame[at..at + 6]);
            card
        };
        let (to, by) = (card(0), card(6));
        let many = |card: Card| card[0] & 1 == 1;
        if !many(by)
            && self
                .cards
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&by)
                != Some(&from)
        {
            self.cards
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(by, from);
        }
        let known = match many(to) {
            true => None,
            false => self
                .cards
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&to)
                .copied(),
        };
        match known {
            Some(port) if port == from => {}
            Some(port) => self.send(from, port, frame),
            None => (0..self.ports.len())
                .filter(|port| *port != from)
                .for_each(|port| self.send(from, port, frame)),
        }
    }

    fn send(&self, from: usize, to: usize, frame: &[u8]) {
        let port = &self.ports[to];
        {
            let cut = self.cut.read().unwrap_or_else(PoisonError::into_inner);
            let of = |port: u16| cut.contains(&(from, to, Some(port)));
            if !cut.is_empty()
                && (cut.contains(&(from, to, None))
                    || services(frame).is_some_and(|ends| ends.into_iter().any(of)))
            {
                port.stopped.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        // Sent from the port's own socket: the machine's end is connected to it
        // and takes frames from nobody else.
        let count = match port.socket.send_to(frame, &port.machine) {
            Ok(_) => &port.went,
            Err(_) => &port.dropped,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    fn port(&self, name: &str) -> Result<usize, String> {
        self.ports
            .iter()
            .position(|port| port.name == name)
            .ok_or_else(|| format!("no port {name}"))
    }

    /// `cut A B` both ways, `cut A > B` one way, `cut A` from all others;
    /// `port N` behind it: only that TCP or UDP port. `heal` with the same
    /// words, or alone for everything. `stat`.
    pub fn obey(&self, words: &[&str]) -> Result<String, String> {
        let ways = |words: &[&str]| -> Result<Vec<Way>, String> {
            let (words, service) = match words {
                [ends @ .., "port", port] => (
                    ends,
                    Some(
                        port.parse::<u16>()
                            .map_err(|_| format!("{port} is no port"))?,
                    ),
                ),
                ends => (ends, None),
            };
            let pairs = match words {
                [a] => {
                    let a = self.port(a)?;
                    (0..self.ports.len())
                        .filter(|b| *b != a)
                        .flat_map(|b| [(a, b), (b, a)])
                        .collect()
                }
                [a, b] => {
                    let (a, b) = (self.port(a)?, self.port(b)?);
                    vec![(a, b), (b, a)]
                }
                [a, ">", b] => vec![(self.port(a)?, self.port(b)?)],
                _ => return Err("say A, A B, or A > B".to_owned()),
            };
            Ok(pairs.into_iter().map(|(a, b)| (a, b, service)).collect())
        };
        let mut cut = self.cut.write().unwrap_or_else(PoisonError::into_inner);
        match words {
            ["cut", which @ ..] => cut.extend(ways(which)?),
            ["heal"] => cut.clear(),
            ["heal", which @ ..] => {
                for way in ways(which)? {
                    cut.remove(&way);
                }
            }
            ["stat"] => {
                let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
                let mut lines: Vec<String> = self
                    .ports
                    .iter()
                    .map(|port| {
                        format!(
                            "{} came={} went={} stopped={} dropped={}",
                            port.name,
                            count(&port.came),
                            count(&port.went),
                            count(&port.stopped),
                            count(&port.dropped)
                        )
                    })
                    .collect();
                lines.extend(cut.iter().map(|(a, b, service)| {
                    let service = service
                        .map(|port| format!(" port {port}"))
                        .unwrap_or_default();
                    format!(
                        "cut {} > {}{service}",
                        self.ports[*a].name, self.ports[*b].name
                    )
                }));
                return Ok(lines.join("\n"));
            }
            _ => return Err(format!("not understood: {}", words.join(" "))),
        }
        Ok(String::new())
    }
}

/// The two ports of a frame that carries TCP or UDP over IPv4. A later piece of
/// a packet in pieces has none: the lab's cards all take 1500 bytes.
fn services(frame: &[u8]) -> Option<[u16; 2]> {
    let packet = frame.get(14..).filter(|_| frame[12..14] == [0x08, 0x00])?;
    let start = usize::from(packet.first()? & 0x0f) * 4;
    if !matches!(packet.get(9)?, 6 | 17) || packet.get(6)? & 0x1f != 0 || *packet.get(7)? != 0 {
        return None;
    }
    let ends = packet.get(start..start + 4)?;
    Some([
        u16::from_be_bytes([ends[0], ends[1]]),
        u16::from_be_bytes([ends[2], ends[3]]),
    ])
}

/// Does `what` a moment later, once whoever asked has its answer.
pub fn after_the_answer(what: impl FnOnce() + Send + 'static) {
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        what();
    });
}

/// Unix datagram sockets hold 4 KiB on a Mac, which is two frames.
pub fn enlarge(socket: &UnixDatagram) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    const NAMES: (i32, i32, i32) = (0xffff, 0x1001, 0x1002);
    #[cfg(not(target_os = "macos"))]
    const NAMES: (i32, i32, i32) = (1, 7, 8);
    extern "C" {
        fn setsockopt(fd: i32, level: i32, name: i32, value: *const i32, length: u32) -> i32;
    }
    let (level, send, receive) = NAMES;
    // The receiver holds four times what one sender may have under way, as
    // Apple advises (VZFileHandleNetworkDeviceAttachment.h).
    for (name, value) in [(send, BUFFER / 4), (receive, BUFFER)] {
        // SAFETY: the socket is open, and `value` is the four bytes said.
        if unsafe { setsockopt(socket.as_raw_fd(), level, name, &value, 4) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}
