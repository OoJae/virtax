//! The disks of [`crate::disk`] served over NBD, the protocol both Apple's
//! Virtualization.framework (`VZNetworkBlockDeviceStorageDeviceAttachment`)
//! and QEMU (`-blockdev driver=nbd`) take a disk from.
//!
//! Only what those two need: the fixed newstyle handshake, simple replies,
//! read, write, flush, write zeroes, FUA. Trim is not offered, and neither are
//! several connections at once: a second one takes the place of the first.
//!
//! <https://github.com/NetworkBlockDevice/nbd/blob/master/doc/proto.md>

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::disk::{Choice, Cut, Disk};

const MAGIC: u64 = 0x4e42_444d_4147_4943;
const OPTION: u64 = 0x4948_4156_454f_5054;
const OPTION_REPLY: u64 = 0x0003_e889_0455_65a9;
const REQUEST: u32 = 0x2560_9513;
const REPLY: u32 = 0x6744_6698;

const FIXED_NEWSTYLE: u16 = 1;
const NO_ZEROES: u16 = 2;

const EXPORT_NAME: u32 = 1;
const ABORT: u32 = 2;
const LIST: u32 = 3;
const INFO: u32 = 6;
const GO: u32 = 7;

const ACK: u32 = 1;
const SERVER: u32 = 2;
const INFORMATION: u32 = 3;
const UNSUPPORTED: u32 = (1 << 31) + 1;
const INVALID: u32 = (1 << 31) + 3;
const UNKNOWN: u32 = (1 << 31) + 6;

const HAS_FLAGS: u16 = 1;
const SEND_FLUSH: u16 = 1 << 2;
const SEND_FUA: u16 = 1 << 3;
const SEND_WRITE_ZEROES: u16 = 1 << 6;
const FLAGS: u16 = HAS_FLAGS | SEND_FLUSH | SEND_FUA | SEND_WRITE_ZEROES;

const READ: u16 = 0;
const WRITE: u16 = 1;
const DISCONNECT: u16 = 2;
const FLUSH: u16 = 3;
const WRITE_ZEROES: u16 = 6;
const FUA: u16 = 1;

const EIO: u32 = 5;
const EINVAL: u32 = 22;
const ENOSPC: u32 = 28;

/// The largest read or write taken, as the protocol advises.
const LARGEST: u32 = 32 << 20;

/// How long a cut waits for the connection of a killed machine to close by
/// itself before it closes it.
const PATIENCE: Duration = Duration::from_secs(5);

/// One disk and who may use it.
pub struct Export {
    pub disk: Disk,
    gate: Mutex<Gate>,
    left: Condvar,
    /// While it is set the disk hears nothing and says nothing.
    held: AtomicBool,
    /// How long a request takes, in microseconds.
    delay: [AtomicU64; 3],
}

struct Gate {
    up: bool,
    /// The number of the connections so far.
    connections: u64,
    current: Option<(u64, Stream)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Read = 0,
    Write = 1,
    Flush = 2,
}

impl Export {
    pub fn new(disk: Disk) -> Self {
        Self {
            disk,
            gate: Mutex::new(Gate {
                up: true,
                connections: 0,
                current: None,
            }),
            left: Condvar::new(),
            held: AtomicBool::new(false),
            delay: Default::default(),
        }
    }

    fn gate(&self) -> MutexGuard<'_, Gate> {
        self.gate.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Requests of this kind are done this much later, and answered then. The
    /// disk still takes as many at once as before: it is far away, not narrow.
    /// One that is under way keeps its time.
    pub fn delay(&self, kind: Kind, by: Duration) {
        self.delay[kind as usize].store(by.as_micros() as u64, Ordering::SeqCst);
    }

    /// The disk loses power: from here on it takes nothing and answers
    /// nothing. To be called before the machine is killed: some hypervisors
    /// flush a disk when they end.
    pub fn hold(&self) {
        self.held.store(true, Ordering::SeqCst);
        // Whatever was being done is done once the disk's lock was free.
        self.disk.counts();
    }

    /// Cuts the power of the disk. The machine is dead by now or dies at once.
    /// The disk stays away until [`Export::up`].
    pub fn cut(&self, choice: &Choice, keep: Option<&Path>) -> io::Result<Cut> {
        self.hold();
        self.close()?;
        self.disk.cut(choice, keep)
    }

    /// Lets nobody in any more, and waits until nobody is there.
    fn close(&self) -> io::Result<()> {
        let mut gate = self.gate();
        gate.up = false;
        for pushed in [false, true] {
            if pushed {
                if let Some((_, stream)) = &gate.current {
                    stream.end();
                }
            }
            gate = self
                .left
                .wait_timeout_while(gate, PATIENCE, |gate| gate.current.is_some())
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        match gate.current {
            None => Ok(()),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the connection does not end",
            )),
        }
    }

    /// The power is back. A connection that lived through a hold has requests
    /// nobody will answer, so it ends, and its client may come again.
    pub fn up(&self) {
        let mut gate = self.gate();
        gate.up = true;
        if self.held.swap(false, Ordering::SeqCst) {
            if let Some((_, stream)) = &gate.current {
                stream.end();
            }
        }
    }

    /// The orderly end: everything taken in is written to the image.
    pub fn end(&self) -> io::Result<()> {
        self.hold();
        self.close()?;
        self.disk.settle_all()
    }

    /// A connection comes in, in the place of the one before. None while the
    /// disk is away.
    fn enter(&self, stream: &Stream) -> io::Result<Option<u64>> {
        let gate = self.gate();
        if !gate.up {
            return Ok(None);
        }
        if let Some((_, old)) = &gate.current {
            old.end();
        }
        let (mut gate, late) = self
            .left
            .wait_timeout_while(gate, PATIENCE, |gate| gate.current.is_some())
            .unwrap_or_else(PoisonError::into_inner);
        if late.timed_out() || !gate.up {
            return Ok(None);
        }
        gate.connections += 1;
        gate.current = Some((gate.connections, stream.again()?));
        Ok(Some(gate.connections))
    }

    fn leave(&self, number: u64) {
        let mut gate = self.gate();
        if gate
            .current
            .as_ref()
            .is_some_and(|(current, _)| *current == number)
        {
            gate.current = None;
        }
        self.left.notify_all();
    }

    /// One line on the disk, for people and for the script.
    pub fn line(&self) -> String {
        let counts = self.disk.counts();
        let (up, connected, connections) = {
            let gate = self.gate();
            (gate.up, gate.current.is_some(), gate.connections)
        };
        let delay = |kind: Kind| self.delay[kind as usize].load(Ordering::SeqCst);
        format!(
            "{} up={} held={} connected={} connections={connections} size={} waiting_blocks={} waiting_bytes={} \
             reads={} writes={} written={} durable_writes={} zeroes={} flushes={} early={} delay_us={}/{}/{}",
            self.disk.name(),
            u8::from(up),
            u8::from(self.held.load(Ordering::SeqCst)),
            u8::from(connected),
            self.disk.size(),
            counts.waiting_blocks,
            counts.waiting_bytes,
            counts.reads,
            counts.writes,
            counts.written,
            counts.durable_writes,
            counts.zeroes,
            counts.flushes,
            counts.early,
            delay(Kind::Read),
            delay(Kind::Write),
            delay(Kind::Flush),
        )
    }
}

/// `unix:/path` or `tcp:127.0.0.1:10809`.
pub enum Stream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl Stream {
    pub fn connect(address: &str) -> io::Result<Self> {
        match address.split_once(':') {
            Some(("unix", path)) => UnixStream::connect(path).map(Self::Unix),
            Some(("tcp", at)) => {
                let stream = TcpStream::connect(at)?;
                stream.set_nodelay(true)?;
                Ok(Self::Tcp(stream))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "say unix:PATH or tcp:ADDRESS:PORT",
            )),
        }
    }

    fn again(&self) -> io::Result<Self> {
        match self {
            Self::Unix(stream) => stream.try_clone().map(Self::Unix),
            Self::Tcp(stream) => stream.try_clone().map(Self::Tcp),
        }
    }

    fn end(&self) {
        // Already closed is as good.
        let _ = match self {
            Self::Unix(stream) => stream.shutdown(Shutdown::Both),
            Self::Tcp(stream) => stream.shutdown(Shutdown::Both),
        };
    }
}

impl Read for Stream {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Unix(stream) => stream.read(into),
            Self::Tcp(stream) => stream.read(into),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, from: &[u8]) -> io::Result<usize> {
        match self {
            Self::Unix(stream) => stream.write(from),
            Self::Tcp(stream) => stream.write(from),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Serves `exports` at `address` until the process ends.
pub fn listen(address: &str, exports: Arc<Vec<Arc<Export>>>) -> io::Result<()> {
    let start = move |stream: io::Result<Stream>| {
        let exports = exports.clone();
        std::thread::spawn(move || {
            if let Err(error) = stream.and_then(|stream| connection(stream, &exports)) {
                if error.kind() != io::ErrorKind::UnexpectedEof {
                    eprintln!("fault: a connection ended: {error}");
                }
            }
        });
    };
    match address.split_once(':') {
        Some(("unix", path)) => {
            let _ = std::fs::remove_file(path);
            let listener = UnixListener::bind(path)?;
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    start(stream.map(Stream::Unix));
                }
            });
        }
        Some(("tcp", at)) => {
            let listener = TcpListener::bind(at)?;
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    start(
                        stream.and_then(|stream| {
                            stream.set_nodelay(true).map(|()| Stream::Tcp(stream))
                        }),
                    );
                }
            });
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "say unix:PATH or tcp:ADDRESS:PORT",
            ));
        }
    }
    Ok(())
}

fn take<const N: usize>(stream: &mut impl Read) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    stream.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn wrong(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

fn connection(mut stream: Stream, exports: &[Arc<Export>]) -> io::Result<()> {
    let Some(export) = handshake(&mut stream, exports)? else {
        return Ok(());
    };
    let Some(number) = export.enter(&stream)? else {
        return Ok(());
    };
    let served = serve(&mut stream, export);
    stream.end();
    export.leave(number);
    served
}

/// The choice of the export. None if the client leaves or the disk is away.
fn handshake<'a>(
    stream: &mut Stream,
    exports: &'a [Arc<Export>],
) -> io::Result<Option<&'a Arc<Export>>> {
    let mut hello = Vec::new();
    hello.extend(MAGIC.to_be_bytes());
    hello.extend(OPTION.to_be_bytes());
    hello.extend((FIXED_NEWSTYLE | NO_ZEROES).to_be_bytes());
    stream.write_all(&hello)?;
    let client = u32::from_be_bytes(take(stream)?);
    loop {
        if u64::from_be_bytes(take(stream)?) != OPTION {
            return Err(wrong("not an option"));
        }
        let option = u32::from_be_bytes(take(stream)?);
        let length = u32::from_be_bytes(take(stream)?);
        if length > 64 << 10 {
            return Err(wrong("an option that long"));
        }
        let mut data = vec![0; length as usize];
        stream.read_exact(&mut data)?;
        let mut reply = |kind: u32, data: &[u8]| {
            let mut out = Vec::new();
            out.extend(OPTION_REPLY.to_be_bytes());
            out.extend(option.to_be_bytes());
            out.extend(kind.to_be_bytes());
            out.extend((data.len() as u32).to_be_bytes());
            out.extend(data);
            stream.write_all(&out)
        };
        let find = |name: &[u8]| {
            exports
                .iter()
                .find(|export| export.disk.name().as_bytes() == name)
        };
        match option {
            EXPORT_NAME => {
                let Some(export) = find(&data).filter(|export| export.gate().up) else {
                    return Ok(None);
                };
                let mut out = Vec::new();
                out.extend(export.disk.size().to_be_bytes());
                out.extend(FLAGS.to_be_bytes());
                if client & u32::from(NO_ZEROES) == 0 {
                    out.extend([0; 124]);
                }
                stream.write_all(&out)?;
                return Ok(Some(export));
            }
            INFO | GO => {
                let name = data
                    .get(..4)
                    .map(|length| {
                        u32::from_be_bytes([length[0], length[1], length[2], length[3]]) as usize
                    })
                    .and_then(|length| data.get(4..4_usize.checked_add(length)?));
                let Some(name) = name else {
                    reply(INVALID, b"no name")?;
                    continue;
                };
                let Some(export) = find(name) else {
                    reply(UNKNOWN, b"no such disk")?;
                    continue;
                };
                if !export.gate().up {
                    return Ok(None);
                }
                let mut about = Vec::new();
                about.extend(0_u16.to_be_bytes());
                about.extend(export.disk.size().to_be_bytes());
                about.extend(FLAGS.to_be_bytes());
                reply(INFORMATION, &about)?;
                let mut sizes = Vec::new();
                sizes.extend(3_u16.to_be_bytes());
                for size in [1, crate::disk::BLOCK as u32, LARGEST] {
                    sizes.extend(size.to_be_bytes());
                }
                reply(INFORMATION, &sizes)?;
                reply(ACK, &[])?;
                if option == GO {
                    return Ok(Some(export));
                }
            }
            LIST => {
                for export in exports {
                    let name = export.disk.name().as_bytes();
                    let mut out = Vec::new();
                    out.extend((name.len() as u32).to_be_bytes());
                    out.extend(name);
                    reply(SERVER, &out)?;
                }
                reply(ACK, &[])?;
            }
            ABORT => {
                let _ = reply(ACK, &[]);
                return Ok(None);
            }
            _ => reply(UNSUPPORTED, b"not here")?,
        }
    }
}

/// A request on its way. Nothing of it is done before it is due, as with a real
/// disk: a flush under way when the power goes has kept nothing for certain,
/// and a write may land long after the machine that sent it is gone.
struct Request {
    due: Instant,
    /// Requests due at one moment are done in the order they came.
    order: u64,
    /// The client's name for it.
    cookie: [u8; 8],
    what: What,
}

enum What {
    Read {
        at: u64,
        length: u32,
    },
    Write {
        at: u64,
        data: Vec<u8>,
        durable: bool,
    },
    Zero {
        at: u64,
        length: u32,
        durable: bool,
    },
    /// It covers the writes that were answered when it came.
    Flush {
        upto: u64,
    },
    Unknown,
}

impl PartialEq for Request {
    fn eq(&self, other: &Self) -> bool {
        self.order == other.order
    }
}

impl Eq for Request {}

impl PartialOrd for Request {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Request {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.due, self.order).cmp(&(other.due, other.order))
    }
}

/// Takes requests until the client is gone. A thread of its own does each when
/// it is due, and answers it. What is not due by the end is never done.
fn serve(stream: &mut Stream, export: &Arc<Export>) -> io::Result<()> {
    let (to, requests) = channel();
    let out = stream.again()?;
    let worker = {
        let export = export.clone();
        std::thread::spawn(move || work(out, &requests, &export))
    };
    let served = take_in(stream, export, &to);
    drop(to);
    stream.end();
    let _ = worker.join();
    served
}

fn take_in(stream: &mut Stream, export: &Export, to: &Sender<Request>) -> io::Result<()> {
    for order in 0.. {
        let head: [u8; 28] = take(stream)?;
        let u16_at = |at: usize| u16::from_be_bytes([head[at], head[at + 1]]);
        let u32_at =
            |at: usize| u32::from_be_bytes([head[at], head[at + 1], head[at + 2], head[at + 3]]);
        if u32_at(0) != REQUEST {
            return Err(wrong("not a request"));
        }
        let (flags, kind, length) = (u16_at(4), u16_at(6), u32_at(24));
        let (mut cookie, mut at) = ([0; 8], [0; 8]);
        cookie.copy_from_slice(&head[8..16]);
        at.copy_from_slice(&head[16..24]);
        let (at, durable) = (u64::from_be_bytes(at), flags & FUA != 0);
        if matches!(kind, READ | WRITE) && length > LARGEST {
            return Err(wrong("a request that long"));
        }
        let (class, what) = match kind {
            READ => (Kind::Read, What::Read { at, length }),
            WRITE => {
                let mut data = vec![0; length as usize];
                stream.read_exact(&mut data)?;
                (Kind::Write, What::Write { at, data, durable })
            }
            WRITE_ZEROES => (
                Kind::Write,
                What::Zero {
                    at,
                    length,
                    durable,
                },
            ),
            FLUSH => (
                Kind::Flush,
                What::Flush {
                    upto: export.disk.answers(),
                },
            ),
            DISCONNECT => return Ok(()),
            _ => (Kind::Read, What::Unknown),
        };
        if export.held.load(Ordering::SeqCst) {
            continue;
        }
        let later = Duration::from_micros(export.delay[class as usize].load(Ordering::SeqCst));
        if to
            .send(Request {
                due: Instant::now() + later,
                order,
                cookie,
                what,
            })
            .is_err()
        {
            return Ok(());
        }
    }
    Ok(())
}

/// Does each request when it is due.
fn work(mut stream: Stream, requests: &Receiver<Request>, export: &Export) {
    let mut waiting = BinaryHeap::new();
    loop {
        let now = Instant::now();
        while waiting
            .peek()
            .is_some_and(|Reverse(request): &Reverse<Request>| request.due <= now)
        {
            let Some(Reverse(request)) = waiting.pop() else {
                break;
            };
            if export.held.load(Ordering::SeqCst) {
                continue;
            }
            if stream.write_all(&done(&export.disk, request)).is_err() {
                // The reader sees the same end.
                stream.end();
                return;
            }
        }
        let came = match waiting.peek() {
            Some(Reverse(next)) => requests.recv_timeout(next.due.saturating_duration_since(now)),
            None => requests.recv().map_err(|_| RecvTimeoutError::Disconnected),
        };
        match came {
            Ok(request) => waiting.push(Reverse(request)),
            Err(RecvTimeoutError::Timeout) => {}
            // The client is gone. It may come back and send the same again.
            Err(RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// Does what is asked, and gives the answer.
fn done(disk: &Disk, request: Request) -> Vec<u8> {
    let mut read = Vec::new();
    // Before the answer leaves: a flush may come right behind it.
    let answered = |at: u64, length: u64| move |number: u64| disk.answered(number, at, length);
    let writes = matches!(request.what, What::Write { .. } | What::Zero { .. });
    let how = match request.what {
        What::Read { at, length } => {
            read = vec![0; length as usize];
            disk.read(at, &mut read)
        }
        What::Write { at, data, durable } => disk
            .write(at, &data, durable)
            .map(answered(at, data.len() as u64)),
        What::Zero {
            at,
            length,
            durable,
        } => disk
            .zero(at, length.into(), durable)
            .map(answered(at, length.into())),
        What::Flush { upto } => disk.flush(upto),
        What::Unknown => Err(io::ErrorKind::InvalidInput.into()),
    };
    let error = match how {
        Ok(()) => 0,
        Err(error) if error.kind() == io::ErrorKind::InvalidInput => match writes {
            true => ENOSPC,
            false => EINVAL,
        },
        Err(error) => {
            eprintln!("fault: {}: {error}", disk.name());
            EIO
        }
    };
    let mut bytes = Vec::with_capacity(16 + read.len());
    bytes.extend(REPLY.to_be_bytes());
    bytes.extend(error.to_be_bytes());
    bytes.extend(request.cookie);
    if error == 0 {
        bytes.append(&mut read);
    }
    bytes
}

/// The other side, for the tests and for a machine on paper: the lab's own
/// client, which can leave writes under way.
pub struct Client {
    stream: Stream,
    size: u64,
    next: u64,
}

impl Client {
    pub fn connect(address: &str, name: &str) -> io::Result<Self> {
        let mut stream = Stream::connect(address)?;
        if u64::from_be_bytes(take(&mut stream)?) != MAGIC
            || u64::from_be_bytes(take(&mut stream)?) != OPTION
        {
            return Err(wrong("not an NBD server"));
        }
        take::<2>(&mut stream)?;
        let mut out = Vec::new();
        out.extend(u32::from(FIXED_NEWSTYLE | NO_ZEROES).to_be_bytes());
        out.extend(OPTION.to_be_bytes());
        out.extend(GO.to_be_bytes());
        out.extend((name.len() as u32 + 6).to_be_bytes());
        out.extend((name.len() as u32).to_be_bytes());
        out.extend(name.as_bytes());
        out.extend(0_u16.to_be_bytes());
        stream.write_all(&out)?;
        let mut size = 0;
        loop {
            let head: [u8; 20] = take(&mut stream)?;
            let kind = u32::from_be_bytes([head[12], head[13], head[14], head[15]]);
            let length = u32::from_be_bytes([head[16], head[17], head[18], head[19]]);
            let mut data = vec![0; length as usize];
            stream.read_exact(&mut data)?;
            match kind {
                ACK => {
                    return Ok(Self {
                        stream,
                        size,
                        next: 0,
                    });
                }
                INFORMATION if data.starts_with(&[0, 0]) && data.len() == 12 => {
                    let mut bytes = [0; 8];
                    bytes.copy_from_slice(&data[2..10]);
                    size = u64::from_be_bytes(bytes);
                }
                INFORMATION => {}
                _ => {
                    return Err(wrong(&format!(
                        "refused: {}",
                        String::from_utf8_lossy(&data)
                    )));
                }
            }
        }
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// The same connection, for whoever reads the answers.
    pub fn again(&self) -> io::Result<Self> {
        Ok(Self {
            stream: self.stream.again()?,
            size: self.size,
            next: 0,
        })
    }

    /// The cookie the next request gets.
    pub fn next(&self) -> u64 {
        self.next + 1
    }

    /// Sends a request and gives its cookie, without waiting for the answer.
    fn send(
        &mut self,
        kind: u16,
        flags: u16,
        at: u64,
        length: u32,
        data: &[u8],
    ) -> io::Result<u64> {
        self.next += 1;
        let mut out = Vec::with_capacity(28 + data.len());
        out.extend(REQUEST.to_be_bytes());
        out.extend(flags.to_be_bytes());
        out.extend(kind.to_be_bytes());
        out.extend(self.next.to_be_bytes());
        out.extend(at.to_be_bytes());
        out.extend(length.to_be_bytes());
        out.extend(data);
        self.stream.write_all(&out)?;
        Ok(self.next)
    }

    pub fn send_write(&mut self, at: u64, data: &[u8], durable: bool) -> io::Result<u64> {
        self.send(WRITE, u16::from(durable) * FUA, at, data.len() as u32, data)
    }

    pub fn send_flush(&mut self) -> io::Result<u64> {
        self.send(FLUSH, 0, 0, 0, &[])
    }

    pub fn send_read(&mut self, at: u64, length: u32) -> io::Result<u64> {
        self.send(READ, 0, at, length, &[])
    }

    /// The next answer: the cookie of its request, and the error or 0. For a
    /// read that went well, [`Client::data`] comes next.
    pub fn head(&mut self) -> io::Result<(u64, u32)> {
        let head: [u8; 16] = take(&mut self.stream)?;
        let mut cookie = [0; 8];
        cookie.copy_from_slice(&head[8..]);
        Ok((
            u64::from_be_bytes(cookie),
            u32::from_be_bytes([head[4], head[5], head[6], head[7]]),
        ))
    }

    pub fn data(&mut self, into: &mut [u8]) -> io::Result<()> {
        self.stream.read_exact(into)
    }

    /// The next answer: which request it is for, once it is a good one.
    pub fn answer(&mut self) -> io::Result<u64> {
        match self.head()? {
            (cookie, 0) => Ok(cookie),
            (_, error) => Err(io::Error::from_raw_os_error(error as i32)),
        }
    }

    pub fn read(&mut self, at: u64, into: &mut [u8]) -> io::Result<()> {
        self.send_read(at, into.len() as u32)?;
        self.answer()?;
        self.data(into)
    }

    pub fn write(&mut self, at: u64, data: &[u8], durable: bool) -> io::Result<()> {
        self.send_write(at, data, durable)?;
        self.answer().map(|_| ())
    }

    pub fn zero(&mut self, at: u64, length: u32) -> io::Result<()> {
        self.send(WRITE_ZEROES, 0, at, length, &[])?;
        self.answer().map(|_| ())
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.send_flush()?;
        self.answer().map(|_| ())
    }
}
