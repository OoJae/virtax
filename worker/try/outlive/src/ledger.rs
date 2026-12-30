//! The service inside the machine: it writes a record, syncs it, and only then
//! answers. With a second disk it does the same there before it answers.
//!
//! The records lie one after the other, each in a sector of its own, so that
//! no disk tears one. Each holds a sum over the whole of it and a link: a hash
//! over the record and the link of the one before. When the service starts it
//! reads the records as far as each follows the one before it. What lies
//! behind that was never synced, or the disk has lost something, and then an
//! answered write is missing and the judge says so.
//!
//! One line in, one or more lines back:
//!
//! - `W client number hash`: writes. `A client number run who place`
//! - `M`: what it saw of the pages it keeps ([`crate::memory`])
//! - `D from`: what is there. `C from digest`, a line for each place from
//!   `from` on, `E next digest`
//!
//! The lines of a dump:
//!
//! - `R place kind run who client number hash link where`. `kind` is `s` for a
//!   start of the service and `w` for a write, `where` is `both` or, if the
//!   second disk has not got it, `first`.
//! - `B place`: no record is there any more, although the service has read or
//!   written one.
//! - `K place`: when the service started, the second disk had a record there
//!   and the first had none.
//!
//! A digest stands for every place before it, as this run of the service read
//! them from the disk when it started. Two that are the same mean that nothing
//! before that place has changed.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::dice::{Dice, fresh, hash};
use crate::memory::Watched;
use crate::nbd::Client;

pub const RECORD: usize = 512;

/// So many places are read, synced and sent at once in a dump. Whoever asked
/// does not wait for ever for the next line, and all of a long one takes long.
const AT_ONCE: u64 = 1024;
const MAGIC: &[u8; 8] = b"OUTLIVE1";

/// How far behind the end of the first disk the second one is looked at.
const LOOK: u64 = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record {
    pub place: u64,
    /// The first record of a run of the service, no client's.
    pub start: bool,
    /// How many times the service has started on this disk.
    pub run: u64,
    /// A number drawn when the process started: two that run at once from the
    /// same disk have the same `run` and not the same `who`.
    pub who: u64,
    pub client: u64,
    pub number: u64,
    pub hash: u64,
    pub link: u64,
}

impl Record {
    /// The link of this record behind one with the link `before`.
    pub fn linked(&self, before: u64) -> u64 {
        let mut bytes = [0; 56];
        let fields = [
            self.place,
            u64::from(self.start),
            self.run,
            self.who,
            self.client,
            self.number,
            self.hash,
        ];
        for (part, field) in bytes.chunks_mut(8).zip(fields) {
            part.copy_from_slice(&field.to_le_bytes());
        }
        hash(before, &bytes)
    }

    /// Whether this record can be the one behind `before`, or the first.
    pub fn follows(&self, before: Option<&Self>) -> bool {
        match before {
            None => self.start && self.link == self.linked(0),
            Some(before) => {
                let same = (self.run, self.who) == (before.run, before.who) && !self.start;
                let next = self.run == before.run + 1 && self.start;
                self.link == self.linked(before.link)
                    && self.place == before.place + 1
                    && (same || next)
            }
        }
    }

    pub fn bytes(&self) -> [u8; RECORD] {
        let mut bytes = [0; RECORD];
        bytes[..8].copy_from_slice(MAGIC);
        let fields = [
            u64::from(self.start),
            self.run,
            self.who,
            self.place,
            self.client,
            self.number,
            self.hash,
            self.link,
        ];
        for (part, field) in bytes[8..72].chunks_mut(8).zip(fields) {
            part.copy_from_slice(&field.to_le_bytes());
        }
        let mut dice = Dice::new(self.hash);
        for part in bytes[80..].chunks_mut(8) {
            part.copy_from_slice(&dice.throw().to_le_bytes());
        }
        let sum = sum(&bytes);
        bytes[72..80].copy_from_slice(&sum.to_le_bytes());
        bytes
    }

    pub fn read(bytes: &[u8; RECORD]) -> Option<Self> {
        let field = |at: usize| {
            let mut field = [0; 8];
            field.copy_from_slice(&bytes[at..at + 8]);
            u64::from_le_bytes(field)
        };
        (&bytes[..8] == MAGIC && field(72) == sum(bytes)).then(|| Self {
            start: field(8) == 1,
            run: field(16),
            who: field(24),
            place: field(32),
            client: field(40),
            number: field(48),
            hash: field(56),
            link: field(64),
        })
    }
}

fn sum(bytes: &[u8; RECORD]) -> u64 {
    hash(hash(1, &bytes[..72]), &bytes[80..])
}

/// The digest of a place that holds a record with this link, or none, behind
/// places with the digest `before`.
pub fn digest(before: u64, link: Option<u64>) -> u64 {
    hash(before, &link.map(u64::to_le_bytes).unwrap_or_default())
}

/// Where records lie.
pub trait Store: Send + Sync {
    /// None behind the end.
    fn read(&self, place: u64) -> io::Result<Option<[u8; RECORD]>>;
    fn write(&self, place: u64, record: &[u8; RECORD]) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
}

/// A file in the machine.
pub struct InFile(File);

impl InFile {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.sync_all()?;
        // A file whose name was not synced can be gone after a power cut.
        if let Some(directory) = path
            .parent()
            .filter(|directory| !directory.as_os_str().is_empty())
        {
            File::open(directory)?.sync_all()?;
        }
        Ok(Self(file))
    }
}

impl Store for InFile {
    fn read(&self, place: u64) -> io::Result<Option<[u8; RECORD]>> {
        let mut bytes = [0; RECORD];
        match self.0.read_exact_at(&mut bytes, place * RECORD as u64) {
            Ok(()) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn write(&self, place: u64, record: &[u8; RECORD]) -> io::Result<()> {
        self.0.write_all_at(record, place * RECORD as u64)
    }

    fn sync(&self) -> io::Result<()> {
        self.0.sync_data()
    }
}

/// The disk itself, without a machine in between: a machine on paper, for the
/// lab's test of itself. As in a machine, writes go on while a sync waits.
pub struct OnDisk {
    size: u64,
    to: Mutex<Client>,
    asked: Arc<Mutex<HashMap<u64, Asked>>>,
}

/// How long the answer is, and who waits for it.
type Asked = (usize, Sender<io::Result<Vec<u8>>>);

fn lock<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

impl OnDisk {
    pub fn open(address: &str, name: &str) -> io::Result<Self> {
        let to = Client::connect(address, name)?;
        let mut from = to.again()?;
        let asked = Arc::new(Mutex::new(HashMap::<u64, Asked>::new()));
        let answers = asked.clone();
        std::thread::spawn(move || {
            while let Ok((which, error)) = from.head() {
                let Some((length, to)) = lock(&answers).remove(&which) else {
                    break;
                };
                let mut data = vec![0; if error == 0 { length } else { 0 }];
                let read = from.data(&mut data);
                let _ = to.send(match error {
                    0 => read.map(|()| data),
                    error => Err(io::Error::from_raw_os_error(error as i32)),
                });
            }
            // Whoever still waits hears that nobody will answer.
            lock(&answers).clear();
        });
        Ok(Self {
            size: to.size(),
            to: Mutex::new(to),
            asked,
        })
    }

    fn ask(
        &self,
        length: usize,
        send: impl FnOnce(&mut Client) -> io::Result<u64>,
    ) -> io::Result<Vec<u8>> {
        let (to, answer) = channel();
        {
            let mut client = lock(&self.to);
            lock(&self.asked).insert(client.next(), (length, to));
            send(&mut client)?;
        }
        answer
            .recv()
            .unwrap_or_else(|_| Err(io::ErrorKind::ConnectionAborted.into()))
    }
}

impl Store for OnDisk {
    fn read(&self, place: u64) -> io::Result<Option<[u8; RECORD]>> {
        if (place + 1) * RECORD as u64 > self.size {
            return Ok(None);
        }
        let data = self.ask(RECORD, |client| {
            client.send_read(place * RECORD as u64, RECORD as u32)
        })?;
        let mut bytes = [0; RECORD];
        bytes.copy_from_slice(&data);
        Ok(Some(bytes))
    }

    fn write(&self, place: u64, record: &[u8; RECORD]) -> io::Result<()> {
        self.ask(0, |client| {
            client.send_write(place * RECORD as u64, record, false)
        })
        .map(|_| ())
    }

    fn sync(&self) -> io::Result<()> {
        self.ask(0, Client::send_flush).map(|_| ())
    }
}

pub struct Ledger {
    stores: Vec<Box<dyn Store>>,
    end: Mutex<End>,
    run: u64,
    who: u64,
    /// Answers are not held back for a sync: a service that is broken on
    /// purpose, which the judge must catch.
    early: bool,
    /// Places the second disk had when this run began, and the first had not.
    crossed: Vec<u64>,
    /// The pages it keeps, if it was told to.
    watched: Option<Arc<Watched>>,
}

struct End {
    /// The link of the last record.
    link: u64,
    /// The digest behind each place.
    digests: Vec<u64>,
}

impl End {
    fn next(&self) -> u64 {
        self.digests.len() as u64
    }

    /// The digest of everything before `place`.
    fn before(&self, place: u64) -> u64 {
        place
            .checked_sub(1)
            .and_then(|place| self.digests.get(place as usize))
            .copied()
            .unwrap_or(0)
    }

    fn push(&mut self, link: u64) {
        self.link = link;
        self.digests
            .push(digest(self.before(self.next()), Some(link)));
    }
}

impl Ledger {
    /// Reads what is there and begins a new run behind it.
    pub fn open(stores: Vec<Box<dyn Store>>, early: bool) -> io::Result<Self> {
        let mut end = End {
            link: 0,
            digests: Vec::new(),
        };
        let mut last = None;
        while let Some(record) =
            at(&*stores[0], end.next())?.filter(|record| record.follows(last.as_ref()))
        {
            end.push(record.link);
            last = Some(record);
        }
        let mut crossed = Vec::new();
        for store in &stores[1..] {
            for place in end.next()..end.next() + LOOK {
                if at(&**store, place)?.is_some() {
                    crossed.push(place);
                }
            }
        }
        let run = last.map_or(0, |last| last.run) + 1;
        let ledger = Self {
            stores,
            end: Mutex::new(end),
            run,
            who: fresh()?,
            early,
            crossed,
            watched: None,
        };
        ledger.append(true, 0, 0, 0)?;
        ledger.sync()?;
        Ok(ledger)
    }

    pub fn run(&self) -> u64 {
        self.run
    }

    /// Whoever asks is told of these pages too.
    pub fn watches(&mut self, watched: Arc<Watched>) {
        self.watched = Some(watched);
    }

    /// Everything written so far is on every disk.
    pub fn sync(&self) -> io::Result<()> {
        self.stores.iter().try_for_each(|store| store.sync())
    }

    fn append(&self, start: bool, client: u64, number: u64, hash: u64) -> io::Result<Record> {
        let mut record = Record {
            place: 0,
            start,
            run: self.run,
            who: self.who,
            client,
            number,
            hash,
            link: 0,
        };
        for (nth, store) in self.stores.iter().enumerate() {
            if nth == 0 {
                // In the order of their places, so that a sync of one covers
                // all before it and no hole is ever safe.
                let mut end = lock(&self.end);
                record.place = end.next();
                record.link = record.linked(end.link);
                store.write(record.place, &record.bytes())?;
                end.push(record.link);
            } else {
                store.write(record.place, &record.bytes())?;
            }
            if !self.early {
                store.sync()?;
            }
        }
        Ok(record)
    }

    /// The lines of a dump from place `from` on.
    fn dump(&self, from: u64, out: &mut impl Write) -> io::Result<()> {
        let (from, before, next) = {
            let end = lock(&self.end);
            let from = from.min(end.next());
            (from, end.before(from), end.next())
        };
        let mut said = Vec::new();
        writeln!(said, "C {from} {before:016x}")?;
        let mut sum = before;
        for place in from..next {
            if place > from && (place - from) % AT_ONCE == 0 {
                self.show(&mut said, out)?;
            }
            let there = self
                .stores
                .iter()
                .map(|store| at(&**store, place))
                .collect::<io::Result<Vec<_>>>()?;
            sum = digest(sum, there[0].map(|record| record.link));
            let Some(r) = there[0] else {
                writeln!(said, "B {place}")?;
                continue;
            };
            let kind = if r.start { 's' } else { 'w' };
            let on = if there.iter().all(|other| *other == Some(r)) {
                "both"
            } else {
                "first"
            };
            writeln!(
                said,
                "R {place} {kind} {} {:016x} {} {} {:016x} {:016x} {on}",
                r.run, r.who, r.client, r.number, r.hash, r.link
            )?;
        }
        for place in &self.crossed {
            writeln!(said, "K {place}")?;
        }
        writeln!(said, "E {next} {sum:016x}")?;
        self.show(&mut said, out)
    }

    /// Sends what was read. Whoever has seen a record may count on it. A read also
    /// finds what is written and not synced yet, and on the second disk that can be
    /// there since a moment ago: so the sync comes between the two.
    fn show(&self, said: &mut Vec<u8>, out: &mut impl Write) -> io::Result<()> {
        self.sync()?;
        out.write_all(said)?;
        said.clear();
        out.flush()
    }

    fn answer(&self, line: &str, out: &mut impl Write) -> io::Result<()> {
        let words: Vec<&str> = line.split_whitespace().collect();
        let number = |word: &str| {
            word.parse::<u64>()
                .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
        };
        match words.as_slice() {
            ["W", client, of, hash] => {
                let hash = u64::from_str_radix(hash, 16)
                    .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
                let record = self
                    .append(false, number(client)?, number(of)?, hash)
                    .unwrap_or_else(|error| {
                        // After a sync that failed nothing is known of what was
                        // written before it. The next run reads the disk again.
                        eprintln!("ledgerd: the disk failed: {error}");
                        std::process::exit(3)
                    });
                writeln!(
                    out,
                    "A {client} {of} {} {:016x} {}",
                    self.run, self.who, record.place
                )?;
            }
            ["D", from] => self.dump(number(from)?, out)?,
            ["M"] => match &self.watched {
                Some(watched) => watched.tell(out)?,
                None => return Err(io::ErrorKind::Unsupported.into()),
            },
            _ => return Err(io::ErrorKind::InvalidData.into()),
        }
        out.flush()
    }

    /// Answers whoever connects, until the process ends.
    pub fn serve(self: Arc<Self>, listener: &TcpListener) {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let ledger = self.clone();
            std::thread::spawn(move || {
                // A connection that breaks is the client's to notice.
                let _ = ledger.talk(&stream);
            });
        }
    }

    fn talk(&self, stream: &TcpStream) -> io::Result<()> {
        stream.set_nodelay(true)?;
        let mut out = BufWriter::new(stream);
        for line in BufReader::new(stream).lines() {
            self.answer(&line?, &mut out)?;
        }
        Ok(())
    }

    /// Syncs every so often, for a ledger that answers early.
    pub fn sync_every(self: Arc<Self>, pause: Duration) {
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(pause);
                if self.sync().is_err() {
                    std::process::exit(3);
                }
            }
        });
    }
}

/// The record at `place`, if one is there.
fn at(store: &dyn Store, place: u64) -> io::Result<Option<Record>> {
    Ok(store
        .read(place)?
        .and_then(|bytes| Record::read(&bytes))
        .filter(|record| record.place == place))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Default)]
    struct InMemory(Arc<Mutex<Vec<[u8; RECORD]>>>);

    impl Store for InMemory {
        fn read(&self, place: u64) -> io::Result<Option<[u8; RECORD]>> {
            Ok(lock(&self.0).get(place as usize).copied())
        }

        fn write(&self, place: u64, record: &[u8; RECORD]) -> io::Result<()> {
            let mut all = lock(&self.0);
            let length = all.len().max(place as usize + 1);
            all.resize(length, [0; RECORD]);
            all[place as usize] = *record;
            Ok(())
        }

        fn sync(&self) -> io::Result<()> {
            Ok(())
        }
    }

    fn open(disks: &[&InMemory]) -> Ledger {
        Ledger::open(
            disks
                .iter()
                .map(|disk| Box::new((*disk).clone()) as Box<dyn Store>)
                .collect(),
            false,
        )
        .unwrap()
    }

    fn say(ledger: &Ledger, line: &str) -> Vec<String> {
        let mut out = Vec::new();
        ledger.answer(line, &mut out).unwrap();
        String::from_utf8(out)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn a_record_reads_back_and_a_changed_one_does_not() {
        let record = Record {
            place: 3,
            start: false,
            run: 2,
            who: 9,
            client: 5,
            number: 6,
            hash: 7,
            link: 8,
        };
        let bytes = record.bytes();
        assert_eq!(Record::read(&bytes), Some(record));
        for at in (0..80).chain((80..RECORD).step_by(37)) {
            let mut bytes = bytes;
            bytes[at] ^= 1;
            assert_eq!(Record::read(&bytes), None, "byte {at}");
        }
    }

    #[test]
    fn a_new_run_goes_on_behind_the_last_record_that_follows() {
        let disk = InMemory::default();
        let first = open(&[&disk]);
        for number in 1..=3 {
            assert!(
                say(&first, &format!("W 7 {number} ff"))[0]
                    .starts_with(&format!("A 7 {number} 1 "))
            );
        }
        // The third was never synced, and its place is empty after the cut.
        // Then the fourth place holds what was written behind it.
        say(&first, "W 7 4 ff");
        lock(&disk.0)[3] = [0; RECORD];
        let second = open(&[&disk]);
        assert_eq!(second.run(), 2);
        let lines = say(&second, "D 0");
        assert_eq!(lines.len(), 6, "{lines:?}");
        assert!(lines[4].starts_with("R 3 s 2 "), "{lines:?}");
        // What is left of the first run in the next place does not follow.
        assert_eq!(open(&[&disk]).run(), 3);
        assert_eq!(lock(&disk.0).len(), 5);
    }

    /// What was asked of a store, `r`ead, `w`rite or `s`ync, in order.
    #[derive(Clone, Default)]
    struct Told(InMemory, Arc<Mutex<String>>);

    impl Store for Told {
        fn read(&self, place: u64) -> io::Result<Option<[u8; RECORD]>> {
            lock(&self.1).push('r');
            self.0.read(place)
        }

        fn write(&self, place: u64, record: &[u8; RECORD]) -> io::Result<()> {
            lock(&self.1).push('w');
            self.0.write(place, record)
        }

        fn sync(&self) -> io::Result<()> {
            lock(&self.1).push('s');
            self.0.sync()
        }
    }

    #[test]
    fn a_dump_says_nothing_that_was_not_synced_after_it_was_read() {
        let disks = [Told::default(), Told::default()];
        let stores = disks
            .iter()
            .map(|disk| Box::new(disk.clone()) as Box<dyn Store>);
        let ledger = Ledger::open(stores.collect(), false).expect("opened");
        say(&ledger, "W 7 1 ff");
        for disk in &disks {
            lock(&disk.1).clear();
        }
        assert_eq!(say(&ledger, "D 0").len(), 4);
        for disk in &disks {
            assert_eq!(*lock(&disk.1), "rrs");
        }
    }

    /// Where it goes, with what was asked of the store before each piece came.
    struct Pieces(Arc<Mutex<String>>, Vec<(String, usize)>);

    impl Write for Pieces {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let asked = std::mem::take(&mut *lock(&self.0));
            let lines = bytes.iter().filter(|byte| **byte == b'\n').count();
            self.1.push((asked, lines));
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_long_dump_comes_in_pieces_and_each_is_synced_after_it_was_read() {
        let disk = Told::default();
        let ledger = Ledger::open(vec![Box::new(disk.clone())], false).expect("opened");
        // The start of the run is a record too.
        for number in 1..2 * AT_ONCE + 2 {
            say(&ledger, &format!("W 7 {number} ff"));
        }
        lock(&disk.1).clear();
        let mut out = Pieces(disk.1.clone(), Vec::new());
        ledger.dump(0, &mut out).expect("dumped");
        let (many, piece) = (AT_ONCE as usize, "r".repeat(AT_ONCE as usize) + "s");
        assert_eq!(
            out.1,
            [
                (piece.clone(), 1 + many),
                (piece, many),
                ("rrs".to_owned(), 2 + 1)
            ]
        );
    }

    #[test]
    fn a_dump_from_the_last_digest_on_is_the_rest_of_the_whole_one() {
        let disk = InMemory::default();
        let ledger = open(&[&disk]);
        say(&ledger, "W 1 1 aa");
        let first = say(&ledger, "D 0");
        assert_eq!(first[0], "C 0 0000000000000000");
        let end = first.last().unwrap().replace("E ", "C ");
        say(&ledger, "W 1 2 bb");
        let ledger = open(&[&disk]);
        let rest = say(&ledger, "D 2");
        assert_eq!(rest[0], end, "nothing before place 2 has changed");
        assert_eq!(say(&ledger, "D 0")[3..], rest[1..]);
        // One place before it changes, and the digest shows it.
        let mut other = Record::read(&lock(&disk.0)[1]).unwrap();
        other.number = 9;
        lock(&disk.0)[1] = other.bytes();
        assert_ne!(say(&open(&[&disk]), "D 2")[0], end);
    }

    #[test]
    fn the_second_disk_is_never_ahead_of_the_first() {
        let (first, second) = (InMemory::default(), InMemory::default());
        let ledger = open(&[&first, &second]);
        say(&ledger, "W 1 1 aa");
        assert!(
            say(&ledger, "D 0")
                .iter()
                .all(|line| !line.starts_with('R') || line.ends_with("both"))
        );
        lock(&second.0).pop();
        assert!(
            say(&open(&[&first, &second]), "D 0")[2].ends_with("first"),
            "legal: it was not answered"
        );
        lock(&first.0).truncate(1);
        let lines = say(&open(&[&first, &second]), "D 0");
        assert!(lines.contains(&"K 2".to_owned()), "{lines:?}");
    }
}
