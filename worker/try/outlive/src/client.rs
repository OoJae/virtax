//! The client outside, and its log. It runs on the host, which never loses
//! power, and reaches the machine the way its users do.
//!
//! The log is one line for each thing that happened, in the order it happened:
//!
//! - `S time client number hash`: written *before* the write leaves
//! - `A time client number run who place`: written *after* the whole answer is
//!   read. Only this counts as an answer.
//! - `X time client number why`: the connection ended or no answer came in
//!   time. The write may be there or not.
//! - `D time dump`, `E time dump next`: a dump was asked for, and is complete
//! - `M time words`: what the script did, `cut ...` among it
//!
//! Times are microseconds since 1970. The order of the lines counts, not the
//! times: each line is one write to a file opened for appending.

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::dice::{Dice, fresh};

pub struct Log {
    path: PathBuf,
    file: File,
}

impl Log {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: path.to_owned(),
            file,
        })
    }

    /// Adds a line: `kind`, the time, `rest`.
    pub fn say(&self, kind: char, rest: std::fmt::Arguments<'_>) -> io::Result<()> {
        self.say_of(now(), kind, rest)
    }

    /// Adds a line about something that was at `time`, in microseconds since 1970.
    pub fn say_of(&self, time: u128, kind: char, rest: std::fmt::Arguments<'_>) -> io::Result<()> {
        let line = format!("{kind} {time} {rest}\n");
        (&self.file).write_all(line.as_bytes())
    }

    /// Where dump `number` lies.
    pub fn dump(&self, number: u64) -> PathBuf {
        dump_beside(&self.path, number)
    }
}

pub fn dump_beside(log: &Path, number: u64) -> PathBuf {
    let mut path = log.as_os_str().to_owned();
    path.push(format!(".dump-{number}"));
    path.into()
}

fn now() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_micros())
}

pub struct Load {
    /// `address:port`.
    pub to: String,
    /// How many write at once, each one write at a time.
    pub clients: u64,
    pub pause: Duration,
    /// After this long without an answer the client gives the write up.
    pub patience: Duration,
}

fn connect(to: &str, patience: Duration) -> io::Result<TcpStream> {
    let address = to
        .to_socket_addrs()?
        .next()
        .ok_or(io::ErrorKind::AddrNotAvailable)?;
    let stream = TcpStream::connect_timeout(&address, patience)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(patience))?;
    stream.set_write_timeout(Some(patience))?;
    Ok(stream)
}

/// Writes until `stop`. Fails only if the log does: without it nothing counts.
pub fn write(log: &Arc<Log>, load: &Load, stop: &Arc<AtomicBool>) -> io::Result<()> {
    // Names no earlier run of the client had.
    let first = now() as u64 / 1000 * 1000;
    let seed = fresh()?;
    let threads: Vec<_> = (0..load.clients)
        .map(|nth| {
            let (log, stop, to) = (log.clone(), stop.clone(), load.to.clone());
            let (pause, patience, dice) =
                (load.pause, load.patience, Dice::of(seed, "client", nth));
            std::thread::spawn(move || one(&log, first + nth, dice, &to, pause, patience, &stop))
        })
        .collect();
    threads.into_iter().try_for_each(|thread| {
        thread
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("a client panicked")))
    })
}

/// How long a client that got no answer waits before it connects again: not at all
/// at first, then twice as long each time.
const AGAIN_AFTER: Duration = Duration::from_millis(10);
const AGAIN_AT_MOST: Duration = Duration::from_millis(160);

fn one(
    log: &Log,
    client: u64,
    mut dice: Dice,
    to: &str,
    pause: Duration,
    patience: Duration,
    stop: &AtomicBool,
) -> io::Result<()> {
    let mut number = 0;
    let mut again = AGAIN_AFTER;
    while !stop.load(Ordering::SeqCst) {
        // A machine that boots refuses whoever connects until its service is there.
        // Without a pause that is all it has time for: a boot of ten seconds, three
        // levels deep, took fifty.
        if again > AGAIN_AFTER {
            std::thread::sleep(again);
        }
        again = (again * 2).min(AGAIN_AT_MOST);
        let Ok(stream) = connect(to, patience) else {
            continue;
        };
        let mut answers = BufReader::new(&stream);
        while !stop.load(Ordering::SeqCst) {
            // A number is used once. A write given up is never sent again.
            number += 1;
            let hash = dice.throw();
            log.say('S', format_args!("{client} {number} {hash:016x}"))?;
            let mut line = String::new();
            let asked = (&stream)
                .write_all(format!("W {client} {number} {hash:016x}\n").as_bytes())
                .and_then(|()| answers.read_line(&mut line));
            let answer = line
                .strip_prefix(&format!("A {client} {number} "))
                .and_then(|rest| rest.strip_suffix('\n'));
            match (asked, answer) {
                (Ok(_), Some(answer)) => {
                    log.say('A', format_args!("{client} {number} {answer}"))?
                }
                (Ok(_), None) => {
                    log.say('X', format_args!("{client} {number} ended"))?;
                    break;
                }
                (Err(error), _) => {
                    log.say('X', format_args!("{client} {number} {:?}", error.kind()))?;
                    break;
                }
            }
            again = AGAIN_AFTER;
            std::thread::sleep(pause);
        }
    }
    Ok(())
}

/// How many seconds after a server's death an answer of it may still arrive: far
/// longer than one is on its way, and no standby takes over sooner.
const ON_ITS_WAY: f64 = 0.5;

/// Waits until a process of the service has answered that had not before the
/// last fault in the log that can end one. Gives the seconds that took. The number of its run
/// says nothing here: a disk that loses what was synced gives a number twice.
///
/// With `kept` it waits for the same process instead, the one that answered last
/// before the fault: its machine went on with its memory. Any other one is an
/// error. What was still on its way when the fault came is no answer of a server
/// that took over, so an answer counts from [`ON_ITS_WAY`] on.
pub fn back(log: &Path, wait: Duration, kept: bool) -> io::Result<f64> {
    let until = Instant::now() + wait;
    let mut lines = BufReader::new(File::open(log)?);
    let mut line = String::new();
    // Who has answered, and the last cut: when it was, and how long it took
    // until somebody new answered.
    let (mut known, mut cut) = (HashSet::new(), None);
    // Who answered last, and who did when the fault came.
    let (mut last, mut before) = (None::<String>, None);
    loop {
        // The end of the log may be half a line for a moment.
        if lines.read_line(&mut line)? == 0 || !line.ends_with('\n') {
            // Only at the end is it sure that no later cut stands in the log.
            if let Some((_, Some(took))) = cut {
                return Ok(took);
            }
            if Instant::now() > until {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "no answer of a new run",
                ));
            }
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        let time = words
            .get(1)
            .and_then(|time| time.parse::<f64>().ok())
            .unwrap_or(0.0);
        match words.as_slice() {
            // Each of these can end what answers: the power, a server that
            // hangs, a link, the machine's own process.
            ["M", _, "cut" | "freeze", ..]
            | ["M", _, "link", "cut", ..]
            | ["M", _, "kill", _, "vmm"] => {
                cut = Some((time, None));
                before.clone_from(&last);
            }
            ["A", _, _, _, _, who, _] => {
                let new = known.insert((*who).to_owned());
                if let Some((since, took @ None)) = &mut cut {
                    let after = (time - *since) / 1e6;
                    if kept && before.as_deref() != Some(who) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "after {after:.1} s another process answered: the machine started again"
                            ),
                        ));
                    }
                    if new || kept && after >= ON_ITS_WAY {
                        *took = Some(after);
                    }
                }
                last = Some((*who).to_owned());
            }
            _ => {}
        }
        line.clear();
    }
}

/// How long the answers took to the writes sent since the last mark of any
/// kind, in milliseconds, shortest first.
pub fn took(log: &Path) -> io::Result<Vec<f64>> {
    let (mut sent, mut took) = (HashMap::new(), Vec::new());
    for line in std::fs::read_to_string(log)?.lines() {
        let words: Vec<&str> = line.split(' ').collect();
        match words.as_slice() {
            ["M", ..] => {
                sent.clear();
                took.clear();
            }
            ["S", time, client, number, _] => {
                sent.insert(
                    (client.to_string(), number.to_string()),
                    time.parse::<f64>().unwrap_or(0.0),
                );
            }
            ["A", time, client, number, ..] => {
                if let Some(since) = sent.remove(&(client.to_string(), number.to_string())) {
                    took.push((time.parse::<f64>().unwrap_or(0.0) - since) / 1e3);
                }
            }
            _ => {}
        }
    }
    took.sort_by(f64::total_cmp);
    Ok(took)
}

/// Asks the service what is there, until it says so or `wait` is over. What
/// earlier dumps have seen is not sent again if the service's digest shows
/// that nothing of it changed, unless `whole` asks for it.
pub fn dump(log: &Log, to: &str, wait: Duration, whole: bool) -> io::Result<u64> {
    let number = (1..)
        .find(|number| !log.dump(*number).exists())
        .unwrap_or(1);
    let before = number.checked_sub(1).filter(|before| *before > 0 && !whole);
    let seen = before.and_then(|before| last(&log.dump(before)));
    let until = Instant::now() + wait;
    // At level `continue` an answer of a machine whose server has too much to do
    // can take half a minute, and one asked anew has to wait from the beginning.
    let patience = (wait / 2).max(Duration::from_secs(10));
    let path = log.dump(number);
    let part = path.with_extension("part");
    log.say('D', format_args!("{number}"))?;
    loop {
        let next =
            ask(to, seen.as_ref(), &part, patience).or_else(|error| match (&seen, error.kind()) {
                // Something before the last dump is not what it was: all of it.
                (Some(_), io::ErrorKind::InvalidData) => ask(to, None, &part, patience),
                _ => Err(error),
            });
        match next {
            Ok(next) => {
                std::fs::rename(&part, &path)?;
                log.say('E', format_args!("{number} {next}"))?;
                return Ok(next);
            }
            Err(error) if Instant::now() > until => return Err(error),
            Err(_) => std::thread::sleep(Duration::from_millis(200)),
        }
    }
}

/// The end of a complete dump: the next place, and the digest before it.
fn last(dump: &Path) -> Option<(u64, String)> {
    let text = std::fs::read_to_string(dump).ok()?;
    let mut words = text.trim_end().rsplit('\n').next()?.split(' ');
    match (words.next()?, words.next()?, words.next()?) {
        ("E", next, digest) => Some((next.parse().ok()?, digest.to_owned())),
        _ => None,
    }
}

fn ask(to: &str, seen: Option<&(u64, String)>, into: &Path, patience: Duration) -> io::Result<u64> {
    let stream = connect(to, patience)?;
    let (from, digest) = seen.map_or((0, "0000000000000000"), |(next, digest)| {
        (*next, digest.as_str())
    });
    (&stream).write_all(format!("D {from}\n").as_bytes())?;
    let mut out = io::BufWriter::new(File::create(into)?);
    for (nth, line) in BufReader::new(&stream).lines().enumerate() {
        let line = line?;
        if nth == 0 && line != format!("C {from} {digest}") {
            return Err(io::ErrorKind::InvalidData.into());
        }
        writeln!(out, "{line}")?;
        if let Some(rest) = line.strip_prefix("E ") {
            out.flush()?;
            let next = rest.split(' ').next().and_then(|next| next.parse().ok());
            return next.ok_or_else(|| io::ErrorKind::InvalidInput.into());
        }
    }
    Err(io::ErrorKind::UnexpectedEof.into())
}

/// What the service saw of the pages it keeps in its memory.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Seen {
    pub rounds: u64,
    pub looked: u64,
    pub written: u64,
    pub wrong: u64,
    /// The first ones, as `memory::Wrong` says them.
    pub pages: Vec<String>,
}

fn seen(lines: impl Iterator<Item = io::Result<String>>) -> io::Result<Seen> {
    let mut seen = Seen::default();
    for line in lines {
        let line = line?;
        let bad = || io::Error::new(io::ErrorKind::InvalidData, line.clone());
        match line.split_once(' ').unwrap_or((&line, "")) {
            ("M", numbers) => {
                let numbers = numbers.split(' ').map(str::parse::<u64>);
                let numbers = numbers.collect::<Result<Vec<_>, _>>();
                match numbers.map_err(|_| bad())?.as_slice() {
                    [rounds, looked, written, wrong] => {
                        (seen.rounds, seen.looked) = (*rounds, *looked);
                        (seen.written, seen.wrong) = (*written, *wrong);
                    }
                    _ => return Err(bad()),
                }
            }
            ("Q", page) => seen.pages.push(page.to_owned()),
            ("E", _) => return Ok(seen),
            _ => return Err(bad()),
        }
    }
    Err(io::ErrorKind::UnexpectedEof.into())
}

/// Asks the service what it saw of its pages, once it has read all of them twice
/// from now on: one round may have begun before.
pub fn memory(to: &str, wait: Duration) -> io::Result<Seen> {
    let until = Instant::now() + wait;
    let ask = || {
        let stream = connect(to, Duration::from_secs(10))?;
        (&stream).write_all(b"M\n")?;
        seen(BufReader::new(&stream).lines())
    };
    let (mut first, mut rounds) = (None, 0);
    loop {
        match ask() {
            Ok(seen) => {
                let from = *first.get_or_insert(seen.rounds);
                rounds = seen.rounds - from;
                if rounds >= 2 || seen.wrong > 0 {
                    return Ok(seen);
                }
            }
            Err(error) if Instant::now() >= until => return Err(error),
            Err(_) => {}
        }
        if Instant::now() >= until {
            let why = format!("it was read to its end {rounds} times in {wait:?}, and not twice");
            return Err(io::Error::new(io::ErrorKind::TimedOut, why));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The log is longer than what is read at once, and one of its lines ends
    /// just there.
    #[test]
    fn only_an_answer_after_the_last_cut_counts() {
        let path = std::env::temp_dir().join(format!("outlive-back-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let log = Log::open(&path).unwrap();
        let soon = Duration::from_millis(30);
        assert!(back(&path, soon, false).is_err());
        log.say('A', format_args!("1 1 1 0a 1")).unwrap();
        log.say('M', format_args!("cut d1 1 none")).unwrap();
        assert!(
            back(&path, soon, false).is_err(),
            "nobody has answered since"
        );
        for number in 2..2000 {
            log.say('A', format_args!("1 {number} 1 0b 1")).unwrap();
        }
        assert!(back(&path, soon, false).is_ok());
        for _ in 0..60 {
            log.say('M', format_args!("cut d1 2 none")).unwrap();
            assert!(back(&path, soon / 30, false).is_err());
            // Another length each time.
            log.say('X', format_args!("1 1 x")).unwrap();
        }
        log.say('A', format_args!("1 2000 1 0b 1")).unwrap();
        assert!(
            back(&path, soon, false).is_err(),
            "it had answered before the cut"
        );
        log.say('A', format_args!("1 2001 1 0c 1")).unwrap();
        assert!(back(&path, soon, false).is_ok());
        for (nth, mark) in ["freeze w1", "link cut w1", "kill w1 vmm"]
            .iter()
            .enumerate()
        {
            log.say('M', format_args!("{mark}")).unwrap();
            log.say('M', format_args!("recover w2")).unwrap();
            assert!(back(&path, soon, false).is_err(), "{mark}");
            log.say('A', format_args!("1 3000 1 1{nth} 1")).unwrap();
            log.say('M', format_args!("link heal")).unwrap();
            assert!(back(&path, soon, false).is_ok(), "{mark}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn a_machine_that_was_kept_answers_as_the_process_from_before() {
        let path = std::env::temp_dir().join(format!("outlive-kept-{}", std::process::id()));
        let kept = |log: &str| {
            std::fs::write(&path, log).unwrap();
            back(&path, Duration::ZERO, true).map_err(|error| error.kind())
        };
        let before = "A 1000000 1 1 1 0a 1\nA 1000001 1 2 2 0b 2\nM 2000000 cut w1 1 mix\n";
        let late = format!("{before}A 2000900 1 3 2 0b 3\nM 2001000 dead w1\n");
        assert_eq!(
            kept(&late),
            Err(io::ErrorKind::TimedOut),
            "it was on its way"
        );
        let on = format!("{late}A 4500000 1 4 2 0b 4\n");
        assert_eq!(kept(&on), Ok(2.5));
        for other in ["0a", "0c"] {
            let again = format!("{late}A 4500000 1 4 3 {other} 4\n");
            assert_eq!(kept(&again), Err(io::ErrorKind::InvalidData), "{other}");
        }
        // Once it went on, what comes later is no matter of this cut.
        assert_eq!(kept(&format!("{on}A 5000000 1 5 3 0c 5\n")), Ok(2.5));
        std::fs::remove_file(&path).unwrap();
    }

    /// That a server is off is sure only once it has been silent for a while,
    /// and by then it has been off for as long.
    #[test]
    fn a_cut_counts_from_when_it_was_and_not_from_when_it_was_seen() {
        let path = std::env::temp_dir().join(format!("outlive-seen-{}", std::process::id()));
        std::fs::write(&path, "A 1000000 1 1 1 0a 1\n").unwrap();
        let log = Log::open(&path).unwrap();
        let cut = now() - 3_000_000;
        log.say_of(cut, 'M', format_args!("cut w1 1 mix")).unwrap();
        log.say_of(cut, 'M', format_args!("dead w1")).unwrap();
        log.say('A', format_args!("1 2 1 0a 2")).unwrap();
        let took = back(&path, Duration::ZERO, true).unwrap();
        assert!((3.0..4.0).contains(&took), "{took}");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn what_the_service_saw_of_its_pages_is_read_as_it_tells_it() {
        let lines = |text: &'static str| seen(text.lines().map(|line| Ok(line.to_owned())));
        let told = Seen {
            rounds: 3,
            looked: 700,
            written: 90,
            wrong: 1,
            pages: vec!["7 40 31 511 true".to_owned()],
        };
        assert_eq!(
            lines("M 3 700 90 1\nQ 7 40 31 511 true\nE\n").unwrap(),
            told
        );
        for cut_short in ["M 3 700 90 1\n", "M 3 700\nE\n", ""] {
            assert!(lines(cut_short).is_err(), "{cut_short:?}");
        }
    }

    #[test]
    fn only_what_was_sent_after_the_last_mark_is_timed() {
        let path = std::env::temp_dir().join(format!("outlive-took-{}", std::process::id()));
        let log = "S 1000 1 1 0a\nS 2000 1 2 0a\nA 3000 1 1 1 0a 1\nM 4000 watch\nA 5000 1 2 1 0a 2\n\
                   S 6000 1 3 0a\nS 6000 2 1 0a\nA 9500 2 1 1 0a 4\nA 8000 1 3 1 0a 3\nS 9000 1 4 0a\n";
        std::fs::write(&path, log).unwrap();
        assert_eq!(took(&path).unwrap(), [2.0, 3.5]);
        std::fs::remove_file(&path).unwrap();
    }
}
