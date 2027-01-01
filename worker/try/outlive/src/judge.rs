//! The verdict over a client's log and its dumps.
//!
//! What must hold after any number of power cuts:
//!
//! - an answered write is there, where the answer said (`lost`, `moved`)
//! - nothing is there that no client sent (`ghost`), or twice (`twice`)
//! - what a dump has shown stays (`back`): it was synced before it was shown
//! - the places of a client's answered writes rise (`order`)
//! - after an answer of one run of the service no older run answers a write
//!   sent later (`old`), and no two processes answer as one run (`split`)
//! - each record follows the one before it (`damaged`)
//! - with two disks: nothing on the second that the first has not (`crossed`),
//!   and an answered write on both (`lost`), for good
//!
//! A write without an answer may be there or not. Both are right.
//!
//! A service may be promised to outlive a cut only from some moment on. That is
//! the mark `promise`: what was broken before it is told and does not count.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::io;
use std::iter::{Enumerate, Peekable};
use std::path::{Path, PathBuf};
use std::str::Lines;

use crate::client::dump_beside;
use crate::ledger::{Record, digest};

/// How many of each kind are told in full.
const TOLD: usize = 5;

#[derive(Default, Debug)]
pub struct Verdict {
    pub answered: usize,
    pub unknown: usize,
    /// How many connections ended since the promise, or were given up.
    pub ended: usize,
    pub dumps: usize,
    pub runs: u64,
    pub records: usize,
    pub cuts: Vec<CutSeen>,
    /// Answered writes no dump after them has looked for.
    pub unchecked: usize,
    /// How long each answer took, in microseconds, in the order they came.
    pub took: Vec<u64>,
    problems: BTreeMap<&'static str, (usize, Vec<String>)>,
    /// How many there were of each kind before the promise.
    earlier: BTreeMap<&'static str, usize>,
}

#[derive(Debug)]
pub struct CutSeen {
    pub words: String,
    /// Seconds from the mark to the first answer the server that lost its
    /// power cannot have given: one of a process that had not answered before,
    /// or one to a write sent after that server was dead.
    pub back: Option<f64>,
    /// Problems first seen after this cut and before the next one.
    pub broken: usize,
    at: u128,
    /// Which mark `dead` in the log is this cut's.
    dead: Option<usize>,
}

struct Sent {
    at: u128,
    hash: u64,
    /// The newest run that had answered anybody before this was sent.
    newest: u64,
    /// How many marks `dead` stood in the log by then.
    deaths: usize,
    answered: Option<Place>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Place {
    place: u64,
    run: u64,
    who: u64,
}

type Name = (u64, u64);

#[derive(Default)]
struct Judge {
    verdict: Verdict,
    sent: HashMap<Name, Sent>,
    /// The newest run that has answered, and who answered as each run.
    newest: u64,
    who: HashMap<u64, u64>,
    /// Every process that has answered. One run may have two (`split`).
    known: HashSet<u64>,
    /// How many marks `dead` there were.
    deaths: usize,
    /// The last answered place of each client, and the write that is there.
    last: HashMap<u64, (u64, u64)>,
    /// Answered, and not yet looked for in a dump.
    open: Vec<Name>,
    /// How many of them there were when the dump under way was asked for.
    asked: Option<(u64, usize)>,
    /// What the dumps have shown, by place.
    shown: Vec<Option<(Record, bool)>>,
    digest: u64,
    /// The crossed places told, with the run that told them.
    crossed: BTreeSet<(u64, u64)>,
}

/// Reads `log` and the dumps beside it, and with it the logs of `others`, which
/// wrote to the same service at the same time. An error means that the files say
/// nothing, neither good nor bad.
pub fn judge(log: &Path, others: &[PathBuf]) -> io::Result<Verdict> {
    let mut judge = Judge::default();
    let logs: Vec<&Path> = std::iter::once(log)
        .chain(others.iter().map(PathBuf::as_path))
        .collect();
    let texts = logs.iter().map(std::fs::read_to_string);
    let texts = texts.collect::<io::Result<Vec<_>>>()?;
    let mut lines: Vec<_> = texts
        .iter()
        .map(|text| text.lines().enumerate().peekable())
        .collect();
    // Each in its own order, and of all of them the oldest line next.
    let next = |lines: &mut [Peekable<Enumerate<Lines<'_>>>]| {
        let heads = lines.iter_mut().enumerate();
        let heads = heads.filter_map(|(of, lines)| Some((time_of(lines.peek()?.1), of)));
        heads.min().map(|(_, of)| of)
    };
    while let Some(of) = next(&mut lines) {
        let Some((nth, line)) = lines[of].next() else {
            break;
        };
        judge.line(line, log).map_err(|error| {
            let at = format!("{}, line {}", logs[of].display(), nth + 1);
            io::Error::new(error.kind(), format!("{at}: {line}: {error}"))
        })?;
    }
    judge.verdict.unchecked = judge.open.len();
    judge.verdict.records = judge.shown.len();
    Ok(judge.verdict)
}

/// When a line of a log was written; one that does not say so comes at once.
fn time_of(line: &str) -> u128 {
    let time = line.split(' ').nth(1);
    time.and_then(|time| time.parse().ok()).unwrap_or(0)
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

fn number(word: &str) -> io::Result<u64> {
    word.parse().map_err(|_| bad("not a number"))
}

fn hex(word: &str) -> io::Result<u64> {
    u64::from_str_radix(word, 16).map_err(|_| bad("not a hash"))
}

impl Judge {
    fn problem(&mut self, kind: &'static str, what: impl FnOnce() -> String) {
        if let Some(cut) = self.verdict.cuts.last_mut() {
            cut.broken += 1;
        }
        let (count, told) = self.verdict.problems.entry(kind).or_default();
        *count += 1;
        if told.len() < TOLD {
            told.push(what());
        }
    }

    fn line(&mut self, line: &str, log: &Path) -> io::Result<()> {
        let mut parts = line.splitn(3, ' ');
        let (Some(kind), Some(time), Some(rest)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(bad("not a line of a log"));
        };
        let time: u128 = time.parse().map_err(|_| bad("no time"))?;
        let words: Vec<&str> = rest.split(' ').collect();
        match (kind, words.as_slice()) {
            ("S", [client, of, hash]) => {
                let sent = Sent {
                    at: time,
                    hash: hex(hash)?,
                    newest: self.newest,
                    deaths: self.deaths,
                    answered: None,
                };
                if self
                    .sent
                    .insert((number(client)?, number(of)?), sent)
                    .is_some()
                {
                    return Err(bad("one name for two writes"));
                }
            }
            ("A", [client, of, run, who, place]) => {
                let name = (number(client)?, number(of)?);
                let place = Place {
                    place: number(place)?,
                    run: number(run)?,
                    who: hex(who)?,
                };
                self.answer(name, place, time)?;
            }
            ("X", [..]) => {
                self.verdict.unknown += 1;
                self.verdict.ended += 1;
            }
            ("D", [dump]) => self.asked = Some((number(dump)?, self.open.len())),
            ("E", [dump, _]) => {
                let dump = number(dump)?;
                match self.asked.take() {
                    Some((asked, open)) if asked == dump => {
                        self.dump(&dump_beside(log, dump), open)?
                    }
                    _ => return Err(bad("a dump nobody asked for")),
                }
            }
            ("M", ["cut", ..]) => {
                self.verdict.cuts.push(CutSeen {
                    words: rest.to_owned(),
                    back: None,
                    broken: 0,
                    at: time,
                    dead: None,
                });
            }
            ("M", ["dead", server]) => {
                self.deaths += 1;
                let of = |cut: &&mut CutSeen| {
                    cut.dead.is_none() && cut.words.split(' ').nth(1) == Some(server)
                };
                if let Some(cut) = self.verdict.cuts.iter_mut().rfind(of) {
                    cut.dead = Some(self.deaths);
                }
            }
            ("M", ["promise", ..]) => self.promise(),
            ("M", _) => {}
            _ => return Err(bad("not understood")),
        }
        Ok(())
    }

    fn answer(&mut self, name: Name, place: Place, time: u128) -> io::Result<()> {
        let sent = self
            .sent
            .get_mut(&name)
            .ok_or_else(|| bad("an answer to nothing"))?;
        if sent.answered.replace(place).is_some() {
            return Err(bad("two answers to one write"));
        }
        let (newest, deaths) = (sent.newest, sent.deaths);
        self.verdict.answered += 1;
        self.verdict
            .took
            .push(u64::try_from(time.saturating_sub(sent.at)).unwrap_or(u64::MAX));
        self.open.push(name);
        let (client, of) = name;
        if place.run < newest {
            self.problem("old", || {
                format!(
                    "write {client}/{of} was answered by run {}, after run {newest} had answered",
                    place.run
                )
            });
        }
        if *self.who.entry(place.run).or_insert(place.who) != place.who {
            self.problem("split", || {
                format!(
                    "write {client}/{of}: two processes answer as run {}",
                    place.run
                )
            });
        }
        // What a dump had shown before the promise may only be answered now.
        let last = self.last.insert(client, (place.place, of));
        if let Some((before, _)) = last
            .filter(|(before, was)| *before >= place.place && (*before, *was) != (place.place, of))
        {
            self.problem("order", || {
                format!(
                    "write {client}/{of} is at {}, an earlier one at {before}",
                    place.place
                )
            });
        }
        self.newest = self.newest.max(place.run);
        // A machine that was being moved may have left the server before the cut
        // and answer on as if nothing had been.
        let fresh = self.known.insert(place.who);
        for cut in self
            .verdict
            .cuts
            .iter_mut()
            .filter(|cut| cut.back.is_none())
        {
            if fresh || cut.dead.is_some_and(|dead| dead <= deaths) {
                cut.back = Some(time.saturating_sub(cut.at) as f64 / 1e6);
            }
        }
        Ok(())
    }

    /// From here on it counts. A service that was not protected may have lost
    /// whole runs, and gives their numbers again: what holds is what the last
    /// dump has shown, so the script takes a whole one just before this mark.
    fn promise(&mut self) {
        for (kind, (count, _)) in std::mem::take(&mut self.verdict.problems) {
            *self.verdict.earlier.entry(kind).or_default() += count;
        }
        self.verdict.cuts.iter_mut().for_each(|cut| cut.broken = 0);
        self.verdict.ended = 0;
        let there = || self.shown.iter().flatten().map(|(record, _)| record);
        self.newest = there().map(|record| record.run).max().unwrap_or(0);
        self.who = there().map(|record| (record.run, record.who)).collect();
        self.last = there()
            .filter(|record| !record.start)
            .map(|record| (record.client, (record.place, record.number)))
            .collect();
        self.sent
            .values_mut()
            .filter(|sent| sent.answered.is_none())
            .for_each(|sent| sent.newest = 0);
    }

    /// Looks at a dump. `open` answered writes were there before it was asked
    /// for, and must be in it.
    fn dump(&mut self, path: &Path, open: usize) -> io::Result<()> {
        let text = std::fs::read_to_string(path)?;
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next().unwrap_or_default().split(' ').collect();
        let ["C", from, before] = head.as_slice() else {
            return Err(bad("a dump without a beginning"));
        };
        let from = number(from)?;
        let earlier = match (from, hex(before)?) {
            (0, _) => {
                self.digest = 0;
                std::mem::take(&mut self.shown)
            }
            (from, before) if from == self.shown.len() as u64 && before == self.digest => {
                Vec::new()
            }
            _ => return Err(bad("a dump that does not follow the one before it")),
        };
        let mut end = None;
        for line in lines {
            let words: Vec<&str> = line.split(' ').collect();
            match words.as_slice() {
                ["R", place, kind, run, who, client, of, hash, link, on] => {
                    let record = Record {
                        place: number(place)?,
                        start: *kind == "s",
                        run: number(run)?,
                        who: hex(who)?,
                        client: number(client)?,
                        number: number(of)?,
                        hash: hex(hash)?,
                        link: hex(link)?,
                    };
                    self.record(record, on)?;
                }
                ["B", place] if number(place)? == self.shown.len() as u64 => {
                    self.problem("damaged", || {
                        format!("the record at place {place} went while the service ran")
                    });
                    self.digest = digest(self.digest, None);
                    self.shown.push(None);
                }
                ["K", place] => {
                    let place = number(place)?;
                    // The service says it with every dump of the run that saw it.
                    if self.crossed.insert((self.verdict.runs, place)) {
                        self.problem("crossed", || {
                            format!("at a start the second disk had a record at place {place}, and the first none")
                        });
                    }
                }
                ["E", next, after] => end = Some((number(next)?, hex(after)?)),
                _ => return Err(bad("not a line of a dump")),
            }
        }
        if end != Some((self.shown.len() as u64, self.digest)) {
            return Err(bad("a dump that does not add up"));
        }
        self.verdict.dumps += 1;
        self.compare(&earlier);
        self.look_for(open, from);
        Ok(())
    }

    fn record(&mut self, record: Record, on: &str) -> io::Result<()> {
        if record.place != self.shown.len() as u64 {
            return Err(bad("a dump with a place left out"));
        }
        let before = self.shown.last().copied();
        let (client, of, place) = (record.client, record.number, record.place);
        if !record.start {
            match self.sent.get(&(client, of)) {
                Some(sent) if sent.hash == record.hash => {}
                _ => self.problem("ghost", || {
                    format!("write {client}/{of} at place {place} was never sent")
                }),
            }
        }
        // Behind a hole nothing is known of the link.
        let follows = match &before {
            None => record.follows(None),
            Some(None) => true,
            Some(Some((before, _))) => record.follows(Some(before)),
        };
        if !follows {
            self.problem("damaged", || {
                format!("the record at place {place} does not follow the one before it")
            });
        }
        self.verdict.runs = self.verdict.runs.max(record.run);
        self.digest = digest(self.digest, Some(record.link));
        self.shown.push(Some((record, on == "both")));
        Ok(())
    }

    /// Everything an earlier dump has shown must be in this one.
    fn compare(&mut self, earlier: &[Option<(Record, bool)>]) {
        for (place, was) in earlier.iter().enumerate() {
            let Some((was, was_on_all)) = was else {
                continue;
            };
            let (client, of) = (was.client, was.number);
            let is = self.shown.get(place).copied().flatten();
            if let Some((_, on_all)) = is.filter(|(is, _)| is == was) {
                if *was_on_all && !on_all {
                    self.problem("lost", || {
                        format!("write {client}/{of} at place {place} had been seen on every disk and is on one only")
                    });
                }
                continue;
            }
            let answered = self
                .sent
                .get(&(client, of))
                .is_some_and(|sent| sent.answered.is_some());
            self.problem(if answered { "lost" } else { "back" }, || {
                format!("write {client}/{of} at place {place} had been seen and is gone")
            });
        }
    }

    /// Looks for the first `open` of the answered writes that are left, in a
    /// dump that begins at place `from`.
    fn look_for(&mut self, open: usize, from: u64) {
        let mut again = Vec::new();
        let mut places = HashMap::new();
        for (record, _) in self
            .shown
            .iter()
            .flatten()
            .filter(|(record, _)| !record.start)
        {
            places
                .entry((record.client, record.number))
                .or_insert_with(Vec::new)
                .push(record.place);
        }
        for ((client, of), places) in places.iter().filter(|(_, places)| places.len() > 1) {
            self.problem("twice", || {
                format!("write {client}/{of} is at the places {places:?}")
            });
        }
        for name in self.open.drain(..open).collect::<Vec<_>>() {
            let Some(said) = self.sent.get(&name).and_then(|sent| sent.answered) else {
                continue;
            };
            let (client, of) = name;
            let is = self.shown.get(said.place as usize).copied().flatten();
            match is {
                Some((is, on_all))
                    if (is.client, is.number) == name
                        && is.run == said.run
                        && is.who == said.who =>
                {
                    if on_all {
                        continue;
                    }
                    if said.place < from {
                        // An earlier dump has shown it, and was asked for while
                        // the write was on its way to the second disk. This one
                        // does not say, but the next whole one does.
                        again.push(name);
                    } else {
                        self.problem("lost", || {
                            format!("write {client}/{of} was answered and is on one disk only")
                        });
                    }
                }
                _ => match places.get(&name) {
                    Some(places) => self.problem("moved", || {
                        format!(
                            "write {client}/{of} was answered at place {} and is at {places:?}",
                            said.place
                        )
                    }),
                    None => self.problem("lost", || {
                        format!(
                            "write {client}/{of} was answered by run {} at place {}",
                            said.run, said.place
                        )
                    }),
                },
            }
        }
        self.open.splice(..0, again);
    }
}

impl Verdict {
    pub fn count(&self, kind: &str) -> usize {
        self.problems.get(kind).map_or(0, |(count, _)| *count)
    }

    pub fn good(&self) -> bool {
        self.problems.is_empty()
    }

    /// How much was broken before the promise.
    pub fn earlier(&self) -> usize {
        self.earlier.values().sum()
    }

    /// How many of the cuts broke something. A control has to have many.
    pub fn broken(&self) -> usize {
        self.cuts.iter().filter(|cut| cut.broken > 0).count()
    }

    /// Why this verdict says nothing, however good it looks.
    pub fn says_nothing(&self, cuts: usize) -> Option<String> {
        if self.answered == 0 {
            Some("no write was answered".to_owned())
        } else if self.unchecked > 0 {
            Some(format!(
                "{} answered writes came after the last dump",
                self.unchecked
            ))
        } else if self.cuts.len() < cuts {
            Some(format!("{} cuts, {cuts} wanted", self.cuts.len()))
        } else {
            let silent = self.cuts.iter().find(|cut| cut.back.is_none())?;
            Some(format!(
                "the service did not come back after `{}`",
                silent.words
            ))
        }
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "answered={} unknown={} ended={} records={} runs={} dumps={} cuts={}",
            self.answered,
            self.unknown,
            self.ended,
            self.records,
            self.runs,
            self.dumps,
            self.cuts.len()
        )?;
        let mut spread = |what: &str, unit: &str, mut of: Vec<f64>| {
            of.sort_by(f64::total_cmp);
            let (Some(least), Some(most)) = (of.first(), of.last()) else {
                return Ok(());
            };
            let middle = of[of.len() / 2];
            writeln!(
                f,
                "{what}: {least:.1} {unit} at best, {middle:.1} {unit} in the middle, {most:.1} {unit} at worst"
            )
        };
        spread(
            "an answer took",
            "ms",
            self.took.iter().map(|took| *took as f64 / 1e3).collect(),
        )?;
        spread(
            "back after",
            "s",
            self.cuts.iter().filter_map(|cut| cut.back).collect(),
        )?;
        if !self.good() {
            writeln!(
                f,
                "cuts that broke something: {} of {}",
                self.broken(),
                self.cuts.len()
            )?;
            let each: Vec<String> = self.cuts.iter().map(|cut| cut.broken.to_string()).collect();
            writeln!(f, "what each of them broke: {}", each.join(" "))?;
        }
        for (kind, (count, told)) in &self.problems {
            writeln!(f, "{kind}={count}")?;
            told.iter().try_for_each(|what| writeln!(f, "  {what}"))?;
        }
        if !self.earlier.is_empty() {
            let kinds: Vec<String> = self
                .earlier
                .iter()
                .map(|(kind, count)| format!("{kind}={count}"))
                .collect();
            writeln!(
                f,
                "before the promise, and not counted: {}",
                kinds.join(" ")
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;
    use std::path::PathBuf;

    /// A log written by hand, and the service it is about.
    struct Story {
        log: PathBuf,
        text: String,
        disk: Vec<Option<(Record, &'static str)>>,
        run: u64,
        who: u64,
        dumps: u64,
        shown: usize,
    }

    impl Story {
        fn new(name: &str) -> Self {
            let log =
                std::env::temp_dir().join(format!("outlive-judge-{}-{name}", std::process::id()));
            let mut story = Self {
                log,
                text: String::new(),
                disk: Vec::new(),
                run: 0,
                who: 0,
                dumps: 0,
                shown: 0,
            };
            story.start();
            story
        }

        fn put(&mut self, start: bool, name: Name, hash: u64) -> u64 {
            let before = self
                .disk
                .last()
                .copied()
                .flatten()
                .map_or(0, |(record, _)| record.link);
            let place = self.disk.len() as u64;
            let (run, who) = (self.run, self.who);
            let mut record = Record {
                place,
                start,
                run,
                who,
                client: name.0,
                number: name.1,
                hash,
                link: 0,
            };
            record.link = record.linked(before);
            self.disk.push(Some((record, "both")));
            place
        }

        fn start(&mut self) {
            self.run += 1;
            self.who += 100;
            self.put(true, (0, 0), 0);
        }

        fn sent(&mut self, name: Name) {
            writeln!(self.text, "S 1 {} {} {:016x}", name.0, name.1, name.1 * 7).unwrap();
        }

        fn said(&mut self, name: Name, place: u64) {
            writeln!(
                self.text,
                "A 2 {} {} {} {:016x} {place}",
                name.0, name.1, self.run, self.who
            )
            .unwrap();
        }

        /// A write sent, written and answered.
        fn write(&mut self, name: Name) {
            self.sent(name);
            let place = self.put(false, name, name.1 * 7);
            self.said(name, place);
        }

        fn cut(&mut self) {
            writeln!(self.text, "M 3 cut w1 7 none").unwrap();
        }

        fn dump(&mut self, whole: bool) {
            self.dumps += 1;
            let from = if whole { 0 } else { self.shown };
            let mut sum = 0;
            let mut lines = String::new();
            for (place, record) in self.disk.iter().enumerate() {
                if place == from {
                    writeln!(lines, "C {from} {sum:016x}").unwrap();
                }
                sum = digest(sum, record.map(|(record, _)| record.link));
                if place < from {
                    continue;
                }
                match record {
                    None => writeln!(lines, "B {place}").unwrap(),
                    Some((r, on)) => writeln!(
                        lines,
                        "R {place} {} {} {:016x} {} {} {:016x} {:016x} {on}",
                        if r.start { 's' } else { 'w' },
                        r.run,
                        r.who,
                        r.client,
                        r.number,
                        r.hash,
                        r.link
                    )
                    .unwrap(),
                }
            }
            if from == self.disk.len() {
                writeln!(lines, "C {from} {sum:016x}").unwrap();
            }
            writeln!(lines, "E {} {sum:016x}", self.disk.len()).unwrap();
            std::fs::write(dump_beside(&self.log, self.dumps), lines).unwrap();
            writeln!(
                self.text,
                "D 4 {}\nE 5 {} {}",
                self.dumps,
                self.dumps,
                self.disk.len()
            )
            .unwrap();
            self.shown = self.disk.len();
        }

        fn judge(&self) -> Verdict {
            std::fs::write(&self.log, &self.text).unwrap();
            judge(&self.log, &[]).unwrap()
        }
    }

    impl Drop for Story {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.log);
            (1..=self.dumps)
                .for_each(|dump| drop(std::fs::remove_file(dump_beside(&self.log, dump))));
        }
    }

    fn only(verdict: &Verdict, kinds: &[(&str, usize)]) {
        let found: Vec<(&str, usize)> = verdict
            .problems
            .iter()
            .map(|(kind, (count, _))| (*kind, *count))
            .collect();
        assert_eq!(found, kinds, "{verdict}");
    }

    #[test]
    fn a_run_in_which_all_is_well_is_good() {
        let mut story = Story::new("good");
        story.write((1, 1));
        story.write((2, 1));
        story.dump(false);
        story.write((1, 2));
        story.cut();
        story.start();
        story.write((1, 3));
        story.dump(false);
        story.dump(true);
        let verdict = story.judge();
        only(&verdict, &[]);
        assert_eq!(
            (
                verdict.answered,
                verdict.records,
                verdict.runs,
                verdict.dumps
            ),
            (4, 6, 2, 3)
        );
        assert_eq!(verdict.says_nothing(1), None);
    }

    #[test]
    fn a_write_without_an_answer_may_be_there_or_not() {
        let mut story = Story::new("unknown");
        story.write((1, 1));
        story.sent((1, 2));
        story.put(false, (1, 2), 14);
        story.sent((2, 1));
        story.text.push_str("X 2 1 2 TimedOut\nX 2 2 1 TimedOut\n");
        story.dump(false);
        let verdict = story.judge();
        only(&verdict, &[]);
        assert_eq!(verdict.unknown, 2);
    }

    #[test]
    fn an_answered_write_that_is_missing_is_lost() {
        let mut story = Story::new("lost");
        story.write((1, 1));
        story.write((2, 1));
        story.cut();
        story.disk.pop();
        story.start();
        story.write((3, 1));
        story.dump(false);
        only(&story.judge(), &[("lost", 1)]);
    }

    #[test]
    fn an_answered_write_is_lost_once_and_not_with_every_dump() {
        let mut story = Story::new("once");
        story.write((1, 1));
        story.write((2, 1));
        story.disk.pop();
        story.dump(false);
        story.write((3, 1));
        story.dump(true);
        only(&story.judge(), &[("lost", 1)]);
    }

    #[test]
    fn a_loss_belongs_to_the_cut_before_it() {
        let mut story = Story::new("cuts");
        for lose in [false, true, false] {
            story.write((1, story.run));
            story.cut();
            if lose {
                story.disk.pop();
            }
            story.start();
            story.write((2, story.run));
            story.dump(false);
        }
        let verdict = story.judge();
        only(&verdict, &[("lost", 1)]);
        assert_eq!(
            verdict
                .cuts
                .iter()
                .map(|cut| cut.broken)
                .collect::<Vec<_>>(),
            [0, 1, 0]
        );
        assert_eq!(verdict.broken(), 1);
        assert!(
            verdict
                .to_string()
                .contains("\nwhat each of them broke: 0 1 0\n")
        );
    }

    /// Three writes and a run are lost before the promise, and their numbers
    /// are given again. Then all is well, or not.
    #[test]
    fn what_was_lost_before_the_promise_does_not_count() {
        for later in ["well", "lost", "shown", "split", "old"] {
            let mut story = Story::new(&format!("promise-{later}"));
            story.write((1, 1));
            story.dump(false);
            story.start();
            story.write((1, 2));
            story.write((1, 3));
            story.cut();
            story.disk.truncate(2);
            story.run -= 1;
            // Sent to the run that is lost, and answered by the one that has its number now.
            story.sent((2, 1));
            story.start();
            story.dump(true);
            story.text.push_str("M 6 promise\n");
            let place = story.put(false, (2, 1), 7);
            story.said((2, 1), place);
            story.cut();
            if later == "lost" {
                story.disk.pop();
            }
            if later == "shown" {
                story.disk.truncate(1);
            }
            let old = (story.run, story.who);
            story.start();
            story.write((1, 4));
            story.sent((1, 5));
            match later {
                "split" => writeln!(story.text, "A 7 1 5 {} {:016x} 9", story.run, 7).unwrap(),
                "old" => writeln!(story.text, "A 7 1 5 {} {:016x} 9", old.0, old.1).unwrap(),
                _ => story.text.push_str("X 7 1 5 TimedOut\n"),
            }
            story.dump(true);
            let verdict = story.judge();
            assert_eq!(verdict.earlier(), 2, "{verdict}");
            // An answer that comes from nowhere is not on the disk either.
            only(
                &verdict,
                match later {
                    "well" => &[],
                    "lost" => &[("lost", 1)],
                    // With the write went the start of its run, and the next run's number jumps.
                    "shown" => &[("back", 1), ("damaged", 1), ("lost", 2)],
                    "split" => &[("lost", 1), ("split", 1)],
                    _ => &[("lost", 1), ("old", 1)],
                },
            );
            assert_eq!(
                verdict
                    .cuts
                    .iter()
                    .map(|cut| cut.broken > 0)
                    .collect::<Vec<_>>(),
                [false, later != "well"]
            );
        }
    }

    /// A machine that was being moved had left the server before its power
    /// went: the same process answers on.
    #[test]
    fn a_service_that_was_elsewhere_already_is_back_with_the_next_write() {
        let mut story = Story::new("elsewhere");
        story.write((1, 1));
        story.cut();
        story.write((1, 2));
        story.text.push_str("M 6 dead w2\n");
        story.write((1, 3));
        story.dump(false);
        assert!(
            story.judge().says_nothing(1).is_some(),
            "another server died, and all this was sent before w1 did"
        );
        story.sent((1, 4));
        story.text.push_str("M 6 dead w1\n");
        let place = story.put(false, (1, 4), 28);
        story.said((1, 4), place);
        story.dump(false);
        assert!(
            story.judge().says_nothing(1).is_some(),
            "sent before it was dead"
        );
        story.write((1, 5));
        story.dump(false);
        let verdict = story.judge();
        only(&verdict, &[]);
        assert_eq!(verdict.says_nothing(1), None);
    }

    #[test]
    fn what_a_dump_has_shown_may_not_go() {
        let mut story = Story::new("back");
        story.write((1, 1));
        story.sent((1, 2));
        story.put(false, (1, 2), 14);
        story.dump(false);
        story.disk.pop();
        story.start();
        story.dump(true);
        only(&story.judge(), &[("back", 1)]);
        let mut story = Story::new("back-answered");
        story.write((1, 1));
        story.dump(false);
        story.disk.pop();
        story.start();
        story.dump(true);
        only(&story.judge(), &[("lost", 1)]);
    }

    /// A machine that goes on with its memory says from there what is on its disk.
    /// If the disk has not all of it, that shows only once the machine had to start
    /// from it: its service reads as far as each record follows the one before it,
    /// and begins anew there.
    #[test]
    fn what_only_the_memory_had_is_missed_after_a_start() {
        for (kept, problems) in [(5, &[][..]), (2, &[("lost", 3)][..])] {
            let mut story = Story::new(&format!("memory-{kept}"));
            story.write((1, 1));
            story.cut();
            story.text.push_str("M 3 dead w1\n");
            for number in 2..=4 {
                story.write((1, number));
            }
            story.dump(true);
            let verdict = story.judge();
            only(&verdict, &[]);
            assert_eq!(verdict.says_nothing(1), None, "the memory has all of it");
            story.disk.truncate(kept);
            story.start();
            story.dump(true);
            only(&story.judge(), problems);
        }
    }

    #[test]
    fn what_nobody_sent_is_a_ghost() {
        let mut story = Story::new("ghost");
        story.write((1, 1));
        story.put(false, (9, 9), 1);
        story.sent((1, 2));
        story.put(false, (1, 2), 15);
        story.dump(false);
        only(&story.judge(), &[("ghost", 2)]);
    }

    #[test]
    fn what_another_client_s_log_names_is_no_ghost_and_is_looked_for() {
        let mut story = Story::new("others");
        story.write((1, 1));
        let mine = std::mem::take(&mut story.text);
        story.write((2, 1));
        let other = std::mem::replace(&mut story.text, mine);
        let beside = story.log.with_extension("other");
        std::fs::write(&beside, &other).unwrap();
        story.dump(true);
        only(&story.judge(), &[("ghost", 1)]);
        let both = judge(&story.log, std::slice::from_ref(&beside)).unwrap();
        only(&both, &[]);
        assert_eq!((both.answered, both.unchecked), (2, 0));

        // An answer to the other that is not there.
        let lost = format!("{other}S 1 2 2 {:016x}\nA 2 2 2 1 {:016x} 3\n", 14, 100);
        std::fs::write(&beside, lost).unwrap();
        let both = judge(&story.log, std::slice::from_ref(&beside)).unwrap();
        only(&both, &[("lost", 1)]);
        std::fs::remove_file(&beside).unwrap();
    }

    #[test]
    fn a_write_that_is_elsewhere_or_twice() {
        let mut story = Story::new("moved");
        story.sent((1, 1));
        story.said((1, 1), 1);
        story.sent((2, 1));
        story.put(false, (2, 1), 7);
        story.put(false, (1, 1), 7);
        story.dump(false);
        only(&story.judge(), &[("moved", 1)]);
        let mut story = Story::new("twice");
        story.write((1, 1));
        story.put(false, (1, 1), 7);
        story.dump(false);
        only(&story.judge(), &[("twice", 1)]);
    }

    #[test]
    fn a_place_given_away_twice_is_seen_without_a_dump() {
        let mut story = Story::new("order");
        for number in 1..=3 {
            story.sent((1, number));
        }
        story.said((1, 1), 5);
        story.said((1, 2), 5);
        story.said((1, 3), 6);
        let verdict = story.judge();
        only(&verdict, &[("order", 1)]);
        assert_eq!(verdict.unchecked, 3);
        assert!(verdict.says_nothing(0).is_some());
    }

    #[test]
    fn a_connection_counts_as_ended_from_the_promise_on() {
        let mut story = Story::new("ended");
        story.text.push_str("X 2 1 1 ended\nM 6 promise\n");
        assert_eq!(story.judge().ended, 0);
        story.text.push_str("X 7 2 1 TimedOut\n");
        assert_eq!(story.judge().ended, 1);
    }

    /// The dump that is taken for the promise may show a write whose answer is
    /// still on its way.
    #[test]
    fn what_the_promise_found_there_may_be_answered_after_it() {
        for (answered, order) in [((1, 2), 0), ((1, 3), 1)] {
            let mut story = Story::new(&format!("answered-{}", answered.1));
            story.write((1, 1));
            story.sent((1, 2));
            let place = story.put(false, (1, 2), 14);
            story.sent((1, 3));
            story.dump(true);
            story.text.push_str("M 6 promise\n");
            story.said(answered, place);
            let verdict = story.judge();
            assert_eq!(verdict.count("order"), order, "{verdict}");
        }
    }

    #[test]
    fn an_old_run_may_not_answer_what_was_sent_after_a_newer_one_had() {
        let mut story = Story::new("old");
        // Sent while run 2 had not answered anybody: its answer is only late.
        story.sent((1, 1));
        story.sent((2, 1));
        writeln!(story.text, "A 2 2 1 2 {:016x} 9", 200).unwrap();
        story.said((1, 1), 1);
        let verdict = story.judge();
        only(&verdict, &[]);
        story.sent((3, 1));
        story.said((3, 1), 2);
        only(&story.judge(), &[("old", 1)]);
    }

    #[test]
    fn two_processes_may_not_answer_as_one_run() {
        let mut story = Story::new("split");
        story.write((1, 1));
        story.sent((2, 1));
        writeln!(story.text, "A 2 2 1 1 {:016x} 2", 555).unwrap();
        only(&story.judge(), &[("split", 1)]);
    }

    #[test]
    fn a_hole_and_a_record_from_another_time_are_damage() {
        let mut story = Story::new("hole");
        story.write((1, 1));
        story.sent((1, 2));
        story.disk.push(None);
        story.dump(false);
        only(&story.judge(), &[("damaged", 1)]);
        let mut story = Story::new("other-time");
        story.write((1, 1));
        story.sent((1, 2));
        story.put(false, (1, 2), 14);
        let Some(Some((record, _))) = story.disk.last_mut() else {
            panic!()
        };
        record.link ^= 1;
        story.dump(false);
        only(&story.judge(), &[("damaged", 1)]);
    }

    #[test]
    fn the_second_disk_may_lack_only_what_was_not_answered() {
        let mut story = Story::new("two");
        story.sent((1, 1));
        story.put(false, (1, 1), 7);
        story.disk.last_mut().unwrap().as_mut().unwrap().1 = "first";
        story.dump(false);
        only(&story.judge(), &[]);
        story.write((1, 2));
        story.disk.last_mut().unwrap().as_mut().unwrap().1 = "first";
        story.dump(false);
        only(&story.judge(), &[("lost", 1)]);
        // Two dumps of one run tell of it: it is one problem.
        for _ in 0..2 {
            story.dump(false);
            let path = dump_beside(&story.log, story.dumps);
            let dump = std::fs::read_to_string(&path)
                .unwrap()
                .replace("E ", "K 9\nE ");
            std::fs::write(&path, dump).unwrap();
        }
        only(&story.judge(), &[("crossed", 1), ("lost", 1)]);
    }

    #[test]
    fn a_write_that_a_dump_saw_on_its_way_to_the_second_disk_is_looked_for_again() {
        for (then, problems) in [("both", &[][..]), ("first", &[("lost", 1)][..])] {
            let mut story = Story::new(&format!("way-{then}"));
            story.sent((1, 1));
            let place = story.put(false, (1, 1), 7);
            story.disk[place as usize].as_mut().unwrap().1 = "first";
            story.dump(true);
            story.said((1, 1), place);
            story.cut();
            story.write((1, 2));
            // It begins behind that place, and says nothing of it.
            story.dump(false);
            let verdict = story.judge();
            only(&verdict, &[]);
            assert_eq!(verdict.unchecked, 1);
            story.disk[place as usize].as_mut().unwrap().1 = then;
            story.dump(true);
            let verdict = story.judge();
            only(&verdict, problems);
            assert_eq!(verdict.unchecked, 0);
        }
    }

    #[test]
    fn what_was_on_both_disks_stays_on_both() {
        let mut story = Story::new("stays");
        story.write((1, 1));
        story.dump(false);
        story.cut();
        story.disk[1].as_mut().unwrap().1 = "first";
        story.dump(false);
        only(&story.judge(), &[]);
        story.dump(true);
        only(&story.judge(), &[("lost", 1)]);
    }

    #[test]
    fn a_log_that_says_nothing_is_not_good() {
        let mut story = Story::new("nothing");
        assert!(story.judge().says_nothing(0).is_some(), "no answer");
        story.write((1, 1));
        assert!(story.judge().says_nothing(0).is_some(), "no dump");
        story.dump(false);
        assert_eq!(story.judge().says_nothing(0), None);
        assert!(story.judge().says_nothing(1).is_some(), "no cut");
        story.cut();
        assert!(story.judge().says_nothing(1).is_some(), "nobody came back");
        story.start();
        story.write((1, 2));
        assert!(story.judge().says_nothing(1).is_some(), "not looked for");
        story.dump(false);
        assert_eq!(story.judge().says_nothing(1), None);
    }
}
