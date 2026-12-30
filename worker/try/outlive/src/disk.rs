//! A disk with a volatile cache.
//!
//! The image file holds what the disk has for certain. Everything written
//! since the last flush waits in memory, block by block, every version of it.
//! A power cut picks, from a seed, what of that had reached the disk.
//!
//! The rules are those of the Linux block layer
//! (`Documentation/block/writeback_cache_control.rst`), read as strictly as
//! they allow:
//!
//! - A flush covers the writes that were *answered* before it arrived, and
//!   nothing else.
//! - A durable write (FUA) covers its own blocks, and nothing else.
//! - Of all other writes any may be there after a cut and any may be missing,
//!   in any order, answered or not.
//! - A disk may write anything it has early.
//!
//! A disk that lies ([`Disk::lie`]) answers a flush and keeps nothing. It is a
//! control: whoever judges must catch it.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::dice::Dice;

/// What a disk writes as one, unless a cut is asked to tear.
pub const BLOCK: usize = 4096;
/// What no disk tears.
pub const SECTOR: usize = 512;
const SECTORS: usize = BLOCK / SECTOR;

/// What a block of zeros costs in the cache.
const EMPTY: usize = 64;

/// One block. `None` is all zeros.
type Content = Option<Box<[u8]>>;

struct Version {
    /// The write that made it. Numbers rise in the order writes arrived.
    number: u64,
    /// The how manieth answer to a write was the one to this. 0: none yet.
    answered: u64,
    content: Content,
}

/// Every block no flush has covered, its versions oldest first.
type Waiting = BTreeMap<u64, VecDeque<Version>>;

#[derive(Default)]
struct State {
    last: u64,
    /// How many writes were answered.
    answers: u64,
    waiting: Waiting,
    /// The versions in the order they arrived. One that is gone from
    /// `waiting` is skipped.
    order: VecDeque<(u64, u64)>,
    bytes: usize,
    counts: Counts,
    lies: bool,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Counts {
    pub reads: u64,
    pub writes: u64,
    pub written: u64,
    pub durable_writes: u64,
    pub zeroes: u64,
    pub flushes: u64,
    /// Versions the cache had no room for, written before any flush.
    pub early: u64,
    pub waiting_blocks: u64,
    pub waiting_bytes: u64,
}

pub struct Disk {
    name: String,
    size: u64,
    file: File,
    room: usize,
    state: Mutex<State>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Nothing unflushed is left.
    None,
    /// Everything that arrived is left.
    All,
    /// Everything up to one moment is left, nothing after it.
    Prefix,
    /// Everything is left but one write.
    One,
    /// Each block is one of its versions, whatever the others are.
    Random,
    /// One of the others, from the seed.
    Mix,
}

#[derive(Clone, Copy, Debug)]
pub struct Choice {
    pub seed: u64,
    pub mode: Mode,
    /// Whether a block may be torn between its sectors.
    pub torn: bool,
}

/// What a cut did, for the record of the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cut {
    pub mode: Mode,
    /// Blocks no flush had covered.
    pub blocks: usize,
    /// Of those, the ones left as they were last written,
    pub newest: usize,
    /// as written some time before,
    pub older: usize,
    /// not written at all,
    pub lost: usize,
    /// and torn.
    pub torn: usize,
    /// Writes that the disk had answered and nobody had flushed since, of which
    /// at least one block is not the newest. A disk may lose those.
    pub unflushed_gone: usize,
}

/// What is left of one block: version `n - 1`, or for 0 what the disk had.
#[derive(Debug, PartialEq, Eq)]
enum Left {
    Whole(usize),
    Torn([usize; SECTORS]),
}

impl Disk {
    /// `room` is what the cache holds, in bytes.
    pub fn open(name: &str, image: &Path, room: usize) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(image)?;
        let size = file.metadata()?.len();
        if size == 0 || size % BLOCK as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: {size} bytes are not whole blocks of {BLOCK}",
                    image.display()
                ),
            ));
        }
        Ok(Self {
            name: name.to_owned(),
            size,
            file,
            room,
            state: Mutex::default(),
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn counts(&self) -> Counts {
        let state = self.state();
        Counts {
            waiting_blocks: state.waiting.len() as u64,
            waiting_bytes: state.bytes as u64,
            ..state.counts
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn inside(&self, at: u64, length: u64) -> io::Result<()> {
        match at.checked_add(length) {
            Some(end) if end <= self.size => Ok(()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "outside the disk",
            )),
        }
    }

    pub fn read(&self, at: u64, into: &mut [u8]) -> io::Result<()> {
        self.inside(at, into.len() as u64)?;
        if into.is_empty() {
            return Ok(());
        }
        let mut state = self.state();
        state.counts.reads += 1;
        self.file.read_exact_at(into, at)?;
        let end = at + into.len() as u64;
        for (block, versions) in state
            .waiting
            .range(at / BLOCK as u64..end.div_ceil(BLOCK as u64))
        {
            let Some(newest) = versions.back() else {
                continue;
            };
            let start = block * BLOCK as u64;
            let (from, to) = (start.max(at), (start + BLOCK as u64).min(end));
            let part = &mut into[(from - at) as usize..(to - at) as usize];
            match &newest.content {
                Some(bytes) => {
                    part.copy_from_slice(&bytes[(from - start) as usize..(to - start) as usize])
                }
                None => part.fill(0),
            }
        }
        Ok(())
    }

    /// Takes a write in and gives its number, for [`Disk::answered`].
    pub fn write(&self, at: u64, data: &[u8], durable: bool) -> io::Result<u64> {
        self.inside(at, data.len() as u64)?;
        let mut state = self.state();
        state.counts.writes += 1;
        state.counts.written += data.len() as u64;
        self.take(
            &mut state,
            at,
            data.len() as u64,
            durable,
            |from, to, block| {
                block.copy_from_slice(&data[from..to]);
            },
        )
    }

    pub fn zero(&self, at: u64, length: u64, durable: bool) -> io::Result<u64> {
        self.inside(at, length)?;
        let mut state = self.state();
        state.counts.zeroes += 1;
        self.take(&mut state, at, length, durable, |_, _, block| block.fill(0))
    }

    /// `fill` is given a range of the write and the part of a block it is for.
    fn take(
        &self,
        state: &mut State,
        at: u64,
        length: u64,
        durable: bool,
        fill: impl Fn(usize, usize, &mut [u8]),
    ) -> io::Result<u64> {
        state.last += 1;
        let number = state.last;
        let mut whole = vec![0; BLOCK];
        let mut done = 0;
        while done < length {
            let block = (at + done) / BLOCK as u64;
            let from = ((at + done) % BLOCK as u64) as usize;
            let part = (BLOCK - from).min(usize::try_from(length - done).unwrap_or(usize::MAX));
            if part < BLOCK {
                self.newest(state, block, &mut whole)?;
            }
            fill(
                done as usize,
                done as usize + part,
                &mut whole[from..from + part],
            );
            let content = (!zeros(&whole)).then(|| whole.clone().into_boxed_slice());
            state.bytes += cost(&content);
            state.waiting.entry(block).or_default().push_back(Version {
                number,
                answered: 0,
                content,
            });
            state.order.push_back((number, block));
            done += part as u64;
        }
        if durable && length > 0 && !state.lies {
            state.counts.durable_writes += 1;
            let blocks = at / BLOCK as u64..(at + length).div_ceil(BLOCK as u64);
            let covered = state
                .waiting
                .range(blocks)
                .map(|(block, versions)| (*block, versions.len()))
                .collect();
            self.settle(state, covered)?;
        }
        if state.bytes > self.room {
            self.make_room(state)?;
        }
        Ok(number)
    }

    /// The cache is full: the oldest eighth of it is written, and the rest may
    /// still be lost. One block at a time would be ten times slower.
    fn make_room(&self, state: &mut State) -> io::Result<()> {
        let (mut bytes, mut covered) = (state.bytes, BTreeMap::new());
        while bytes > self.room - self.room / 8 {
            let Some((number, block)) = state.order.pop_front() else {
                break;
            };
            let n = covered.get(&block).copied().unwrap_or(0);
            if let Some(oldest) = state
                .waiting
                .get(&block)
                .and_then(|versions| versions.get(n))
            {
                if oldest.number == number {
                    bytes -= cost(&oldest.content);
                    covered.insert(block, n + 1);
                    state.counts.early += 1;
                }
            }
        }
        self.settle(state, covered.into_iter().collect())
    }

    fn newest(&self, state: &State, block: u64, into: &mut [u8]) -> io::Result<()> {
        match state.waiting.get(&block).and_then(VecDeque::back) {
            Some(Version {
                content: Some(bytes),
                ..
            }) => into.copy_from_slice(bytes),
            Some(Version { content: None, .. }) => into.fill(0),
            None => self.file.read_exact_at(into, block * BLOCK as u64)?,
        }
        Ok(())
    }

    /// The answer to write `number` is about to be sent. To be called before
    /// it is sent, so that no flush sent after it is taken for an earlier one.
    pub fn answered(&self, number: u64, at: u64, length: u64) {
        let mut state = self.state();
        state.answers += 1;
        let nth = state.answers;
        for (_, versions) in state
            .waiting
            .range_mut(at / BLOCK as u64..(at + length).div_ceil(BLOCK as u64))
        {
            if let Some(version) = versions
                .iter_mut()
                .rev()
                .find(|version| version.number == number)
            {
                version.answered = nth;
            }
        }
    }

    /// From now on flushes and durable writes are answered and keep nothing.
    pub fn lie(&self) {
        self.state().lies = true;
    }

    /// What a flush that comes now is about, for [`Disk::flush`].
    pub fn answers(&self) -> u64 {
        self.state().answers
    }

    /// Makes durable what was answered when [`Disk::answers`] said `upto`.
    pub fn flush(&self, upto: u64) -> io::Result<()> {
        let mut state = self.state();
        state.counts.flushes += 1;
        if state.lies {
            return Ok(());
        }
        let covered = state
            .waiting
            .iter()
            .filter_map(|(block, versions)| {
                let newest = versions
                    .iter()
                    .rposition(|version| (1..=upto).contains(&version.answered))?;
                Some((*block, newest + 1))
            })
            .collect();
        self.settle(&mut state, covered)?;
        if state.waiting.is_empty() {
            state.order.clear();
        }
        Ok(())
    }

    /// Makes everything durable, answered or not: the orderly end of a disk
    /// that keeps its power.
    pub fn settle_all(&self) -> io::Result<()> {
        let mut state = self.state();
        let covered = state
            .waiting
            .iter()
            .map(|(block, versions)| (*block, versions.len()))
            .collect();
        self.settle(&mut state, covered)?;
        state.order.clear();
        Ok(())
    }

    /// Writes the last of the first `n` versions of each block to the image
    /// and drops them. `covered` is in the order of the blocks.
    fn settle(&self, state: &mut State, covered: Vec<(u64, usize)>) -> io::Result<()> {
        let mut out = Run::new(&self.file);
        for (block, n) in covered {
            let Some(versions) = state.waiting.get_mut(&block) else {
                continue;
            };
            let mut last = None;
            for version in versions.drain(..n) {
                state.bytes -= cost(&version.content);
                last = Some(version.content);
            }
            if versions.is_empty() {
                state.waiting.remove(&block);
            }
            if let Some(content) = last {
                out.put(block, content.as_deref())?;
            }
        }
        out.end()
    }

    /// The power goes. Nothing may write to the disk any more: its connection
    /// is closed. With `keep`, what was waiting is saved there first, and
    /// [`replay`] makes the same disk again, or another one from another seed.
    pub fn cut(&self, choice: &Choice, keep: Option<&Path>) -> io::Result<Cut> {
        let mut state = self.state();
        if let Some(path) = keep {
            save(path, &self.name, &state.waiting)?;
        }
        let cut = lose(&self.file, &self.name, &state.waiting, choice)?;
        state.waiting.clear();
        state.order.clear();
        state.bytes = 0;
        Ok(cut)
    }
}

/// Does to `image`, a copy taken at the cut, what a cut with `choice` would
/// have done, from the waiting writes saved in `kept`.
pub fn replay(image: &Path, kept: &Path, choice: &Choice) -> io::Result<Cut> {
    let (name, waiting) = load(kept)?;
    let file = OpenOptions::new().read(true).write(true).open(image)?;
    lose(&file, &name, &waiting, choice)
}

fn zeros(bytes: &[u8]) -> bool {
    bytes.iter().all(|byte| *byte == 0)
}

fn cost(content: &Content) -> usize {
    EMPTY + content.as_ref().map_or(0, |bytes| bytes.len())
}

/// Writes blocks to a file, neighbours together. A block of zeros where the
/// file has zeros already is left out, so that a hole stays one.
struct Run<'a> {
    file: &'a File,
    start: u64,
    bytes: Vec<u8>,
}

impl<'a> Run<'a> {
    fn new(file: &'a File) -> Self {
        Self {
            file,
            start: 0,
            bytes: Vec::new(),
        }
    }

    fn put(&mut self, block: u64, content: Option<&[u8]>) -> io::Result<()> {
        let at = block * BLOCK as u64;
        if content.is_none() {
            let mut there = [0; BLOCK];
            self.file.read_exact_at(&mut there, at)?;
            if zeros(&there) {
                return Ok(());
            }
        }
        if at != self.start + self.bytes.len() as u64 || self.bytes.len() >= 4 << 20 {
            self.write()?;
            self.start = at;
        }
        self.bytes.extend_from_slice(content.unwrap_or(&[0; BLOCK]));
        Ok(())
    }

    fn write(&mut self) -> io::Result<()> {
        self.file.write_all_at(&self.bytes, self.start)?;
        self.bytes.clear();
        Ok(())
    }

    fn end(mut self) -> io::Result<()> {
        self.write()
    }
}

/// Picks what is left and writes it to `file`.
fn lose(file: &File, name: &str, waiting: &Waiting, choice: &Choice) -> io::Result<Cut> {
    let (mode, left) = choose(name, waiting, choice);
    let mut cut = Cut {
        mode,
        blocks: waiting.len(),
        newest: 0,
        older: 0,
        lost: 0,
        torn: 0,
        unflushed_gone: 0,
    };
    let mut gone = std::collections::BTreeSet::new();
    let mut out = Run::new(file);
    for ((block, versions), left) in waiting.iter().zip(left) {
        let of = |n: usize| versions[n - 1].content.as_deref();
        match left {
            Left::Whole(n) if n == versions.len() => cut.newest += 1,
            Left::Whole(0) => cut.lost += 1,
            Left::Whole(_) => cut.older += 1,
            Left::Torn(_) => cut.torn += 1,
        }
        match left {
            Left::Whole(0) => {}
            Left::Whole(n) => out.put(*block, of(n))?,
            Left::Torn(sectors) => {
                let mut whole = [0; BLOCK];
                file.read_exact_at(&mut whole, block * BLOCK as u64)?;
                for (sector, n) in sectors.into_iter().enumerate().filter(|(_, n)| *n > 0) {
                    let part = sector * SECTOR..(sector + 1) * SECTOR;
                    match of(n) {
                        Some(bytes) => whole[part.clone()].copy_from_slice(&bytes[part]),
                        None => whole[part].fill(0),
                    }
                }
                out.put(*block, Some(&whole))?;
            }
        }
        let have = match left {
            Left::Whole(n) => n,
            Left::Torn(sectors) => sectors.into_iter().min().unwrap_or(0),
        };
        gone.extend(
            versions
                .iter()
                .skip(have)
                .filter(|v| v.answered > 0)
                .map(|v| v.number),
        );
    }
    out.end()?;
    cut.unflushed_gone = gone.len();
    Ok(cut)
}

/// What is left of each block of `waiting`, in its order. The same for the
/// same seed, name and waiting writes.
fn choose(name: &str, waiting: &Waiting, choice: &Choice) -> (Mode, Vec<Left>) {
    let mut dice = Dice::of(choice.seed, name, u64::MAX);
    let mode = match choice.mode {
        Mode::Mix => match dice.below(10) {
            0..=2 => Mode::None,
            3 => Mode::All,
            4..=5 => Mode::Prefix,
            6 => Mode::One,
            _ => Mode::Random,
        },
        mode => mode,
    };
    let numbers = || waiting.values().flatten().map(|version| version.number);
    let (first, last) = (numbers().min().unwrap_or(0), numbers().max().unwrap_or(0));
    // The moment of a prefix: before the first write up to after the last.
    let moment = first.saturating_sub(1) + dice.below(last - first.saturating_sub(1) + 1);
    // The write that is missing.
    let one = numbers()
        .nth(dice.below(numbers().count() as u64) as usize)
        .unwrap_or(0);
    // How much of a random cut is left: nearly nothing, half, nearly all.
    let share = [2, 10, 50, 90, 98][dice.below(5) as usize];
    let left = waiting
        .iter()
        .map(|(block, versions)| {
            let mut dice = Dice::of(choice.seed, name, *block);
            let n = match mode {
                Mode::None => 0,
                Mode::All | Mode::Mix => versions.len(),
                Mode::Prefix => versions
                    .iter()
                    .take_while(|version| version.number <= moment)
                    .count(),
                Mode::One => {
                    let newest_is_it = versions.back().is_some_and(|version| version.number == one);
                    versions.len() - usize::from(newest_is_it)
                }
                Mode::Random if !dice.percent(share) => 0,
                Mode::Random if dice.percent(75) => versions.len(),
                Mode::Random => 1 + dice.below(versions.len() as u64) as usize,
            };
            if choice.torn && dice.percent(25) {
                let other = dice.below(versions.len() as u64 + 1) as usize;
                let sectors = [(); SECTORS].map(|()| if dice.percent(50) { n } else { other });
                if sectors.iter().any(|sector| *sector != sectors[0]) {
                    return Left::Torn(sectors);
                }
            }
            Left::Whole(n)
        })
        .collect();
    (mode, left)
}

const SAVED: &[u8; 8] = b"OUTLIVEW";

fn save(path: &Path, name: &str, waiting: &Waiting) -> io::Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    out.write_all(SAVED)?;
    out.write_all(&(name.len() as u64).to_le_bytes())?;
    out.write_all(name.as_bytes())?;
    out.write_all(&(waiting.len() as u64).to_le_bytes())?;
    for (block, versions) in waiting {
        out.write_all(&block.to_le_bytes())?;
        out.write_all(&(versions.len() as u64).to_le_bytes())?;
        for version in versions {
            out.write_all(&version.number.to_le_bytes())?;
            out.write_all(&[
                u8::from(version.answered > 0),
                u8::from(version.content.is_some()),
            ])?;
            out.write_all(version.content.as_deref().unwrap_or(&[]))?;
        }
    }
    out.flush()
}

fn load(path: &Path) -> io::Result<(String, Waiting)> {
    fn number(from: &mut impl Read) -> io::Result<u64> {
        let mut bytes = [0; 8];
        from.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
    let mut from = BufReader::new(File::open(path)?);
    let mut start = [0; 8];
    from.read_exact(&mut start)?;
    if &start != SAVED {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not the saved writes of a cut",
        ));
    }
    let mut name = vec![0; number(&mut from)? as usize];
    from.read_exact(&mut name)?;
    let mut waiting = Waiting::new();
    for _ in 0..number(&mut from)? {
        let block = number(&mut from)?;
        let mut versions = VecDeque::new();
        for _ in 0..number(&mut from)? {
            let write = number(&mut from)?;
            let mut flags = [0; 2];
            from.read_exact(&mut flags)?;
            let content = if flags[1] == 1 {
                let mut bytes = vec![0; BLOCK];
                from.read_exact(&mut bytes)?;
                Some(bytes.into_boxed_slice())
            } else {
                None
            };
            versions.push_back(Version {
                number: write,
                answered: u64::from(flags[0]),
                content,
            });
        }
        waiting.insert(block, versions);
    }
    Ok((String::from_utf8_lossy(&name).into_owned(), waiting))
}

impl std::str::FromStr for Choice {
    type Err = String;

    /// `SEED MODE`, the mode with `+torn` behind it or not.
    fn from_str(text: &str) -> Result<Self, String> {
        let (seed, mode) = text.split_once(' ').ok_or("say SEED MODE")?;
        let (mode, torn) = match mode.strip_suffix("+torn") {
            Some(mode) => (mode, true),
            None => (mode, false),
        };
        Ok(Self {
            seed: seed.parse().map_err(|_| format!("{seed} is not a seed"))?,
            mode: match mode {
                "none" => Mode::None,
                "all" => Mode::All,
                "prefix" => Mode::Prefix,
                "one" => Mode::One,
                "random" => Mode::Random,
                "mix" => Mode::Mix,
                _ => {
                    return Err(format!(
                        "{mode} is none of none, all, prefix, one, random, mix"
                    ));
                }
            },
            torn,
        })
    }
}

impl std::fmt::Display for Cut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "mode={:?} blocks={} newest={} older={} lost={} torn={} unflushed_gone={}",
            self.mode,
            self.blocks,
            self.newest,
            self.older,
            self.lost,
            self.torn,
            self.unflushed_gone
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    const BLOCKS: u64 = 64;

    struct Image(PathBuf);

    impl Image {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("outlive-disk-{}-{name}", std::process::id()));
            File::create(&path)
                .unwrap()
                .set_len(BLOCKS * BLOCK as u64)
                .unwrap();
            Self(path)
        }

        fn open(&self) -> Disk {
            Disk::open("d", &self.0, 64 << 20).unwrap()
        }

        /// The first byte of a block in the file, past any cache.
        fn block(&self, block: u64) -> u8 {
            let mut bytes = [0; BLOCK];
            File::open(&self.0)
                .unwrap()
                .read_exact_at(&mut bytes, block * BLOCK as u64)
                .unwrap();
            assert!(
                bytes.iter().all(|byte| *byte == bytes[0]),
                "block {block} is torn"
            );
            bytes[0]
        }
    }

    impl Drop for Image {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn put(disk: &Disk, block: u64, byte: u8) {
        let number = disk
            .write(block * BLOCK as u64, &[byte; BLOCK], false)
            .unwrap();
        disk.answered(number, block * BLOCK as u64, BLOCK as u64);
    }

    fn cut(disk: &Disk, seed: u64, mode: Mode) -> Cut {
        disk.cut(
            &Choice {
                seed,
                mode,
                torn: false,
            },
            None,
        )
        .unwrap()
    }

    #[test]
    fn a_flush_covers_what_was_answered_before_it_and_nothing_else() {
        let image = Image::new("flush");
        let disk = image.open();
        put(&disk, 1, 1);
        let unanswered = disk.write(2 * BLOCK as u64, &[2; BLOCK], false).unwrap();
        disk.flush(disk.answers()).unwrap();
        disk.answered(unanswered, 2 * BLOCK as u64, BLOCK as u64);
        put(&disk, 3, 3);
        let cut = cut(&disk, 7, Mode::None);
        assert_eq!((image.block(1), image.block(2), image.block(3)), (1, 0, 0));
        assert_eq!((cut.blocks, cut.lost, cut.unflushed_gone), (2, 2, 2));
    }

    #[test]
    fn a_write_not_flushed_is_read_back_until_the_cut_and_gone_after_it() {
        let image = Image::new("readback");
        let disk = image.open();
        put(&disk, 5, 9);
        let mut bytes = [0; BLOCK];
        disk.read(5 * BLOCK as u64, &mut bytes).unwrap();
        assert_eq!(bytes, [9; BLOCK]);
        cut(&disk, 1, Mode::None);
        disk.read(5 * BLOCK as u64, &mut bytes).unwrap();
        assert_eq!(bytes, [0; BLOCK]);
    }

    #[test]
    fn a_disk_that_lies_keeps_nothing() {
        let image = Image::new("lies");
        let disk = image.open();
        put(&disk, 1, 1);
        disk.flush(disk.answers()).unwrap();
        disk.lie();
        put(&disk, 1, 2);
        put(&disk, 2, 2);
        disk.flush(disk.answers()).unwrap();
        disk.write(3 * BLOCK as u64, &[2; BLOCK], true).unwrap();
        let cut = disk.cut(&"1 none".parse().unwrap(), None).unwrap();
        assert_eq!((cut.blocks, cut.lost), (3, 3));
        let mut is = [9; BLOCK];
        for (block, byte) in [(1, 1), (2, 0), (3, 0)] {
            disk.read(block * BLOCK as u64, &mut is).unwrap();
            assert_eq!(is, [byte; BLOCK]);
        }
    }

    #[test]
    fn a_durable_write_covers_its_own_blocks_only() {
        let image = Image::new("fua");
        let disk = image.open();
        put(&disk, 1, 1);
        put(&disk, 2, 2);
        disk.write(BLOCK as u64, &[4; BLOCK], true).unwrap();
        cut(&disk, 3, Mode::None);
        assert_eq!((image.block(1), image.block(2)), (4, 0));
    }

    #[test]
    fn a_random_cut_leaves_each_block_as_one_of_its_versions_and_every_one_comes_up() {
        let mut seen = BTreeSet::new();
        let mut together = BTreeSet::new();
        for seed in 0..400 {
            let image = Image::new("random");
            let disk = image.open();
            put(&disk, 0, 1);
            disk.flush(disk.answers()).unwrap();
            for byte in 2..=4 {
                put(&disk, 0, byte);
                put(&disk, 1, byte);
            }
            cut(&disk, seed, Mode::Random);
            assert!((1..=4).contains(&image.block(0)));
            assert!([0, 2, 3, 4].contains(&image.block(1)));
            seen.insert((0, image.block(0)));
            seen.insert((1, image.block(1)));
            together.insert((image.block(0) == 4, image.block(1) == 4));
        }
        assert_eq!(seen.len(), 8, "{seen:?}");
        assert_eq!(
            together.len(),
            4,
            "the blocks do not depend on each other: {together:?}"
        );
    }

    #[test]
    fn a_prefix_is_the_disk_of_one_moment() {
        let mut moments = BTreeSet::new();
        for seed in 0..200 {
            let image = Image::new("prefix");
            let disk = image.open();
            for step in 1..=10 {
                put(&disk, u64::from(step), step);
            }
            cut(&disk, seed, Mode::Prefix);
            let there: Vec<bool> = (1..=10).map(|block| image.block(block) != 0).collect();
            let many = there.iter().filter(|there| **there).count();
            assert!(there[..many].iter().all(|there| *there), "{there:?}");
            moments.insert(many);
        }
        assert_eq!(moments.len(), 11, "{moments:?}");
    }

    #[test]
    fn one_leaves_out_one_write_and_it_may_be_any() {
        let mut missing = BTreeSet::new();
        for seed in 0..200 {
            let image = Image::new("one");
            let disk = image.open();
            for step in 1..=10 {
                put(&disk, u64::from(step), step);
            }
            assert_eq!(cut(&disk, seed, Mode::One).lost, 1);
            missing.extend((1..=10).filter(|block| image.block(*block) == 0));
        }
        assert_eq!(missing.len(), 10);
    }

    #[test]
    fn the_same_seed_makes_the_same_disk_again_from_what_was_kept() {
        let image = Image::new("replay");
        let disk = image.open();
        for step in 0..200_u64 {
            put(&disk, step * 7 % BLOCKS, step as u8);
        }
        disk.zero(8 * BLOCK as u64, 4 * BLOCK as u64, false)
            .unwrap();
        let (copy, kept) = (Image::new("replay-copy"), Image::new("replay-kept"));
        std::fs::copy(&image.0, &copy.0).unwrap();
        let choice = Choice {
            seed: 99,
            mode: Mode::Random,
            torn: true,
        };
        let first = disk.cut(&choice, Some(&kept.0)).unwrap();
        assert!(
            first.torn > 0 && first.lost > 0 && first.newest > 0,
            "{first:?}"
        );
        let again = replay(&copy.0, &kept.0, &choice).unwrap();
        assert_eq!(first, again);
        assert_eq!(
            std::fs::read(&image.0).unwrap(),
            std::fs::read(&copy.0).unwrap()
        );
    }

    #[test]
    fn a_torn_block_is_torn_between_sectors_only() {
        let mut torn = 0;
        for seed in 0..50 {
            let image = Image::new("torn");
            let disk = image.open();
            put(&disk, 1, 1);
            put(&disk, 1, 2);
            let cut = disk
                .cut(
                    &Choice {
                        seed,
                        mode: Mode::Random,
                        torn: true,
                    },
                    None,
                )
                .unwrap();
            let bytes = std::fs::read(&image.0).unwrap();
            for sector in bytes[BLOCK..2 * BLOCK].chunks(SECTOR) {
                assert!(sector[0] <= 2 && sector.iter().all(|byte| *byte == sector[0]));
            }
            torn += cut.torn;
        }
        assert!(torn > 0);
    }

    #[test]
    fn a_full_cache_writes_the_oldest_first_and_still_loses_the_rest() {
        let image = Image::new("full");
        let disk = Disk::open("d", &image.0, 16 * (BLOCK + EMPTY)).unwrap();
        for step in 1..=17 {
            // One block twice: the older of the two goes, the newer stays.
            put(&disk, u64::from(if step == 9 { 2 } else { step }), step);
        }
        assert_eq!((disk.counts().early, disk.counts().waiting_blocks), (3, 14));
        assert_eq!([1, 2, 3, 4].map(|block| image.block(block)), [1, 2, 3, 0]);
        let mut there = [0; BLOCK];
        disk.read(2 * BLOCK as u64, &mut there).unwrap();
        assert_eq!(there, [9; BLOCK]);
        // Now and then it makes room again, and never holds more than it may.
        for step in 18..=40 {
            put(&disk, u64::from(step), step);
            assert!(disk.counts().waiting_bytes <= 16 * (BLOCK + EMPTY) as u64);
        }
        let kept = 17 + 23 - disk.counts().waiting_blocks as u8;
        cut(&disk, 1, Mode::None);
        for step in (1..=40).filter(|step| ![2, 9].contains(step)) {
            assert_eq!(
                image.block(u64::from(step)),
                if step <= kept { step } else { 0 },
                "{step}"
            );
        }
    }

    #[test]
    fn a_disk_that_keeps_its_power_loses_nothing() {
        let image = Image::new("settle");
        let disk = image.open();
        put(&disk, 1, 1);
        disk.write(2 * BLOCK as u64, &[2; BLOCK], false).unwrap();
        disk.settle_all().unwrap();
        cut(&disk, 1, Mode::None);
        assert_eq!((image.block(1), image.block(2)), (1, 2));
    }

    /// Every read is what the last writes made it, whatever is flushed or
    /// written early, and at any offset.
    #[test]
    fn reads_agree_with_a_plain_copy_in_memory() {
        let image = Image::new("model");
        let disk = Disk::open("d", &image.0, 20 * BLOCK).unwrap();
        let mut model = vec![0_u8; BLOCKS as usize * BLOCK];
        let mut dice = Dice::new(11);
        for step in 0..3000_u64 {
            let at = dice.below(model.len() as u64) as usize;
            let length = (1 + dice.below(3 * BLOCK as u64) as usize).min(model.len() - at);
            match dice.below(10) {
                0..=4 => {
                    let data: Vec<u8> = (0..length).map(|n| (step as usize + n) as u8).collect();
                    let number = disk.write(at as u64, &data, dice.percent(10)).unwrap();
                    if dice.percent(70) {
                        disk.answered(number, at as u64, length as u64);
                    }
                    model[at..at + length].copy_from_slice(&data);
                }
                5 => {
                    disk.zero(at as u64, length as u64, false).unwrap();
                    model[at..at + length].fill(0);
                }
                6 => disk.flush(disk.answers()).unwrap(),
                _ => {
                    let mut bytes = vec![1; length];
                    disk.read(at as u64, &mut bytes).unwrap();
                    assert!(bytes == model[at..at + length], "step {step}");
                }
            }
        }
        disk.settle_all().unwrap();
        assert!(std::fs::read(&image.0).unwrap() == model);
        assert_eq!(
            (disk.counts().waiting_blocks, disk.counts().waiting_bytes),
            (0, 0)
        );
    }

    #[test]
    fn nothing_outside_the_disk_is_touched() {
        let image = Image::new("outside");
        let disk = image.open();
        let end = BLOCKS * BLOCK as u64;
        assert!(disk.write(end - 1, &[1, 2], false).is_err());
        assert!(disk.read(u64::MAX, &mut [0; 2]).is_err());
        assert!(disk.zero(end, 1, false).is_err());
        assert_eq!(disk.counts().waiting_blocks, 0);
    }
}
