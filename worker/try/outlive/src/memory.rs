//! The memory of the machine, watched from within.
//!
//! A machine that goes on elsewhere with one page as it was a cut before may
//! crash at once, or go on for hours and be wrong. So the service keeps many
//! pages of its own, writes to them all the time, a page at a time and in no
//! order, and reads all of them over and over. Each page says which one it is and
//! in which turn it was written, and is filled by a rule from these two. The turn
//! is also noted in a table elsewhere in memory. A page that is older than its
//! line in the table, or newer, or half of it, was not brought along as it was.

use std::fmt;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::dice::{Dice, mix};

const WORDS: usize = 512;
pub const PAGE: usize = WORDS * 8;
/// Between two looks at what is due.
const STEP: Duration = Duration::from_millis(1);
/// All pages are read once in this time, if the machine gets its processor.
const ALL_WITHIN: Duration = Duration::from_secs(2);
/// What is told of the pages that were wrong: the first ones.
const TOLD: usize = 20;

#[repr(C, align(4096))]
struct Page([u64; WORDS]);

impl Page {
    fn fill(&mut self, index: u64, turn: u64) {
        for (at, word) in self.0.iter_mut().enumerate() {
            *word = expected(index, turn, at);
        }
    }
}

fn expected(index: u64, turn: u64, at: usize) -> u64 {
    match at {
        0 => index,
        1 => turn,
        _ => mix(index << 40 ^ turn).wrapping_add(at as u64),
    }
}

/// A page that is not what the table says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wrong {
    pub index: u64,
    pub turn: u64,
    /// The turn that the page itself names.
    pub has: u64,
    /// How many of its words are others.
    pub words: usize,
    /// Whether it is what it was in the turn that it names: an old page then, and
    /// no torn one.
    pub whole: bool,
}

impl fmt::Display for Wrong {
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            index,
            turn,
            has,
            words,
            whole,
        } = self;
        write!(to, "{index} {turn} {has} {words} {whole}")
    }
}

struct Pages {
    pages: Vec<Page>,
    /// In which turn each page was last written.
    turns: Vec<u64>,
    turn: u64,
    next: usize,
    dice: Dice,
}

impl Pages {
    fn new(count: usize) -> Self {
        let mut pages = Vec::with_capacity(count);
        for index in 0..count {
            pages.push(Page([0; WORDS]));
            pages[index].fill(index as u64, 0);
        }
        Self {
            turns: vec![0; count],
            pages,
            turn: 0,
            next: 0,
            dice: Dice::new(count as u64),
        }
    }

    fn write(&mut self) {
        let index = self.dice.below(self.pages.len() as u64);
        self.turn += 1;
        self.pages[index as usize].fill(index, self.turn);
        self.turns[index as usize] = self.turn;
    }

    /// Looks at the next page, and at the first one again after the last.
    fn look(&mut self) -> (Option<Wrong>, bool) {
        let index = self.next;
        self.next = (index + 1) % self.pages.len();
        let (page, turn) = (&self.pages[index], self.turns[index]);
        let differs = |turn: u64| {
            let words = page.0.iter().enumerate();
            words
                .filter(|(at, word)| **word != expected(index as u64, turn, *at))
                .count()
        };
        let words = differs(turn);
        let wrong = (words > 0).then(|| Wrong {
            index: index as u64,
            turn,
            has: page.0[1],
            words,
            whole: differs(page.0[1]) == 0,
        });
        if wrong.is_some() {
            // Told once.
            self.pages[index].fill(index as u64, turn);
        }
        (wrong, self.next == 0)
    }
}

/// What has been seen of them so far.
#[derive(Default)]
pub struct Watched {
    looked: AtomicU64,
    /// How often all of them were read.
    rounds: AtomicU64,
    written: AtomicU64,
    wrong: Mutex<(u64, Vec<Wrong>)>,
}

impl Watched {
    /// Keeps `mib` MiB of pages and writes `a_second` of them each second, until
    /// the process ends.
    pub fn start(mib: u64, a_second: u64) -> io::Result<Arc<Self>> {
        let count = usize::try_from(mib << 20).map_err(|_| io::ErrorKind::InvalidInput)? / PAGE;
        if count == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let watched = Arc::new(Self::default());
        let tells = watched.clone();
        let steps = |all: u128| (all / STEP.as_micros()).max(1);
        let looks = (count as u128).div_ceil(steps(ALL_WITHIN.as_micros())) as u64;
        std::thread::spawn(move || {
            let mut pages = Pages::new(count);
            let mut due = 0;
            loop {
                due += a_second;
                while due >= 1000 {
                    pages.write();
                    tells.written.fetch_add(1, Ordering::Relaxed);
                    due -= 1000;
                }
                for _ in 0..looks {
                    let (wrong, is_all) = pages.look();
                    tells.saw(wrong, is_all);
                }
                std::thread::sleep(STEP);
            }
        });
        Ok(watched)
    }

    fn saw(&self, wrong: Option<Wrong>, is_all: bool) {
        self.looked.fetch_add(1, Ordering::Relaxed);
        if let Some(wrong) = wrong {
            let mut all = self.wrong.lock().unwrap_or_else(PoisonError::into_inner);
            all.0 += 1;
            if all.1.len() < TOLD {
                all.1.push(wrong);
            }
        }
        if is_all {
            self.rounds.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `M rounds looked written wrong`, and a line `Q page turn has words whole`
    /// for the first ones that were wrong, then `E`.
    pub fn tell(&self, out: &mut impl Write) -> io::Result<()> {
        let wrong = self.wrong.lock().unwrap_or_else(PoisonError::into_inner);
        let count = |of: &AtomicU64| of.load(Ordering::Relaxed);
        let (rounds, looked, written) = (
            count(&self.rounds),
            count(&self.looked),
            count(&self.written),
        );
        writeln!(out, "M {rounds} {looked} {written} {}", wrong.0)?;
        for page in &wrong.1 {
            writeln!(out, "Q {page}")?;
        }
        writeln!(out, "E")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_round(pages: &mut Pages) -> Vec<Wrong> {
        let mut all = Vec::new();
        loop {
            let (wrong, is_all) = pages.look();
            all.extend(wrong);
            if is_all {
                return all;
            }
        }
    }

    #[test]
    fn a_page_from_before_is_found_and_so_is_half_of_one() {
        let mut pages = Pages::new(64);
        for _ in 0..500 {
            pages.write();
        }
        assert_eq!(a_round(&mut pages), []);

        let old = Page(pages.pages[7].0);
        let was = pages.turns[7];
        while pages.turns[7] == was {
            pages.write();
        }
        let is = pages.turns[7];
        pages.pages[7] = old;
        pages.pages[9].0[300] ^= 1;
        let found = a_round(&mut pages);
        let page = |index, turn, has, words, whole| Wrong {
            index,
            turn,
            has,
            words,
            whole,
        };
        let nine = pages.turns[9];
        assert_eq!(
            found,
            [
                page(7, is, was, WORDS - 1, true),
                page(9, nine, nine, 1, false)
            ]
        );
        assert_eq!(a_round(&mut pages), [], "each is told once");

        // The table is memory too.
        let is = pages.turns[7];
        pages.turns[7] = was;
        let found = a_round(&mut pages);
        assert_eq!(found, [page(7, was, is, WORDS - 1, true)]);
    }

    #[test]
    fn what_was_seen_is_told() {
        let watched = Watched::start(1, 2000).unwrap();
        let mut told = String::new();
        for _ in 0..500 {
            let mut out = Vec::new();
            watched.tell(&mut out).unwrap();
            told = String::from_utf8(out).unwrap();
            if !told.starts_with("M 0 ") {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let lines: Vec<_> = told.lines().collect();
        assert_eq!(lines.len(), 2, "{told}");
        assert!(
            lines[0].starts_with("M ") && lines[0].ends_with(" 0"),
            "{told}"
        );
        assert!(!lines[0].starts_with("M 0 "), "{told}");
    }
}
