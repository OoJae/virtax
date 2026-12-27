//! What a machine's standby lacks of the pages that the machine wrote.
//!
//! A machine writes to the same pages again and again, and mostly a few bytes of
//! each. The host module says which pages were written, and not what of them, and
//! names some that are as they were. So the worker keeps the pages it sent last, as
//! the standby has them, and of one that is written again only the bytes that
//! differ are sent.
//!
//! That holds only while it is certain what the standby has. After a cut that it
//! did not say it has, nothing here counts any more, and pages go whole again.

use std::collections::HashMap;
use std::ops::Range;

use bytes::Bytes;

use super::straight::{self, Carried, Packer, Piece};

const PAGE: usize = straight::PAGE as usize;
/// The pages are compared by so many bytes.
const WORD: usize = 8;
/// Two places in a page that differ go as one when no more than this lies between
/// them: to name another one takes about as much.
const APART: usize = 24;
/// Of how many pages it is known what the standby has: of as many as this were sent
/// since the older ones were counted out, and of as many before them. For one
/// machine that is 16 MiB at most.
const NEWER_AT_MOST: usize = 2048;

type Page = Box<[u8; PAGE]>;

/// The pages that were sent last, by where they are in the machine's memory, as the
/// standby has them.
#[derive(Default)]
pub(super) struct Known {
    newer: HashMap<u64, Page>,
    older: HashMap<u64, Page>,
}

impl Known {
    /// Takes what was read of the machine's memory for a cut, whole pages, each
    /// piece with where it is, and gives what of it the standby lacks, as chunks to
    /// send. All of it counts as known from now on: once the standby has that cut,
    /// it is.
    pub(super) fn lacking(&mut self, read: &[(u64, Bytes)]) -> Vec<Carried> {
        let mut packer = Packer::new(true);
        let mut chunks = Vec::new();
        for (at, bytes) in read {
            for piece in self.pieces(*at, bytes) {
                chunks.extend(packer.push(piece));
            }
        }
        chunks.extend(packer.finish());
        chunks
    }

    /// What the standby lacks of `bytes`, whole pages that lie at `at`.
    fn pieces(&mut self, at: u64, bytes: &Bytes) -> Vec<Piece> {
        let mut pieces = Vec::new();
        let mut lacks = |part: Range<usize>| {
            let from = at + part.start as u64;
            pieces.extend(straight::pieces(from, &bytes.slice(part)));
        };
        // Pages one after the other of which nothing is known go together.
        let mut whole = 0..0;
        for (nth, page) in bytes.as_chunks::<PAGE>().0.iter().enumerate() {
            let from = nth * PAGE;
            let Some(parts) = self.differs(at + from as u64, page) else {
                whole.end = from + PAGE;
                continue;
            };
            if !whole.is_empty() {
                lacks(whole);
            }
            whole = from + PAGE..from + PAGE;
            for part in parts {
                lacks(from + part.start..from + part.end);
            }
        }
        if !whole.is_empty() {
            lacks(whole);
        }
        pieces
    }

    /// Where the page at `at`, which is `now` this, differs from what the standby
    /// has of it, or none if that is not known. From now on it is.
    fn differs(&mut self, at: u64, now: &[u8; PAGE]) -> Option<Vec<Range<usize>>> {
        if let Some(page) = self.older.remove(&at) {
            self.keeps(at, page);
        }
        if let Some(page) = self.newer.get_mut(&at) {
            let parts = parts(page, now);
            for part in &parts {
                page[part.clone()].copy_from_slice(&now[part.clone()]);
            }
            return Some(parts);
        }
        self.keeps(at, Box::new(*now));
        None
    }

    fn keeps(&mut self, at: u64, page: Page) {
        if self.newer.len() == NEWER_AT_MOST {
            self.older = std::mem::take(&mut self.newer);
        }
        self.newer.insert(at, page);
    }
}

/// Where `now` differs from `before`.
fn parts(before: &[u8; PAGE], now: &[u8; PAGE]) -> Vec<Range<usize>> {
    let mut parts: Vec<Range<usize>> = Vec::new();
    if before == now {
        return parts;
    }
    let (before, now) = (before.as_chunks::<WORD>().0, now.as_chunks::<WORD>().0);
    for (nth, (was, is)) in before.iter().zip(now).enumerate() {
        if was == is {
            continue;
        }
        let at = nth * WORD;
        match parts.last_mut() {
            Some(last) if at - last.end <= APART => last.end = at + WORD,
            _ => parts.push(at..at + WORD),
        }
    }
    parts
}

#[cfg(test)]
#[path = "lacking_tests.rs"]
mod tests;
