//! Where the log of a lost layer ends: logs laid into the pool by hand, batch
//! by batch, as a writer leaves them, and closed by another worker.
//!
//! A batch is named by the run of its writer it is of and by its number: `w`
//! is what was written first, `n` what was written after the writer was
//! started again, `m` after it was once more.

use super::*;
use std::collections::BTreeMap;
use virtax_storage::engine::{
    BLOCK, Descriptor, Entry, EntryKind, Extent, SegmentHeader, SegmentKind, data_crc, encode_map,
    tag,
};

pub(super) const BLOCK_BYTES: u64 = BLOCK as u64;
/// Each batch writes a piece of the disk of its own, at most this large.
const PIECE: u64 = 512 * 1024;
/// The most batches of one run.
const RUN: u64 = 40;
pub(super) const SIZE: u64 = 3 * RUN * PIECE;

/// One batch: which run it is of, its number, and how much it writes.
#[derive(Clone, Copy)]
pub(super) struct Batch {
    run: u64,
    seq: u64,
    blocks: u64,
    torn: bool,
}

pub(super) fn w(seq: u64) -> Batch {
    Batch {
        run: 0,
        seq,
        blocks: 4,
        torn: false,
    }
}

pub(super) fn n(seq: u64) -> Batch {
    Batch { run: 1, ..w(seq) }
}

fn m(seq: u64) -> Batch {
    Batch { run: 2, ..w(seq) }
}

impl Batch {
    fn of(self, blocks: u64) -> Self {
        assert!(blocks * BLOCK_BYTES <= PIECE);
        Self { blocks, ..self }
    }

    /// Its descriptor is there, and not all of what it writes.
    fn torn(self) -> Self {
        Self { torn: true, ..self }
    }

    fn sector(&self) -> u64 {
        assert!(self.seq < RUN);
        (self.run * RUN + self.seq) * PIECE / 512
    }

    fn data(&self) -> Vec<u8> {
        pattern(
            self.run * RUN + self.seq,
            (self.blocks * BLOCK_BYTES) as usize,
        )
    }

    fn descriptor(&self) -> Descriptor {
        let data = self.data();
        let entries = match data.is_empty() {
            true => Vec::new(),
            false => vec![Entry {
                sector: self.sector(),
                sectors: (data.len() / 512) as u32,
                kind: EntryKind::Data {
                    crc: data_crc(&data),
                },
            }],
        };
        Descriptor {
            tag: tag("v-0"),
            seq: self.seq,
            payload_blocks: self.blocks as u32,
            entries,
        }
    }

    fn bytes(&self) -> Vec<u8> {
        let mut bytes = self.descriptor().encode().expect("a descriptor");
        bytes.extend(self.data());
        if self.torn {
            let last = bytes.len() - 1;
            bytes[last] ^= 0xff;
        }
        bytes
    }
}

/// The log of `v-0`, the live layer of `v` on worker-0, as it lies in the pool.
pub(super) struct Log {
    pub(super) place: Place,
    pub(super) segments: BTreeMap<u32, u64>,
    /// Where the log has what each batch writes.
    laid: BTreeMap<(u64, u64), u64>,
    /// When set, what is laid is kept here and not in the pool yet.
    pub(super) late: Option<Vec<(u64, Vec<u8>)>>,
}

impl Log {
    pub(super) fn new() -> Self {
        let place = Place::small();
        place
            .record
            .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
        Self {
            place,
            segments: BTreeMap::new(),
            laid: BTreeMap::new(),
            late: None,
        }
    }

    /// A place of worker-0 for one more segment, its header written.
    pub(super) fn granted(&self, kind: SegmentKind, ordinal: u32) -> u64 {
        self.granted_to("worker-0", |header| {
            header.kind = kind;
            header.ordinal = ordinal;
        })
    }

    /// A place `node` holds for the layer. What its header says is what
    /// worker-0 writes there for the first segment of the log, but for what
    /// `changed` changes.
    fn granted_to(&self, node: &str, changed: impl FnOnce(&mut SegmentHeader)) -> u64 {
        let segment = self
            .place
            .record
            .state
            .lock()
            .expect("record")
            .grant(
                &NodeName::from(node),
                AnyLayer::Disk(LayerName::from("v-0")),
            )
            .expect("a free place");
        let mut header = SegmentHeader {
            kind: SegmentKind::Log,
            ordinal: 0,
            segment: self.place.segment,
            at: segment.at,
            layer: "v-0".to_owned(),
            node: "worker-0".to_owned(),
        };
        changed(&mut header);
        self.place
            .pool_write(segment.at, &header.encode().expect("a header"));
        segment.at
    }

    /// Lays `batches` into the place at `at`, which the log is not in.
    fn lay_aside(&self, at: u64, batches: impl IntoIterator<Item = Batch>) {
        let bytes: Vec<u8> = batches
            .into_iter()
            .flat_map(|batch| batch.bytes())
            .collect();
        self.place.pool_write(at + BLOCK_BYTES, &bytes);
    }

    /// Segment `ordinal` has a place, and nothing is written to it yet.
    pub(super) fn placed(&mut self, ordinal: u32) -> &mut Self {
        let at = self.granted(SegmentKind::Log, ordinal);
        assert!(self.segments.insert(ordinal, at).is_none());
        self
    }

    /// Lays `batches` behind one another in segment `ordinal`, `from` its
    /// start on, over what is there. Answers where the last one ends.
    pub(super) fn lay_from(
        &mut self,
        ordinal: u32,
        from: u64,
        batches: impl IntoIterator<Item = Batch>,
    ) -> u64 {
        if !self.segments.contains_key(&ordinal) {
            self.placed(ordinal);
        }
        let mut at = from;
        for batch in batches {
            let bytes = batch.bytes();
            assert!(at + bytes.len() as u64 <= self.place.segment);
            let to = self.segments[&ordinal] + at;
            match &mut self.late {
                Some(late) => late.push((to, bytes.clone())),
                None => self.place.pool_write(to, &bytes),
            }
            let address = u64::from(ordinal) * self.place.segment + at + BLOCK_BYTES;
            self.laid.insert((batch.run, batch.seq), address);
            at += bytes.len() as u64;
        }
        at
    }

    pub(super) fn lay(&mut self, ordinal: u32, batches: impl IntoIterator<Item = Batch>) -> u64 {
        self.lay_from(ordinal, BLOCK_BYTES, batches)
    }

    /// The map of the layer with the batches `covers`, its log going on at
    /// `end` in segment `ordinal`: a checkpoint, or its final map.
    pub(super) fn map_of(&self, ordinal: u32, end: u64, covers: &[Batch]) -> Vec<u8> {
        let mut extents: Vec<Extent> = covers
            .iter()
            .map(|batch| Extent {
                sector: batch.sector(),
                sectors: batch.blocks * BLOCK_BYTES / 512,
                place: Some(self.laid[&(batch.run, batch.seq)]),
            })
            .collect();
        extents.sort_by_key(|extent| extent.sector);
        let next = covers.iter().map(|batch| batch.seq + 1).max().unwrap_or(0);
        let end = u64::from(ordinal) * self.place.segment + end;
        encode_map(tag("v-0"), end, next, &extents)
    }

    /// Checkpoint `slot`, as [`Self::map_of`]. Answers its place.
    pub(super) fn checkpoint(
        &mut self,
        slot: u32,
        ordinal: u32,
        end: u64,
        covers: &[Batch],
    ) -> u64 {
        let at = self.granted(SegmentKind::Checkpoint, slot);
        self.place
            .pool_write(at + BLOCK_BYTES, &self.map_of(ordinal, end, covers));
        at
    }

    /// As [`Self::checkpoint`], with a part of it not in the pool.
    fn torn_checkpoint(&mut self, slot: u32, ordinal: u32, end: u64, covers: &[Batch]) {
        let at = self.checkpoint(slot, ordinal, end, covers);
        self.place.pool_write(at + 2 * BLOCK_BYTES, &[0xff; BLOCK]);
    }

    /// The batches the disk has on `engine`, each by its run and number, all
    /// that were ever laid looked for. Each is there whole or not at all.
    pub(super) fn on(&self, engine: &Engine) -> Vec<(u64, u64)> {
        let mut disk = vec![0; SIZE as usize];
        engine
            .warm(&VolumeName::from("v"))
            .expect("warm")
            .read(0, &mut disk)
            .expect("a read");
        let mut has = Vec::new();
        for (run, seq) in self.laid.keys() {
            let batch = Batch {
                run: *run,
                ..w(*seq)
            };
            let piece = &disk[batch.sector() as usize * 512..][..PIECE as usize];
            let Some(last) = piece.iter().rposition(|byte| *byte != 0) else {
                continue;
            };
            let blocks = (last as u64 + 1).div_ceil(BLOCK_BYTES);
            let written = batch.of(blocks).data();
            assert!(piece[..written.len()] == written[..], "torn: {run} {seq}");
            has.push((*run, *seq));
        }
        has
    }

    /// Closes the disk on worker-1. Answers the batches it has then. The
    /// layer is made of its map and of the segments that hold one of them.
    fn closed(&self) -> Result<String, EngineError> {
        self.place.record.lose("v", "worker-1", "t1");
        let engine = self.place.worker("worker-1");
        engine.close_lost(&VolumeName::from("v"), "t1")?;
        let has = self.on(&engine);
        let holding: BTreeSet<u64> = has
            .iter()
            .map(|batch| (self.laid[batch] / self.place.segment) as u32)
            .map(|ordinal| self.segments[&ordinal])
            .collect();
        let state = self.place.record.state.lock().expect("record");
        assert!(state.not_closed.is_empty(), "{:?}", state.not_closed);
        let sealed: BTreeSet<u64> = state
            .segments
            .iter()
            .filter(|segment| matches!(segment.usage, Use::Sealed { .. }))
            .map(|segment| segment.at)
            .collect();
        assert!(sealed.is_superset(&holding));
        assert_eq!(sealed.len(), holding.len() + 1);
        drop(state);
        assert!(self.place.record.held_by("worker-1", "v-0").is_empty());
        Ok(named(&has))
    }

    /// Closing the disk is refused as damaged, and nothing is told of it.
    fn refused(&self) {
        match self.closed() {
            Err(EngineError::Corrupt(..)) => {}
            other => panic!("{other:?}"),
        }
        let told = self.place.record.told();
        assert!(!told.iter().any(|told| matches!(told, Told::Closed { .. })));
    }
}

/// The names of batches: `w0 w1 n2`.
pub(super) fn named(batches: &[(u64, u64)]) -> String {
    let names: Vec<String> = batches
        .iter()
        .map(|(run, seq)| format!("{}{seq}", ["w", "n", "m"][*run as usize]))
        .collect();
    names.join(" ")
}

#[test]
fn a_log_is_read_on_over_the_ends_of_its_segments() {
    // Full to the last block: a header, seven batches of 128 blocks, and one
    // of what is left.
    let mut log = Log::new();
    let end = log.lay(0, (0..7).map(|seq| w(seq).of(127)));
    let left = (log.place.segment - end) / BLOCK_BYTES - 1;
    assert_eq!(log.lay_from(0, end, [w(7).of(left)]), log.place.segment);
    log.lay(1, [w(8), w(9)]);
    assert_eq!(
        log.closed().expect("closed"),
        "w0 w1 w2 w3 w4 w5 w6 w7 w8 w9"
    );

    // Started again with all of its log, a writer goes on in a new segment.
    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    log.lay(1, [n(2)]);
    log.lay(2, [m(3), m(4)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 n2 m3 m4");

    // Segments with a place and nothing written lie between, and at the end.
    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    log.placed(1).placed(2);
    log.lay(3, [n(2), n(3)]);
    log.placed(4);
    assert_eq!(log.closed().expect("closed"), "w0 w1 n2 n3");
}

#[test]
fn a_log_ends_at_the_first_batch_that_is_missing() {
    // In the middle of a segment: the batch behind was on its way too, and
    // landed first.
    let mut log = Log::new();
    let end = log.lay(0, [w(0), w(1)]);
    log.lay_from(0, end + 5 * BLOCK_BYTES, [w(3), w(4)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1");

    let mut log = Log::new();
    log.lay(0, [w(0), w(1), w(2).torn(), w(3)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1");

    // Before a segment that begins with a later one, and before one whose
    // own next segment has no place at all.
    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    log.lay(1, [w(5), w(6)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1");

    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    log.lay(1, [w(2), w(3)]);
    log.lay(3, [w(6), w(7)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2 w3");
}

#[test]
fn a_segment_counts_only_up_to_the_first_batch_of_the_next() {
    // The pool had six batches, the writer's own disk three when it was
    // started again after a power cut: it went on with the fourth.
    let mut log = Log::new();
    log.lay(0, (0..6).map(w));
    log.lay(1, (3..6).map(n));
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2 n3 n4 n5");

    // It went on with a batch that has not come to the pool whole: what it
    // had given up does not come back for that.
    let mut log = Log::new();
    log.lay(0, (0..6).map(w));
    log.lay(1, [n(3).torn()]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2");

    // The batch it had given up is torn itself.
    let mut log = Log::new();
    log.lay(0, [w(0), w(1), w(2), w(3).torn()]);
    log.lay(1, [n(3), n(4)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2 n3 n4");

    // Twice in one log.
    let mut log = Log::new();
    log.lay(0, (0..6).map(w));
    log.lay(1, (3..9).map(n));
    log.lay(2, (5..8).map(m));
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2 n3 n4 m5 m6 m7");

    // Twice from the same batch on: the second time over the first.
    let mut log = Log::new();
    log.lay(0, (0..6).map(w));
    log.lay(1, (3..9).map(|seq| n(seq).of(20)));
    log.lay(1, [m(3)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2 m3");
}

#[test]
fn a_fork_is_seen_from_a_checkpoint_before_it_and_does_not_matter_after_it() {
    for covered in 0..=3 {
        let mut log = Log::new();
        log.lay(0, (0..6).map(w));
        log.lay(1, (3..6).map(n));
        let covers: Vec<Batch> = (0..covered).map(w).collect();
        let end = BLOCK_BYTES + covered * 5 * BLOCK_BYTES;
        log.checkpoint(0, 0, end, &covers);
        assert_eq!(
            log.closed().expect("closed"),
            "w0 w1 w2 n3 n4 n5",
            "behind {covered} batches"
        );
    }
    let mut log = Log::new();
    log.lay(0, (0..6).map(w));
    let end = log.lay(1, (3..5).map(n));
    log.lay_from(1, end, [n(5)]);
    log.checkpoint(1, 1, end, &[w(0), w(1), w(2), n(3), n(4)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2 n3 n4 n5");
}

/// A writer that was started again after a power cut in a segment the pool
/// has already writes it over from its start. What was there lies on behind
/// that, and in the segments after it: large batches then, small ones now, so
/// that the numbers come to be past those the later segments begin with.
#[test]
fn a_segment_left_of_a_log_that_was_written_over_is_not_gone_on_to() {
    let old = |log: &mut Log| {
        log.lay(0, (0..3).map(w));
        log.lay(1, (3..10).map(|seq| w(seq).of(127)));
        log.lay(2, (10..17).map(|seq| w(seq).of(127)));
    };
    let is_now = |from: u64, to: u64| {
        let now: Vec<String> = (from..to).map(|seq| format!("n{seq}")).collect();
        format!("w0 w1 w2 {}", now.join(" "))
    };

    // Short of what the next segment begins with, right at it but for one,
    // and past it.
    for to in [5, 9, 11, 25] {
        let mut log = Log::new();
        old(&mut log);
        log.lay(1, (3..to).map(n));
        assert_eq!(log.closed().expect("closed"), is_now(3, to));
    }

    // It has filled the segment and is well into the next one: the one after
    // begins with less than that one.
    let mut log = Log::new();
    old(&mut log);
    log.lay(3, [w(17).of(127)]);
    log.lay(1, (3..20).map(|seq| n(seq).of(50)));
    log.lay(2, (20..23).map(n));
    assert_eq!(log.closed().expect("closed"), is_now(3, 23));

    // The same, and the one after begins with the very number that one does.
    // Nothing is left of what was before it.
    let mut log = Log::new();
    old(&mut log);
    log.lay(3, [w(17).of(127)]);
    log.lay(1, (3..17).map(|seq| n(seq).of(60)));
    log.lay(2, (17..25).map(|seq| n(seq).of(120)));
    assert_eq!(log.closed().expect("closed"), is_now(3, 25));

    // Another worker took it over since, and went on behind every segment
    // that had a place.
    let mut log = Log::new();
    old(&mut log);
    log.lay(1, (3..12).map(n));
    log.lay(3, [m(12), m(13)]);
    assert_eq!(
        log.closed().expect("closed"),
        format!("{} m12 m13", is_now(3, 12))
    );
}

/// The segment the writer went on from has an older run's batches behind its
/// own: the one before the first of the next segment is among them, and is
/// not the last there.
#[test]
fn a_fork_is_a_fork_over_what_an_older_run_left_too() {
    let mut log = Log::new();
    log.lay(0, (0..7).map(|seq| w(seq).of(127)));
    log.lay(0, (0..6).map(n));
    log.lay(1, (4..8).map(m));
    assert_eq!(log.closed().expect("closed"), "n0 n1 n2 n3 m4 m5 m6 m7");
}

/// What a writer leaves that freezes a layer after a power cut: the pool has
/// more of it than the writer has, and one batch that writes nothing says
/// where the layer ended.
#[test]
fn a_batch_that_writes_nothing_ends_a_log_the_pool_has_more_of() {
    let mut log = Log::new();
    log.lay(0, (0..6).map(w));
    let end = log.lay(1, (6..9).map(|seq| w(seq).of(20)));
    assert!(end > 3 * BLOCK_BYTES);
    log.lay(1, [n(3).of(0)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2");
}

/// A place that was given back and granted to the same layer again still has
/// what the layer had there before.
#[test]
fn what_a_place_held_before_it_was_given_back_is_not_read() {
    let mut log = Log::new();
    let end = log.lay(1, [w(4), w(5)]);
    log.lay(2, [w(1), w(2)]);
    log.checkpoint(0, 1, end, &[w(4), w(5)]);
    assert_eq!(log.closed().expect("closed"), "w4 w5");

    let mut log = Log::new();
    let end = log.lay(1, [w(4), w(5)]);
    log.lay(2, [w(1), w(2)]);
    log.lay(3, [n(6)]);
    log.checkpoint(0, 1, end, &[w(4), w(5)]);
    assert_eq!(log.closed().expect("closed"), "w4 w5 n6");
}

/// A place that is held for the layer and was not begun has what was there
/// before: something of another layer, or of this one.
#[test]
fn what_a_place_not_begun_has_of_its_time_before_is_not_read() {
    // The old worker's own, for a checkpoint: another layer had one there.
    let mut log = Log::new();
    let end = log.lay(0, [w(0), w(1)]);
    log.checkpoint(0, 0, end, &[w(0), w(1)]);
    log.lay_from(0, end, [w(2)]);
    let other = encode_map(tag("x-0"), 9 * BLOCK_BYTES, 30, &[]);
    for changed in [
        // Not even its header is written,
        |header: &mut SegmentHeader| header.layer = "x-0".to_owned(),
        // or no more than that.
        |header: &mut SegmentHeader| header.ordinal = 1,
    ] {
        let at = log.granted_to("worker-0", |header| {
            header.kind = SegmentKind::Checkpoint;
            changed(header);
        });
        log.place.pool_write(at + BLOCK_BYTES, &other);
    }
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2");

    // This worker's, granted to a closing cut short: the old one had a map
    // there once. Two are held, and one is enough.
    let mut log = Log::new();
    let end = log.lay(0, [w(0), w(1)]);
    let before = log.map_of(0, end, &[w(0), w(1)]);
    log.lay_from(0, end, [w(2)]);
    for _ in 0..2 {
        let at = log.granted_to("worker-1", |header| header.kind = SegmentKind::Map);
        log.place.pool_write(at + BLOCK_BYTES, &before);
    }
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2");
}

/// A third worker had the disk to close before this one, and holds places for
/// the layer: they are no part of it, whatever is there.
#[test]
fn what_another_worker_holds_is_passed_over() {
    // One that was the old worker's, for a segment it had given back.
    let mut log = Log::new();
    log.lay(0, [w(0), w(1), w(2)]);
    let at = log.granted_to("worker-2", |_| {});
    log.lay_aside(at, [n(0), n(1)]);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2");

    // A map it wrote, of what the pool had then.
    let mut log = Log::new();
    let end = log.lay(0, [w(0), w(1)]);
    let map = log.map_of(0, end, &[w(0), w(1)]);
    log.lay_from(0, end, [w(2)]);
    let at = log.granted_to("worker-2", |header| {
        header.kind = SegmentKind::Map;
        header.node = "worker-2".to_owned();
    });
    log.place.pool_write(at + BLOCK_BYTES, &map);
    assert_eq!(log.closed().expect("closed"), "w0 w1 w2");
    assert_eq!(log.place.record.held_by("worker-2", "v-0").len(), 1);
}

/// A segment whose header was written and not made safe gets another place:
/// its writer goes on there. The first may have been the layer's before, and
/// still hold what the log had there then.
#[test]
fn of_two_places_for_one_segment_the_one_written_to_is_the_logs() {
    for before in [vec![], vec![w(0), w(1)]] {
        for given_up_first in [true, false] {
            let given_up = |log: &Log| {
                let at = log.granted(SegmentKind::Log, 1);
                log.lay_aside(at, before.clone());
            };
            let mut log = Log::new();
            log.lay(0, [w(0), w(1)]);
            if given_up_first {
                given_up(&log);
            }
            log.lay(1, [w(2), w(3)]);
            if !given_up_first {
                given_up(&log);
            }
            assert_eq!(log.closed().expect("closed"), "w0 w1 w2 w3");
        }
    }
    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    let at = log.granted(SegmentKind::Log, 0);
    log.lay_aside(at, [n(0), n(1)]);
    log.refused();
}

/// A log is read on from its newest checkpoint, and from the one before when
/// its writer was in the middle of the newest. Segment 1 had two batches that
/// write nothing, and is given back.
#[test]
fn a_log_is_read_on_from_its_newest_whole_checkpoint() {
    for newest in [0, 1] {
        let mut log = Log::new();
        let first = log.lay(0, [w(0), w(1)]);
        let end = log.lay(2, [w(4)]);
        log.lay_from(2, end, [w(5)]);
        log.lay(3, [w(6)]);
        log.checkpoint(1 - newest, 0, first, &[w(0), w(1)]);
        log.checkpoint(newest, 2, end, &[w(0), w(1), w(4)]);
        assert_eq!(log.closed().expect("closed"), "w0 w1 w4 w5 w6");

        let mut log = Log::new();
        log.lay(0, [w(0), w(1)]);
        let end = log.lay(2, [w(4)]);
        log.lay_from(2, end, [w(5)]);
        let last = log.lay(3, [w(6)]);
        log.lay_from(3, last, [w(7)]);
        let covers = [w(0), w(1), w(4), w(5), w(6)];
        log.checkpoint(1 - newest, 2, end, &covers[..3]);
        log.torn_checkpoint(newest, 3, last, &covers);
        assert_eq!(log.closed().expect("closed"), "w0 w1 w4 w5 w6 w7");
    }
}

/// A log is given back from its front once a checkpoint covers it. Without
/// the checkpoint the layer cannot be read, and is not closed as an empty one
/// or as one that ends where the pool has no more of it.
#[test]
fn a_log_that_lacks_what_was_safe_is_refused() {
    let mut log = Log::new();
    log.lay(1, [w(4), w(5)]);
    log.refused();

    let mut log = Log::new();
    let end = log.lay(1, [w(4), w(5)]);
    log.torn_checkpoint(0, 1, end, &[w(4), w(5)]);
    log.refused();

    // The checkpoint before the torn one is whole, and the log between the
    // two is not there.
    let mut log = Log::new();
    let first = log.lay(0, [w(0), w(1)]);
    let end = log.lay(2, [w(4)]);
    log.checkpoint(0, 0, first, &[w(0), w(1)]);
    log.torn_checkpoint(1, 2, end, &[w(0), w(1), w(4)]);
    log.refused();

    // The segment the log goes on in from its checkpoint is not there.
    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    log.checkpoint(0, 1, 9 * BLOCK_BYTES, &[w(0), w(1)]);
    log.refused();
}

/// A map reaches data by where the log has it: a log in segments of another
/// size cannot be read here.
#[test]
fn a_log_in_segments_of_another_size_is_refused() {
    let mut log = Log::new();
    log.lay(0, [w(0), w(1)]);
    log.granted_to("worker-0", |header| {
        header.ordinal = 1;
        header.segment *= 2;
    });
    log.refused();
}
