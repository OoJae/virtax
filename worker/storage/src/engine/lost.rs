//! What a worker that is gone left of a volume in the pool, closed by the
//! worker that has the volume now. Each layer the old one was writing is read
//! up to where it ends in the pool, and gets a map in places of this worker,
//! so that it opens everywhere as any whole layer does.
//!
//! Nothing here changes a place the old worker holds: a write of its own may
//! still land there. Nothing is told before all of it is done, so a closing
//! cut short anywhere is done again from the start, and one done already
//! names the same places again.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::time::{Duration, Instant};

use super::super::EngineError;
use super::super::cluster::{
    AnyLayer, Asking, ClosedLayer, LiveLeft, Lost, LostLayer, PoolName, Segment, Told, Use, Volume,
    VolumeName,
};
use super::super::format::{
    BLOCK, BLOCK_U64, Descriptor, Extent, MapHeader, SegmentKind, encode_map, tag,
};
use super::super::import::Importing;
use super::super::layer::{
    Checkpoint, Phase, Replay, decoded, referenced, settle_checkpoint_slots,
};
use super::super::place::{Found, PoolPlace, Stream, flush_all};
use super::super::store::escaped;
use super::follow::Pooled;
use super::{Engine, HELD, fresh_live, remove_dir};

/// How often a map that was not made safe is written again.
const TRIES: u32 = 3;

/// How much of a segment is read at once where a batch is looked for in it.
const LOOKED_THROUGH: u64 = 4 << 20;

type Places = BTreeMap<u32, PoolPlace>;

/// The places of a lost layer, by what their own headers say.
#[derive(Default)]
struct Pieces {
    /// What its writer left: each segment of the log, and its checkpoints.
    log: BTreeMap<u32, Vec<PoolPlace>>,
    checkpoints: Found,
    /// The map its writer began, or finished without a word.
    theirs: BTreeMap<u32, Vec<PoolPlace>>,
    /// The map this worker wrote, or began.
    ours: BTreeMap<u32, Vec<PoolPlace>>,
    /// Every place this worker holds for the layer: a closing cut short had
    /// them granted.
    spare: Vec<Segment>,
    /// Places that are the layer's already: whoever names its places names
    /// these too.
    sealed: BTreeSet<(PoolName, u64)>,
}

/// A layer as the pool has it.
struct Left {
    extents: Vec<Extent>,
    end: u64,
    seq: u64,
}

impl Left {
    fn of(map: Checkpoint) -> Self {
        Self {
            extents: map.extents,
            end: map.at,
            seq: map.seq,
        }
    }
}

struct Closing<'a> {
    engine: &'a Engine,
    volume: &'a VolumeName,
    attempt: &'a str,
    /// Where a cut of the machine has the log of a layer: it ends there, and
    /// what its writer went on with is no part of it.
    at: &'a [LiveLeft],
    /// What the cluster granted this closing.
    granted: Vec<(AnyLayer, (PoolName, u64))>,
}

impl Engine {
    /// Closes `volume`, lost under `attempt` and this worker's now, and tells
    /// it closed. Asked again, it finds what it did before and tells the same.
    pub fn close_lost(&self, volume: &VolumeName, attempt: &str) -> Result<(), EngineError> {
        self.close_lost_at(volume, attempt, &[])
    }

    /// As [`Engine::close_lost`], for a machine that goes on from a cut: each
    /// layer named in `at` ends where the cut has it. It fails when the pool has
    /// less of it, or cannot be read back to there any more: closed without
    /// `at`, the volume has all that was ever answered for all the same.
    pub fn close_lost_at(
        &self,
        volume: &VolumeName,
        attempt: &str,
        at: &[LiveLeft],
    ) -> Result<(), EngineError> {
        if self.shared.is_stopped() {
            return Err(EngineError::Stopped);
        }
        if self.disk(volume).is_some() {
            return Err(EngineError::Invalid(format!(
                "volume {volume} is open here: it is let go of before what was lost of it is closed"
            )));
        }
        self.unfollow(volume);
        let mut closing = Closing {
            engine: self,
            volume,
            attempt,
            at,
            granted: Vec::new(),
        };
        let closed = closing.close();
        // What another failure leaves is taken up by the next try.
        if matches!(closed, Err(EngineError::CalledOff(_))) {
            closing.give_back_granted();
        }
        closed
    }

    /// Forgets this worker's own copy of each lost layer: it may be shorter
    /// than what the pool has, or hold less after a power cut, and nothing
    /// else would keep it from being read as the layer once that is whole.
    fn forget_lost(&self, lost: &Lost) -> Result<(), EngineError> {
        let _forgetting = self.forgetting();
        for layer in &lost.layers {
            match self.known(&layer.name).map(|known| known.phase()) {
                Some(Phase::Whole) => continue,
                Some(_) => {
                    return Err(EngineError::Invalid(format!(
                        "layer {} is still written here: it is let go of before it is closed",
                        layer.name
                    )));
                }
                None => {}
            }
            self.forget_disk(&layer.name)?;
            let held = self
                .shared
                .layers_root
                .join(HELD)
                .join(escaped(layer.name.as_str()));
            remove_dir(&held, &layer.name)?;
        }
        Ok(())
    }

    /// Marks the lost layers as written here, once no other closing writes
    /// any of them. Two volumes may have lost a layer in common: a closing
    /// takes up what this worker holds for a layer, and gives back what it
    /// did not use, so two at once would write over each other's map.
    fn written_alone(&self, lost: &Lost) -> Result<Vec<Importing<'_>>, EngineError> {
        loop {
            let names = lost.layers.iter().map(|layer| &layer.name);
            if let Some(written) = Importing::begin_all(&self.importing, names) {
                return Ok(written);
            }
            if self.shared.pause(Duration::from_millis(20)) {
                return Err(EngineError::Stopped);
            }
        }
    }
}

impl Closing<'_> {
    fn close(&mut self) -> Result<(), EngineError> {
        let started = Instant::now();
        let (lost, segments, _written) = loop {
            let (_, lost, _) = self.still()?;
            let written = self.engine.written_alone(&lost)?;
            // Asked again: a closing that was waited for may have closed a
            // layer of this volume too, and has left places of it here.
            let (_, now, segments) = self.still()?;
            if now == lost {
                break (lost, segments, written);
            }
        };
        self.engine.forget_lost(&lost)?;
        // These layers are being written here until the last write is answered.
        let _counted: Vec<_> = lost
            .layers
            .iter()
            .map(|layer| self.engine.shared.begin_writing(&layer.name))
            .collect();
        // The newest first: should the old worker still write, then what is
        // read of an older layer is never older than what is read of a newer.
        let mut closed = Vec::with_capacity(lost.layers.len());
        for layer in lost.layers.iter().rev() {
            closed.push(ClosedLayer {
                layer: layer.name.clone(),
                of: self.layer(layer, &segments)?,
            });
        }
        closed.reverse();
        let (record, now, segments) = self.still()?;
        if now != lost {
            return Err(EngineError::CalledOff(self.volume.clone()));
        }
        self.give_back_unused(&lost, &closed, segments);
        let live = record.chain.live.is_some().then(|| fresh_live(self.volume));
        tracing::info!(volume = %self.volume, attempt = self.attempt, layers = ?closed.iter().map(|closed| (closed.layer.as_str(), closed.of.len())).collect::<Vec<_>>(), took = ?started.elapsed(), "a lost volume is closed from what the pool has of it");
        self.engine.shared.tell(Told::Closed {
            volume: self.volume.clone(),
            attempt: self.attempt.to_owned(),
            layers: closed,
            live,
        });
        Ok(())
    }

    /// The volume as the cluster has it, while it is this closing's still.
    fn still(&self) -> Result<(Volume, Lost, Vec<Segment>), EngineError> {
        let shared = &self.engine.shared;
        let (record, segments) = match shared.cluster.volume(self.volume) {
            Ok(found) => found,
            Err(Asking::No(_)) => return Err(EngineError::CalledOff(self.volume.clone())),
            Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
        };
        match &record.lost {
            Some(lost)
                if lost.attempt == self.attempt
                    && record.open.as_ref() == Some(&shared.pools.node) =>
            {
                let lost = lost.clone();
                Ok((record, lost, segments))
            }
            Some(_) | None => Err(EngineError::CalledOff(self.volume.clone())),
        }
    }

    /// Makes one lost layer whole, and answers every place it is made of.
    fn layer(
        &mut self,
        lost: &LostLayer,
        segments: &[Segment],
    ) -> Result<Vec<(PoolName, u64)>, EngineError> {
        let shared = &self.engine.shared;
        let any = AnyLayer::Disk(lost.name.clone());
        let cut = self.at.iter().find(|at| at.layer == lost.name);
        let mut pieces = self.pieces(lost, &any, segments)?;
        let layer_tag = tag(lost.name.as_str());
        let ours = self.whole_map(layer_tag, &pieces.ours)?;
        let log = self.one_each(&any, layer_tag, std::mem::take(&mut pieces.log))?;
        let (left, map) = match ours {
            // It was written once all it reaches was safe.
            Some((map, places)) => (Left::of(map), Some(places)),
            None => {
                // The end of the log may be in no more than a target's cache,
                // and is not read before it is safe: that cache may be lost
                // while the log is read, and nobody would say so.
                flush_others(log.values())?;
                let left = match self.whole_map(layer_tag, &pieces.theirs)? {
                    // Whole, it says all there is to read; it is not made
                    // part of the layer, as its writer may write it again.
                    Some((map, _)) => Left::of(map),
                    None => self.read_log(&any, layer_tag, &log, &mut pieces.checkpoints, cut)?,
                };
                (left, None)
            }
        };
        if let Some(cut) = cut
            && left.seq != cut.sequence
        {
            return Err(EngineError::Corrupt(
                any,
                format!(
                    "a cut has its log up to batch {}, and it can be read up to batch {} alone",
                    cut.sequence, left.seq
                ),
            ));
        }
        if left.seq == 0 && map.is_none() && pieces.sealed.is_empty() {
            return Ok(Vec::new());
        }
        let mut reached = Vec::new();
        for ordinal in referenced(&left.extents, shared.segment) {
            reached.push(log.get(&ordinal).cloned().ok_or_else(|| {
                EngineError::Corrupt(
                    any.clone(),
                    format!(
                        "its map reaches segment {ordinal} of its log, which the pool does not have"
                    ),
                )
            })?);
        }
        // So too what landed since, and a map this worker wrote before it was
        // started again. When this fails the log is read again, as it may end
        // earlier then: a map is never written of what may be gone.
        let found = map.iter().flat_map(Places::values);
        flush_others(found.chain(&reached))?;
        let map = match map {
            Some(places) => places,
            None => self.write_map(&any, layer_tag, &mut pieces.spare, &left)?,
        };
        let mut of = pieces.sealed;
        of.extend(
            map.values()
                .chain(&reached)
                .map(|place| (place.name.clone(), place.at)),
        );
        Ok(of.into_iter().collect())
    }

    /// The places the cluster has for the layer that the closing reads or may
    /// use, by what their headers say. One that names another layer, or
    /// nothing, was granted and never begun.
    fn pieces(
        &self,
        lost: &LostLayer,
        any: &AnyLayer,
        segments: &[Segment],
    ) -> Result<Pieces, EngineError> {
        let pools = &self.engine.shared.pools;
        let itself = lost.by == pools.node;
        let of_layer: Vec<Segment> = segments
            .iter()
            .filter(|segment| segment.layer() == Some(any))
            .cloned()
            .collect();
        let mut pieces = Pieces::default();
        for (segment, place, header) in pools.headers(of_layer)? {
            let (theirs, ours) = match &segment.usage {
                Use::Sealed { .. } => {
                    pieces.sealed.insert((segment.on.clone(), segment.at));
                    (true, true)
                }
                Use::Held { by, .. } => (*by == lost.by, *by == pools.node),
                Use::Free => (false, false),
            };
            let held = matches!(segment.usage, Use::Held { .. });
            if ours && !itself && held {
                pieces.spare.push(segment);
            }
            let Some(header) = header.filter(|header| header.layer == any.as_str()) else {
                continue;
            };
            if header.segment != pools.segment {
                return Err(EngineError::Corrupt(
                    any.clone(),
                    format!(
                        "its segment at {place:?} is {} bytes, and this worker's are {}",
                        header.segment, pools.segment
                    ),
                ));
            }
            let ordinal = header.ordinal;
            // A place granted and not begun may still have the header of its
            // life before, as the same layer's: only this worker's own word
            // makes a map its own, and only the lost writer's places its log.
            let ours = ours && (header.node == pools.node.as_str() || !held);
            match header.kind {
                SegmentKind::Map if ours => pieces.ours.entry(ordinal).or_default().push(place),
                SegmentKind::Map if theirs => pieces.theirs.entry(ordinal).or_default().push(place),
                SegmentKind::Log if theirs => pieces.log.entry(ordinal).or_default().push(place),
                SegmentKind::Checkpoint if theirs => {
                    match pieces.checkpoints.checkpoint.contains_key(&ordinal) {
                        true => pieces.checkpoints.checkpoint_twice.push((ordinal, place)),
                        false => {
                            pieces.checkpoints.checkpoint.insert(ordinal, place);
                        }
                    }
                }
                SegmentKind::Log
                | SegmentKind::Map
                | SegmentKind::Checkpoint
                | SegmentKind::Memory
                | SegmentKind::State => {}
            }
        }
        Ok(pieces)
    }

    /// The places of the log by segment. Two are one's only when the header of
    /// the first was written and its flush failed: the log went on in the
    /// other.
    fn one_each(
        &self,
        any: &AnyLayer,
        layer_tag: u64,
        log: BTreeMap<u32, Vec<PoolPlace>>,
    ) -> Result<Places, EngineError> {
        let mut places = Places::new();
        for (ordinal, mut found) in log {
            if found.len() > 1 {
                let firsts = self.engine.shared.pools.blocks(&found, BLOCK_U64)?;
                let mut begun = firsts.iter().map(|block| batch(block, layer_tag).is_some());
                let written: Vec<PoolPlace> = found
                    .iter()
                    .filter(|_| begun.next() == Some(true))
                    .cloned()
                    .collect();
                match written.len() {
                    0 => {}
                    1 => found = written,
                    _ => {
                        return Err(EngineError::Corrupt(
                            any.clone(),
                            format!("two places are segment {ordinal} of its log: {written:?}"),
                        ));
                    }
                }
            }
            if let Some(place) = found.pop() {
                places.insert(ordinal, place);
            }
        }
        Ok(places)
    }

    /// The map in `places` that reads back whole, with the places it is in,
    /// none when none does. A second place of one segment is no map's: its
    /// writer began again somewhere else.
    fn whole_map(
        &self,
        layer_tag: u64,
        places: &BTreeMap<u32, Vec<PoolPlace>>,
    ) -> Result<Option<(Checkpoint, Places)>, EngineError> {
        let mut best: Option<(Checkpoint, Places)> = None;
        for first in places.get(&0).into_iter().flatten() {
            let mut chosen = Places::from([(0, first.clone())]);
            for (ordinal, found) in places.range(1..) {
                if let [only] = &found[..] {
                    chosen.insert(*ordinal, only.clone());
                }
            }
            let Some(map) = self.stream(layer_tag, 0, &chosen)? else {
                continue;
            };
            if best.as_ref().is_none_or(|(best, _)| best.seq < map.seq) {
                let needs = Stream {
                    segment: self.engine.shared.segment,
                }
                .segments_for(stream_bytes(map.extents.len()));
                chosen.retain(|ordinal, _| *ordinal < needs);
                best = Some((map, chosen));
            }
        }
        Ok(best)
    }

    /// The map or checkpoint in `places`; none when it is not whole there. A
    /// pool that fails is no answer: a layer read on from less than the pool
    /// has would be closed too short.
    fn stream(
        &self,
        layer_tag: u64,
        slot: u8,
        places: &Places,
    ) -> Result<Option<Checkpoint>, EngineError> {
        let layout = Stream {
            segment: self.engine.shared.segment,
        };
        let failed = RefCell::new(None);
        let read = decoded(layer_tag, slot, |from, into| {
            match layout.read(places, from, into) {
                Ok(()) => Some(()),
                // A segment of it is not there.
                Err(EngineError::Invalid(_)) => None,
                Err(error) => {
                    failed.replace(Some(error));
                    None
                }
            }
        });
        match failed.into_inner() {
            Some(error) => Err(error),
            None => Ok(read),
        }
    }

    /// The newest checkpoint that reads back whole, and the number of the
    /// batch the newest one begun goes on with. Of the two slots only the
    /// newer's body is read, unless that is torn.
    fn newest(
        &self,
        any: &AnyLayer,
        layer_tag: u64,
        checkpoints: &mut Found,
    ) -> Result<(Option<Checkpoint>, u64), EngineError> {
        let segment = self.engine.shared.segment;
        settle_checkpoint_slots(checkpoints, segment, any)?;
        let mut slots = [Places::new(), Places::new()];
        for (ordinal, place) in &checkpoints.checkpoint {
            slots[(ordinal % 2) as usize].insert(ordinal / 2, place.clone());
        }
        let mut heads = Vec::new();
        for (slot, places) in (0u8..).zip(&slots) {
            if let Some(first) = places.get(&0) {
                let blocks = self
                    .engine
                    .shared
                    .pools
                    .blocks(std::slice::from_ref(first), BLOCK_U64)?;
                if let Ok(head) = MapHeader::decode(&blocks[0])
                    && head.tag == layer_tag
                {
                    heads.push((head.next_seq, slot));
                }
            }
        }
        heads.sort_unstable();
        let begun = heads.last().map_or(0, |(seq, _)| *seq);
        for (_, slot) in heads.into_iter().rev() {
            if let Some(found) = self.stream(layer_tag, slot, &slots[usize::from(slot)])? {
                return Ok((Some(found), begun));
            }
        }
        Ok((None, begun))
    }

    /// Reads the log from its newest checkpoint to where it ends. The batch
    /// after another lies right behind it, or begins a later segment; the log
    /// ends where neither is so.
    ///
    /// Both can be: a writer that was started again with less of its log than
    /// the pool had (a power cut took what its own disk had not kept) went on
    /// from there in the segment after. What the pool has past that in the
    /// segment before was given up by the writer, and is no part of the layer.
    fn read_log(
        &self,
        any: &AnyLayer,
        layer_tag: u64,
        log: &Places,
        checkpoints: &mut Found,
        cut: Option<&LiveLeft>,
    ) -> Result<Left, EngineError> {
        let segment = self.engine.shared.segment;
        let corrupt = |why: String| EngineError::Corrupt(any.clone(), why);
        let (from, begun) = self.newest(any, layer_tag, checkpoints)?;
        let ends = cut.map_or(u64::MAX, |cut| cut.sequence);
        if let (Some(cut), Some(from)) = (cut, &from)
            && (from.seq > ends
                || from
                    .extents
                    .iter()
                    .any(|extent| reaches_past(extent, cut.end)))
        {
            return Err(corrupt(format!(
                "a checkpoint of it, at {}, has more than a cut that has its log up to {}",
                from.at, cut.end
            )));
        }
        let mut replay = Replay::starting(layer_tag, segment, from.as_ref());
        drop(from);
        let first = replay.stands_in();
        if !log.contains_key(&first) && replay.at % segment > BLOCK_U64 {
            return Err(corrupt(format!(
                "its log is read from {}, and the pool does not have segment {first} of it",
                replay.at
            )));
        }
        let begins = self.begins_with(layer_tag, log, first)?;
        let bytes = Pooled::new(log, segment, Some(u64::MAX));
        loop {
            if replay.seq >= ends {
                break;
            }
            let here = replay.stands_in();
            // Started again, a writer goes on behind the last segment it has
            // a batch in: past the number that one begins with. A segment
            // that begins with less is left of a log written over since.
            let least = replay.seq + u64::from(replay.at % segment == BLOCK_U64);
            let after = here.saturating_add(1);
            if let Some(place) = log.get(&here)
                && let Some(seq) = begins.get(&after).copied().filter(|seq| *seq >= least)
            {
                replay.in_segment(&bytes, here, seq.min(ends))?;
                if replay.seq == seq
                    && seq < ends
                    && replay.stands_in() == here
                    && replay.finds_next(&bytes)?
                    && !self.follows_what_was_here(layer_tag, place, replay.at % segment, seq)?
                {
                    tracing::warn!(layer = %any, segment = here, at = replay.at, seq, "the writer of a lost layer's log had gone on in the segment after this one from before the end of this one: this one counts up to there");
                    replay.on_at(after);
                    continue;
                }
            }
            replay.in_segment(&bytes, here, ends)?;
            let next = begins
                .range((Bound::Excluded(here), Bound::Unbounded))
                .find(|(_, seq)| **seq == replay.seq);
            match next {
                Some((ordinal, _)) => replay.on_at(*ordinal),
                None => break,
            }
        }
        let past_a_gap = begins
            .range((Bound::Excluded(first), Bound::Unbounded))
            .find(|(_, seq)| **seq > replay.seq && **seq <= ends);
        if let Some((ordinal, seq)) = past_a_gap {
            // A log is written to the pool in its order, so a batch past one
            // that is missing was never safe. But a log that is missing from
            // its first batch on was cut off at the front, behind a
            // checkpoint: without that the layer cannot be read.
            if replay.seq == 0 {
                return Err(corrupt(format!(
                    "segment {ordinal} of its log begins with batch {seq}, and the pool has neither the log from its first batch nor a checkpoint that reads back whole"
                )));
            }
            tracing::warn!(layer = %any, end = replay.at, next = replay.seq, ordinal, seq, "a lost layer's log ends where a batch is missing, before a segment that begins with a later one: that segment is no part of the layer");
        }
        // A checkpoint is begun once the pool keeps the log up to it, and
        // what that covers is given back only once it is whole.
        if replay.seq < begun {
            return Err(corrupt(format!(
                "its log ends before batch {}, and a checkpoint of it goes on with batch {begun}",
                replay.seq
            )));
        }
        tracing::info!(layer = %any, end = replay.at, batches = replay.seq, from = replay.from, "a lost layer's log was read from the pool");
        Ok(Left {
            extents: replay.map.extents(),
            end: replay.at,
            seq: replay.seq,
        })
    }

    /// The number of the batch each segment of the log after `first` begins
    /// with; one nothing was written to yet has none. All are read at once,
    /// before the log is: a segment begun while the log is read is not gone
    /// on to, so a writer that still writes does not keep its reader busy.
    fn begins_with(
        &self,
        layer_tag: u64,
        log: &Places,
        first: u32,
    ) -> Result<BTreeMap<u32, u64>, EngineError> {
        let (ordinals, places): (Vec<u32>, Vec<PoolPlace>) = log
            .range((Bound::Excluded(first), Bound::Unbounded))
            .map(|(ordinal, place)| (*ordinal, place.clone()))
            .unzip();
        let blocks = self.engine.shared.pools.blocks(&places, BLOCK_U64)?;
        Ok(ordinals
            .into_iter()
            .zip(&blocks)
            .filter_map(|(ordinal, block)| Some((ordinal, batch(block, layer_tag)?.seq)))
            .collect())
    }

    /// Whether the segment after this one, begun with batch `seq`, follows
    /// what this one held before its writer wrote it over from its start, and
    /// not what it holds now, which goes on past `from` with a batch `seq` of
    /// its own. The batch before `seq` is then found once more behind that,
    /// as the last one of this segment.
    fn follows_what_was_here(
        &self,
        layer_tag: u64,
        place: &PoolPlace,
        from: u64,
        seq: u64,
    ) -> Result<bool, EngineError> {
        let segment = self.engine.shared.segment;
        let mut bytes = Vec::new();
        let mut at = from;
        while at < segment {
            bytes.resize(
                usize::try_from(LOOKED_THROUGH.min(segment - at)).unwrap_or(usize::MAX),
                0,
            );
            place.pool.read(place.at + at, &mut bytes)?;
            for (block, begins) in bytes.chunks(BLOCK).zip((at..).step_by(BLOCK)) {
                let Some(before) = batch(block, layer_tag).filter(|found| found.seq + 1 == seq)
                else {
                    continue;
                };
                let behind = begins + before.bytes();
                let mut next = vec![0; BLOCK];
                if behind < segment {
                    place.pool.read(place.at + behind, &mut next)?;
                }
                if batch(&next, layer_tag).is_none_or(|next| next.seq != seq) {
                    return Ok(true);
                }
            }
            at += bytes.len() as u64;
        }
        Ok(false)
    }

    /// Writes the layer's map into places of this worker, and makes it safe.
    fn write_map(
        &mut self,
        any: &AnyLayer,
        layer_tag: u64,
        spare: &mut Vec<Segment>,
        left: &Left,
    ) -> Result<Places, EngineError> {
        let layout = Stream {
            segment: self.engine.shared.segment,
        };
        let stream = encode_map(layer_tag, left.end, left.seq, &left.extents);
        let mut places = Places::new();
        for ordinal in 0..layout.segments_for(stream.len() as u64) {
            places.insert(ordinal, self.place(any, spare, ordinal)?);
        }
        let all: Vec<&PoolPlace> = places.values().collect();
        let mut tries = 0;
        loop {
            let mark = self.engine.shared.pools.mark();
            let written = layout
                .write(&places, 0, &stream, SegmentKind::Map)
                .and_then(|()| flush_all(&all, mark).map_err(EngineError::from));
            match written {
                Ok(()) => return Ok(places),
                Err(EngineError::Pool(failure)) if tries < TRIES => {
                    tracing::warn!(layer = %any, %failure, "the map of a lost layer was not made safe; writing it again");
                    tries += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// A place of this worker for segment `ordinal` of the layer's map: one a
    /// closing before had granted, or a new one, waited for as long as the
    /// volume is this closing's.
    fn place(
        &mut self,
        any: &AnyLayer,
        spare: &mut Vec<Segment>,
        ordinal: u32,
    ) -> Result<PoolPlace, EngineError> {
        let shared = &self.engine.shared;
        let mut wait = Duration::from_millis(50);
        let segment = loop {
            // Not one where the map of a closing before may still land: that
            // one can have ended earlier in the log.
            let usable = spare.iter().rposition(|spare| {
                let place = (spare.on.clone(), spare.at);
                !shared.pools.may_land_late(&place)
            });
            if let Some(at) = usable {
                break spare.remove(at);
            }
            match shared.segment(any.clone()) {
                Ok(segment) => {
                    self.granted
                        .push((any.clone(), (segment.on.clone(), segment.at)));
                    break segment;
                }
                Err(refused) => {
                    tracing::warn!(layer = %any, %refused, "no place for the map of a lost layer yet; asking again");
                    if shared.pause(wait) {
                        return Err(EngineError::Stopped);
                    }
                    wait = (wait * 2).min(Duration::from_secs(5));
                    self.still()?;
                }
            }
        };
        shared.take(segment, SegmentKind::Map, ordinal, any)
    }

    /// Gives back what this worker holds of the layers and none is made of.
    fn give_back_unused(&self, lost: &Lost, closed: &[ClosedLayer], segments: Vec<Segment>) {
        let shared = &self.engine.shared;
        for (lost, closed) in lost.layers.iter().zip(closed) {
            if lost.by == shared.pools.node {
                // What it held as the layer's writer goes back once it says
                // that it writes to it no more.
                continue;
            }
            let any = AnyLayer::Disk(lost.name.clone());
            let unused: Vec<(PoolName, u64)> = segments
                .iter()
                .filter(|segment| {
                    matches!(&segment.usage, Use::Held { by, layer } if *by == shared.pools.node && *layer == any)
                })
                .map(|segment| (segment.on.clone(), segment.at))
                .filter(|place| !closed.of.contains(place))
                .collect();
            if !unused.is_empty() {
                shared.tell(Told::GivenBack {
                    layer: any,
                    segments: unused,
                });
            }
        }
    }

    fn give_back_granted(&mut self) {
        for (layer, segment) in self.granted.drain(..) {
            self.engine.shared.tell(Told::GivenBack {
                layer,
                segments: vec![segment],
            });
        }
    }
}

/// Whether `extent` has its data past the end of a log.
fn reaches_past(extent: &Extent, end: u64) -> bool {
    extent
        .place
        .is_some_and(|at| at + extent.sectors * 512 > end)
}

/// Has the pools of `places` keep all that was written to them, by whomever.
fn flush_others<'a>(places: impl IntoIterator<Item = &'a PoolPlace>) -> Result<(), EngineError> {
    let mut flushed = BTreeSet::new();
    for place in places {
        if flushed.insert(&place.name) {
            place.pool.flush_others()?;
        }
    }
    Ok(())
}

/// The descriptor of the batch `block` begins, when it is one of this layer.
fn batch(block: &[u8], layer_tag: u64) -> Option<Descriptor> {
    Descriptor::decode(block)
        .ok()
        .filter(|descriptor| descriptor.tag == layer_tag)
}

fn stream_bytes(extents: usize) -> u64 {
    MapHeader {
        tag: 0,
        log_end: 0,
        next_seq: 0,
        extents: extents as u64,
        crc: 0,
    }
    .stream_bytes()
}
