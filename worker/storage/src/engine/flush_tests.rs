use std::sync::mpsc::{Receiver, TryRecvError, channel};

use super::*;

const START: u64 = 4096;

/// A new layer's, nothing written and not marked.
fn fresh() -> Flushes {
    Flushes::new(START, START, false, Mark::None)
}

/// A new layer's of a disk whose flushes wait, marked before its first write.
fn marked() -> Flushes {
    let flushes = fresh();
    flushes.begin_to_be_awaited();
    assert!(flushes.mark_is_due(), "nothing is written: at once");
    flushes.marked();
    flushes
}

fn volume(name: &str) -> VolumeName {
    VolumeName::from(name)
}

/// One flush of `of`'s disk, with how it ended.
struct Flush {
    waiting: Arc<Waiting>,
    ended: Receiver<Ended>,
}

impl Flush {
    fn of(name: &str) -> Self {
        let (sender, ended) = channel();
        let waiting = Waiting::new(volume(name), move |how| {
            let _ = sender.send(how);
        });
        Self { waiting, ended }
    }

    /// A flush of `name`'s disk whose layers are `layers`.
    fn through(name: &str, layers: &[&Flushes]) -> Self {
        let flush = Self::of(name);
        for layer in layers {
            layer.wait(&flush.waiting, None);
        }
        flush.waiting.reached();
        flush
    }

    fn waits(&self) -> bool {
        self.ended.try_recv() == Err(TryRecvError::Empty)
    }

    fn how(&self) -> Option<Ended> {
        self.ended.try_recv().ok()
    }

    /// Whether it was let go of with no word of how it ended.
    fn is_let_go(&self) -> bool {
        self.ended.try_recv() == Err(TryRecvError::Disconnected)
    }
}

#[test]
fn a_flush_ends_once_the_pool_has_what_was_written_before_it_and_not_before() {
    let layer = marked();
    layer.appended(100_000, true);
    let flush = Flush::through("v", &[&layer]);
    assert!(flush.waits());
    layer.appended(200_000, true);
    layer.pushed_to(99_999);
    assert!(flush.waits(), "a byte is missing");
    layer.pushed_to(100_000);
    assert_eq!(
        flush.how(),
        Some(Ended::InPool),
        "what came later is not its"
    );
}

#[test]
fn a_flush_with_nothing_new_ends_at_once() {
    let layer = marked();
    assert_eq!(Flush::through("v", &[&layer]).how(), Some(Ended::InPool));
    layer.appended(100_000, true);
    layer.pushed_to(100_000);
    assert_eq!(Flush::through("v", &[&layer]).how(), Some(Ended::InPool));
    // What the cleaner copied is in the pool already, where it was.
    layer.appended(200_000, false);
    assert_eq!(Flush::through("v", &[&layer]).how(), Some(Ended::InPool));
    assert_eq!(layer.on_the_way(), 100_000, "it is on its way all the same");
}

#[test]
fn a_cut_waits_for_all_of_the_log_it_names_and_not_for_the_writes_alone() {
    let layer = marked();
    layer.appended(100_000, true);
    layer.pushed_to(100_000);
    layer.appended(200_000, false);
    let cut = Flush::of("v");
    layer.wait(&cut.waiting, Some(200_000));
    cut.waiting.reached();
    layer.pushed_to(199_999);
    assert!(cut.waits());
    layer.pushed_to(200_000);
    assert_eq!(cut.how(), Some(Ended::InPool));
}

#[test]
fn a_flush_waits_for_every_layer_that_lacks_something() {
    let (frozen, live) = (marked(), marked());
    frozen.appended(100_000, true);
    live.appended(50_000, true);
    let flush = Flush::through("v", &[&live, &frozen]);
    live.pushed_to(50_000);
    assert!(flush.waits());
    frozen.pushed_to(100_000);
    assert_eq!(flush.how(), Some(Ended::InPool));
}

/// A layer that was written before the disk's flushes waited: its files here
/// are synced as before until the pool has all of it, and only then is it
/// marked. No flush is answered before the mark is there: unmarked, its log
/// here would be read after a power cut, though the pool may have more.
#[test]
fn an_older_layer_is_marked_once_the_pool_has_all_of_it_and_no_flush_ends_before() {
    let layer = fresh();
    layer.appended(100_000, true);
    layer.begin_to_be_awaited();
    layer.appended(120_000, true);
    let flush = Flush::through("v", &[&layer]);
    layer.pushed_to(99_999);
    assert!(!layer.mark_is_due());
    layer.pushed_to(120_000);
    assert!(layer.mark_is_due());
    assert!(flush.waits(), "the pool has it, but the mark is not there");
    assert!(
        Flush::through("v", &[&layer]).waits(),
        "nor does one with nothing new end"
    );
    layer.marked();
    assert_eq!(flush.how(), Some(Ended::InPool));
    assert!(!layer.mark_is_due());
}

/// What was written before the switch is enough: a guest that writes on and on
/// does not keep the mark away.
#[test]
fn the_mark_waits_only_for_what_was_written_before_it_was_wanted() {
    let layer = fresh();
    layer.appended(100_000, true);
    layer.begin_to_be_awaited();
    layer.appended(900_000, true);
    layer.pushed_to(100_000);
    assert!(layer.mark_is_due());
}

#[test]
fn a_mark_that_could_not_be_written_is_due_again_in_a_while() {
    let layer = fresh();
    layer.begin_to_be_awaited();
    assert!(layer.mark_is_due());
    layer.not_marked();
    assert!(!layer.mark_is_due(), "not at once");
    let flush = Flush::through("v", &[&layer]);
    assert!(flush.waits());
    std::thread::sleep(MARKED_AGAIN_AFTER + Duration::from_millis(20));
    assert!(layer.mark_is_due());
    layer.marked();
    assert_eq!(flush.how(), Some(Ended::InPool));
}

#[test]
fn a_whole_layer_keeps_no_flush_marked_or_not() {
    let layer = fresh();
    layer.appended(100_000, true);
    layer.begin_to_be_awaited();
    let flush = Flush::through("v", &[&layer]);
    layer.pushed_to(100_000);
    assert!(flush.waits());
    layer.whole();
    assert_eq!(flush.how(), Some(Ended::InPool));
    assert!(!layer.mark_is_due(), "it is read from the pool");
    assert_eq!(Flush::through("v", &[&layer]).how(), Some(Ended::InPool));
    // Its push ends then: nothing is given up by that.
    layer.push_ended(false);
    assert_eq!(Flush::through("v", &[&layer]).how(), Some(Ended::InPool));
    let opened_whole = Flushes::new(100_000, START, true, Mark::None);
    let flush = Flush::through("v", &[&opened_whole]);
    assert_eq!(flush.how(), Some(Ended::InPool));
    assert_eq!(opened_whole.on_the_way(), 0);
}

#[test]
fn a_layer_from_before_the_kernels_start_is_never_marked_and_its_flushes_wait_until_it_is_whole() {
    let layer = Flushes::new(100_000, START, false, Mark::Never);
    layer.begin_to_be_awaited();
    let flush = Flush::through("v", &[&layer]);
    layer.pushed_to(100_000);
    assert!(flush.waits(), "the pool may have more of the log than this");
    assert!(!layer.mark_is_due());
    assert_eq!(layer.end_to_be_awaited(&VolumeName::from("w")).len(), 0);
    layer.begin_to_be_awaited();
    assert!(!layer.mark_is_due(), "nor for the next disk that waits");
    layer.whole();
    assert_eq!(flush.how(), Some(Ended::InPool));
}

#[test]
fn a_layer_given_up_fails_what_waits_and_what_comes_to_wait() {
    let layer = marked();
    layer.appended(100_000, true);
    let flush = Flush::through("v", &[&layer]);
    layer.give_up();
    assert_eq!(flush.how(), Some(Ended::GivenUp));
    assert_eq!(
        layer.on_the_way(),
        0,
        "its writes fail and wait for nothing"
    );
    let flush = Flush::through("v", &[&layer]);
    assert_eq!(flush.how(), Some(Ended::GivenUp));
    layer.pushed_to(100_000);
    let nothing_new = Flush::through("v", &[&layer]);
    assert_eq!(nothing_new.how(), Some(Ended::GivenUp));
}

/// One of the layers given up is enough, and a flush ends once.
#[test]
fn a_flush_that_failed_in_one_layer_does_not_end_again_in_another() {
    let (frozen, live) = (marked(), marked());
    frozen.appended(100_000, true);
    live.appended(100_000, true);
    let flush = Flush::through("v", &[&live, &frozen]);
    live.give_up();
    assert_eq!(flush.how(), Some(Ended::GivenUp));
    frozen.pushed_to(100_000);
    assert!(flush.is_let_go(), "nothing more is said of it");
}

#[test]
fn a_push_that_ends_as_the_engine_stops_lets_go_of_what_waits() {
    let layer = marked();
    layer.appended(100_000, true);
    let flush = Flush::through("v", &[&layer]);
    layer.push_ended(true);
    assert!(flush.is_let_go());
    assert!(Flush::through("v", &[&layer]).is_let_go());
}

#[test]
fn a_push_that_ends_for_any_other_reason_fails_what_waits() {
    let layer = marked();
    layer.appended(100_000, true);
    let flush = Flush::through("v", &[&layer]);
    layer.push_ended(false);
    assert_eq!(flush.how(), Some(Ended::GivenUp));
}

/// A frozen layer in the chains of two disks: one of them switched off neither
/// ends the other's flushes nor takes its mark away.
#[test]
fn switching_one_disk_off_leaves_the_other_disks_flushes_waiting() {
    let shared = fresh();
    shared.appended(100_000, true);
    shared.begin_to_be_awaited();
    shared.begin_to_be_awaited();
    let (one, other) = (
        Flush::through("one", &[&shared]),
        Flush::through("other", &[&shared]),
    );
    let ended = shared.end_to_be_awaited(&volume("one"));
    assert_eq!(ended.len(), 1);
    assert!(Arc::ptr_eq(&ended[0], &one.waiting));
    assert!(other.waits() && shared.is_awaited());
    shared.pushed_to(100_000);
    assert!(shared.mark_is_due());
    shared.marked();
    assert_eq!(other.how(), Some(Ended::InPool));
    assert_eq!(shared.end_to_be_awaited(&volume("other")).len(), 0);
    assert!(!shared.is_awaited());
}

#[test]
fn a_mark_that_no_disk_wants_any_more_is_not_written_and_one_that_is_there_stays() {
    let layer = fresh();
    layer.appended(100_000, true);
    layer.begin_to_be_awaited();
    layer.end_to_be_awaited(&volume("v"));
    layer.pushed_to(100_000);
    assert!(!layer.mark_is_due());
    let layer = marked();
    layer.end_to_be_awaited(&volume("v"));
    layer.begin_to_be_awaited();
    assert!(!layer.mark_is_due());
    assert_eq!(Flush::through("v", &[&layer]).how(), Some(Ended::InPool));
}

/// Switched off and on again before the first mark: what was flushed between,
/// as on any disk, is waited for too.
#[test]
fn a_mark_wanted_again_waits_for_what_was_written_since() {
    let layer = fresh();
    layer.appended(100_000, true);
    layer.begin_to_be_awaited();
    layer.end_to_be_awaited(&volume("v"));
    layer.appended(200_000, true);
    layer.begin_to_be_awaited();
    layer.pushed_to(100_000);
    assert!(!layer.mark_is_due());
    layer.pushed_to(200_000);
    assert!(layer.mark_is_due());
}

#[test]
fn a_wait_that_ended_elsewhere_is_forgotten_alone() {
    let layer = fresh();
    layer.appended(100_000, true);
    let (one, other) = (
        Flush::through("v", &[&layer]),
        Flush::through("v", &[&layer]),
    );
    layer.forget(&one.waiting);
    assert_eq!(Arc::strong_count(&one.waiting), 1);
    layer.begin_to_be_awaited();
    layer.pushed_to(100_000);
    layer.marked();
    assert!(one.waits());
    assert_eq!(other.how(), Some(Ended::InPool));
}
