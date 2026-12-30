//! The disk as a machine sees it, over a real socket.

mod common;

use std::io::ErrorKind;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::Place;
use outlive_lab::disk::{Choice, Mode};
use outlive_lab::nbd::{Client, Kind, listen};

const NOTHING: Choice = Choice {
    seed: 1,
    mode: Mode::None,
    torn: false,
};
const K4: usize = 4096;

fn block(client: &mut Client, block: u64) -> u8 {
    let mut bytes = [0; K4];
    client.read(block * K4 as u64, &mut bytes).unwrap();
    assert!(bytes.iter().all(|byte| *byte == bytes[0]));
    bytes[0]
}

#[test]
fn a_cut_leaves_what_was_flushed_and_not_the_rest() {
    let place = Place::new("cut");
    let (export, address) = place.serve("w1", 8);
    let mut machine = Client::connect(&address, "w1").unwrap();
    assert_eq!(machine.size(), 8 << 20);
    machine.write(0, &[1; K4], false).unwrap();
    machine.flush().unwrap();
    machine.write(K4 as u64, &[2; K4], false).unwrap();
    machine.write(2 * K4 as u64, &[3; K4], true).unwrap();
    machine.zero(0, K4 as u32).unwrap();
    assert_eq!([0, 1, 2].map(|n| block(&mut machine, n)), [0, 2, 3]);
    drop(machine);
    let cut = export.cut(&NOTHING, None).unwrap();
    assert_eq!((cut.lost, cut.unflushed_gone), (2, 2));
    assert!(
        Client::connect(&address, "w1").is_err(),
        "the disk is away until it is up"
    );
    export.up();
    let mut machine = Client::connect(&address, "w1").unwrap();
    assert_eq!([0, 1, 2].map(|n| block(&mut machine, n)), [1, 0, 3]);
}

#[test]
fn the_same_disk_over_tcp() {
    let place = Place::new("tcp");
    let (export, _) = place.serve("w1", 4);
    listen("tcp:127.0.0.1:47809", Arc::new(vec![export])).unwrap();
    let mut machine = Client::connect("tcp:127.0.0.1:47809", "w1").unwrap();
    machine.write(K4 as u64, &[7; 3 * K4], false).unwrap();
    assert_eq!(block(&mut machine, 3), 7);
}

#[test]
fn no_disk_of_that_name() {
    let place = Place::new("name");
    let (_, address) = place.serve("w1", 4);
    assert_eq!(
        Client::connect(&address, "w2")
            .err()
            .map(|error| error.kind()),
        Some(ErrorKind::InvalidData)
    );
}

/// QEMU flushes a disk when it ends in order. After a hold that flush must
/// come too late.
#[test]
fn a_disk_that_is_held_takes_nothing_and_says_nothing() {
    let place = Place::new("hold");
    let (export, address) = place.serve("w1", 4);
    let mut machine = Client::connect(&address, "w1").unwrap();
    machine.write(0, &[1; K4], false).unwrap();
    export.hold();
    machine.send_write(K4 as u64, &[2; K4], true).unwrap();
    machine.send_flush().unwrap();
    // Time for both to be read before the connection ends.
    std::thread::sleep(Duration::from_millis(50));
    drop(machine);
    let cut = export.cut(&NOTHING, None).unwrap();
    assert_eq!((cut.blocks, cut.lost), (1, 1));
    export.up();
    let mut machine = Client::connect(&address, "w1").unwrap();
    assert_eq!([0, 1].map(|n| block(&mut machine, n)), [0, 0]);
}

/// A machine that hangs is cut all the same.
#[test]
fn a_cut_ends_a_connection_that_stays() {
    let place = Place::new("stays");
    let (export, address) = place.serve("w1", 4);
    let mut machine = Client::connect(&address, "w1").unwrap();
    machine.write(0, &[1; K4], false).unwrap();
    assert_eq!(export.cut(&NOTHING, None).unwrap().lost, 1);
    assert!(machine.write(0, &[1; K4], false).is_err());
}

#[test]
fn a_slow_disk_is_far_away_and_not_narrow() {
    let place = Place::new("slow");
    let (export, address) = place.serve("pool", 4);
    export.delay(Kind::Write, Duration::from_millis(50));
    let mut machine = Client::connect(&address, "pool").unwrap();
    let start = Instant::now();
    let sent: Vec<u64> = (0..32)
        .map(|n| machine.send_write(n * K4 as u64, &[1; K4], false).unwrap())
        .collect();
    let answered: Vec<u64> = (0..32).map(|_| machine.answer().unwrap()).collect();
    let took = start.elapsed();
    assert_eq!(sent, answered);
    assert!(
        took >= Duration::from_millis(50) && took < Duration::from_millis(400),
        "{took:?}"
    );
    let start = Instant::now();
    assert_eq!(block(&mut machine, 31), 1);
    assert!(
        start.elapsed() < Duration::from_millis(50),
        "only writes are slow"
    );
}

/// Whoever says "kept" while the flush is still under way must be caught: the
/// power goes, and the flush has kept nothing.
#[test]
fn a_flush_under_way_has_kept_nothing() {
    let place = Place::new("flushing");
    let (export, address) = place.serve("w1", 4);
    export.delay(Kind::Flush, Duration::from_millis(100));
    let mut machine = Client::connect(&address, "w1").unwrap();
    machine.write(0, &[1; K4], false).unwrap();
    machine.flush().unwrap();
    machine.write(K4 as u64, &[2; K4], false).unwrap();
    machine.send_flush().unwrap();
    std::thread::sleep(Duration::from_millis(20));
    drop(machine);
    assert_eq!(export.cut(&NOTHING, None).unwrap().unflushed_gone, 1);
    export.up();
    let mut machine = Client::connect(&address, "w1").unwrap();
    assert_eq!([0, 1].map(|n| block(&mut machine, n)), [1, 0]);
}

#[test]
fn a_flush_covers_what_was_answered_when_it_came_and_not_what_was_answered_meanwhile() {
    let place = Place::new("meanwhile");
    let (export, address) = place.serve("w1", 4);
    export.delay(Kind::Flush, Duration::from_millis(50));
    let mut machine = Client::connect(&address, "w1").unwrap();
    machine.write(0, &[1; K4], false).unwrap();
    let flush = machine.send_flush().unwrap();
    // The same block again, and another one, both answered before the flush.
    let writes = [0, K4 as u64].map(|at| machine.send_write(at, &[2; K4], false).unwrap());
    assert_eq!(
        [(); 3].map(|()| machine.answer().unwrap()),
        [writes[0], writes[1], flush]
    );
    drop(machine);
    assert_eq!(export.cut(&NOTHING, None).unwrap().unflushed_gone, 2);
    export.up();
    let mut machine = Client::connect(&address, "w1").unwrap();
    assert_eq!([0, 1].map(|n| block(&mut machine, n)), [1, 0]);
}

/// A write that a server sent before it died: for a while nobody sees it, and
/// then it is there.
#[test]
fn a_late_write_lands_late() {
    let place = Place::new("late");
    let (export, address) = place.serve("pool", 4);
    export.delay(Kind::Write, Duration::from_millis(100));
    let mut machine = Client::connect(&address, "pool").unwrap();
    let late = machine.send_write(0, &[1; K4], false).unwrap();
    // Once this is read the write is taken in, and has its time.
    assert_eq!(block(&mut machine, 0), 0);
    export.delay(Kind::Write, Duration::ZERO);
    machine.write(K4 as u64, &[2; K4], false).unwrap();
    assert_eq!([0, 1].map(|n| block(&mut machine, n)), [0, 2]);
    assert_eq!(machine.answer().unwrap(), late);
    assert_eq!(block(&mut machine, 0), 1);
}

/// The flush is answered first, and does not cover the write.
#[test]
fn a_flush_does_not_cover_a_write_under_way() {
    let place = Place::new("underway");
    let (export, address) = place.serve("w1", 4);
    export.delay(Kind::Write, Duration::from_millis(100));
    let mut machine = Client::connect(&address, "w1").unwrap();
    let write = machine.send_write(0, &[1; K4], false).unwrap();
    let flush = machine.send_flush().unwrap();
    assert_eq!(
        [machine.answer().unwrap(), machine.answer().unwrap()],
        [flush, write]
    );
    drop(machine);
    assert_eq!(export.cut(&NOTHING, None).unwrap().unflushed_gone, 1);
}

/// Virtualization.framework connects again by itself after an error. The old
/// connection must not write any more once the new one is in.
#[test]
fn a_second_connection_takes_the_place_of_the_first() {
    let place = Place::new("second");
    let (_, address) = place.serve("w1", 4);
    let mut first = Client::connect(&address, "w1").unwrap();
    first.write(0, &[1; K4], false).unwrap();
    let mut second = Client::connect(&address, "w1").unwrap();
    assert_eq!(
        block(&mut second, 0),
        1,
        "a lost connection is no power cut"
    );
    assert!(first.write(0, &[2; K4], false).is_err());
    assert_eq!(block(&mut second, 0), 1);
}

#[test]
fn an_orderly_end_loses_nothing() {
    let place = Place::new("end");
    let (export, address) = place.serve("w1", 4);
    let mut machine = Client::connect(&address, "w1").unwrap();
    machine.write(0, &[5; K4], false).unwrap();
    drop(machine);
    export.end().unwrap();
    assert_eq!(std::fs::read(place.join("w1.img")).unwrap()[..K4], [5; K4]);
}
