use super::*;

#[test]
fn writes_from_many_threads_at_once_are_appended_together_and_each_reads_back() {
    let place = Place::small();
    let size = 64 * MIB;
    place
        .record
        .put("g", size, &[], Some("g-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("g")).expect("warm");
    let writers = 16u64;
    let region = size / writers;
    let models: Vec<Vec<u8>> = (0..writers)
        .map(|writer| {
            let disk = Arc::clone(&disk);
            thread::spawn(move || {
                let mut model = vec![0u8; region as usize];
                let mut seed = 1000 + writer;
                for _ in 0..1500 {
                    seed = next(seed);
                    let blocks = (seed >> 50) % 4 + 1;
                    let len = blocks * 4096;
                    let at = (seed >> 9) % ((region - len) / 4096 + 1) * 4096;
                    let data = pattern(seed, len as usize);
                    disk.write(writer * region + at, &data).expect("a write");
                    model[at as usize..(at + len) as usize].copy_from_slice(&data);
                }
                model
            })
        })
        .map(|writer| writer.join().expect("a writer"))
        .collect();
    let whole: Vec<u8> = models.concat();
    let mut read = vec![0; size as usize];
    disk.read(0, &mut read).expect("a read");
    assert!(read == whole, "what many threads wrote at once reads back");
    settle(&engine);
    let _ = engine.stop();
    drop(disk);
    place
        .record
        .put("g", size, &[], Some("g-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("g"))
        .expect("warm on another worker");
    disk.read(0, &mut read).expect("a read");
    assert!(
        read == whole,
        "the log of writes appended together reads back on another worker"
    );
}

/// Whoever holds the log takes the small writes that wait, and may then let go
/// of it for as long as the pool has no room. A write it has taken is its to
/// append: one that its own thread appended as well would come a second time,
/// over what the guest wrote there since.
#[test]
fn a_write_that_waits_for_room_with_others_never_comes_again_over_a_newer_one() {
    const SEGMENT: u64 = 256 << 10;
    const WRITERS: u64 = 12;
    let place = Place::new(512 * MIB, SEGMENT, 64 << 10);
    let segments = std::mem::take(&mut place.record.state.lock().expect("record").segments);
    let size = 4 * MIB;
    place
        .record
        .put("g", size, &[], Some("g-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("g")).expect("warm");
    let ends = AtomicBool::new(false);
    thread::scope(|scope| {
        let (disk, ends) = (&disk, &ends);
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                scope.spawn(move || {
                    let at = writer * (size / WRITERS / 4096) * 4096;
                    let mut read = vec![0; 4096];
                    let mut number = 0;
                    while !ends.load(Ordering::SeqCst) {
                        for _ in 0..3 {
                            number += 1;
                            disk.write(at, &pattern(number, 4096)).expect("a write");
                        }
                        for wait in [0, 200] {
                            thread::sleep(Duration::from_micros(wait));
                            disk.read(at, &mut read).expect("a read");
                            assert!(
                                read == pattern(number, 4096),
                                "the block of writer {writer} has not write {number}, its last"
                            );
                        }
                    }
                })
            })
            .collect();
        // Room comes a segment at a time, so that the writes wait for each.
        let until = Instant::now() + Duration::from_secs(4);
        for segment in segments {
            if Instant::now() > until || writers.iter().any(thread::ScopedJoinHandle::is_finished) {
                break;
            }
            thread::sleep(Duration::from_millis(2));
            let mut state = place.record.state.lock().expect("record");
            state.segments.push(segment);
        }
        ends.store(true, Ordering::SeqCst);
        // Those that wait still have the room they wait for.
        while !writers.iter().all(thread::ScopedJoinHandle::is_finished) {
            thread::sleep(Duration::from_millis(20));
            let mut state = place.record.state.lock().expect("record");
            let next = state.segments.len() as u64 * SEGMENT;
            state.segments.push(Segment {
                on: PoolName::from("pool-a"),
                at: next,
                usage: Use::Free,
            });
        }
    });
}
