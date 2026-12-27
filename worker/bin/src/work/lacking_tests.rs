use super::*;

/// What `chunks` carry, as (where, what), each run on its own.
fn runs(chunks: &[Carried]) -> Vec<(u64, Vec<u8>)> {
    let mut runs = Vec::new();
    for chunk in chunks {
        if chunk.runs.is_empty() {
            let zeros = vec![0; usize::try_from(chunk.zeros).unwrap()];
            runs.push((chunk.at, [&chunk.data[..], &zeros].concat()));
            continue;
        }
        let mut data = &chunk.data[..];
        for run in &chunk.runs {
            let len = usize::try_from(run.len).unwrap();
            let bytes = match run.zeros {
                true => vec![0; len],
                false => data.split_off(..len).unwrap().to_vec(),
            };
            runs.push((run.at, bytes));
        }
        assert!(data.is_empty());
    }
    runs
}

/// How many bytes `chunks` carry: zeros are only named.
fn carried(chunks: &[Carried]) -> usize {
    chunks.iter().map(|chunk| chunk.data.len()).sum()
}

fn lay(chunks: &[Carried], memory: &mut [u8]) {
    for (at, bytes) in runs(chunks) {
        let at = usize::try_from(at).unwrap();
        memory[at..at + bytes.len()].copy_from_slice(&bytes);
    }
}

/// `pages` of `memory`, each as a piece of its own.
fn read(memory: &[u8], pages: impl IntoIterator<Item = usize>) -> Vec<(u64, Bytes)> {
    let page = |nth: usize| {
        let bytes = Bytes::copy_from_slice(&memory[nth * PAGE..(nth + 1) * PAGE]);
        ((nth * PAGE) as u64, bytes)
    };
    pages.into_iter().map(page).collect()
}

/// Numbers by chance, the same ones each time (xorshift).
struct Chance(u64);

impl Chance {
    fn below(&mut self, end: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % end as u64).unwrap()
    }
}

#[test]
fn of_a_page_the_standby_has_only_the_bytes_that_differ_are_sent() {
    let mut memory = vec![7; 3 * PAGE];
    let mut known = Known::default();
    let first = known.lacking(&read(&memory, [0, 2]));
    assert_eq!(
        runs(&first),
        [(0, vec![7; PAGE]), (2 * PAGE as u64, vec![7; PAGE])]
    );

    assert_eq!(
        known.lacking(&read(&memory, [0, 2])),
        [],
        "they are as they were"
    );
    memory[0] = 1;
    memory[100] = 2;
    memory[1000] = 3;
    memory[2 * PAGE + 4095] = 4;
    let next = known.lacking(&read(&memory, [0, 1, 2]));
    assert_eq!(
        runs(&next),
        [
            (0, memory[0..8].to_vec()),
            (96, memory[96..104].to_vec()),
            (1000, memory[1000..1008].to_vec()),
            (PAGE as u64, vec![7; PAGE]),
            (3 * PAGE as u64 - 8, memory[3 * PAGE - 8..].to_vec()),
        ]
    );
}

#[test]
fn places_close_together_go_as_one_and_zeros_are_only_named() {
    let mut memory = vec![7; PAGE];
    let mut known = Known::default();
    known.lacking(&read(&memory, [0]));
    memory[8] = 1;
    memory[40] = 1;
    memory[80] = 1;
    let near = known.lacking(&read(&memory, [0]));
    let wanted = [(8, memory[8..48].to_vec()), (80, memory[80..88].to_vec())];
    assert_eq!(
        runs(&near),
        wanted,
        "24 bytes lie between the first two, and 32 after them"
    );

    memory[512..1024].fill(0);
    let zeros = known.lacking(&read(&memory, [0]));
    assert_eq!(runs(&zeros), [(512, vec![0; 512])]);
    assert_eq!(carried(&zeros), 0);
}

#[test]
fn pages_side_by_side_that_nobody_knows_go_in_one_piece() {
    let memory = vec![7; 300 * PAGE];
    let whole = [(0, Bytes::from(memory))];
    let mut known = Known::default();
    let chunks = known.lacking(&whole);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].data, whole[0].1);
    assert!(chunks[0].runs.is_empty());
}

/// A machine writes, is cut, and some cuts fail, before the standby has them or
/// after: what the standby has after one that did not is what the machine had.
#[test]
fn the_standby_has_what_the_machine_had_whichever_cuts_fail() {
    const PAGES: usize = 40;
    for seed in 1..200 {
        let mut chance = Chance(seed);
        let mut memory = vec![0u8; PAGES * PAGE];
        let mut standby = memory.clone();
        let mut known = Known::default();
        let mut left = std::collections::BTreeSet::new();
        for cut in 0..60 {
            for _ in 0..chance.below(8) {
                let (at, len) = (chance.below(memory.len()), 1 + chance.below(5000));
                let end = (at + len).min(memory.len());
                let byte = u8::try_from(chance.below(3)).unwrap();
                memory[at..end].fill(byte);
                left.extend(at / PAGE..=(end - 1) / PAGE);
            }
            // The module names some that nobody wrote to.
            left.insert(chance.below(PAGES));
            let mut takes = std::mem::take(&mut known);
            let chunks = takes.lacking(&read(&memory, left.iter().copied()));
            match chance.below(10) {
                // It never came, or came and nobody heard so.
                0 => {}
                1 => lay(&chunks, &mut standby),
                _ => {
                    lay(&chunks, &mut standby);
                    known = takes;
                    left.clear();
                    assert_eq!(standby, memory, "seed {seed}, cut {cut}");
                }
            }
        }
    }
}

#[test]
fn a_machine_that_writes_to_many_pages_has_only_the_last_ones_kept() {
    let many = 3 * NEWER_AT_MOST;
    let mut memory = vec![1; many * PAGE];
    let mut known = Known::default();
    known.lacking(&read(&memory, 0..many));
    assert!(known.newer.len() <= NEWER_AT_MOST && known.older.len() <= NEWER_AT_MOST);
    for page in 0..many {
        memory[page * PAGE] = 2;
    }
    assert_eq!(carried(&known.lacking(&read(&memory, [many - 1]))), WORD);
    assert_eq!(carried(&known.lacking(&read(&memory, [0]))), PAGE);
    // One that is written all the time stays, whatever else is.
    for page in 1..many - 1 {
        memory[(many - 1) * PAGE] ^= 1;
        assert_eq!(
            carried(&known.lacking(&read(&memory, [many - 1]))),
            WORD,
            "{page}"
        );
        known.lacking(&read(&memory, [page]));
    }
}
