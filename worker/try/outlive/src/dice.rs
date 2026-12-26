//! Numbers from a seed. The generator is the one of virtax's own power cut
//! test (`cluster/examples/powercut/keeper.rs`).

const STEP: u64 = 0x9e37_79b9_7f4a_7c15;

/// The last step of the generator: also a hash of one number.
pub fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A hash of bytes, for finding damage. It keeps nobody out.
pub fn hash(start: u64, bytes: &[u8]) -> u64 {
    let mut sum = mix(start ^ STEP ^ bytes.len() as u64);
    for part in bytes.chunks(8) {
        let mut word = [0; 8];
        word[..part.len()].copy_from_slice(part);
        sum = mix(sum.wrapping_add(STEP) ^ u64::from_le_bytes(word));
    }
    sum
}

pub struct Dice(u64);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Self(seed ^ STEP)
    }

    /// The numbers of one thing alone (a disk by its name, a block by its
    /// number), so that what one block gets does not depend on which other
    /// blocks are there.
    pub fn of(seed: u64, name: &str, number: u64) -> Self {
        Self::new(mix(
            hash(seed, name.as_bytes()) ^ mix(number.wrapping_add(STEP))
        ))
    }

    pub fn throw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(STEP);
        mix(self.0)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.throw() % n.max(1)
    }

    /// True in `percent` of a hundred throws.
    pub fn percent(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// A number nobody can guess and no two processes share, for names.
pub fn fresh() -> std::io::Result<u64> {
    use std::io::Read as _;
    let mut bytes = [0; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}
