//! Which nodes run on one server, and so lose their power together.
//!
//! Their addresses do not say it: each node may have one of its own. The
//! kernel's number for its own start does, since every program on it reads
//! the same.

use std::sync::OnceLock;

use sha2::{Digest, Sha256};

/// This server's number, from its start to its end: another one after each
/// start, and none where the kernel gives none. It is a digest, so what the
/// kernel said is not told to anybody.
pub fn number() -> Option<u64> {
    static NUMBER: OnceLock<Option<u64>> = OnceLock::new();
    *NUMBER.get_or_init(|| {
        let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
        of(id.trim())
    })
}

/// Never 0, which stands for a server that is not known.
fn of(start: &str) -> Option<u64> {
    if start.is_empty() {
        return None;
    }
    let digest = Sha256::digest(format!("outlive server {start}"));
    let first = digest.first_chunk::<8>()?;
    Some(u64::from_be_bytes(*first).max(1))
}

#[cfg(test)]
mod tests {
    use super::of;

    #[test]
    fn one_start_has_one_number_and_the_next_another() {
        let first = of("6e9e2f6a-2b1c-4a35-9d6f-0d7d8a1f3c55");
        assert!(first.is_some());
        assert_eq!(first, of("6e9e2f6a-2b1c-4a35-9d6f-0d7d8a1f3c55"));
        assert_ne!(first, of("6e9e2f6a-2b1c-4a35-9d6f-0d7d8a1f3c56"));
        assert_eq!(of(""), None);
    }
}
