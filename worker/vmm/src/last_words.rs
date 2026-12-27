//! The last that a machine wrote to its console.
//!
//! A machine whose kernel gives up says why there, and restarts at once. Nobody
//! may have been connected then. So the vmm keeps the end of it, and writes it to
//! its own log when the machine restarted itself or crashed.

use std::collections::VecDeque;

/// A kernel's report of a fault, with its registers and calls, is some 4 KiB.
const KEPT: usize = 8 << 10;

#[derive(Default)]
pub struct LastWords(VecDeque<u8>);

impl LastWords {
    /// Sent behind what the machine wrote, it asks for the end of that.
    pub const ASKED: Vec<u8> = Vec::new();

    /// Takes what the machine wrote and gives it back, or [`ASKED`](Self::ASKED).
    pub fn hears(&mut self, wrote: Vec<u8>) -> Vec<u8> {
        if wrote.is_empty() {
            let last = self.said();
            if !last.is_empty() {
                tracing::warn!("the last that the machine wrote to its console:\n{last}");
            }
            self.0.clear();
            return wrote;
        }
        let new = &wrote[wrote.len().saturating_sub(KEPT)..];
        let over = (self.0.len() + new.len()).saturating_sub(KEPT);
        self.0.drain(..over);
        self.0.extend(new);
        wrote
    }

    fn said(&self) -> String {
        let bytes: Vec<u8> = self.0.iter().copied().collect();
        let text = String::from_utf8_lossy(&bytes);
        let plain = |letter: char| letter == '\n' || !letter.is_control();
        text.chars().filter(|letter| plain(*letter)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_end_of_what_was_written_is_kept_and_no_more() {
        let mut last = LastWords::default();
        assert_eq!(last.hears(b"one\r\n".to_vec()), b"one\r\n");
        last.hears(b"\x1b[2Jtwo".to_vec());
        assert_eq!(last.said(), "one\n[2Jtwo");

        let long: Vec<u8> = (0..KEPT + 10).map(|at| b'a' + (at % 26) as u8).collect();
        last.hears(long.clone());
        assert_eq!(last.said().as_bytes(), &long[10..]);
        last.hears(b"end".to_vec());
        assert_eq!(last.said().len(), KEPT);
        assert!(last.said().ends_with("end"));

        assert!(last.hears(LastWords::ASKED).is_empty());
        assert_eq!(last.said(), "", "told once");
    }
}
