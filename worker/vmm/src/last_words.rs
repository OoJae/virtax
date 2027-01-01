//! The last that a machine wrote to its console.
//!
//! A machine whose kernel gives up says why there, and restarts at once. Nobody
//! may have been connected then. So the vmm keeps the end of it, and writes it to
//! its own log when the machine restarted itself or crashed.

use std::collections::VecDeque;

/// A kernel's report of a fault, with its registers and calls, is some 4 KiB.
const KEPT: usize = 8 << 10;
/// Before each line of the machine in the log. Whoever runs in the machine
/// chooses what stands there, and no line of it is to pass for one of the
/// vmm's own.
const MARK: &str = "\n| ";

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
                tracing::warn!("the last that the machine wrote to its console:{last}");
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

    /// What is kept, line by line, without what steers a terminal or turns the
    /// order of letters around. About three times as long as what is kept at most.
    fn said(&self) -> String {
        let bytes: Vec<u8> = self.0.iter().copied().collect();
        let text = String::from_utf8_lossy(&bytes);
        let mut said = String::new();
        for line in text.lines().filter(|line| !line.is_empty()) {
            said.push_str(MARK);
            said.extend(line.chars().filter(|letter| is_shown(*letter)));
        }
        said
    }
}

/// Whether a letter stands for itself in a log: these three are escaped too
/// when text is, but not because they could not be seen.
fn is_shown(letter: char) -> bool {
    matches!(letter, '"' | '\'' | '\\') || letter.escape_debug().len() == 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_end_of_what_was_written_is_kept_and_no_more() {
        let mut last = LastWords::default();
        assert_eq!(last.hears(b"one\r\n".to_vec()), b"one\r\n");
        last.hears(b"two".to_vec());
        assert_eq!(last.said(), "\n| one\n| two");

        let long: Vec<u8> = (0..KEPT + 10).map(|at| b'a' + (at % 26) as u8).collect();
        last.hears(long.clone());
        assert_eq!(&last.said().as_bytes()[MARK.len()..], &long[10..]);
        last.hears(b"end".to_vec());
        assert_eq!(last.said().len(), MARK.len() + KEPT);
        assert!(last.said().ends_with("end"));

        assert!(last.hears(LastWords::ASKED).is_empty());
        assert_eq!(last.said(), "", "told once");
    }

    #[test]
    fn no_line_of_a_machine_passes_for_one_of_the_log() {
        let mut last = LastWords::default();
        let wrote = "\x1b[2J\x1b]0;title\x07Oops: \"a\\b\" \u{202e}won\u{2028}\r\n\n2026-12-28T10:00:00Z  INFO it is well\0\u{9b}1m\n";
        last.hears(wrote.as_bytes().to_vec());
        assert_eq!(
            last.said(),
            "\n| [2J]0;titleOops: \"a\\b\" won\n| 2026-12-28T10:00:00Z  INFO it is well1m"
        );
    }

    #[test]
    fn what_a_machine_wrote_takes_little_of_the_log_whatever_it_is() {
        for wrote in [b"\xff".as_slice(), b"\n", b"a\n", b"\xff\n", b"\0"] {
            let mut last = LastWords::default();
            last.hears(wrote.repeat(2 * KEPT));
            assert!(last.said().len() <= 3 * KEPT + MARK.len(), "{wrote:?}");
        }
    }
}
