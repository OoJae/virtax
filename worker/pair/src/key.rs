//! The mark by which the workers of a cluster know each other's datagrams.
//!
//! A yes that nobody gave would let a write be answered that the standby does
//! not have, so in a cluster whose nodes prove themselves with a node key each
//! datagram ends with a mark that only who has that key can make. One that was
//! overheard and is sent again changes little: a yes answers one question of
//! one gate, and what is left is that a worker is taken to live.

use std::fmt;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::Message;

/// Made of the cluster's node key; none in a cluster that has none, whose
/// datagrams carry no mark, as its other calls carry no proof.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Key(Option<[u8; Key::LONG]>);

impl fmt::Debug for Key {
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
        to.write_str(match self.0 {
            Some(_) => "Key(not shown)",
            None => "Key(none)",
        })
    }
}

/// What the node key is used for here, so that no mark is one of another use.
const USE: &[u8] = b"virtax standby datagrams 1";
/// The first bytes of a mark are enough: a guess is worth one datagram.
const MARK: usize = 16;

fn made(key: &[u8], of: &[u8]) -> Option<Hmac<Sha256>> {
    let mut made = Hmac::<Sha256>::new_from_slice(key).ok()?;
    made.update(of);
    Some(made)
}

impl Key {
    const LONG: usize = 32;
    /// The longest datagram.
    pub const LONGEST: usize = Message::LONGEST + MARK;

    #[must_use]
    pub fn of(node_key: Option<&str>) -> Self {
        let made = node_key.and_then(|key| made(key.as_bytes(), USE));
        Self(made.map(|made| made.finalize().into_bytes().into()))
    }

    /// Empty for none.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        self.0.map(Vec::from).unwrap_or_default()
    }

    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        match bytes {
            [] => Some(Self(None)),
            bytes => bytes.try_into().ok().map(|key| Self(Some(key))),
        }
    }

    /// The datagram that says `message`; none when a name in it is too long.
    #[must_use]
    pub fn seals(&self, message: &Message) -> Option<Vec<u8>> {
        let mut bytes = message.to_bytes()?;
        if let Some(key) = &self.0 {
            let mark = made(key, &bytes)?.finalize().into_bytes();
            bytes.extend(&mark[..MARK]);
        }
        Some(bytes)
    }

    /// What a datagram says; none when it is not of this cluster.
    #[must_use]
    pub fn opens(&self, datagram: &[u8]) -> Option<Message> {
        let Some(key) = &self.0 else {
            return Message::from_bytes(datagram);
        };
        let long = datagram.len().checked_sub(MARK)?;
        let (bytes, mark) = datagram.split_at_checked(long)?;
        made(key, bytes)?.verify_truncated_left(mark).ok()?;
        Message::from_bytes(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::Key;
    use crate::{Beat, Message, Pair, Question};

    fn messages() -> [Message; 3] {
        let question = Question {
            pair: Pair {
                generation: 3,
                run: 9,
            },
            number: 4,
        };
        [
            Message::Asks {
                machine: "m".into(),
                asker: 1,
                question,
                lives: true,
            },
            Message::Yes {
                machine: "m".repeat(Message::LONGEST_NAME),
                asker: 1,
                question,
            },
            Message::Lives {
                node: "a".into(),
                beat: Beat::default(),
            },
        ]
    }

    #[test]
    fn a_datagram_is_read_with_the_key_it_was_made_with_and_with_no_other() {
        let keys = [Key::of(Some("one")), Key::of(Some("two")), Key::of(None)];
        for message in messages() {
            for (at, key) in keys.iter().enumerate() {
                let datagram = key.seals(&message).expect("short names");
                assert!(datagram.len() <= Key::LONGEST);
                for (other, opens) in keys.iter().enumerate() {
                    let read = opens.opens(&datagram);
                    assert_eq!(read, (at == other).then(|| message.clone()));
                }
            }
        }
    }

    #[test]
    fn a_datagram_that_was_changed_or_cut_is_none() {
        let key = Key::of(Some("one"));
        for message in messages() {
            let datagram = key.seals(&message).expect("short names");
            for at in 0..datagram.len() {
                let mut changed = datagram.clone();
                changed[at] ^= 1;
                assert_eq!(key.opens(&changed), None, "byte {at}");
                assert_eq!(key.opens(&datagram[..at]), None, "the first {at}");
            }
        }
    }

    #[test]
    fn a_key_is_handed_on_whole_and_never_shown() {
        for key in [Key::of(Some("one")), Key::of(None)] {
            assert_eq!(Key::from_bytes(&key.to_bytes()), Some(key));
        }
        assert_eq!(Key::from_bytes(&[1; 31]), None);
        assert_eq!(format!("{:?}", Key::of(Some("one"))), "Key(not shown)");
    }
}
