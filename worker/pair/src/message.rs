//! What a worker and a standby say to each other: small datagrams, each whole
//! by itself. Any of them may be lost, come twice or come late, and none of
//! them is ever taken for a no.

use crate::Pair;

/// What a gate asks: may what came before this question go?
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Question {
    pub pair: Pair,
    /// Of this gate. A yes to it is a yes to every one before it.
    pub number: u64,
}

/// A sign of life of a worker's program, with what ails it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Beat {
    /// It has had no word of the cluster for too long to go on alone. No worker
    /// of this build says so: its disks get no more room in the pool then, and it
    /// is the flushes that wait for that which tell.
    pub no_cluster: bool,
    /// It has not reached the pool for too long.
    pub no_pool: bool,
    /// The worker's program does not talk to its storage server, which says
    /// this. Nobody cuts its machines meanwhile, and those of them that wait
    /// for a cut with all they send are mute.
    pub no_program: bool,
}

impl Beat {
    /// Whether the worker could still do for its machines what a standby
    /// would: one that cannot is as good as silent. Those that are not cut need
    /// no more of its program while they run.
    #[must_use]
    pub fn is_well(self) -> bool {
        !self.no_cluster && !self.no_pool
    }
}

/// One datagram.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// To the standby's program: a gate of the machine asks.
    Asks {
        machine: String,
        /// Drawn by the gate's program when it made the gate, so that the
        /// answer to an earlier one is not taken for its own.
        asker: u64,
        question: Question,
        /// Whether this also says that the machine's worker lives, as
        /// [`Message::Lives`] does. Not when a machine's monitor asks: that one
        /// may outlive the programs the machine's disks need.
        lives: bool,
    },
    /// Back from it, with the question as it was asked.
    Yes {
        machine: String,
        asker: u64,
        question: Question,
    },
    /// The program of the worker `node` lives.
    Lives { node: String, beat: Beat },
}

/// The first bytes of each datagram: what it is, and in which form.
const MARK: [u8; 4] = *b"vxp1";
const ASKS: u8 = 1;
const YES: u8 = 2;
const LIVES: u8 = 3;
const NO_CLUSTER: u8 = 1;
const NO_POOL: u8 = 2;
const NO_PROGRAM: u8 = 4;

impl Message {
    /// The longest a name in one may be. A datagram with the longest is far
    /// below what every network carries whole.
    pub const LONGEST_NAME: usize = 255;
    /// The longest a datagram gets.
    pub const LONGEST: usize = MARK.len() + 1 + 4 * 8 + 1 + 1 + Self::LONGEST_NAME;

    /// The datagram; none when a name is too long for one.
    #[must_use]
    pub fn to_bytes(&self) -> Option<Vec<u8>> {
        let mut bytes = Vec::with_capacity(Self::LONGEST);
        bytes.extend(MARK);
        let name = match self {
            Message::Asks {
                machine,
                asker,
                question,
                lives,
            } => {
                bytes.push(ASKS);
                put_question(&mut bytes, *asker, *question);
                bytes.push(u8::from(*lives));
                machine
            }
            Message::Yes {
                machine,
                asker,
                question,
            } => {
                bytes.push(YES);
                put_question(&mut bytes, *asker, *question);
                machine
            }
            Message::Lives { node, beat } => {
                bytes.push(LIVES);
                bytes.push(
                    (u8::from(beat.no_cluster) * NO_CLUSTER)
                        | (u8::from(beat.no_pool) * NO_POOL)
                        | (u8::from(beat.no_program) * NO_PROGRAM),
                );
                node
            }
        };
        bytes.push(u8::try_from(name.len()).ok()?);
        bytes.extend(name.as_bytes());
        Some(bytes)
    }

    /// What a datagram says; none for one that is not whole, or not ours.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut rest = Rest(bytes.strip_prefix(&MARK)?);
        let message = match rest.byte()? {
            ASKS => {
                let (asker, question) = rest.question()?;
                Message::Asks {
                    asker,
                    question,
                    lives: rest.byte()? != 0,
                    machine: rest.name()?,
                }
            }
            YES => {
                let (asker, question) = rest.question()?;
                Message::Yes {
                    asker,
                    question,
                    machine: rest.name()?,
                }
            }
            LIVES => {
                let ails = rest.byte()?;
                Message::Lives {
                    beat: Beat {
                        no_cluster: ails & NO_CLUSTER != 0,
                        no_pool: ails & NO_POOL != 0,
                        no_program: ails & NO_PROGRAM != 0,
                    },
                    node: rest.name()?,
                }
            }
            _ => return None,
        };
        rest.0.is_empty().then_some(message)
    }
}

fn put_question(bytes: &mut Vec<u8>, asker: u64, question: Question) {
    let Question {
        pair: Pair { generation, run },
        number,
    } = question;
    for part in [asker, generation, run, number] {
        bytes.extend(part.to_be_bytes());
    }
}

/// What of a datagram is still to be read.
struct Rest<'b>(&'b [u8]);

impl Rest<'_> {
    fn byte(&mut self) -> Option<u8> {
        let (first, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(*first)
    }

    fn number(&mut self) -> Option<u64> {
        let (first, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(u64::from_be_bytes(*first))
    }

    fn question(&mut self) -> Option<(u64, Question)> {
        let asker = self.number()?;
        let generation = self.number()?;
        let run = self.number()?;
        let number = self.number()?;
        let pair = Pair { generation, run };
        Some((asker, Question { pair, number }))
    }

    fn name(&mut self) -> Option<String> {
        let long = usize::from(self.byte()?);
        let (name, rest) = self.0.split_at_checked(long)?;
        self.0 = rest;
        String::from_utf8(name.to_vec()).ok()
    }
}

#[cfg(test)]
#[path = "message_tests.rs"]
mod tests;
