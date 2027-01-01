//! What the machine writes to its console, on its way to whoever reads it.
//!
//! It goes by the machine's outlet, as all that the machine sends, and so it
//! may wait for the machine's standby, or for the next cut of the machine. It
//! goes there only while somebody reads: nobody is ever told what was written
//! before they came, and a cut that lets text out for nobody is one for
//! nothing.
//!
//! What waits has a bound. The serial port cannot wait for it: it writes from
//! the processor's own thread, and that one has to stand still for the very cut
//! that would let the text out. So the oldest is dropped, which is also what a
//! reader that is too slow finds.

use std::collections::VecDeque;
use std::sync::Arc;

use tokio::sync::{broadcast, mpsc};

use crate::last_words::LastWords;
use crate::outlet::Outlet;

/// How much waits at the outlet at most, beside what is on its way there:
/// several times what a kernel writes as it starts.
const WAITS: usize = 256 << 10;
/// How many writes are taken at once. The port writes letter by letter.
const AT_ONCE: usize = 4096;

struct Console {
    written: mpsc::UnboundedReceiver<Vec<u8>>,
    readers: broadcast::Sender<Vec<u8>>,
    last: LastWords,
    came: Vec<Vec<u8>>,
    waits: VecDeque<u8>,
}

/// Hands on to `readers` what comes from `written`, once `outlet` lets it
/// leave, until nobody writes any more.
pub async fn forwards(
    written: mpsc::UnboundedReceiver<Vec<u8>>,
    readers: broadcast::Sender<Vec<u8>>,
    outlet: Arc<Outlet>,
) {
    let mut console = Console {
        written,
        readers,
        last: LastWords::default(),
        came: Vec::new(),
        waits: VecDeque::new(),
    };
    let mut is_written = true;
    while is_written {
        is_written = console.hears().await;
        while !console.waits.is_empty() {
            let leaves = Vec::from(std::mem::take(&mut console.waits));
            let passes = outlet.passes();
            tokio::pin!(passes);
            // What comes meanwhile is not in what was asked for, and asks for
            // itself after it.
            loop {
                tokio::select! {
                    biased;
                    () = &mut passes => break,
                    more = console.hears(), if is_written => is_written = more,
                }
            }
            // Nobody reads any more: then it is for nobody.
            let _ = console.readers.send(leaves);
        }
    }
}

impl Console {
    /// Takes what was written since: the end of it is kept for the log in any
    /// case, and all of it for who reads. False once nobody writes any more.
    async fn hears(&mut self) -> bool {
        let came = self.written.recv_many(&mut self.came, AT_ONCE).await;
        let is_read = self.readers.receiver_count() > 0;
        for wrote in self.came.drain(..) {
            let wrote = self.last.hears(wrote);
            if is_read {
                self.waits.extend(wrote);
            }
        }
        let over = self.waits.len().saturating_sub(WAITS);
        self.waits.drain(..over);
        came > 0
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use tokio::sync::broadcast::error::TryRecvError;
    use virtax_asks::{StandsBy, Word};
    use virtax_pair::{Key, Pair};

    use super::*;

    const PAIR: Pair = Pair {
        generation: 1,
        run: 7,
    };

    /// The console of a machine whose standby goes on from cuts, and has one.
    fn held() -> (
        mpsc::UnboundedSender<Vec<u8>>,
        broadcast::Sender<Vec<u8>>,
        Arc<Outlet>,
    ) {
        let outlet = Outlet::new();
        let standby = StandsBy {
            run: PAIR.run,
            at: SocketAddr::from((Ipv4Addr::LOCALHOST, 7)),
            counts: false,
            goes_on: false,
            key: Key::default(),
        };
        let word = Word {
            machine: String::from("db"),
            generation: PAIR.generation,
            standby: Some(standby),
            agreed_to: 1,
        };
        outlet.hears(word, true, || Ok(())).expect("heard");
        has(&outlet, 1);
        let (writes, written) = mpsc::unbounded_channel();
        let (readers, _) = broadcast::channel(16);
        tokio::spawn(forwards(written, readers.clone(), outlet.clone()));
        (writes, readers, outlet)
    }

    /// The machine is cut, and the standby has that cut.
    fn has(outlet: &Outlet, number: u64) {
        outlet.cut(PAIR, number).expect("a cut");
        assert!(outlet.is_held(PAIR, number));
    }

    /// Until every task has done what it can: the time of these tests goes on
    /// only then.
    async fn settles() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    async fn asks_for_a_cut(outlet: &Outlet) -> bool {
        let waits = outlet.waits(PAIR);
        tokio::time::timeout(Duration::from_secs(1), waits)
            .await
            .is_ok()
    }

    fn write(writes: &mpsc::UnboundedSender<Vec<u8>>, text: &str) {
        writes.send(text.as_bytes().to_vec()).expect("heard");
    }

    #[tokio::test(start_paused = true)]
    async fn text_that_nobody_reads_asks_for_no_cut_and_all_after_somebody_came_is_theirs() {
        let (writes, readers, outlet) = held();
        write(&writes, "nobody is there");
        assert!(!asks_for_a_cut(&outlet).await);

        let mut reader = readers.subscribe();
        write(&writes, "one");
        assert!(asks_for_a_cut(&outlet).await);
        assert_eq!(reader.try_recv(), Err(TryRecvError::Empty), "no cut has it");
        write(&writes, ", two");
        settles().await;
        has(&outlet, 2);
        settles().await;
        assert_eq!(reader.try_recv(), Ok(b"one".to_vec()));
        assert_eq!(
            reader.try_recv(),
            Err(TryRecvError::Empty),
            "the second came after the first had asked"
        );
        assert!(asks_for_a_cut(&outlet).await);
        has(&outlet, 3);
        settles().await;
        assert_eq!(reader.try_recv(), Ok(b", two".to_vec()));

        drop(reader);
        write(&writes, "nobody is there any more");
        assert!(!asks_for_a_cut(&outlet).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_machine_that_writes_on_while_its_standby_is_silent_keeps_the_end_of_it_alone() {
        let (writes, readers, outlet) = held();
        let mut reader = readers.subscribe();
        write(&writes, "first");
        settles().await;
        for _ in 0..3 * AT_ONCE {
            write(&writes, &"x".repeat(100));
        }
        write(&writes, "last");
        settles().await;
        has(&outlet, 2);
        settles().await;
        assert_eq!(reader.try_recv(), Ok(b"first".to_vec()));
        has(&outlet, 3);
        settles().await;
        let end = reader.try_recv().expect("the end of it");
        assert_eq!(end.len(), WAITS);
        assert!(end.ends_with(b"xlast"));
        assert_eq!(reader.try_recv(), Err(TryRecvError::Empty));
    }

    #[tokio::test(start_paused = true)]
    async fn what_was_written_last_still_leaves_when_nobody_writes_any_more() {
        let (writes, readers, outlet) = held();
        let mut reader = readers.subscribe();
        write(&writes, "one");
        settles().await;
        write(&writes, "two");
        drop(writes);
        drop(readers);
        for (number, text) in [(2, "one"), (3, "two")] {
            settles().await;
            has(&outlet, number);
            settles().await;
            assert_eq!(reader.try_recv(), Ok(text.as_bytes().to_vec()));
        }
        assert_eq!(reader.try_recv(), Err(TryRecvError::Closed));
    }
}
