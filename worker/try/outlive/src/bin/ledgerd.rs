//! The service inside the machine. See `ledger.rs` for what it says.
//!
//! ledgerd --listen ADDRESS:PORT --file PATH [--file PATH] [--early MS] [--memory MIB]
//! ledgerd --listen ADDRESS:PORT --disk NBD-ADDRESS NAME [--disk ...] [--early MS]
//!
//! `--memory MIB` keeps so much of its memory in use, writes to it all the time
//! and looks whether all of it stays what it was (`memory.rs`).
//! `--disk` leaves the machine out: the lab's test of itself.
//! `--early` answers before the sync and syncs every MS: the judge must catch it.

use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use outlive_lab::ledger::{InFile, Ledger, OnDisk, Store};
use outlive_lab::memory::Watched;

/// 8 MB each second: a cut every tenth of a second then has some 200 of them.
const WRITTEN_A_SECOND: u64 = 2000;

fn main() {
    if let Err(error) = run() {
        eprintln!("ledgerd: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let (mut listen, mut stores, mut early) = (None, Vec::<Box<dyn Store>>::new(), None);
    let mut memory = None;
    let mut words = std::env::args().skip(1);
    while let Some(word) = words.next() {
        let mut value = || words.next().ok_or_else(|| format!("{word} needs a value"));
        match word.as_str() {
            "--listen" => listen = Some(value()?),
            "--file" => {
                let path = value()?;
                let store =
                    InFile::open(Path::new(&path)).map_err(|error| format!("{path}: {error}"))?;
                stores.push(Box::new(store));
            }
            "--disk" => {
                let (address, name) = (value()?, value()?);
                let store = OnDisk::open(&address, &name)
                    .map_err(|error| format!("{name} at {address}: {error}"))?;
                stores.push(Box::new(store));
            }
            "--early" => early = Some(value()?.parse::<u64>().map_err(|error| error.to_string())?),
            "--memory" => memory = Some(value()?.parse().map_err(|_| "--memory wants MiB")?),
            other => return Err(format!("not understood: {other}")),
        }
    }
    let listen = listen.ok_or("say --listen")?;
    if stores.is_empty() || stores.len() > 2 {
        return Err("say one or two --file or --disk".to_owned());
    }
    let mut ledger = Ledger::open(stores, early.is_some()).map_err(|error| error.to_string())?;
    if let Some(mib) = memory {
        let watched = Watched::start(mib, WRITTEN_A_SECOND);
        ledger.watches(watched.map_err(|error| format!("--memory {mib}: {error}"))?);
    }
    let ledger = Arc::new(ledger);
    if let Some(ms) = early {
        ledger.clone().sync_every(Duration::from_millis(ms));
    }
    let listener = TcpListener::bind(&listen).map_err(|error| format!("{listen}: {error}"))?;
    println!(
        "run {} at {}",
        ledger.run(),
        listener.local_addr().map_err(|error| error.to_string())?
    );
    ledger.serve(&listener);
    Ok(())
}
