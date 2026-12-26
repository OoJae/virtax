//! The service inside the machine. See `ledger.rs` for what it says.
//!
//! ledgerd --listen ADDRESS:PORT --file PATH [--file PATH] [--early MS]
//! ledgerd --listen ADDRESS:PORT --disk NBD-ADDRESS NAME [--disk ...] [--early MS]
//!
//! `--disk` leaves the machine out: the lab's test of itself.
//! `--early` answers before the sync and syncs every MS: the judge must catch it.

use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use outlive_lab::ledger::{InFile, Ledger, OnDisk, Store};

fn main() {
    if let Err(error) = run() {
        eprintln!("ledgerd: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let (mut listen, mut stores, mut early) = (None, Vec::<Box<dyn Store>>::new(), None);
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
            other => return Err(format!("not understood: {other}")),
        }
    }
    let listen = listen.ok_or("say --listen")?;
    if stores.is_empty() || stores.len() > 2 {
        return Err("say one or two --file or --disk".to_owned());
    }
    let ledger =
        Arc::new(Ledger::open(stores, early.is_some()).map_err(|error| error.to_string())?);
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
