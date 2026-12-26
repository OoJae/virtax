//! Disks that lose what was not flushed when their machine loses power.
//!
//! fault serve --nbd ADDRESS --ctl SOCKET [--cache MIB] NAME=IMAGE...
//! fault ctl SOCKET WORDS...
//! fault replay IMAGE KEPT SEED MODE
//!
//! Words: `stat [NAME]`, `delay NAME read|write|flush MS`, `lie NAME`, `hold NAME`,
//! `cut NAME SEED MODE [KEPT]`, `up NAME`, `stop`.
//! Modes: none, all, prefix, one, random, mix; `+torn` behind any of them.
//!
//! Killing this program is a power cut of every disk in the mode `none`.
//! `stop` is the orderly end.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use outlive_lab::disk::{Choice, Disk, replay};
use outlive_lab::nbd::{Export, Kind, listen};
use outlive_lab::{control, wire};

const USAGE: &str =
    "fault serve --nbd unix:PATH|tcp:ADDRESS:PORT --ctl SOCKET [--cache MIB] NAME=IMAGE...
       fault ctl SOCKET WORDS...
       fault replay IMAGE KEPT SEED MODE";

fn main() {
    let words: Vec<String> = std::env::args().skip(1).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let done = match words.as_slice() {
        ["serve", rest @ ..] => serve(rest),
        ["ctl", socket, rest @ ..] => {
            control::say(Path::new(socket), &rest.join(" ")).map(|said| println!("{said}"))
        }
        ["replay", image, kept, seed, mode] => {
            format!("{seed} {mode}").parse().and_then(|choice: Choice| {
                let cut = replay(Path::new(image), Path::new(kept), &choice)
                    .map_err(|error| error.to_string())?;
                println!("{cut}");
                Ok(())
            })
        }
        _ => Err(USAGE.to_owned()),
    };
    if let Err(error) = done {
        eprintln!("fault: {error}");
        std::process::exit(1);
    }
}

fn serve(words: &[&str]) -> Result<(), String> {
    let (mut addresses, mut ctl, mut cache, mut disks) = (Vec::new(), None, 256, Vec::new());
    let mut words = words.iter();
    while let Some(word) = words.next() {
        let mut value = || {
            words
                .next()
                .copied()
                .ok_or_else(|| format!("{word} needs a value"))
        };
        match *word {
            "--nbd" => addresses.push(value()?),
            "--ctl" => ctl = Some(value()?),
            "--cache" => {
                cache = value()?
                    .parse::<usize>()
                    .map_err(|error| error.to_string())?
            }
            disk => disks.push(disk.split_once('=').ok_or(USAGE)?),
        }
    }
    let ctl = ctl.ok_or(USAGE)?;
    if addresses.is_empty() || disks.is_empty() {
        return Err(USAGE.to_owned());
    }
    let mut exports = Vec::new();
    for (name, image) in disks {
        let disk = Disk::open(name, Path::new(image), cache << 20)
            .map_err(|error| format!("{image}: {error}"))?;
        exports.push(Arc::new(Export::new(disk)));
    }
    let exports = Arc::new(exports);
    for address in addresses {
        listen(address, exports.clone()).map_err(|error| format!("{address}: {error}"))?;
    }
    // Said once every socket is there, for whoever waits for it.
    println!("ready");
    control::listen(Path::new(ctl), |words| obey(words, &exports))
        .map_err(|error| format!("{ctl}: {error}"))
}

fn obey(words: &[&str], exports: &[Arc<Export>]) -> Result<String, String> {
    let find = |name: &str| {
        exports
            .iter()
            .find(|export| export.disk.name() == name)
            .ok_or_else(|| format!("no disk {name}"))
    };
    match words {
        ["stat"] => Ok(exports
            .iter()
            .map(|export| export.line())
            .collect::<Vec<_>>()
            .join("\n")),
        ["stat", name] => Ok(find(name)?.line()),
        ["delay", name, kind, ms] => {
            let kind = match *kind {
                "read" => Kind::Read,
                "write" => Kind::Write,
                "flush" => Kind::Flush,
                _ => return Err("delay read, write or flush".to_owned()),
            };
            let ms = ms.parse::<u64>().map_err(|error| error.to_string())?;
            find(name)?.delay(kind, Duration::from_millis(ms));
            Ok(String::new())
        }
        ["lie", name] => {
            find(name)?.disk.lie();
            Ok(String::new())
        }
        ["hold", name] => {
            find(name)?.hold();
            Ok(String::new())
        }
        ["cut", name, seed, mode, kept @ ..] if kept.len() < 2 => {
            let choice = format!("{seed} {mode}").parse()?;
            let cut = find(name)?
                .cut(&choice, kept.first().map(Path::new))
                .map_err(|error| error.to_string())?;
            Ok(cut.to_string())
        }
        ["up", name] => {
            find(name)?.up();
            Ok(String::new())
        }
        ["stop"] => {
            for export in exports {
                export
                    .end()
                    .map_err(|error| format!("{}: {error}", export.disk.name()))?;
            }
            wire::after_the_answer(|| std::process::exit(0));
            Ok(String::new())
        }
        _ => Err(format!("not understood: {}", words.join(" "))),
    }
}
