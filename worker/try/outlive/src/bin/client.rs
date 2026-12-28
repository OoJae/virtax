//! The client outside every machine: it writes, it keeps a log, it judges.
//!
//! client write --log FILE --to ADDRESS:PORT [--clients N] [--pause MS] [--patience MS] [--seconds S]
//! client dump --log FILE --to ADDRESS:PORT [--wait S] [--whole]
//! client mark --log FILE [--at MICROSECONDS] WORDS...
//! client back --log FILE [--wait S] [--kept]
//! client took --log FILE
//! client memory --log FILE --to ADDRESS:PORT [--wait S]
//! client judge --log FILE [--other FILE]... [--cuts N] [--broken M] [--earlier M] [--connected]
//!
//! `mark` says what is done to the servers; with `--at` what was done then, in
//! microseconds since 1970. `back` waits for the first answer of a process that had not answered before
//! the last mark `cut ...`, `freeze ...` or `link cut ...`; with `--kept` for one of
//! the process that answered before it, and any other is an error. `took` says how long
//! the answers to the writes sent since the last mark took, in milliseconds: the
//! least, the middle one, and the one that nine in ten do not pass; and how many
//! there are. `memory` asks the service what it saw of the pages it keeps in its
//! memory, and fails if one of them was not as it had been written. `judge` ends with 0 for
//! good, 1 for bad, 2 if the log says nothing. With `--broken M` it judges a
//! control, which has to fail: 0 if M or more of the cuts broke something, 1 if
//! fewer did. With `--earlier M` a run in which less than M was broken before the
//! mark `promise` says nothing. With `--connected` no connection may have ended
//! since that mark: each client talks on the one it had then. Each `--other` is
//! the log of one more client that wrote to the same service.

use std::path::{Path, PathBuf};
use std::process::exit;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use outlive_lab::client::{Load, Log, back, dump, memory, took, write};
use outlive_lab::judge::judge;

fn main() {
    match run() {
        Ok(code) => exit(code),
        Err(error) => {
            eprintln!("client: {error}");
            exit(2);
        }
    }
}

fn run() -> Result<i32, String> {
    let mut words = std::env::args().skip(1);
    let what = words
        .next()
        .ok_or("say write, dump, mark, back, took, memory or judge")?;
    let (mut log, mut to, mut rest) = (None, String::new(), Vec::new());
    let (mut clients, mut pause, mut patience, mut seconds, mut wait, mut cuts) =
        (4, 50, 2000, None, 120, 0);
    let (mut whole, mut kept, mut connected) = (false, false, false);
    let (mut broken, mut earlier, mut others, mut at) = (None, 0, Vec::new(), None);
    while let Some(word) = words.next() {
        let mut value = || words.next().ok_or_else(|| format!("{word} needs a value"));
        let number = |text: String| {
            text.parse::<u64>()
                .map_err(|error| format!("{text}: {error}"))
        };
        match word.as_str() {
            "--log" => log = Some(value()?),
            "--other" => others.push(PathBuf::from(value()?)),
            "--to" => to = value()?,
            "--clients" => clients = number(value()?)?,
            "--pause" => pause = number(value()?)?,
            "--patience" => patience = number(value()?)?,
            "--seconds" => seconds = Some(number(value()?)?),
            "--wait" => wait = number(value()?)?,
            "--cuts" => cuts = number(value()?)?,
            "--broken" => broken = Some(number(value()?)?),
            "--earlier" => earlier = number(value()?)?,
            "--at" => at = Some(number(value()?)?),
            "--whole" => whole = true,
            "--kept" => kept = true,
            "--connected" => connected = true,
            _ => rest.push(word),
        }
    }
    let log = log.ok_or("say --log")?;
    let path = Path::new(&log);
    let open = || Log::open(path).map_err(|error| format!("{log}: {error}"));
    match what.as_str() {
        "write" => {
            let load = Load {
                to,
                clients,
                pause: Duration::from_millis(pause),
                patience: Duration::from_millis(patience),
            };
            let stop = Arc::new(AtomicBool::new(false));
            if let Some(seconds) = seconds {
                let stop = stop.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_secs(seconds));
                    stop.store(true, Ordering::SeqCst);
                });
            }
            write(&Arc::new(open()?), &load, &stop).map_err(|error| error.to_string())?;
        }
        "dump" => {
            let next = dump(&open()?, &to, Duration::from_secs(wait), whole)
                .map_err(|error| format!("no dump from {to}: {error}"))?;
            println!("{next} records");
        }
        "mark" => {
            let (log, words) = (open()?, rest.join(" "));
            match at {
                Some(at) => log.say_of(at.into(), 'M', format_args!("{words}")),
                None => log.say('M', format_args!("{words}")),
            }
            .map_err(|error| error.to_string())?;
        }
        "back" => {
            let took = back(path, Duration::from_secs(wait), kept)
                .map_err(|error| format!("{log}: {error}"))?;
            println!("back after {took:.1} s");
        }
        "took" => {
            let took = took(path).map_err(|error| format!("{log}: {error}"))?;
            let least = took.first().ok_or("no answer since the last mark")?;
            let (middle, nine) = (took[took.len() / 2], took[took.len() * 9 / 10]);
            println!("{least:.1} {middle:.1} {nine:.1} {}", took.len());
        }
        "memory" => {
            let seen = memory(&to, Duration::from_secs(wait))
                .map_err(|error| format!("no word of its memory from {to}: {error}"))?;
            let all = format!(
                "pages of its memory looked at: {}, written: {}, wrong: {}",
                seen.looked, seen.written, seen.wrong
            );
            if seen.wrong > 0 {
                let pages = seen.pages.join("\n  ");
                return Err(format!(
                    "{all}\n  page, its turn, the one it has, words, whole:\n  {pages}"
                ));
            }
            println!("{all}");
        }
        "judge" => {
            let verdict = judge(path, &others).map_err(|error| format!("{log}: {error}"))?;
            print!("{verdict}");
            if broken.is_none() && !verdict.good() {
                println!("verdict: BAD");
                return Ok(1);
            }
            if connected && verdict.ended > 0 {
                println!("verdict: BAD: {} connections ended", verdict.ended);
                return Ok(1);
            }
            if let Some(why) = verdict.says_nothing(cuts as usize) {
                println!("verdict: NOTHING SAID: {why}");
                return Ok(2);
            }
            if (verdict.earlier() as u64) < earlier {
                println!(
                    "verdict: NOTHING SAID: {} things were broken before the promise, {earlier} wanted",
                    verdict.earlier()
                );
                return Ok(2);
            }
            if broken.is_some_and(|least| (verdict.broken() as u64) < least) {
                println!("verdict: NOT CAUGHT");
                return Ok(1);
            }
            println!(
                "verdict: {}",
                if broken.is_some() { "CAUGHT" } else { "GOOD" }
            );
        }
        other => return Err(format!("not understood: {other}")),
    }
    Ok(0)
}
