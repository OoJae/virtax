//! The network between the virtual machines, with links to cut.
//!
//! wire serve --dir DIR --ctl SOCKET NAME...
//! wire ctl SOCKET WORDS...
//!
//! Words: `cut A B`, `cut A > B`, `cut A`, each with `port N` behind it or not;
//! `heal`, `heal A B`; `stat`; `stop`.

use std::path::Path;

use outlive_lab::control;
use outlive_lab::wire::{Switch, after_the_answer};

fn main() {
    let words: Vec<String> = std::env::args().skip(1).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let done = match words.as_slice() {
        ["serve", "--dir", dir, "--ctl", ctl, names @ ..] if !names.is_empty() => {
            serve(dir, ctl, names)
        }
        ["ctl", socket, rest @ ..] => {
            control::say(Path::new(socket), &rest.join(" ")).map(|said| println!("{said}"))
        }
        _ => Err("wire serve --dir DIR --ctl SOCKET NAME... | wire ctl SOCKET WORDS...".to_owned()),
    };
    if let Err(error) = done {
        eprintln!("wire: {error}");
        std::process::exit(1);
    }
}

fn serve(dir: &str, ctl: &str, names: &[&str]) -> Result<(), String> {
    let switch = Switch::start(Path::new(dir), names).map_err(|error| format!("{dir}: {error}"))?;
    println!("ready");
    control::listen(Path::new(ctl), |words| match words {
        ["stop"] => {
            after_the_answer(|| std::process::exit(0));
            Ok(String::new())
        }
        words => switch.obey(words),
    })
    .map_err(|error| format!("{ctl}: {error}"))
}
