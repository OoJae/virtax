//! A line that somebody types when vx asks for one.

use std::io::BufRead;

use crate::failure::Failure;

pub enum Text {
    Read(String),
    Interrupted,
}

/// The next line of standard input. Ctrl-c ends the question, not vx: what
/// was changed about the terminal can still be put back.
pub async fn read() -> Result<Text, Failure> {
    let (sender, line) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut text = String::new();
        let read = std::io::stdin().lock().read_line(&mut text);
        let _ = sender.send(read.map(|_| text));
    });
    let read = tokio::select! {
        line = line => Some(line),
        _ = tokio::signal::ctrl_c() => None,
    };
    match read {
        None => Ok(Text::Interrupted),
        Some(Ok(Ok(text))) => Ok(Text::Read(text)),
        Some(Ok(Err(error))) => {
            Err(Failure::invalid("standard input cannot be read")
                .detail("error", error.to_string()))
        }
        Some(Err(_)) => Err(Failure::invalid("standard input cannot be read")),
    }
}
