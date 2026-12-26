//! How the script tells a running program something: one line in over a unix
//! socket, lines back, the last of them `ok` or `error: ...`.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;

/// Answers every line that comes in at `path` with `obey`, until the process
/// ends. One at a time: what the script asks for has an order.
pub fn listen(path: &Path, obey: impl Fn(&[&str]) -> Result<String, String>) -> io::Result<()> {
    let _ = std::fs::remove_file(path);
    for stream in UnixListener::bind(path)?.incoming() {
        let mut line = String::new();
        let Ok(mut stream) = stream else { continue };
        if BufReader::new(&stream).read_line(&mut line).is_err() {
            continue;
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        let said = match obey(&words) {
            Ok(said) if said.is_empty() => "ok\n".to_owned(),
            Ok(said) => format!("{said}\nok\n"),
            Err(error) => format!("error: {error}\n"),
        };
        // Whoever asked may be gone.
        let _ = stream.write_all(said.as_bytes());
    }
    Ok(())
}

/// Says `words` to the program at `path` and gives what it says before `ok`.
pub fn say(path: &Path, words: &str) -> Result<String, String> {
    let ask = || -> io::Result<String> {
        let mut stream = UnixStream::connect(path)?;
        stream.write_all(format!("{words}\n").as_bytes())?;
        let mut said = String::new();
        stream.read_to_string(&mut said)?;
        Ok(said)
    };
    let said = ask().map_err(|error| format!("{}: {error}", path.display()))?;
    match said.trim_end().rsplit_once('\n') {
        Some((said, "ok")) => Ok(said.to_owned()),
        _ if said == "ok\n" => Ok(String::new()),
        _ => Err(said.trim_end().to_owned()),
    }
}
