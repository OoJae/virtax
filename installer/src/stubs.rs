//! Stand-in programs the installer's tests put on a PATH.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

/// Writes `text` to `path` as an executable from a short-lived child
/// process, so that this process never holds the file open for writing: a
/// file written here and then run could be refused as busy (ETXTBSY) while
/// a test running beside this one forks a child that still holds it.
pub fn executable(path: &Path, text: &str) {
    let mut writing = Command::new("sh")
        .arg("-c")
        .arg("cat > \"$1\" && chmod 755 \"$1\"")
        .arg("stub")
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .expect("sh writes the stand-in");
    writing
        .stdin
        .take()
        .expect("the stand-in's text goes in")
        .write_all(text.as_bytes())
        .expect("the stand-in's text is written");
    assert!(
        writing.wait().expect("sh ends").success(),
        "the stand-in {} is written",
        path.display()
    );
}

/// Says that a test is skipped on this machine: on standard error, and in the
/// file VIRTAX_CHECK_SKIPPED names, so that ./check says how many it skipped.
/// The line goes to the file in one write, whole: root tests run side by side,
/// and a line written in pieces would be cut into by another test's.
pub fn say_skipped(line: &str) {
    eprintln!("{line}");
    if let Ok(file) = std::env::var("VIRTAX_CHECK_SKIPPED") {
        said_skipped(Path::new(&file), line);
    }
}

/// Writes `line` to `file` in one write. Opened, never made: root may not make
/// a file of another user's in /tmp (protected_regular), and ./check makes it.
pub fn said_skipped(file: &Path, line: &str) {
    if let Ok(mut file) = std::fs::OpenOptions::new().append(true).open(file) {
        drop(file.write_all(format!("{line}\n").as_bytes()));
    }
}
