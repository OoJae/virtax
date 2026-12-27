//! The whole lab without a machine: the service writes straight to the disk,
//! is killed, the disk is cut, and the client outside judges. The service that
//! syncs before it answers must pass. The ones that do not must be caught.

mod common;

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use common::Place;
use outlive_lab::nbd::{Export, Kind};

/// Killed when dropped, as a machine is by a power cut.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Nothing if it ended before it listened.
fn begun(disks: &[String], port: u16, more: &[&str]) -> Option<Running> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ledgerd"));
    command
        .args(["--listen", &format!("127.0.0.1:{port}")])
        .args(more)
        .stdout(Stdio::piped());
    for (nth, disk) in disks.iter().enumerate() {
        command.args(["--disk", disk, &format!("d{}", nth + 1)]);
    }
    let mut child = command.spawn().unwrap();
    // Its first line is said once it listens.
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let running = Running(child);
    assert!(line.is_empty() || line.starts_with("run "), "{line}");
    (!line.is_empty()).then_some(running)
}

fn service(disks: &[String], port: u16, more: &[&str]) -> Running {
    begun(disks, port, more).expect("the service listens")
}

fn client(log: &Path, what: &str, more: &[&str]) -> (i32, String) {
    let done = Command::new(env!("CARGO_BIN_EXE_client"))
        .arg(what)
        .arg("--log")
        .arg(log)
        .args(more)
        .output()
        .unwrap();
    let said =
        String::from_utf8_lossy(&done.stdout).into_owned() + &String::from_utf8_lossy(&done.stderr);
    (done.status.code().unwrap(), said)
}

/// What a case is made of. The words are for `ledgerd` and for `client judge`.
#[derive(Default)]
struct Case<'a> {
    disks: usize,
    mode: &'a str,
    service: &'a [&'a str],
    judge: &'a [&'a str],
    lies: bool,
    /// From this cut on the service is a good one, and that is promised.
    promise: Option<u64>,
}

/// The service for the first time, on a port that stays free while it is dead:
/// below those the system gives to whoever connects, and another one for each
/// test. The service itself tries the port: a listener of ours could get into a
/// program that another test starts at that moment, and would stay there.
fn first_service(disks: &[String], more: &[&str]) -> (Running, u16) {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    (0..20)
        .find_map(|_| {
            let nth = std::process::id() * 8 + NEXT.fetch_add(1, Ordering::Relaxed);
            let port = 20_000 + (nth % 10_000) as u16;
            Some((begun(disks, port, more)?, port))
        })
        .expect("the service listens on one of twenty ports")
}

/// Ten cuts in the way the lab makes them, and the verdict.
fn ten_cuts(name: &str, case: &Case) -> (i32, String) {
    let (disks, mode, more) = (case.disks.max(1), case.mode, case.service);
    let place = Place::new(name);
    let (exports, addresses): (Vec<Arc<Export>>, Vec<String>) = (1..=disks)
        .map(|nth| place.serve(&format!("d{nth}"), 64))
        .unzip();
    // A sync takes a while, as on a real disk, so that others write meanwhile.
    exports
        .iter()
        .for_each(|export| export.delay(Kind::Flush, Duration::from_millis(3)));
    if case.lies {
        exports.iter().for_each(|export| export.disk.lie());
    }
    let (mut machine, port) = first_service(&addresses, more);
    let (log, to) = (place.join("log"), format!("127.0.0.1:{port}"));
    let writer = Running(
        Command::new(env!("CARGO_BIN_EXE_client"))
            .args([
                "write",
                "--clients",
                "8",
                "--pause",
                "0",
                "--to",
                &to,
                "--log",
            ])
            .arg(&log)
            .spawn()
            .unwrap(),
    );
    for seed in 1..=10_u64 {
        let more = if case.promise.is_some_and(|from| from <= seed) {
            &[]
        } else {
            more
        };
        if case.promise == Some(seed) {
            drop(machine);
            machine = service(&addresses, port, more);
            let (code, said) = client(&log, "dump", &["--whole", "--to", &to]);
            assert_eq!(code, 0, "{said}");
            client(&log, "mark", &["promise"]);
        }
        std::thread::sleep(Duration::from_millis(150 + seed * 7));
        client(&log, "mark", &["cut", "d1", &seed.to_string(), mode]);
        // All disks of one machine lose power at one moment.
        exports.iter().for_each(|export| export.hold());
        drop(machine);
        client(&log, "mark", &["dead", "d1"]);
        for export in &exports {
            let cut = export
                .cut(&format!("{seed} {mode}").parse().unwrap(), None)
                .unwrap();
            println!("{name} {seed}: {} {cut}", export.disk.name());
            export.up();
        }
        machine = service(&addresses, port, more);
        let (code, said) = client(&log, "back", &["--wait", "20"]);
        assert_eq!(code, 0, "{said}");
        let (code, said) = client(&log, "dump", &["--to", &to]);
        assert_eq!(code, 0, "{said}");
    }
    drop(writer);
    let (code, said) = client(&log, "dump", &["--whole", "--to", &to]);
    assert_eq!(code, 0, "{said}");
    let verdict = client(&log, "judge", &[&["--cuts", "10"], case.judge].concat());
    println!("{name}: {}", verdict.1);
    verdict
}

#[test]
fn a_service_that_syncs_before_it_answers_loses_nothing() {
    for mode in ["none", "mix", "random+torn"] {
        let (code, said) = ten_cuts(
            &format!("good-{mode}"),
            &Case {
                mode,
                ..Case::default()
            },
        );
        assert_eq!(code, 0, "{mode}: {said}");
    }
}

#[test]
fn the_same_with_two_disks() {
    let (code, said) = ten_cuts(
        "two",
        &Case {
            disks: 2,
            mode: "mix",
            ..Case::default()
        },
    );
    assert_eq!(code, 0, "{said}");
}

/// A good service is no control: asked for broken cuts, the judge finds none.
#[test]
fn a_service_that_loses_nothing_is_not_caught() {
    let (code, said) = ten_cuts(
        "not-caught",
        &Case {
            mode: "none",
            judge: &["--broken", "1"],
            ..Case::default()
        },
    );
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("NOT CAUGHT"), "{said}");
}

/// The control. If this one is not caught, a good verdict means nothing.
#[test]
fn a_service_that_answers_before_it_syncs_is_caught() {
    let early = Case {
        mode: "none",
        service: &["--early", "1000"],
        ..Case::default()
    };
    let (code, said) = ten_cuts("early", &early);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("lost="), "{said}");
    // Not once by luck: nine cuts of ten.
    let (code, said) = ten_cuts(
        "caught",
        &Case {
            judge: &["--broken", "9"],
            ..early
        },
    );
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("verdict: CAUGHT"), "{said}");
}

/// Protected only after it had lost writes three times. From then on nothing
/// may go, and what went before is told.
#[test]
fn what_is_promised_later_is_judged_from_then_on() {
    let later = Case {
        mode: "none",
        service: &["--early", "1000"],
        promise: Some(4),
        ..Case::default()
    };
    let (code, said) = ten_cuts(
        "promise",
        &Case {
            judge: &["--earlier", "3"],
            ..later
        },
    );
    assert_eq!(code, 0, "{said}");
    assert!(
        said.contains("before the promise, and not counted: ") && said.contains("lost="),
        "{said}"
    );
    // If nothing had gone before, the run would not have tried what it is for.
    let (code, said) = ten_cuts(
        "promise-idle",
        &Case {
            service: &[],
            judge: &["--earlier", "1"],
            ..later
        },
    );
    assert_eq!(code, 2, "{said}");
}

/// The other control: the service does all it can and the disk below it does
/// not keep what it says it kept. So is virtax without level disk.
#[test]
fn a_disk_that_lies_is_caught() {
    // Some cuts in a hundred fall behind the last answered write.
    let lies = Case {
        mode: "prefix",
        judge: &["--broken", "7"],
        lies: true,
        ..Case::default()
    };
    let (code, said) = ten_cuts("lies", &lies);
    assert_eq!(code, 0, "{said}");
    // Whole runs go here, and each later one takes the number of the first.
    let (code, said) = ten_cuts(
        "lies-all",
        &Case {
            mode: "none",
            judge: &["--broken", "10"],
            ..lies
        },
    );
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("split="), "a number was given twice: {said}");
}
