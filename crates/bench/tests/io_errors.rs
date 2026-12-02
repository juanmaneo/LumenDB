//! A full disk on the output streams of the `bench` binary, through real processes.

#[path = "support/scratch.rs"]
mod scratch;

use std::fs::OpenOptions;
use std::process::{Command, Output, Stdio};

use scratch::tmp;

/// A stream whose every write fails with `ENOSPC`.
fn full_disk() -> Stdio {
    let file = OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .expect("open /dev/full");
    Stdio::from(file)
}

fn run_with_full_stdout(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_bench"))
        .args(args)
        .stdout(full_disk())
        .stderr(Stdio::piped())
        .output()
        .expect("run the bench binary")
}

#[test]
fn help_that_cannot_be_printed_is_reported_on_stderr() {
    let output = run_with_full_stdout(&["help"]);
    assert_eq!(output.status.code(), Some(2), "exit code");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("error: "), "{stderr}");
    assert!(stderr.contains("No space left on device"), "{stderr}");
}

#[test]
fn error_that_cannot_be_printed_still_fails_the_process() {
    let output = Command::new(env!("CARGO_BIN_EXE_bench"))
        .arg("frobnicate")
        .stdout(Stdio::piped())
        .stderr(full_disk())
        .output()
        .expect("run the bench binary");
    assert_eq!(output.status.code(), Some(1), "exit code");
}

#[test]
fn node_that_cannot_announce_itself_exits_with_an_error() {
    let dir = tmp("io-errors-serve");
    let dir_text = dir.display().to_string();
    let output = run_with_full_stdout(&[
        "serve",
        "--id",
        "1",
        "--dir",
        &dir_text,
        "--raft",
        "127.0.0.1:0",
        "--client",
        "127.0.0.1:0",
    ]);
    assert_eq!(output.status.code(), Some(2), "exit code");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("announcing node"), "{stderr}");
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}
