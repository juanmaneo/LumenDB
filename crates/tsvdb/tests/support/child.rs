//! Runs one test of this binary again in a child process, under a shell
//! `ulimit`, so that the operating system refuses what the code asks for. The
//! child learns its case from `LUMEN_CASE`; the parent checks its outcome.

use std::process::{Command, Output};

const CASE_VAR: &str = "LUMEN_CASE";

/// The case this process runs, when it is a child.
pub fn case() -> Option<String> {
    std::env::var(CASE_VAR).ok()
}

/// Runs the test `test` in a child process that may not start another
/// process or thread (`ulimit -u 1` refuses every new one of this user).
pub fn without_new_threads(test: &str, case: &str) -> Output {
    let exe = std::env::current_exe().expect("the test binary has a path");
    Command::new("sh")
        .arg("-c")
        .arg(format!(
            "ulimit -u 1; exec \"$0\" --exact {test} --nocapture --test-threads=1"
        ))
        .arg(exe)
        .env(CASE_VAR, case)
        .output()
        .expect("sh runs the test binary")
}
