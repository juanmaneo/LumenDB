//! Runs one test of this binary again in a child process, under a bash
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
///
/// `ulimit -u` is not POSIX, so this needs bash rather than `sh` (dash rejects
/// it and would run the child unrestricted). A child that cannot apply the
/// limit exits before running the test.
pub fn without_new_threads(test: &str, case: &str) -> Output {
    let exe = std::env::current_exe().expect("the test binary has a path");
    Command::new("bash")
        .arg("-c")
        .arg(format!(
            "ulimit -u 1 || exit 3; exec \"$0\" --exact {test} --nocapture --test-threads=1"
        ))
        .arg(exe)
        .env(CASE_VAR, case)
        .output()
        .expect("bash runs the test binary")
}
