//! A scratch directory per test.

use std::path::PathBuf;

/// A new, empty directory named after the test, under the temp directory.
pub fn tmp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("bench-{}-{name}", std::process::id()));
    // A directory left by an earlier run with the same process id is emptied,
    // not reused. Failing to remove it is harmless: create_dir_all reports
    // anything that still blocks the directory.
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create the scratch directory");
    dir
}
