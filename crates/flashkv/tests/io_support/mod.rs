use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

/// A fresh directory for one test run, unique within this test process.
pub fn temp_dir(label: &str) -> io::Result<PathBuf> {
    let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("lumen-flashkv-{label}-{}-{sequence}", std::process::id()));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}
