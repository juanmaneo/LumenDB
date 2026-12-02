//! A scratch directory and the options most tests share. Each test binary
//! includes this file on its own, so every helper here is used by all of them.

use std::path::{Path, PathBuf};
use tsvdb::{DbOptions, FieldValue, Point};

/// A directory under the system temp dir, removed when dropped.
pub struct Scratch(PathBuf);

impl Scratch {
    pub fn new(name: &str) -> Scratch {
        let path = std::env::temp_dir().join(format!("tsvdb-{}-{name}", std::process::id()));
        // A leftover of an earlier run is removed; on a clean machine there is none.
        let _ = std::fs::remove_dir_all(&path);
        Scratch(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // Best-effort cleanup: a failure only leaves files in the temp dir.
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Options for a database on the real file system with no background work
/// and no automatic flush.
pub fn opts() -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            background: false,
            sync: false,
            ..Default::default()
        },
        flush_points: 1_000_000,
        chunk_points: 0,
        ..Default::default()
    }
}

/// A point of the `cpu` measurement with a float `usage` field.
pub fn cpu(host: &str, ts: i64, value: f64) -> Point {
    Point::new("cpu")
        .tag("host", host)
        .field("usage", FieldValue::Float(value))
        .at(ts)
}
