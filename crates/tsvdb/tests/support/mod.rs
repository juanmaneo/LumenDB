//! Fixtures shared by the tsvdb integration tests.

use flashkv::env::{Env, LockGuard, RandomAccessFile, WritableFile};
use flashkv::memenv::MemEnv;
use lumen_tsvdb::DbOptions;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// An in-memory environment whose appends panic while it is armed, to test a
/// thread that dies in the middle of a write.
pub struct PanicOnAppend {
    inner: MemEnv,
    armed: Arc<AtomicBool>,
}

impl PanicOnAppend {
    pub fn new() -> Self {
        PanicOnAppend {
            inner: MemEnv::new(),
            armed: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    pub fn disarm(&self) {
        self.armed.store(false, Ordering::SeqCst);
    }
}

struct PanickingFile {
    inner: Box<dyn WritableFile>,
    armed: Arc<AtomicBool>,
}

impl WritableFile for PanickingFile {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        if self.armed.load(Ordering::SeqCst) {
            panic!("injected panic while appending");
        }
        self.inner.append(data)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.inner.sync()
    }
}

impl Env for PanicOnAppend {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        Ok(Box::new(PanickingFile {
            inner: self.inner.create(path)?,
            armed: Arc::clone(&self.armed),
        }))
    }

    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        self.inner.open(path)
    }

    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.read_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.inner.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.inner.list(dir)
    }

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.inner.create_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.inner.sync_dir(dir)
    }

    fn lock(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock(path)
    }
}

/// Options for a single-threaded database on `env`, merging two chunks.
pub fn options(env: Arc<dyn Env>) -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env,
            background: false,
            ..Default::default()
        },
        compact_min_chunks: 2,
        threads: 1,
        ..Default::default()
    }
}

/// The path of a database that lives only in the environment.
pub fn db_path() -> PathBuf {
    PathBuf::from("compaction-failure")
}
