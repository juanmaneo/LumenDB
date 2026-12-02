//! An environment whose reads are slow, and which can be armed to make a read
//! panic on the thread that built it, or on any other thread. Each test
//! binary includes this file on its own, so every helper here is used by it.

use flashkv::env::{Env, LockGuard, OsEnv, RandomAccessFile, WritableFile};
use parking_lot::Mutex;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::thread::{self, ThreadId};
use std::time::Duration;

/// Where a read panics once the environment is armed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Panic {
    Never,
    /// On a thread other than the one that built the environment.
    OffOwner,
}

struct Shared {
    delay: Duration,
    owner: ThreadId,
    panic: Mutex<Panic>,
}

/// An `Env` on the real file system where every read sleeps for `delay`
/// first, so that parallel work is worth sharing out.
pub struct SlowReads(Arc<Shared>);

impl SlowReads {
    pub fn new(delay: Duration, panic: Panic) -> SlowReads {
        SlowReads(Arc::new(Shared {
            delay,
            owner: thread::current().id(),
            panic: Mutex::new(panic),
        }))
    }

    /// Changes where reads panic from now on, including reads of files that
    /// are already open.
    pub fn arm(&self, panic: Panic) {
        *self.0.panic.lock() = panic;
    }
}

struct SlowFile {
    inner: Arc<dyn RandomAccessFile>,
    shared: Arc<Shared>,
}

impl RandomAccessFile for SlowFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let on_owner = thread::current().id() == self.shared.owner;
        let panic = *self.shared.panic.lock();
        if panic == Panic::OffOwner && !on_owner {
            panic!("injected panic while reading");
        }
        thread::sleep(self.shared.delay);
        self.inner.read_at(buf, offset)
    }

    fn len(&self) -> u64 {
        self.inner.len()
    }
}

impl Env for SlowReads {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        OsEnv.create(path)
    }

    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        Ok(Arc::new(SlowFile {
            inner: OsEnv.open(path)?,
            shared: Arc::clone(&self.0),
        }))
    }

    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        OsEnv.read_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        OsEnv.rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        OsEnv.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        OsEnv.list(dir)
    }

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        OsEnv.create_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        OsEnv.sync_dir(dir)
    }

    fn lock(&self, path: &Path) -> io::Result<LockGuard> {
        OsEnv.lock(path)
    }
}
