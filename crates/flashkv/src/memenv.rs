//! In-memory [`Env`] for deterministic simulation, in the style of
//! TigerBeetle's VOPR. There is no disk I/O, so thousands of seeded runs take
//! seconds, and every fault is chosen by the caller, typically from a seeded
//! PRNG.
//!
//! A file is an inode: its bytes and how many of them are synced. A directory
//! entry maps a path to an inode, and there are two views of the entries:
//! `live`, what the running process sees, and `durable`, what survives a
//! power loss. `sync` on a file makes its bytes durable, `sync_dir` makes the
//! directory's creates, renames and removes durable. Recreating an existing
//! file truncates it in place, durably: the strict reading of `O_TRUNC`.
//! Directories are durable as soon as they are created.
//!
//! Faults:
//! - [`MemEnv::crash`]: power loss. The live view reverts to the durable one,
//!   and every file keeps its synced bytes plus a prefix of the unsynced ones
//!   whose length the caller picks (a torn write).
//! - [`MemEnv::flip_bit`]: silent corruption (bit rot, a misdirected write).
//! - [`MemEnv::fail_after`]: the n-th operation and every later one fail.
//!
//! Handles of a crashed process must be dropped before it restarts: locks are
//! released by their guards.

use crate::env::{Env, InjectedFault, LockGuard, RandomAccessFile, WritableFile};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Default)]
struct FileData {
    bytes: Vec<u8>,
    synced: usize,
}

type Inode = Arc<Mutex<FileData>>;

struct Fs {
    live: BTreeMap<PathBuf, Inode>,
    durable: BTreeMap<PathBuf, Inode>,
    dirs: BTreeSet<PathBuf>,
    locks: BTreeSet<PathBuf>,
    ops: u64,
    fail_at: u64,
    injected: u64,
}

impl Fs {
    fn tick(&mut self) -> io::Result<()> {
        let n = self.ops;
        self.ops += 1;
        if n >= self.fail_at {
            self.injected += 1;
            return Err(io::Error::new(io::ErrorKind::Other, InjectedFault { op: n }));
        }
        Ok(())
    }

    fn file(&self, path: &Path) -> io::Result<&Inode> {
        self.live.get(path).ok_or_else(|| not_found(path))
    }

    fn dir(&self, dir: &Path) -> io::Result<()> {
        match self.dirs.contains(dir) {
            true => Ok(()),
            false => Err(not_found(dir)),
        }
    }
}

fn not_found(path: &Path) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("{}: not found", path.display()))
}

fn parent(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) => parent,
        None => Path::new(""),
    }
}

/// The in-memory file system; clones share it.
#[derive(Clone)]
pub struct MemEnv(Arc<Mutex<Fs>>);

impl Default for MemEnv {
    fn default() -> Self {
        MemEnv(Arc::new(Mutex::new(Fs {
            live: BTreeMap::new(),
            durable: BTreeMap::new(),
            dirs: BTreeSet::new(),
            locks: BTreeSet::new(),
            ops: 0,
            fail_at: u64::MAX,
            injected: 0,
        })))
    }
}

impl MemEnv {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of operations performed so far.
    pub fn ops(&self) -> u64 {
        self.0.lock().ops
    }

    /// Let `n` more operations succeed, then fail every following one.
    pub fn fail_after(&self, n: u64) {
        let mut fs = self.0.lock();
        fs.fail_at = fs.ops.saturating_add(n);
    }

    /// Operations failed by [`MemEnv::fail_after`] since the last heal.
    pub fn injected(&self) -> u64 {
        self.0.lock().injected
    }

    /// Stop injecting faults and reset the injected count.
    pub fn heal(&self) {
        let mut fs = self.0.lock();
        fs.fail_at = u64::MAX;
        fs.injected = 0;
    }

    /// Power loss. Entries that `sync_dir` never made durable are undone, and
    /// each file keeps its synced bytes plus `torn(unsynced)` more (clamped).
    pub fn crash(&self, torn: &mut dyn FnMut(usize) -> usize) {
        let mut fs = self.0.lock();
        fs.live = fs.durable.clone();
        for inode in fs.durable.values() {
            let mut f = inode.lock();
            let unsynced = f.bytes.len() - f.synced;
            let keep = f.synced + torn(unsynced).min(unsynced);
            f.bytes.truncate(keep);
            f.synced = keep;
        }
    }

    /// Flips bit `bit` of `path` (bit 0 is the low bit of byte 0), in place:
    /// both the live and the durable content change.
    pub fn flip_bit(&self, path: &Path, bit: u64) -> io::Result<()> {
        let fs = self.0.lock();
        let mut f = fs.file(path)?.lock();
        let byte = (bit / 8) as usize;
        match f.bytes.get_mut(byte) {
            Some(b) => {
                *b ^= 1 << (bit % 8);
                Ok(())
            }
            None => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{}: bit {bit} is past the end", path.display()),
            )),
        }
    }
}

struct MemWritable {
    fs: Arc<Mutex<Fs>>,
    inode: Inode,
}

impl WritableFile for MemWritable {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        self.fs.lock().tick()?;
        self.inode.lock().bytes.extend_from_slice(data);
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        self.fs.lock().tick()?;
        let mut f = self.inode.lock();
        f.synced = f.bytes.len();
        Ok(())
    }
}

struct MemRandom {
    fs: Arc<Mutex<Fs>>,
    bytes: Vec<u8>,
}

impl RandomAccessFile for MemRandom {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.fs.lock().tick()?;
        let start = offset.min(self.bytes.len() as u64) as usize;
        match self.bytes[start..].get(..buf.len()) {
            Some(src) => {
                buf.copy_from_slice(src);
                Ok(())
            }
            None => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "read past the end")),
        }
    }
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
}

struct MemLock {
    fs: Arc<Mutex<Fs>>,
    path: PathBuf,
}

impl Drop for MemLock {
    fn drop(&mut self) {
        self.fs.lock().locks.remove(&self.path);
    }
}

impl Env for MemEnv {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        let mut fs = self.0.lock();
        fs.tick()?;
        fs.dir(parent(path))?;
        let inode = match fs.live.get(path) {
            Some(inode) => {
                *inode.lock() = FileData::default();
                inode.clone()
            }
            None => {
                let inode = Inode::default();
                fs.live.insert(path.to_path_buf(), inode.clone());
                inode
            }
        };
        Ok(Box::new(MemWritable {
            fs: self.0.clone(),
            inode,
        }))
    }
    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        let mut fs = self.0.lock();
        fs.tick()?;
        let bytes = fs.file(path)?.lock().bytes.clone();
        Ok(Arc::new(MemRandom {
            fs: self.0.clone(),
            bytes,
        }))
    }
    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        let mut fs = self.0.lock();
        fs.tick()?;
        let bytes = fs.file(path)?.lock().bytes.clone();
        Ok(bytes)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.tick()?;
        fs.dir(parent(to))?;
        let inode = fs.live.remove(from).ok_or_else(|| not_found(from))?;
        fs.live.insert(to.to_path_buf(), inode);
        Ok(())
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.tick()?;
        fs.live.remove(path).map(drop).ok_or_else(|| not_found(path))
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        let mut fs = self.0.lock();
        fs.tick()?;
        fs.dir(dir)?;
        let paths = fs
            .live
            .keys()
            .filter(|path| parent(path) == dir)
            .chain(fs.dirs.iter().filter(|path| *path != dir && parent(path) == dir));
        let entries = paths
            .filter_map(|path| path.file_name().map(|name| name.to_string_lossy().into_owned()))
            .collect::<BTreeSet<_>>();
        Ok(entries.into_iter().collect())
    }
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.tick()?;
        fs.dirs.extend(dir.ancestors().map(Path::to_path_buf));
        Ok(())
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let mut fs = self.0.lock();
        fs.tick()?;
        fs.dir(dir)?;
        let filesystem = &mut *fs;
        filesystem.durable.retain(|p, _| parent(p) != dir);
        for (p, inode) in filesystem.live.iter().filter(|(p, _)| parent(p) == dir) {
            filesystem.durable.insert(p.clone(), inode.clone());
        }
        Ok(())
    }
    fn lock(&self, path: &Path) -> io::Result<LockGuard> {
        let mut fs = self.0.lock();
        fs.tick()?;
        if !fs.locks.insert(path.to_path_buf()) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("{} is locked", path.display()),
            ));
        }
        Ok(Box::new(MemLock {
            fs: self.0.clone(),
            path: path.to_path_buf(),
        }))
    }
}
