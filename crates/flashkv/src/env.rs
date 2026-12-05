//! Pluggable filesystem environment (LevelDB's `Env`).
//!
//! Every byte flashkv persists goes through [`Env`], which makes the engine
//! modular (FoundationDB-style: swap the storage layer) and lets tests run a
//! deterministic fault simulation with [`FaultEnv`]:
//!
//! - `fail_after(n)`: the n-th I/O operation and every later one fails, like a
//!   disk that dies mid-flight;
//! - `crash()`: emulates a *hardware* crash / power loss — every file loses
//!   the bytes that were not `sync`ed and files created since the last
//!   directory sync disappear.
//!
//! Files are read with positional reads (`pread`), never mmap: a truncated or
//! corrupt file yields an `Err`, never a SIGBUS, and there is no map size to
//! outgrow (the classic LMDB `MDB_MAP_FULL` failure).

use parking_lot::Mutex;
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Append-only file (WAL, SSTable under construction, manifest).
pub trait WritableFile: Send {
    fn append(&mut self, data: &[u8]) -> io::Result<()>;
    /// Make every appended byte durable (`fdatasync`).
    fn sync(&mut self) -> io::Result<()>;
}

/// Immutable file read with positional reads.
pub trait RandomAccessFile: Send + Sync {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Opaque guard holding an exclusive lock on a database directory.
pub type LockGuard = Box<dyn Any + Send + Sync>;

pub trait Env: Send + Sync {
    /// Create (or truncate) a file for appending.
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>>;
    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>>;
    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove(&self, path: &Path) -> io::Result<()>;
    /// File names (not paths) inside `dir`.
    fn list(&self, dir: &Path) -> io::Result<Vec<String>>;
    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;
    /// Make directory entries (creates, renames, deletes) durable.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    /// Exclusive advisory lock; held until the guard is dropped.
    fn lock(&self, path: &Path) -> io::Result<LockGuard>;
}

/// The real operating-system filesystem.
#[derive(Clone, Copy, Debug, Default)]
pub struct OsEnv;

struct OsWritable(File);

impl WritableFile for OsWritable {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        self.0.write_all(data)
    }
    fn sync(&mut self) -> io::Result<()> {
        self.0.sync_data()
    }
}

struct OsRandom {
    file: File,
    len: u64,
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

impl RandomAccessFile for OsRandom {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        read_exact_at(&self.file, buf, offset)
    }
    fn len(&self) -> u64 {
        self.len
    }
}

impl Env for OsEnv {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        let f = OpenOptions::new().write(true).create(true).truncate(true).open(path)?;
        Ok(Box::new(OsWritable(f)))
    }
    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        File::open(path).and_then(|file| {
            file.metadata()
                .map(|meta| Arc::new(OsRandom { file, len: meta.len() }) as Arc<dyn RandomAccessFile>)
        })
    }
    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        fs::read(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        fs::read_dir(dir)?
            .map(|entry_result| entry_result.map(|entry| entry.file_name().to_string_lossy().into_owned()))
            .collect()
    }
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)
    }
    #[cfg(unix)]
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        File::open(dir).and_then(|d| d.sync_all())
    }
    // std cannot open a directory for `sync_all` on Windows (it needs backup
    // semantics), so directory entries are not fsynced there: renames and new
    // files are not guaranteed durable across power loss. A missing path still
    // fails, as on Unix.
    #[cfg(windows)]
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        fs::metadata(dir).map(|_| ())
    }
    fn lock(&self, path: &Path) -> io::Result<LockGuard> {
        let f = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
        f.try_lock().map_err(|error| {
            let io_error = io::Error::from(error);
            io::Error::new(io_error.kind(), format!("{}: {io_error}", path.display()))
        })?;
        Ok(Box::new(f))
    }
}

#[derive(Default)]
struct FaultState {
    /// Durable length of every file written through this env.
    synced: HashMap<PathBuf, u64>,
    /// Files whose directory entry is not yet durable.
    unsynced_creates: HashSet<PathBuf>,
    /// Renames not yet made durable: destination and its previous content.
    unsynced_renames: Vec<(PathBuf, Option<Vec<u8>>)>,
}

struct FaultShared {
    inner: Arc<dyn Env>,
    ops: AtomicU64,
    fail_at: AtomicU64,
    state: Mutex<FaultState>,
}

impl FaultShared {
    fn tick(&self) -> io::Result<()> {
        let n = self.ops.fetch_add(1, Ordering::SeqCst);
        if n >= self.fail_at.load(Ordering::SeqCst) {
            return Err(io::Error::other(InjectedFault { op: n }));
        }
        Ok(())
    }
}

/// The error a fault-injecting [`Env`] returns at the operation it fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("injected fault at op {op}")]
pub struct InjectedFault {
    /// Zero-based index of the failed operation.
    pub op: u64,
}

/// Fault-injecting wrapper around another [`Env`] (deterministic simulation).
#[derive(Clone)]
pub struct FaultEnv(Arc<FaultShared>);

impl FaultEnv {
    pub fn new(inner: Arc<dyn Env>) -> Self {
        FaultEnv(Arc::new(FaultShared {
            inner,
            ops: AtomicU64::new(0),
            fail_at: AtomicU64::new(u64::MAX),
            state: Mutex::new(FaultState::default()),
        }))
    }

    /// Number of I/O operations performed so far.
    pub fn ops(&self) -> u64 {
        self.0.ops.load(Ordering::SeqCst)
    }

    /// Let `n` more operations succeed, then fail every following one.
    pub fn fail_after(&self, n: u64) {
        self.0.fail_at.store(self.ops().saturating_add(n), Ordering::SeqCst);
    }

    /// Stop injecting faults.
    pub fn heal(&self) {
        self.0.fail_at.store(u64::MAX, Ordering::SeqCst);
    }

    /// Simulate power loss: undo renames and delete created files that were
    /// never made durable by `sync_dir`, and truncate every file to its last
    /// synced length.
    pub fn crash(&self) -> io::Result<()> {
        let mut guard = self.0.state.lock();
        let st = &mut *guard;
        while let Some((to, prev)) = st.unsynced_renames.pop() {
            st.synced.remove(&to);
            match prev {
                Some(bytes) => fs::write(&to, bytes)?,
                // Best-effort: the rename is already undone; a stale copy is removed by recovery.
                None => {
                    let _ = fs::remove_file(&to);
                }
            }
        }
        for p in st.unsynced_creates.drain() {
            st.synced.remove(&p);
            // Best-effort: simulating a crash, a file that cannot be removed is still unsynced.
            let _ = fs::remove_file(&p);
        }
        for (p, len) in st.synced.iter() {
            match OpenOptions::new().write(true).open(p) {
                Ok(f) => f.set_len(*len)?,
                // The file was removed outside this env, so there is nothing left to truncate.
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

struct FaultWritable {
    env: Arc<FaultShared>,
    path: PathBuf,
    file: Box<dyn WritableFile>,
    written: u64,
}

impl WritableFile for FaultWritable {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        self.env.tick()?;
        self.file.append(data)?;
        self.written += data.len() as u64;
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        self.env.tick()?;
        self.file.sync()?;
        self.env.state.lock().synced.insert(self.path.clone(), self.written);
        Ok(())
    }
}

struct FaultRandom {
    env: Arc<FaultShared>,
    file: Arc<dyn RandomAccessFile>,
}

impl RandomAccessFile for FaultRandom {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.env.tick()?;
        self.file.read_at(buf, offset)
    }
    fn len(&self) -> u64 {
        self.file.len()
    }
}

impl Env for FaultEnv {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        self.0.tick()?;
        let file = self.0.inner.create(path)?;
        let mut st = self.0.state.lock();
        st.synced.insert(path.to_path_buf(), 0);
        st.unsynced_creates.insert(path.to_path_buf());
        Ok(Box::new(FaultWritable {
            env: self.0.clone(),
            path: path.to_path_buf(),
            file,
            written: 0,
        }))
    }
    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        self.0.tick()?;
        let file = self.0.inner.open(path)?;
        Ok(Arc::new(FaultRandom {
            env: self.0.clone(),
            file,
        }))
    }
    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.0.tick()?;
        self.0.inner.read_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.0.tick()?;
        let prev = match fs::read(to) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        self.0.inner.rename(from, to)?;
        let mut st = self.0.state.lock();
        if let Some(len) = st.synced.remove(from) {
            st.synced.insert(to.to_path_buf(), len);
        }
        st.unsynced_creates.remove(from);
        st.unsynced_renames.push((to.to_path_buf(), prev));
        Ok(())
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        self.0.tick()?;
        self.0.inner.remove(path)?;
        let mut st = self.0.state.lock();
        st.synced.remove(path);
        st.unsynced_creates.remove(path);
        Ok(())
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.0.tick()?;
        self.0.inner.list(dir)
    }
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.0.tick()?;
        self.0.inner.create_dir_all(dir)
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.0.tick()?;
        self.0.inner.sync_dir(dir)?;
        let mut st = self.0.state.lock();
        st.unsynced_creates.retain(|p| p.parent() != Some(dir));
        st.unsynced_renames.retain(|(p, _)| p.parent() != Some(dir));
        Ok(())
    }
    fn lock(&self, path: &Path) -> io::Result<LockGuard> {
        self.0.tick()?;
        self.0.inner.lock(path)
    }
}
