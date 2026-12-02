//! The database: WAL + memtable + leveled SSTables + manifest.
//!
//! Write path (one lock, one append): encode the batch, append it to the WAL
//! (fsync when `sync`), insert into the memtable, publish the sequence number.
//! A full memtable becomes immutable and a fresh WAL is started; the flush to
//! a level-0 table and every compaction run on the background thread.
//!
//! Read path (no lock held while reading): grab `Arc`s of the memtable, the
//! immutable memtable and the current [`Version`], then search them newest to
//! oldest. Flush/compaction publish a new `Version` atomically (eguan/ibs
//! style), so they never block readers and never make them wait for I/O
//! that is not theirs.
//!
//! Crash safety (hardware crash, not just process crash): a write that
//! returned `Ok` with `sync` is in an fsynced WAL whose directory entry is
//! fsynced; tables are fsynced before the manifest edit naming them is
//! fsynced; WALs are deleted only after that edit is durable. Any failure on
//! the write or background path is sticky (`Error::Background`): the engine
//! stops accepting writes instead of risking an inconsistent log.

use crate::batch::{SeqRange, WriteBatch};
use crate::env::{Env, LockGuard, OsEnv};
use crate::error::{Error, Result};
use crate::log::{self, LogWriter};
use crate::manifest::{self, FileKind, Manifest, file_name, parse_file_name};
use crate::memtable::Memtable;
use crate::merge::{Entry, GcFilter, Merge, Source, Visible};
use crate::sstable::{Table, TableBuilder, TableOptions};
use crate::txn::Transaction;
use crate::version::{Compaction, FileMeta, LevelOptions, NUM_LEVELS, Version, VersionEdit};
use parking_lot::{Condvar, Mutex};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::thread::JoinHandle;

#[derive(Clone)]
pub struct DbOptions {
    /// Filesystem layer (swap for [`crate::env::FaultEnv`] in simulations).
    pub env: Arc<dyn Env>,
    pub create_if_missing: bool,
    /// fsync the WAL on every write (survives power loss).
    pub sync: bool,
    /// Memtable size that triggers a flush.
    pub write_buffer_size: usize,
    /// Split compaction outputs at this size.
    pub target_file_size: u64,
    pub table: TableOptions,
    pub levels: LevelOptions,
    /// Start a fresh manifest once the current one exceeds this size.
    pub max_manifest_size: u64,
    /// Flush/compact on a background thread (else inline in the writer).
    pub background: bool,
}

impl Default for DbOptions {
    fn default() -> Self {
        DbOptions {
            env: Arc::new(OsEnv),
            create_if_missing: true,
            sync: true,
            write_buffer_size: 4 << 20,
            target_file_size: 2 << 20,
            table: TableOptions::default(),
            levels: LevelOptions {
                l0_trigger: 4,
                base_bytes: 10 << 20,
                multiplier: 10,
            },
            max_manifest_size: 64 << 20,
            background: true,
        }
    }
}

/// A consistent read view pinned at a sequence number. Compaction keeps
/// every version a live snapshot can see.
pub struct Snapshot {
    seq: u64,
    registry: Arc<Mutex<BTreeMap<u64, usize>>>,
}

impl Snapshot {
    pub fn sequence(&self) -> u64 {
        self.seq
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut r = self.registry.lock();
        let left = r.get_mut(&self.seq).map(|c| {
            *c -= 1;
            *c
        });
        if left == Some(0) {
            r.remove(&self.seq);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stats {
    pub last_sequence: u64,
    pub memtable_bytes: usize,
    pub files_per_level: Vec<usize>,
    pub bytes_per_level: Vec<u64>,
    pub flushes: u64,
    pub compactions: u64,
    pub trivial_moves: u64,
    pub live_snapshots: usize,
}

struct State {
    mem: Arc<Memtable>,
    /// WALs holding `mem`'s data (oldest first).
    mem_logs: Vec<u64>,
    imm: Option<Arc<Memtable>>,
    imm_logs: Vec<u64>,
    version: Arc<Version>,
}

impl State {
    fn min_log(&self) -> u64 {
        self.imm_logs.iter().chain(&self.mem_logs).copied().min().unwrap_or(0)
    }
}

struct Work {
    manifest: Manifest,
    cursor: [Vec<u8>; NUM_LEVELS],
}

#[derive(Default)]
struct Signal {
    pending: bool,
    shutdown: bool,
}

struct Inner {
    dir: PathBuf,
    env: Arc<dyn Env>,
    opts: DbOptions,
    writer: Mutex<LogWriter>,
    state: Mutex<State>,
    work: Mutex<Work>,
    next_file: AtomicU64,
    last_seq: AtomicU64,
    snapshots: Arc<Mutex<BTreeMap<u64, usize>>>,
    bg_error: Mutex<Option<Arc<crate::error::BackgroundError>>>,
    signal: Mutex<Signal>,
    cv: Condvar,
    flushes: AtomicU64,
    compactions: AtomicU64,
    trivial_moves: AtomicU64,
    _lock: LockGuard,
}

fn open_table(env: &dyn Env, dir: &Path, m: &FileMeta) -> Result<Arc<Table>> {
    let file = env.open(&dir.join(file_name(FileKind::Table, m.number)))?;
    Ok(Arc::new(Table::open(file)?))
}

/// Smallest key strictly greater than every key starting with `prefix`.
pub fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut v = prefix.to_vec();
    while let Some(last) = v.pop() {
        if last < 0xff {
            v.push(last + 1);
            return Some(v);
        }
    }
    None
}

impl Inner {
    fn path(&self, kind: FileKind, number: u64) -> PathBuf {
        self.dir.join(file_name(kind, number))
    }

    /// Record the first failure as sticky and return it as `Error::Background`.
    fn fail(&self, e: Error) -> Error {
        let mut sticky = self.bg_error.lock();
        Error::Background(
            sticky
                .get_or_insert_with(|| Arc::new(crate::error::BackgroundError(e)))
                .clone(),
        )
    }

    fn check_bg(&self) -> Result<()> {
        match &*self.bg_error.lock() {
            Some(e) => Err(Error::Background(e.clone())),
            None => Ok(()),
        }
    }

    fn parts(&self) -> (Arc<Memtable>, Option<Arc<Memtable>>, Arc<Version>) {
        let s = self.state.lock();
        (s.mem.clone(), s.imm.clone(), s.version.clone())
    }

    fn smallest_snapshot(&self) -> u64 {
        let last = self.last_seq.load(SeqCst);
        self.snapshots.lock().keys().next().copied().unwrap_or(last)
    }

    /// Newest `(seq, value)` of `key` visible at `snap`.
    fn lookup(&self, key: &[u8], snap: u64) -> Result<Option<(u64, Option<Vec<u8>>)>> {
        let (mem, imm, version) = self.parts();
        if let Some(hit) = mem.get(key, snap) {
            return Ok(Some(hit));
        }
        if let Some(hit) = imm.and_then(|m| m.get(key, snap)) {
            return Ok(Some(hit));
        }
        version.get(key, snap)
    }

    fn write_locked(&self, wal: &mut LogWriter, batch: &WriteBatch) -> Result<()> {
        self.check_bg()?;
        if batch.is_empty() {
            return Ok(());
        }
        let first = self
            .last_seq
            .load(SeqCst)
            .checked_add(1)
            .ok_or_else(|| Error::InvalidInput("sequence number exhausted".into()))?;
        let seqs = SeqRange::for_batch(first, batch)
            .ok_or_else(|| Error::InvalidInput("batch sequence range overflows u64".into()))?;
        if let Err(e) = wal.add(&batch.encode(first), self.opts.sync) {
            return Err(self.fail(e));
        }
        let mem = self.state.lock().mem.clone();
        mem.apply(seqs);
        self.last_seq.store(seqs.last(), SeqCst);
        if mem.approximate_size() >= self.opts.write_buffer_size {
            // The write itself is durable; a failed rotation only poisons
            // later writes.
            if let Err(e) = self.rotate(wal) {
                self.fail(e);
            }
        }
        Ok(())
    }

    /// Freeze the memtable and switch to a new WAL.
    fn rotate(&self, wal: &mut LogWriter) -> Result<()> {
        if self.state.lock().imm.is_some() {
            self.run_work()?; // write stall: the previous flush is still pending
        }
        let number = self.next_file.fetch_add(1, SeqCst);
        let file = self.env.create(&self.path(FileKind::Log, number))?;
        self.env.sync_dir(&self.dir)?;
        *wal = LogWriter::new(file);
        {
            let mut s = self.state.lock();
            let mem = std::mem::replace(&mut s.mem, Arc::new(Memtable::new()));
            s.imm = Some(mem);
            s.imm_logs = std::mem::replace(&mut s.mem_logs, vec![number]);
        }
        if self.opts.background {
            self.signal.lock().pending = true;
            self.cv.notify_one();
            return Ok(());
        }
        self.run_work()
    }

    /// Flush the immutable memtable, then compact until no level is over
    /// budget. Failures are sticky.
    fn run_work(&self) -> Result<()> {
        self.check_bg().and_then(|()| {
            let mut work = self.work.lock();
            self.do_work(&mut work).map_err(|e| self.fail(e))
        })
    }

    fn do_work(&self, work: &mut Work) -> Result<()> {
        self.flush_imm(work)?;
        loop {
            let version = self.state.lock().version.clone();
            let Some(c) = version.pick(&self.opts.levels, &mut work.cursor) else {
                return Ok(());
            };
            self.compact(work, c)?;
        }
    }

    fn new_table(&self) -> Result<(u64, TableBuilder)> {
        let number = self.next_file.fetch_add(1, SeqCst);
        let file = self.env.create(&self.path(FileKind::Table, number))?;
        Ok((number, TableBuilder::new(file, self.opts.table)))
    }

    fn finish_table(&self, (number, builder): (u64, TableBuilder)) -> Result<FileMeta> {
        let info = builder.finish()?;
        Ok(FileMeta {
            number,
            size: info.size,
            entries: info.entries,
            smallest: info.smallest,
            largest: info.largest,
        })
    }

    /// Write the entries `filter` keeps into new tables, splitting at
    /// `target_file_size` when `split` (never inside one user key).
    fn build_tables(
        &self,
        src: &mut dyn Iterator<Item = Result<Entry>>,
        filter: &mut GcFilter,
        split: bool,
    ) -> Result<Vec<FileMeta>> {
        let mut out = Vec::new();
        let mut cur: Option<(u64, TableBuilder)> = None;
        let mut last_key = Vec::new();
        for r in src {
            let e = r?;
            if !filter.keep(&e) {
                continue;
            }
            let table = match cur.take() {
                Some(t) if split && t.1.estimated_size() >= self.opts.target_file_size && e.key != last_key => {
                    out.push(self.finish_table(t)?);
                    self.new_table()?
                }
                Some(t) => t,
                None => self.new_table()?,
            };
            cur.insert(table).1.add(&e)?;
            last_key = e.key;
        }
        out.extend(cur.map(|t| self.finish_table(t)).transpose()?);
        Ok(out)
    }

    /// Open the new tables, make them and the edit durable, publish.
    fn install(&self, work: &mut Work, mut edit: VersionEdit, flushed_imm: bool) -> Result<()> {
        edit.next_file = Some(self.next_file.load(SeqCst));
        let base = self.state.lock().version.clone();
        let next = base.with_edit(&edit, &|m| open_table(self.env.as_ref(), &self.dir, m))?;
        self.env.sync_dir(&self.dir)?;
        work.manifest.append(&edit)?;
        {
            let mut s = self.state.lock();
            s.version = Arc::new(next);
            if flushed_imm {
                s.imm = None;
            }
        }
        if work.manifest.size() > self.opts.max_manifest_size {
            self.roll_manifest(work)?;
        }
        Ok(())
    }

    /// Replace the manifest by a fresh one holding a single snapshot.
    fn roll_manifest(&self, work: &mut Work) -> Result<()> {
        let number = self.next_file.fetch_add(1, SeqCst);
        let (version, min_log) = {
            let s = self.state.lock();
            (s.version.clone(), s.min_log())
        };
        let snapshot = VersionEdit {
            log_number: Some(min_log),
            next_file: Some(self.next_file.load(SeqCst)),
            last_seq: Some(self.last_seq.load(SeqCst)),
            ..version.snapshot_edit()
        };
        let fresh = Manifest::create(self.env.as_ref(), &self.dir, number, &snapshot)?;
        let old = std::mem::replace(&mut work.manifest, fresh);
        // Best-effort: a manifest that survives is ignored by recovery and removed then.
        let _ = self.env.remove(&self.path(FileKind::Manifest, old.number()));
        Ok(())
    }

    fn flush_imm(&self, work: &mut Work) -> Result<()> {
        let (imm, imm_logs, log_number) = {
            let s = self.state.lock();
            (s.imm.clone(), s.imm_logs.clone(), s.mem_logs.first().copied())
        };
        let Some(immutable_memtable) = imm else {
            return Ok(());
        };
        let mut src = immutable_memtable.entries(&[], None).into_iter().map(Ok);
        let mut filter = GcFilter::new(self.smallest_snapshot(), false);
        let files = self.build_tables(&mut src, &mut filter, false)?;
        // `None` keeps the current log number, which only makes recovery replay more WALs; it is never unsafe.
        let edit = VersionEdit {
            log_number,
            last_seq: Some(self.last_seq.load(SeqCst)),
            added: files.into_iter().map(|f| (0, f)).collect(),
            ..Default::default()
        };
        self.install(work, edit, true)?;
        for n in imm_logs {
            // Best-effort: a WAL that survives is no longer referenced, so recovery deletes it.
            let _ = self.env.remove(&self.path(FileKind::Log, n));
        }
        self.flushes.fetch_add(1, SeqCst);
        Ok(())
    }

    fn compact(&self, work: &mut Work, c: Compaction) -> Result<()> {
        let out_level = c.level + 1;
        let mut edit = VersionEdit::default();
        edit.deleted.extend(c.inputs.iter().map(|f| (c.level, f.meta.number)));
        edit.deleted.extend(c.next.iter().map(|f| (out_level, f.meta.number)));
        if c.inputs.len() == 1 && c.next.is_empty() {
            edit.added.push((out_level, c.inputs[0].meta.clone()));
            self.trivial_moves.fetch_add(1, SeqCst);
            return self.install(work, edit, false);
        }
        let all: Vec<_> = c.inputs.iter().chain(&c.next).cloned().collect();
        let sources: Vec<Source> = all
            .iter()
            .map(|f| Box::new(f.table.iter(&[], None)) as Source)
            .collect();
        let mut merge = Merge::new(sources);
        let mut filter = GcFilter::new(self.smallest_snapshot(), c.bottom);
        let files = self.build_tables(&mut merge, &mut filter, true)?;
        edit.added.extend(files.into_iter().map(|f| (out_level, f)));
        self.install(work, edit, false)?;
        for f in all {
            // Best-effort: an input table that survives is no longer in the version, so recovery deletes it.
            let _ = self.env.remove(&self.path(FileKind::Table, f.meta.number));
        }
        self.compactions.fetch_add(1, SeqCst);
        Ok(())
    }
}

fn background_loop(inner: Arc<Inner>) {
    loop {
        {
            let mut s = inner.signal.lock();
            while !s.pending && !s.shutdown {
                inner.cv.wait(&mut s);
            }
            if s.shutdown {
                return;
            }
            s.pending = false;
        }
        // Errors are sticky (stored in `bg_error`) and returned to every later writer, so nothing is lost here.
        let _ = inner.run_work();
    }
}

pub struct Db {
    inner: Arc<Inner>,
    bg: Option<JoinHandle<()>>,
}

impl Db {
    /// Open (and recover) the database in `dir`.
    pub fn open(dir: &Path, opts: DbOptions) -> Result<Db> {
        let env = opts.env.clone();
        if opts.create_if_missing {
            env.create_dir_all(dir)?;
        }
        let lock = env.lock(&dir.join("LOCK"))?;
        let state = match manifest::recover(env.as_ref(), dir)? {
            Some((_, state)) => state,
            None if opts.create_if_missing => VersionEdit::default(),
            None => return Err(Error::InvalidInput(format!("no database in {}", dir.display()))),
        };
        let log_number = state.log_number.unwrap_or(0);
        let mut last_seq = state.last_seq.unwrap_or(0);
        let version = Version::default().with_edit(&state, &|m| open_table(env.as_ref(), dir, m))?;
        let names = env.list(dir)?;
        let owned: Vec<(FileKind, u64)> = names.iter().filter_map(|n| parse_file_name(n)).collect();
        let mut next_file = owned
            .iter()
            .try_fold(state.next_file.unwrap_or(1), |next, (_, number)| {
                let after = number
                    .checked_add(1)
                    .ok_or_else(|| Error::corruption("database file number exhausted"))?;
                Ok::<u64, Error>(next.max(after))
            })?;
        let mut logs: Vec<u64> = owned
            .iter()
            .filter(|(k, n)| *k == FileKind::Log && *n >= log_number)
            .map(|f| f.1)
            .collect();
        logs.sort_unstable();
        // Replay surviving WALs; a torn tail ends each log's valid prefix,
        // corruption fails the open instead of dropping acknowledged writes.
        let mem = Memtable::new();
        for n in &logs {
            let name = file_name(FileKind::Log, *n);
            let data = env.read_all(&dir.join(&name))?;
            for rec in log::parse_checked(&data, &name)? {
                let (seq, batch) = WriteBatch::decode(rec)?;
                let seqs = SeqRange::for_batch(seq, &batch)
                    .ok_or_else(|| Error::corruption("write batch sequence range overflows u64"))?;
                mem.apply(seqs);
                if !batch.is_empty() {
                    last_seq = last_seq.max(seqs.last());
                }
            }
        }
        let wal_number = next_file;
        // The new WAL is newer than every surviving one, so it is the oldest only when none survive.
        let oldest_log = logs.first().copied().unwrap_or(wal_number);
        let manifest_number = wal_number
            .checked_add(1)
            .ok_or_else(|| Error::corruption("database file number exhausted"))?;
        next_file = manifest_number
            .checked_add(1)
            .ok_or_else(|| Error::corruption("database file number exhausted"))?;
        let wal = LogWriter::new(env.create(&dir.join(file_name(FileKind::Log, wal_number)))?);
        logs.push(wal_number);
        let snapshot = VersionEdit {
            log_number: Some(oldest_log),
            next_file: Some(next_file),
            last_seq: Some(last_seq),
            ..version.snapshot_edit()
        };
        let manifest = Manifest::create(env.as_ref(), dir, manifest_number, &snapshot)?;

        let live: Vec<u64> = snapshot.added.iter().map(|a| a.1.number).collect();
        for (kind, n) in owned {
            let dead = match kind {
                FileKind::Log => n < oldest_log,
                FileKind::Table => !live.contains(&n),
                FileKind::Manifest => n != manifest_number,
                FileKind::Temp => true,
            };
            if dead {
                // Best-effort: an unreferenced file that survives is retried at the next open.
                let _ = env.remove(&dir.join(file_name(kind, n)));
            }
        }
        let inner = Arc::new(Inner {
            dir: dir.to_path_buf(),
            env,
            writer: Mutex::new(wal),
            state: Mutex::new(State {
                mem: Arc::new(mem),
                mem_logs: logs,
                imm: None,
                imm_logs: Vec::new(),
                version: Arc::new(version),
            }),
            work: Mutex::new(Work {
                manifest,
                cursor: Default::default(),
            }),
            next_file: AtomicU64::new(next_file),
            last_seq: AtomicU64::new(last_seq),
            snapshots: Arc::default(),
            bg_error: Mutex::new(None),
            signal: Mutex::new(Signal::default()),
            cv: Condvar::new(),
            flushes: AtomicU64::new(0),
            compactions: AtomicU64::new(0),
            trivial_moves: AtomicU64::new(0),
            _lock: lock,
            opts,
        });
        let bg = inner.opts.background.then(|| {
            let i = inner.clone();
            std::thread::spawn(move || background_loop(i))
        });
        Ok(Db { inner, bg })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(key, value);
        self.write(&b)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let mut b = WriteBatch::new();
        b.delete(key);
        self.write(&b)
    }

    /// Apply `batch` atomically.
    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        let mut wal = self.inner.writer.lock();
        self.inner.write_locked(&mut wal, batch)
    }

    /// Commit `batch` only if none of `reads` changed after `read_seq`
    /// (optimistic concurrency control, FoundationDB-style).
    pub(crate) fn commit(&self, read_seq: u64, reads: &[Vec<u8>], batch: &WriteBatch) -> Result<()> {
        let mut wal = self.inner.writer.lock();
        for k in reads {
            if let Some((seq, _)) = self.inner.lookup(k, u64::MAX)?
                && seq > read_seq
            {
                return Err(Error::Conflict(format!(
                    "key {:?} changed at seq {seq} after read at {read_seq}",
                    String::from_utf8_lossy(k)
                )));
            }
        }
        self.inner.write_locked(&mut wal, batch)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_seq(key, self.inner.last_seq.load(SeqCst))
    }

    pub fn get_at(&self, key: &[u8], snapshot: &Snapshot) -> Result<Option<Vec<u8>>> {
        self.get_seq(key, snapshot.seq)
    }

    pub(crate) fn get_seq(&self, key: &[u8], seq: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.inner.lookup(key, seq)?.and_then(|(_, v)| v))
    }

    pub fn snapshot(&self) -> Snapshot {
        let mut r = self.inner.snapshots.lock();
        let seq = self.inner.last_seq.load(SeqCst);
        *r.entry(seq).or_insert(0) += 1;
        Snapshot {
            seq,
            registry: self.inner.snapshots.clone(),
        }
    }

    pub fn begin_transaction(&self) -> Transaction<'_> {
        Transaction::new(self, self.snapshot())
    }

    /// Lazy iterator over live `(key, value)` pairs with `start <= key < end`.
    pub fn iter(&self, start: &[u8], end: Option<&[u8]>) -> Visible {
        self.iter_seq(start, end, self.inner.last_seq.load(SeqCst))
    }

    pub fn iter_at(&self, snapshot: &Snapshot, start: &[u8], end: Option<&[u8]>) -> Visible {
        self.iter_seq(start, end, snapshot.seq)
    }

    fn iter_seq(&self, start: &[u8], end: Option<&[u8]>, seq: u64) -> Visible {
        let (mem, imm, version) = self.inner.parts();
        let mut sources: Vec<Source> = vec![Box::new(mem.entries(start, end).into_iter().map(Ok))];
        if let Some(immutable_memtable) = imm {
            sources.push(Box::new(immutable_memtable.entries(start, end).into_iter().map(Ok)));
        }
        sources.extend(version.sources(start, end));
        Visible::new(Merge::new(sources), seq)
    }

    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.iter(start, end).collect()
    }

    pub fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan(prefix, prefix_successor(prefix).as_deref())
    }

    /// Flush the memtable and run every pending compaction, synchronously.
    pub fn flush(&self) -> Result<()> {
        {
            let mut wal = self.inner.writer.lock();
            self.inner.check_bg()?;
            if !self.inner.state.lock().mem.is_empty() {
                self.inner.rotate(&mut wal).map_err(|e| self.inner.fail(e))?;
            }
        }
        self.inner.run_work()
    }

    /// fsync the WAL (only useful with `sync == false`).
    pub fn sync(&self) -> Result<()> {
        self.inner.writer.lock().sync()
    }

    pub fn stats(&self) -> Stats {
        let version = self.inner.state.lock().version.clone();
        Stats {
            last_sequence: self.inner.last_seq.load(SeqCst),
            memtable_bytes: self.inner.state.lock().mem.approximate_size(),
            files_per_level: version.levels.iter().map(Vec::len).collect(),
            bytes_per_level: (0..NUM_LEVELS).map(|l| version.level_bytes(l)).collect(),
            flushes: self.inner.flushes.load(SeqCst),
            compactions: self.inner.compactions.load(SeqCst),
            trivial_moves: self.inner.trivial_moves.load(SeqCst),
            live_snapshots: self.inner.snapshots.lock().values().sum(),
        }
    }

    pub fn num_files(&self) -> usize {
        self.inner.state.lock().version.num_files()
    }

    /// The sticky background error, if any.
    pub fn background_error(&self) -> Option<Arc<crate::error::BackgroundError>> {
        self.inner.bg_error.lock().clone()
    }

    /// Sync the WAL, stop the background thread and report any sticky error.
    pub fn close(self) -> Result<()> {
        self.sync()?;
        self.inner.check_bg()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.inner.signal.lock().shutdown = true;
        self.inner.cv.notify_all();
        if let Some(h) = self.bg.take() {
            // Best-effort shutdown: Drop cannot return a worker panic, but must still join it.
            let _ = h.join();
        }
    }
}
