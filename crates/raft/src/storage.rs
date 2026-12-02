//! Durable Raft state: current term, vote and log.
//!
//! [`FileStorage`] goes through flashkv's [`Env`], so the same deterministic
//! fault-injection / power-loss simulation that covers the KV engine covers
//! Raft persistence too. Layout of the storage directory:
//!
//! - `raft.state`: two identical CRC-framed copies of the record
//!   `term | voted flag | voted | log gen | recovering flag | snapshot index |
//!   snapshot term`, replaced atomically (write tmp, sync, rename, sync dir);
//! - `raft-<gen>.log`: CRC-framed batches of entries, each batch is one record
//!   (all or nothing). Appends go to the tail with a single write + sync. It
//!   holds only the entries after the snapshot;
//! - `raft-snap-<index>.snap`: the snapshot of the state machine that covers
//!   every entry up to `index`, one CRC-framed record, named by index so that
//!   a log rewrite never copies it. It is written and synced before the state
//!   file points at it. Any other `.log` or `.snap` file is garbage from an
//!   interrupted rewrite or compaction and is removed at the next open.
//!
//! A batch that truncates the log (Raft conflict resolution), as well as every
//! open, rewrites the whole log into `raft-<gen+1>.log` and only then points
//! `raft.state` at it, so a crash at any point leaves either the old or the new
//! log in effect, never a mix, and a torn tail is dropped at the next open.
//! Everything is durable *before* memory is updated: an `Ok` means the vote or
//! entries survive a power loss, so a node never votes twice in one term.
//!
//! Storage faults follow TigerBeetle's model and protocol-aware recovery
//! (Alagappan et al., FAST '18). A crash can only tear the last write, which
//! was never acknowledged, so a torn log tail is dropped. Anything else, such
//! as a bit flip in an acknowledged batch, may have lost entries this node
//! acknowledged or voted on. Then the intact prefix is kept and the node is
//! marked [`DurableState::recovering`] (durably, in the same atomic state
//! update that installs the repaired log) until it has copied a leader's log;
//! see [`crate::Node`]. The term and vote cannot be re-learned from peers, so
//! the state file holds two copies: either intact copy is used, and when both
//! are intact they must agree. A state file with no intact copy fails the open.
//! The copies guard against silent corruption, not unreadable sectors: both
//! are read in one call. A snapshot file that fails its checksum loses the
//! applied prefix, which only a leader can restore: the node starts from an
//! empty log, marked recovering, and receives the leader's snapshot or log. A
//! missing snapshot or log file fails the open instead.

use crate::error::{Error, Result};
use crate::log::{decode_voters, encode_voters, EntryKind, Log, LogEntry};
use crate::{Index, NodeId, Term};
use flashkv::codec::Decoder;
use flashkv::env::{Env, LockGuard, OsEnv};
use flashkv::log::{frame, parse, tail, LogWriter, Tail};
use flashkv::varint::{put_len_prefixed, put_uvarint64};
use parking_lot::Mutex;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A snapshot of the state machine: the effect of every entry up to `index`
/// (whose term was `term`). What `data` holds is up to the application. The
/// cluster configuration at `index` is part of it, as the log entries that
/// set it are gone (empty: the log never had a configuration entry, and the
/// node's own configured voters apply).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub index: Index,
    pub term: Term,
    pub voters: Vec<NodeId>,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DurableState {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    /// Entries after the snapshot, if there is one: `log.base_index()` and
    /// `log.base_term()` are the snapshot's index and term.
    pub log: Log,
    /// The log was damaged and may miss entries this node acknowledged: it
    /// must not vote or campaign until it has caught up with a leader.
    pub recovering: bool,
    pub snapshot: Option<Arc<Snapshot>>,
}

/// Persistence used by [`crate::Node`]. Implementations must make every
/// successful call durable and leave the state unchanged on `Err`.
pub trait Storage: Send + Sync {
    fn load(&self) -> Result<DurableState>;
    fn save_vote(&self, term: Term, voted_for: Option<NodeId>) -> Result<()>;
    /// Raft AppendEntries semantics, see [`Log::append`].
    fn append_entries(&self, entries: &[LogEntry]) -> Result<()>;
    /// Clears [`DurableState::recovering`].
    fn mark_repaired(&self) -> Result<()>;
    /// Makes `snapshot` the base of the log, see [`Log::install_snapshot`]:
    /// the entries after it are kept only if the log agrees with it. Fails
    /// unless it is above the current base.
    fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> Result<()>;
}

/// Volatile storage for tests and simulations.
#[derive(Default)]
pub struct MemoryStorage {
    state: Mutex<DurableState>,
}

impl MemoryStorage {
    pub fn new() -> Arc<Self> {
        Arc::new(MemoryStorage::default())
    }

    /// Storage pre-loaded with `state` (e.g. to simulate a restart).
    pub fn with_state(state: DurableState) -> Arc<Self> {
        Arc::new(MemoryStorage {
            state: Mutex::new(state),
        })
    }
}

impl Storage for MemoryStorage {
    fn load(&self) -> Result<DurableState> {
        Ok(self.state.lock().clone())
    }
    fn save_vote(&self, term: Term, voted_for: Option<NodeId>) -> Result<()> {
        let mut s = self.state.lock();
        s.term = term;
        s.voted_for = voted_for;
        Ok(())
    }
    fn append_entries(&self, entries: &[LogEntry]) -> Result<()> {
        self.state.lock().log.append(entries)
    }
    fn mark_repaired(&self) -> Result<()> {
        self.state.lock().recovering = false;
        Ok(())
    }
    fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> Result<()> {
        let mut s = self.state.lock();
        s.log
            .install_snapshot(snapshot.index, snapshot.term, snapshot.voters.clone())?;
        s.snapshot = Some(snapshot);
        Ok(())
    }
}

const STATE_FILE: &str = "raft.state";
const STATE_TMP: &str = "raft.state.tmp";
/// Payload of one state copy: term, voted flag, voted, gen, recovering flag,
/// snapshot index and term.
const STATE_LEN: usize = 8 + 1 + 8 + 8 + 1 + 8 + 8;
const STATE_COPY: usize = flashkv::log::HEADER + STATE_LEN;

fn log_name(gen: u64) -> String {
    format!("raft-{gen:06}.log")
}

const SNAP_PREFIX: &str = "raft-snap-";

fn snap_name(index: Index) -> String {
    format!("{SNAP_PREFIX}{index:020}.snap")
}

fn encode_snapshot(s: &Snapshot) -> Vec<u8> {
    let mut p = Vec::with_capacity(32 + s.data.len());
    p.extend_from_slice(&s.index.to_le_bytes());
    p.extend_from_slice(&s.term.to_le_bytes());
    put_len_prefixed(&mut p, &encode_voters(&s.voters));
    p.extend_from_slice(&s.data);
    let mut out = Vec::with_capacity(p.len() + flashkv::log::HEADER);
    frame(&mut out, &p);
    out
}

/// The snapshot in `buf`, if it is one intact record and is the snapshot
/// `(index, term)` the state file expects.
fn decode_snapshot(buf: &[u8], index: Index, term: Term) -> std::result::Result<Snapshot, crate::StorageError> {
    let damaged = || crate::StorageError::DamagedSnapshot { index };
    let (records, end) = parse(buf);
    let [p] = records.as_slice() else {
        return Err(damaged());
    };
    if end != buf.len() {
        return Err(damaged());
    }
    let mut d = Decoder::new(p);
    let (i, t) = (d.u64(), d.u64());
    let voter_bytes = d.lp();
    let rest = d.remaining();
    let data = d.bytes(rest);
    let voters = match voter_bytes.is_empty() {
        true => Vec::new(),
        false => decode_voters(voter_bytes).ok_or_else(damaged)?,
    };
    d.finish("snapshot")?;
    if (i, t) != (index, term) {
        return Err(damaged());
    }
    Ok(Snapshot {
        index: i,
        term: t,
        voters,
        data: data.to_vec(),
    })
}

/// Contents of `raft.state`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StateRecord {
    term: Term,
    voted_for: Option<NodeId>,
    gen: u64,
    recovering: bool,
    /// Index and term of the snapshot (0, 0: none).
    snap_index: Index,
    snap_term: Term,
}

impl StateRecord {
    fn of(state: &DurableState, gen: u64) -> Self {
        StateRecord {
            term: state.term,
            voted_for: state.voted_for,
            gen,
            recovering: state.recovering,
            snap_index: state.log.base_index(),
            snap_term: state.log.base_term(),
        }
    }
}

fn encode_state(r: &StateRecord) -> Vec<u8> {
    let mut p = Vec::with_capacity(STATE_LEN);
    p.extend_from_slice(&r.term.to_le_bytes());
    p.push(r.voted_for.is_some() as u8);
    p.extend_from_slice(&r.voted_for.unwrap_or(0).to_le_bytes());
    p.extend_from_slice(&r.gen.to_le_bytes());
    p.push(r.recovering as u8);
    p.extend_from_slice(&r.snap_index.to_le_bytes());
    p.extend_from_slice(&r.snap_term.to_le_bytes());
    let mut out = Vec::with_capacity(2 * STATE_COPY);
    frame(&mut out, &p);
    frame(&mut out, &p);
    out
}

/// One copy, or `None` if it is damaged.
fn decode_copy(copy: &[u8]) -> Option<StateRecord> {
    match parse(copy).0.as_slice() {
        [p] if p.len() == STATE_LEN => {
            let mut d = Decoder::new(p);
            let term = d.u64();
            let has_vote = d.u8() != 0;
            let voted = d.u64();
            let gen = d.u64();
            let recovering = d.u8() != 0;
            let (snap_index, snap_term) = (d.u64(), d.u64());
            Some(StateRecord {
                term,
                voted_for: has_vote.then_some(voted),
                gen,
                recovering,
                snap_index,
                snap_term,
            })
        }
        _ => None,
    }
}

fn decode_state(buf: &[u8]) -> Result<StateRecord> {
    if buf.len() != 2 * STATE_COPY {
        return Err(crate::StorageError::StateSize {
            actual: buf.len(),
            expected: 2 * STATE_COPY,
        }
        .into());
    }
    let (a, b) = buf.split_at(STATE_COPY);
    match (decode_copy(a), decode_copy(b)) {
        (Some(x), Some(y)) if x != y => Err(crate::StorageError::StateCopiesDisagree.into()),
        (Some(x), _) | (None, Some(x)) => Ok(x),
        (None, None) => Err(crate::StorageError::StateCopiesDamaged.into()),
    }
}

fn encode_batch(entries: &[LogEntry]) -> Vec<u8> {
    let mut p = Vec::new();
    put_uvarint64(&mut p, entries.len() as u64);
    for e in entries {
        p.extend_from_slice(&e.index.to_le_bytes());
        p.extend_from_slice(&e.term.to_le_bytes());
        p.push(e.kind as u8);
        put_len_prefixed(&mut p, &e.data);
    }
    p
}

fn decode_batch(p: &[u8]) -> Result<Vec<LogEntry>> {
    let mut d = Decoder::new(p);
    let declared_count = d.varint();
    // Every entry takes at least 18 bytes: a corrupt count cannot spin.
    let count = declared_count.min(d.remaining() as u64);
    let mut out = Vec::new();
    for _ in 0..count {
        let index = d.u64();
        let term = d.u64();
        let kind = match d.u8() {
            0 => EntryKind::Normal,
            1 => EntryKind::Config,
            kind => return Err(crate::StorageError::UnknownEntryKind { kind }.into()),
        };
        let data = d.lp().to_vec();
        out.push(LogEntry {
            index,
            term,
            kind,
            data,
        });
    }
    d.finish("raft log batch")?;
    Ok(out)
}

/// `Ok(None)` when `path` does not exist.
fn read_opt(env: &dyn Env, path: &Path) -> io::Result<Option<Vec<u8>>> {
    match env.read_all(path) {
        Ok(b) => Ok(Some(b)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

struct Inner {
    state: DurableState,
    gen: u64,
    writer: LogWriter,
    /// A tail append failed: the file may end with a partial batch, so the
    /// next append must rewrite the log instead of appending after it.
    dirty: bool,
}

/// Crash-safe file-backed [`Storage`] (see module docs for the format).
pub struct FileStorage {
    env: Arc<dyn Env>,
    dir: PathBuf,
    inner: Mutex<Inner>,
    _lock: LockGuard,
}

impl FileStorage {
    pub fn open(dir: &Path) -> Result<Arc<Self>> {
        Self::open_with_env(Arc::new(OsEnv), dir)
    }

    pub fn open_with_env(env: Arc<dyn Env>, dir: &Path) -> Result<Arc<Self>> {
        env.create_dir_all(dir)?;
        let lock = env.lock(&dir.join("LOCK"))?;
        let rec = match read_opt(&*env, &dir.join(STATE_FILE))? {
            Some(buf) => decode_state(&buf)?,
            None => StateRecord::default(),
        };
        let gen = rec.gen;
        let log_buf = match (read_opt(&*env, &dir.join(log_name(gen)))?, gen) {
            (Some(buf), _) => buf,
            (None, 0) => Vec::new(),
            (None, generation) => return Err(crate::StorageError::MissingLog { generation }.into()),
        };
        let (records, end) = parse(&log_buf);
        let mut damaged = tail(&log_buf, end) == Tail::Corrupt;
        let snapshot = match (rec.snap_index, read_opt(&*env, &dir.join(snap_name(rec.snap_index)))?) {
            (0, _) => None,
            (index, None) => return Err(crate::StorageError::MissingSnapshot { index }.into()),
            (i, Some(buf)) => match decode_snapshot(&buf, i, rec.snap_term) {
                Ok(snapshot) => Some(Arc::new(snapshot)),
                // Damage is recovered from, not fatal: the log after the snapshot is
                // dropped below, as a damaged log tail is.
                Err(_) => None,
            },
        };
        // A snapshot that fails its checksum takes the log after it along:
        // those entries cannot follow anything. Start empty, as recovering.
        damaged |= (rec.snap_index != 0) & snapshot.is_none();
        let mut log = snapshot
            .as_ref()
            .map_or_else(Log::new, |s| Log::with_base(s.index, s.term, s.voters.clone()));
        for record in records {
            // An intact checksum around a batch that does not decode or does
            // not follow the log is damage too: keep the prefix before it.
            if decode_batch(record).and_then(|b| log.append(&b)).is_err() {
                damaged = true;
                break;
            }
        }
        let state = DurableState {
            term: rec.term,
            voted_for: rec.voted_for,
            log,
            recovering: rec.recovering | damaged,
            snapshot,
        };
        // Compact into a fresh generation: drops any torn tail, and a damaged
        // log is replaced together with setting the recovering flag.
        let writer = write_log(&*env, dir, &state, gen + 1)?;
        // Every other generation and snapshot is garbage, including ones a
        // crash brought back because their removal was never made durable.
        let current = (log_name(gen + 1), state.snapshot.as_ref().map(|s| snap_name(s.index)));
        for name in env.list(dir)? {
            let old_log = name.starts_with("raft-") & name.ends_with(".log") & (name != current.0);
            let old_snap =
                name.starts_with(SNAP_PREFIX) & name.ends_with(".snap") & (Some(&name) != current.1.as_ref());
            if old_log | old_snap {
                // Best-effort: a file that survives is garbage again at the next open.
                let _ = env.remove(&dir.join(name));
            }
        }
        Ok(Arc::new(FileStorage {
            env,
            dir: dir.to_path_buf(),
            inner: Mutex::new(Inner {
                state,
                gen: gen + 1,
                writer,
                dirty: false,
            }),
            _lock: lock,
        }))
    }

    /// Current log generation (bumped by every full rewrite).
    pub fn generation(&self) -> u64 {
        self.inner.lock().gen
    }
}

/// Writes and syncs the snapshot file. Its directory entry becomes durable
/// with the `sync_dir` of the `write_log` that commits it.
fn write_snapshot(env: &dyn Env, dir: &Path, snapshot: &Snapshot) -> Result<()> {
    let mut f = env.create(&dir.join(snap_name(snapshot.index)))?;
    f.append(&encode_snapshot(snapshot))?;
    f.sync()?;
    Ok(())
}

fn write_state(env: &dyn Env, dir: &Path, rec: &StateRecord) -> Result<()> {
    let tmp = dir.join(STATE_TMP);
    let mut f = env.create(&tmp)?;
    f.append(&encode_state(rec))?;
    f.sync()?;
    env.rename(&tmp, &dir.join(STATE_FILE))?;
    env.sync_dir(dir)?;
    Ok(())
}

/// Writes `state.log` as generation `gen`, makes it durable, then commits it
/// by pointing the state file at it. Returns the writer for later appends.
fn write_log(env: &dyn Env, dir: &Path, state: &DurableState, gen: u64) -> Result<LogWriter> {
    let mut buf = Vec::new();
    frame(&mut buf, &encode_batch(state.log.entries()));
    let mut f = env.create(&dir.join(log_name(gen)))?;
    f.append(&buf)?;
    f.sync()?;
    env.sync_dir(dir)?;
    write_state(env, dir, &StateRecord::of(state, gen))?;
    Ok(LogWriter::new(f))
}

impl Storage for FileStorage {
    fn load(&self) -> Result<DurableState> {
        Ok(self.inner.lock().state.clone())
    }

    fn save_vote(&self, term: Term, voted_for: Option<NodeId>) -> Result<()> {
        let mut g = self.inner.lock();
        let rec = StateRecord {
            term,
            voted_for,
            ..StateRecord::of(&g.state, g.gen)
        };
        write_state(&*self.env, &self.dir, &rec)?;
        g.state.term = term;
        g.state.voted_for = voted_for;
        Ok(())
    }

    fn mark_repaired(&self) -> Result<()> {
        let mut g = self.inner.lock();
        let rec = StateRecord {
            recovering: false,
            ..StateRecord::of(&g.state, g.gen)
        };
        write_state(&*self.env, &self.dir, &rec)?;
        g.state.recovering = false;
        Ok(())
    }

    fn append_entries(&self, entries: &[LogEntry]) -> Result<()> {
        let mut g = self.inner.lock();
        g.state.log.check_append(entries)?;
        let last = g.state.log.last_index();
        match g.state.log.first_conflict(entries) {
            None => Ok(()),
            Some(k) if k > last && !g.dirty => {
                let skip = (k - entries[0].index) as usize;
                let Inner {
                    state, writer, dirty, ..
                } = &mut *g;
                state.log.append_with(entries, || {
                    let r = writer.add(&encode_batch(&entries[skip..]), true);
                    *dirty = r.is_err();
                    r.map_err(Error::from)
                })
            }
            Some(_) => {
                let mut next = g.state.clone();
                next.log.append_validated(entries);
                let gen = g.gen + 1;
                let writer = write_log(&*self.env, &self.dir, &next, gen)?;
                // Best-effort: the state file no longer points at the old log, so
                // the next open removes it if this fails.
                let _ = self.env.remove(&self.dir.join(log_name(g.gen)));
                *g = Inner {
                    state: next,
                    gen,
                    writer,
                    dirty: false,
                };
                Ok(())
            }
        }
    }

    fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> Result<()> {
        let mut g = self.inner.lock();
        let mut next = g.state.clone();
        next.log
            .install_snapshot(snapshot.index, snapshot.term, snapshot.voters.clone())?;
        next.snapshot = Some(snapshot.clone());
        // The snapshot is durable before the state file points at it, and the
        // state file switches log and snapshot together. A crash in between
        // leaves the old pair in effect and the new snapshot as garbage.
        write_snapshot(&*self.env, &self.dir, &snapshot)?;
        let gen = g.gen + 1;
        let writer = write_log(&*self.env, &self.dir, &next, gen)?;
        // Best-effort: the state file no longer points at the old log and
        // snapshot, so the next open removes whatever survives.
        let _ = self.env.remove(&self.dir.join(log_name(g.gen)));
        if let Some(old) = &g.state.snapshot {
            let _ = self.env.remove(&self.dir.join(snap_name(old.index)));
        }
        *g = Inner {
            state: next,
            gen,
            writer,
            dirty: false,
        };
        Ok(())
    }
}
