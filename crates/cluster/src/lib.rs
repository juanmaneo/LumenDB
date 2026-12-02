//! A [`tsvdb`] replicated by Raft.
//!
//! Every node keeps a complete copy of the database. A write is parsed on the
//! leader, given the leader's clock for every point without a timestamp, and
//! appended to the Raft log as line protocol. When it commits, every node
//! applies it to its own database, so all copies hold the same points.
//! `write_lines` returns once the leader has applied the write.
//!
//! **Replay is harmless.** Two writes of one point (same series, field and
//! timestamp) leave the last one, and a replayed log writes the same points
//! in the same order, so applying an entry twice changes no query result.
//! That is why a crash between a database write and the note of how far the
//! log has been applied costs nothing but a little disk: after a restart the
//! node starts again from the last note. The note is `applied`, written after
//! the database acknowledged the write (which is made durable: sync is forced
//! on), every [`NOTE_EVERY`] entries, at every snapshot and at shutdown.
//!
//! **Refused writes are refused everywhere.** The database may reject a write
//! only for a reason that follows from the data, such as a field that already
//! has another type (`Error::Schema`). Every node sees the same history, so
//! every node refuses the same entries; the leader tells the writer
//! ([`Error::Rejected`]). Anything else, such as a failing disk, stops the
//! node: it can no longer follow the log.
//!
//! **Retention is replicated too.** [`ReplicatedDb::retain`] works out a cutoff
//! time on the leader, from its own clock and data, and puts it in the log as
//! an order (`#retain <cutoff> <measurement>`): every node then drops the
//! partitions that end before that very time, whatever its own clock says. A
//! replayed order drops the same partitions again, and a snapshot is a dump of
//! what was left. A node that does not know the order would read it as a
//! comment of line protocol and keep the data, so use it only once every node
//! has this version.
//!
//! **Snapshots are dumps.** To compact the Raft log the node dumps the whole
//! database as compressed line protocol ([`tsvdb::Db::dump`]); a node that
//! is too far behind, or new, is restored from it. A snapshot is held in
//! memory, on the node that sends it and on the one that receives it, and
//! travels in chunks of [`ClusterOptions::snapshot_chunk`] bytes, so
//! `snapshot_every` should be large for a large database; 0 never compacts,
//! and the log grows.
//!
//! **Addresses are remembered.** Where the other nodes listen is kept in the
//! `peers` file of the node's directory, so that a restarted node finds the
//! cluster again without being told: [`ReplicatedDb::open`] starts from the
//! saved addresses, the `peers` it is given win over them, and
//! [`ReplicatedDb::set_peer`] saves every change. A missing or damaged file
//! means no saved addresses (the node can be told again). Other read failures,
//! such as permission or device errors, are returned to the caller.
//!
//! **Reads.** [`ReplicatedDb::query`] reads this node's copy, which lags the
//! leader by at most the entries not yet applied. [`ReplicatedDb::query_consistent`]
//! is linearizable and served by the leader.
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod client;

pub use client::{Client, ClientServer, ClusterClient, Code, Reply, Request};

use parking_lot::Mutex;
use raft::{
    Config, FileStorage, Index, LogEntry, Node, NodeId, Server, ServerOptions, Snapshot, StateMachine, Transport,
};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tsvdb::{lineproto, Db, DbOptions, Point, Query, Row};

/// The node notes how far it has applied the log every this many entries.
pub const NOTE_EVERY: u64 = 64;

/// A log entry that starts with this is a retention order, not line protocol:
/// `#retain <cutoff ns> <measurement, percent-encoded, or *>`. Entries of
/// line protocol are written by the leader from parsed points, never from the
/// text of a client, and the leader writes no comments, so no write can look
/// like an order.
const RETAIN: &str = "#retain ";

/// How many refusals are kept for the writers that have not asked yet.
const KEPT_REFUSALS: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The Raft layer: `NotLeader(hint)`, `Timeout`, `Stopped`, storage...
    #[error("raft: {0}")]
    Raft(#[from] raft::Error),
    /// The running Raft server, including typed state-machine failures.
    #[error("raft: {0}")]
    Server(#[from] raft::server::Error<tsvdb::Error>),
    /// The database: malformed line protocol, an invalid query, storage.
    #[error("database: {0}")]
    Db(#[from] tsvdb::Error),
    #[error("io: {0}")]
    Io(#[from] io::Error),
    /// The write committed, and every node refused it when applying it.
    #[error("write refused: {0}")]
    Rejected(#[source] tsvdb::Error),
    /// Both shutdown steps failed; the note is attempted even if Raft failed.
    #[error("raft: {server}; io: {note}")]
    Shutdown {
        #[source]
        server: raft::server::Error<tsvdb::Error>,
        note: io::Error,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
pub struct ClusterOptions {
    /// The clock, snapshot interval and network options of the Raft server.
    /// `snapshot_every` defaults to 100000 here.
    pub raft: ServerOptions,
    /// Election timeout range, in ticks.
    pub election_timeout: (u64, u64),
    /// Heartbeat interval, in ticks.
    pub heartbeat: u64,
    /// The most bytes of a snapshot sent in one message (0: all of it).
    /// `raft.net.max_frame` must cover a chunk.
    pub snapshot_chunk: usize,
    pub db: DbOptions,
}

impl Default for ClusterOptions {
    fn default() -> Self {
        ClusterOptions {
            raft: ServerOptions {
                snapshot_every: 100_000,
                ..ServerOptions::default()
            },
            election_timeout: (10, 20),
            heartbeat: 3,
            snapshot_chunk: raft::node::SNAPSHOT_CHUNK,
            db: DbOptions::default(),
        }
    }
}

/// What this node has done, since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusterStats {
    /// The index of the last log entry applied (or covered by a snapshot).
    pub applied_index: Index,
    /// Entries written to the database by this run.
    pub applied_entries: u64,
    /// Entries refused when applied.
    pub refused_entries: u64,
    /// Snapshots the database was restored from by this run.
    pub restores: u64,
}

#[derive(Default)]
struct Counters {
    applied_entries: AtomicU64,
    refused_entries: AtomicU64,
    restores: AtomicU64,
}

/// What the state machine and [`ReplicatedDb`] share.
struct Shared {
    db: Arc<Db>,
    counters: Counters,
    /// Why entries were refused, until the writer asks.
    refused: Mutex<BTreeMap<Index, tsvdb::Error>>,
    /// The last entry applied, and the last one noted in `note`.
    progress: Mutex<(Index, Index)>,
    note: PathBuf,
}

/// The payload of a file that holds one CRC-framed record; a missing or
/// damaged file has none. Unexpected I/O failures are not recoverable here.
fn read_framed(path: &Path) -> io::Result<Option<Vec<u8>>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let (records, end) = flashkv::log::parse(&bytes);
    Ok(match records.as_slice() {
        [r] if end == bytes.len() => Some(r.to_vec()),
        _ => None,
    })
}

/// Replaces the file by one that holds `payload` as a CRC-framed record: it is
/// written and synced aside, and then renamed over the old one.
fn write_framed(path: &Path, payload: &[u8]) -> io::Result<()> {
    let mut framed = Vec::new();
    flashkv::log::frame(&mut framed, payload);
    let tmp = path.with_extension("tmp");
    File::create(&tmp).and_then(|mut f| f.write_all(&framed).and_then(|()| f.sync_all()))?;
    fs::rename(&tmp, path)
}

/// The note: the index, in one CRC-framed record. A missing or damaged note
/// means 0: replay from the start of the log.
fn read_note(path: &Path) -> io::Result<Index> {
    Ok(match read_framed(path)?.map(<[u8; 8]>::try_from) {
        Some(Ok(bytes)) => u64::from_le_bytes(bytes),
        // Replay is harmless (see the crate docs), so a note of the wrong size
        // only costs replaying the log from the start.
        Some(Err(_)) | None => 0,
    })
}

type Peers = BTreeMap<NodeId, SocketAddr>;

/// The saved peers: one `id address` line each, in one framed record. A file
/// that is missing, damaged or not what it should be has none.
fn read_peers(path: &Path) -> io::Result<Peers> {
    let Some(record) = read_framed(path)? else {
        return Ok(Peers::new());
    };
    // The saved peers only add to the ones the node is started with, and the
    // file is rewritten right after; an unreadable list is dropped rather than
    // keeping the node from starting.
    let Ok(text) = String::from_utf8(record) else {
        return Ok(Peers::new());
    };
    let mut peers = Peers::new();
    for line in text.lines() {
        let Some((id_text, addr_text)) = line.split_once(' ') else {
            return Ok(Peers::new());
        };
        match (id_text.parse(), addr_text.parse()) {
            (Ok(parsed_id), Ok(parsed_addr)) => peers.insert(parsed_id, parsed_addr),
            (Err(_), _) | (_, Err(_)) => return Ok(Peers::new()),
        };
    }
    Ok(peers)
}

fn write_peers(path: &Path, peers: &Peers) -> io::Result<()> {
    let text: String = peers.iter().map(|(id, addr)| format!("{id} {addr}\n")).collect();
    write_framed(path, text.as_bytes())
}

impl Shared {
    fn applied(&self) -> Index {
        self.progress.lock().0
    }

    /// Writes the note for the entry applied last.
    fn write_note(&self) -> io::Result<()> {
        let mut progress = self.progress.lock();
        write_framed(&self.note, &progress.0.to_le_bytes())?;
        progress.1 = progress.0;
        Ok(())
    }

    /// The database has everything up to `index`.
    fn advance(&self, index: Index) -> io::Result<()> {
        let due = {
            let mut progress = self.progress.lock();
            progress.0 = index;
            index - progress.1 >= NOTE_EVERY
        };
        match due {
            true => self.write_note(),
            false => Ok(()),
        }
    }

    fn refuse(&self, index: Index, why: tsvdb::Error) {
        Counters::bump(&self.counters.refused_entries);
        let mut refused = self.refused.lock();
        refused.insert(index, why);
        while refused.len() > KEPT_REFUSALS {
            refused.pop_first();
        }
    }
}

impl Counters {
    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// The Raft state machine of a [`ReplicatedDb`].
struct App {
    shared: Arc<Shared>,
}

impl StateMachine for App {
    type Error = tsvdb::Error;

    fn apply(&mut self, entry: &LogEntry) -> tsvdb::Result<()> {
        let shared = &self.shared;
        // Everything up to the note is in the database already.
        if entry.index <= shared.applied() {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&entry.data);
        let done = match text.strip_prefix(RETAIN) {
            Some(order) => apply_retain(&shared.db, order),
            None => shared.db.write_lines(&text).map(|_| ()),
        };
        match done {
            Ok(()) => Counters::bump(&shared.counters.applied_entries),
            // These follow from the data, so every node refuses the entry.
            Err(e @ (tsvdb::Error::Schema(_) | tsvdb::Error::Parse { .. } | tsvdb::Error::Query(_))) => {
                shared.refuse(entry.index, e);
            }
            Err(e) => return Err(e),
        }
        Ok(shared.advance(entry.index)?)
    }

    fn restore(&mut self, s: &Snapshot) -> tsvdb::Result<()> {
        let shared = &self.shared;
        // A database that has applied the entries behind the snapshot has it.
        if s.index <= shared.applied() {
            return Ok(());
        }
        let decompressed = flashkv::lz::decompress(&s.data)?;
        let text = String::from_utf8_lossy(&decompressed);
        shared.db.write_lines(&text)?;
        Counters::bump(&shared.counters.restores);
        shared.progress.lock().0 = s.index;
        Ok(shared.write_note()?)
    }

    fn snapshot(&mut self) -> tsvdb::Result<Vec<u8>> {
        let shared = &self.shared;
        shared.write_note()?;
        let text = shared.db.dump()?;
        Ok(flashkv::lz::compress(text.as_bytes()))
    }
}

/// Does a retention order: `<cutoff ns> <measurement, percent-encoded, or *>`.
fn apply_retain(db: &Db, order: &str) -> tsvdb::Result<()> {
    // The order comes from the replicated log, whose error type is tsvdb's, so the
    // cause travels in the message.
    let malformed = |why: &dyn fmt::Display| tsvdb::Error::Query(format!("malformed retention order {order:?}: {why}"));
    let (cutoff_text, name) = order
        .trim_end()
        .split_once(' ')
        .ok_or_else(|| malformed(&"missing measurement"))?;
    let cutoff = cutoff_text.parse().map_err(|e| malformed(&e))?;
    let measurement = match name {
        "*" => None,
        token => Some(client::decode_token(token).map_err(|e| malformed(&e))?),
    };
    db.drop_before(measurement.as_deref(), cutoff).map(|_| ())
}

fn now_ns() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

/// A tsvdb node of a Raft cluster; see the module docs.
pub struct ReplicatedDb {
    server: Server<tsvdb::Error>,
    shared: Arc<Shared>,
    /// Where the peers are saved, and the lock that keeps two saves apart.
    peers_file: PathBuf,
    peers_lock: Mutex<()>,
}

impl ReplicatedDb {
    /// Opens (or creates) the node in `dir`, which holds the Raft state in
    /// `raft`, the database in `db` and the note of how far the log was
    /// applied. It listens on `listen`; `peers` are the addresses of the
    /// other nodes, including nodes that are not in the cluster yet (a
    /// leader can only add a node whose address it knows, and a node that is
    /// added must know where the leader is). They are added to the addresses
    /// saved by an earlier run, and win over them. `voters` are the voters of a new
    /// cluster, the same on every node that starts it; an empty list makes a
    /// node that waits to be added with `server().node().add_learner(id)` and
    /// `add_voter(id)` on the leader. A node that has a log goes by that.
    pub fn open(
        dir: &Path,
        id: NodeId,
        listen: SocketAddr,
        voters: &[NodeId],
        peers: &[(NodeId, SocketAddr)],
        opts: ClusterOptions,
    ) -> Result<Self> {
        let transport = Transport::bind(listen, opts.raft.net.clone())?;
        Self::open_on(dir, id, transport, voters, peers, opts)
    }

    /// Like [`ReplicatedDb::open`], on a transport that is already bound:
    /// its address is where the node listens.
    pub fn open_on(
        dir: &Path,
        id: NodeId,
        transport: Transport,
        voters: &[NodeId],
        peers: &[(NodeId, SocketAddr)],
        opts: ClusterOptions,
    ) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let storage = FileStorage::open(&dir.join("raft"))?;
        // The note may only run behind the data, never ahead of it.
        let mut db_opts = opts.db;
        db_opts.kv.sync = true;
        let db = Arc::new(Db::open(&dir.join("db"), db_opts)?);
        let note = dir.join("applied");
        let base = match voters.is_empty() {
            true => Config::joiner(id),
            false => Config::cluster(id, voters.to_vec()),
        };
        let cfg = Config {
            election_timeout_min: opts.election_timeout.0,
            election_timeout_max: opts.election_timeout.1,
            heartbeat_interval: opts.heartbeat,
            snapshot_chunk: opts.snapshot_chunk,
            ..base
        };
        let node = Node::new(cfg, storage)?;
        let peers_file = dir.join("peers");
        let saved = read_peers(&peers_file)?;
        let mut known = saved.clone();
        known.extend(peers.iter().copied());
        for (&peer, &addr) in &known {
            transport.set_peer(peer, addr)?;
        }
        if known != saved {
            write_peers(&peers_file, &known)?;
        }
        let applied = read_note(&note)?;
        let shared = Arc::new(Shared {
            db,
            counters: Counters::default(),
            refused: Mutex::new(BTreeMap::new()),
            progress: Mutex::new((applied, applied)),
            note,
        });
        let app = App { shared: shared.clone() };
        let server = Server::start(node, transport, app, opts.raft)?;
        Ok(ReplicatedDb {
            server,
            shared,
            peers_file,
            peers_lock: Mutex::new(()),
        })
    }

    pub fn id(&self) -> NodeId {
        self.server.node().id()
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    pub fn is_leader(&self) -> bool {
        self.server.node().role() == raft::NodeState::Leader
    }

    /// Says where node `id` listens, and saves it, so that it is still known
    /// after a restart. The address is in use even if saving it fails.
    pub fn set_peer(&self, id: NodeId, addr: SocketAddr) -> Result<()> {
        let _one_at_a_time = self.peers_lock.lock();
        self.server.set_peer(id, addr)?;
        Ok(write_peers(&self.peers_file, &self.server.transport().peers())?)
    }

    /// The Raft server: role, leader, voters, membership changes.
    pub fn server(&self) -> &Server<tsvdb::Error> {
        &self.server
    }

    /// This node's database. Writing to it directly makes the copies differ.
    pub fn db(&self) -> &Db {
        &self.shared.db
    }

    pub fn stats(&self) -> ClusterStats {
        let c = &self.shared.counters;
        ClusterStats {
            applied_index: self.shared.applied(),
            applied_entries: c.applied_entries.load(Ordering::Relaxed),
            refused_entries: c.refused_entries.load(Ordering::Relaxed),
            restores: c.restores.load(Ordering::Relaxed),
        }
    }

    /// Writes line protocol through the leader (a server `NotLeader` error
    /// elsewhere) and waits up to `timeout` for the leader to apply it.
    /// Returns the number of points. Malformed text is refused before it
    /// reaches the log; a write that the database refuses when applying it
    /// is [`Error::Rejected`].
    pub fn write_lines(&self, text: &str, timeout: Duration) -> Result<usize> {
        self.write_points(&lineproto::parse(text)?, timeout)
    }

    /// Like [`ReplicatedDb::write_lines`], for points. A point without a
    /// timestamp gets the leader's time, so that every node stores the same.
    pub fn write_points(&self, points: &[Point], timeout: Duration) -> Result<usize> {
        if points.is_empty() {
            return Ok(0);
        }
        let now = now_ns();
        let mut data = String::new();
        for p in points {
            lineproto::write_line(&mut data, p, Some(p.timestamp.unwrap_or(now)));
            data.push('\n');
        }
        self.replicate(data.into_bytes(), timeout)?;
        Ok(points.len())
    }

    /// Appends `data` to the log through the leader, and waits up to
    /// `timeout` for the leader to apply it. [`Error::Rejected`] if it did
    /// and the database refused it.
    fn replicate(&self, data: Vec<u8>, timeout: Duration) -> Result<()> {
        let index = self.server.propose(data)?;
        self.server.wait_applied(index, timeout)?;
        match self.shared.refused.lock().remove(&index) {
            Some(why) => Err(Error::Rejected(why)),
            None => Ok(()),
        }
    }

    /// Keeps the last `keep` ns of data, on every node: the leader works out
    /// the cutoff, which is the earlier of its clock and its newest point
    /// (of `measurement`, or of everything) minus `keep`, and the nodes drop
    /// the partitions that end before it. Returns the cutoff, or `None` when
    /// there is no data to keep or to drop. Only on the leader, like a write.
    pub fn retain(&self, measurement: Option<&str>, keep: i64, timeout: Duration) -> Result<Option<i64>> {
        self.server.read_barrier(timeout)?;
        let Some(cutoff) = self.shared.db.retention_cutoff(measurement, keep, now_ns())? else {
            return Ok(None);
        };
        let name = measurement.map_or("*".to_string(), client::encode_token);
        let order = format!("{RETAIN}{cutoff} {name}\n");
        self.replicate(order.into_bytes(), timeout).map(|()| Some(cutoff))
    }

    /// Runs `q` on this node's copy, which may lag the leader.
    pub fn query(&self, q: &Query) -> Result<Vec<Row>> {
        Ok(self.shared.db.query(q)?)
    }

    /// Runs `q` on the leader after a linearizable read barrier: it sees
    /// every write that was acknowledged before the call.
    pub fn query_consistent(&self, q: &Query, timeout: Duration) -> Result<Vec<Row>> {
        self.server.read_barrier(timeout)?;
        self.query(q)
    }

    /// Stops the node and notes how far it has applied the log, even when
    /// stopping Raft reports a failure. If both steps fail, [`Error::Shutdown`]
    /// retains both causes. Also done on drop, which can only log failures.
    pub fn shutdown(&self) -> Result<()> {
        let stopped = self.server.shutdown();
        let noted = self.shared.write_note();
        match (stopped, noted) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(server), Ok(())) => Err(Error::Server(server)),
            (Ok(()), Err(note)) => Err(Error::Io(note)),
            (Err(server), Err(note)) => Err(Error::Shutdown { server, note }),
        }
    }
}

impl Drop for ReplicatedDb {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            // Drop cannot return the error; even stderr may be unavailable.
            let _ = writeln!(io::stderr(), "replicated database shutdown failed: {error}");
        }
    }
}
