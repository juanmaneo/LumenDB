//! Deterministic cluster simulator in the style of TigerBeetle's VOPR.
//!
//! A seed fixes everything: message drops, duplicates, delays (and so
//! reordering), network partitions, process crashes, power loss with torn
//! writes, bit flips in the Raft log, and I/O errors. Each replica runs
//! [`FileStorage`] over its own [`MemEnv`], so the code under test is the
//! real storage stack, only the disk is simulated. A failing seed replays
//! exactly.
//!
//! After every event the simulator checks Raft's safety properties:
//! - election safety: at most one leader per term;
//! - leader completeness: a new leader of term `T` holds every entry seen
//!   committed in a term below `T`;
//! - state machine safety: no two replicas ever commit or apply different
//!   entries at one index, and entries are applied in index order;
//! - linearizable reads: an answered read, even from a stale leader that was
//!   asked, includes everything committed when it was asked;
//! - snapshots: every replica has a state machine (a hash of the entries it
//!   applied) that it snapshots, compacting its log, and restores from the
//!   snapshot after a restart or when a leader sends one, in chunks of a
//!   few bytes (or whole, depending on the leader) over a network that
//!   drops, repeats and reorders them. No two replicas may ever have
//!   different state at the same index;
//! - membership: an operator keeps changing the cluster through whichever
//!   replica leads (add a learner, promote it, remove a voter, drop a
//!   learner), while replicas crash and partitions come and go. Committed
//!   configurations must differ by exactly one server, and the configuration
//!   a snapshot carries must be the committed one at its index. Election
//!   safety, leader completeness and state machine safety are what catch two
//!   disjoint majorities;
//! - leadership transfer: the operator also asks the leader to hand
//!   leadership to a voter, which then campaigns at once. This changes which
//!   server leads and when, and nothing else, so the properties above are all
//!   there is to check; the run counts the hand-overs that succeed;
//! - log matching (every few ticks): two logs with the same term at an index
//!   are identical up to it, over the part both still have.
//!
//! Then faults stop, every replica restarts and the cluster must converge:
//! one leader, and among the voters of its configuration nobody recovering,
//! identical logs, commit indices and state machines. Corruption hits at
//! most a minority of the smallest voter set at a time, so the cluster can
//! always recover. Safety holds even beyond that; only liveness needs the
//! bound.

use crate::error::Error as RaftError;
use crate::log::LogEntry;
use crate::message::{Message, MsgType};
use crate::node::{Config, Node, NodeState, ReadState};
use crate::storage::{FileStorage, Snapshot};
use crate::{Index, NodeId, Term};
use flashkv::env::Env;
use flashkv::memenv::MemEnv;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A reproducible simulation failure, with the original typed cause.
#[derive(Debug, thiserror::Error)]
#[error("seed {seed}, tick {tick}: {failure}")]
pub struct Error {
    pub seed: u64,
    pub tick: u64,
    #[source]
    pub failure: Failure,
}

impl Error {
    pub fn io_error(&self) -> Option<&std::io::Error> {
        crate::error::find_io_error(self)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error("replica {replica} {operation}: {source}")]
    Replica {
        replica: NodeId,
        operation: &'static str,
        #[source]
        source: RaftError,
    },
    #[error("replica {replica} cannot inject corruption: {source}")]
    Corruption {
        replica: NodeId,
        #[source]
        source: CorruptionError,
    },
    #[error("replica {replica} got a snapshot with {bytes} bytes of state")]
    SnapshotState {
        replica: NodeId,
        bytes: usize,
        #[source]
        source: std::array::TryFromSliceError,
    },
    #[error("configurations {other} and {index} differ by {by} servers, not one")]
    ConfigDistance { other: Index, index: Index, by: usize },
    #[error("replica {replica} uses voters {voters:?} at index {index}, but {committed:?} was committed")]
    ConfigMismatch {
        replica: NodeId,
        index: Index,
        voters: Vec<NodeId>,
        committed: Vec<NodeId>,
    },
    #[error("two leaders in term {term}: {first} and {second}")]
    TwoLeaders { term: Term, first: NodeId, second: NodeId },
    #[error("leader {replica} of term {term} lacks committed entry {index}")]
    MissingCommitted { replica: NodeId, term: Term, index: Index },
    #[error("replica {replica} has state {digest:016x} at index {index}, others have {expected:016x}")]
    StateMismatch {
        replica: NodeId,
        index: Index,
        digest: u64,
        expected: u64,
    },
    #[error("replica {replica} committed a different entry {index}")]
    CommitMismatch { replica: NodeId, index: Index },
    #[error("replica {replica} applied entry {index} as its entry {applied}, not as committed")]
    ApplyMismatch {
        replica: NodeId,
        index: Index,
        applied: Index,
    },
    #[error("logs share term {term} at index {index} but differ up to it")]
    LogMismatch { term: Term, index: Index },

    #[error("replica {replica} answered read {read} that it was never asked")]
    UnknownRead { replica: NodeId, read: u64 },
    #[error(
        "stale read: replica {replica} served a read at index {index}, but {floor} was committed when it was asked"
    )]
    StaleRead {
        replica: NodeId,
        index: Index,
        floor: Index,
    },
    #[error("replica {replica} served a read at index {index} before applying it")]
    UnappliedRead { replica: NodeId, index: Index },
    #[error("no convergence after healing: {up} of {total} up, {leaders} leaders; {state}")]
    NoConvergence {
        up: usize,
        total: usize,
        leaders: usize,
        state: Box<ConvergenceState>,
    },
}

/// Cluster diagnostics captured when convergence fails.
#[derive(Debug)]
pub struct ConvergenceState {
    /// Voters in the newest leader's configuration.
    pub voters: Vec<NodeId>,
    /// Number of voters still recovering their state.
    pub recovering: usize,
    /// Last log indices of the voters.
    pub lasts: Vec<Index>,
    /// Committed log indices of the voters.
    pub commits: Vec<Index>,
    /// Applied indices and state digests of the voters.
    pub machines: Vec<(Index, u64)>,
    /// State of every live replica.
    pub replicas: Vec<ReplicaState>,
}

impl fmt::Display for ConvergenceState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "voters {:?}, {} recovering, last indices {:?}, commit indices {:?}, state machines {:x?}; replicas: {:?}",
            self.voters, self.recovering, self.lasts, self.commits, self.machines, self.replicas
        )
    }
}

/// Per-replica diagnostics captured when convergence fails.
#[derive(Debug)]
pub struct ReplicaState {
    pub id: NodeId,
    pub role: NodeState,
    pub term: Term,
    pub voters: Vec<NodeId>,
    pub commit: Index,
    pub recovering: bool,
}

/// Fault rates, in parts per million per opportunity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Faults {
    /// Per message.
    pub drop: u32,
    /// Per message: deliver it twice.
    pub duplicate: u32,
    /// Delivery takes 1 to `max_delay` ticks, so messages get reordered.
    pub max_delay: u64,
    /// Per tick: split the cluster in two for 10 to 100 ticks.
    pub partition: u32,
    /// Per replica and tick: the process dies, then the power goes out.
    pub crash: u32,
    /// Per crash: also flip one bit in a Raft log file.
    pub corrupt: u32,
    /// Per replica and tick: a storage operation soon fails, and the process
    /// crashes on the error.
    pub io_error: u32,
    /// A crashed replica restarts after this many ticks (inclusive range).
    pub downtime: (u64, u64),
    /// Per tick: a client proposes an entry to the leader.
    pub propose: u32,
    /// Per tick: a client asks the leader for a linearizable read.
    pub read: u32,
    /// Per replica and tick: snapshot the state machine and compact the log.
    pub snapshot: u32,
    /// Per tick: the operator asks the leader for a membership change.
    pub membership: u32,
    /// Per tick: the operator asks the leader to hand leadership to a voter.
    pub transfer: u32,
}

impl Default for Faults {
    fn default() -> Self {
        Faults {
            drop: 20_000,
            duplicate: 20_000,
            max_delay: 4,
            partition: 3_000,
            crash: 2_000,
            corrupt: 300_000,
            io_error: 1_000,
            downtime: (5, 60),
            propose: 300_000,
            read: 150_000,
            snapshot: 30_000,
            membership: 25_000,
            transfer: 10_000,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimConfig {
    /// Servers that exist: ids `1..=replicas`. All of them run from the start.
    pub replicas: u64,
    /// How many of them, `1..=voters`, are voters at the start; the others
    /// wait to be added. 0: the seed picks between 3 (or `replicas`, if
    /// fewer) and `replicas`.
    pub voters: u64,
    /// Ticks with faults.
    pub ticks: u64,
    /// Fault-free ticks to converge in afterwards.
    pub heal_ticks: u64,
    pub faults: Faults,
}

impl Default for SimConfig {
    fn default() -> Self {
        SimConfig {
            replicas: 5,
            voters: 0,
            ticks: 2_000,
            heal_ticks: 600,
            faults: Faults::default(),
        }
    }
}

/// What a run went through.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub seed: u64,
    /// Final commit index.
    pub committed: Index,
    /// Distinct (term, leader) pairs seen.
    pub elections: u64,
    pub crashes: u64,
    pub corruptions: u64,
    /// Replicas that came back with a damaged log, then caught up.
    pub recoveries: u64,
    pub io_errors: u64,
    pub partitions: u64,
    pub delivered: u64,
    pub dropped: u64,
    /// Reads answered, each checked against what was committed when asked.
    pub reads_served: u64,
    /// Reads that failed because the leader lost its leadership first.
    pub reads_failed: u64,
    /// Snapshots taken, each compacting a log.
    pub snapshots: u64,
    /// InstallSnapshot messages sent by leaders to followers behind their log.
    pub snapshots_sent: u64,
    /// Snapshots the state machine was restored from: after a restart, or
    /// sent by a leader to a follower that needed compacted entries.
    pub restores: u64,
    /// Membership changes that committed.
    pub reconfigs: u64,
    /// Leadership transfers a leader accepted.
    pub transfers: u64,
    /// Transfers after which the next leader elected was the target.
    pub handovers: u64,
}

impl Report {
    /// Adds the counters of `o`; the seed is left alone.
    pub fn add(&mut self, o: &Report) {
        self.committed += o.committed;
        self.elections += o.elections;
        self.crashes += o.crashes;
        self.corruptions += o.corruptions;
        self.recoveries += o.recoveries;
        self.io_errors += o.io_errors;
        self.partitions += o.partitions;
        self.delivered += o.delivered;
        self.dropped += o.dropped;
        self.reads_served += o.reads_served;
        self.reads_failed += o.reads_failed;
        self.snapshots += o.snapshots;
        self.snapshots_sent += o.snapshots_sent;
        self.restores += o.restores;
        self.reconfigs += o.reconfigs;
        self.transfers += o.transfers;
        self.handovers += o.handovers;
    }

    /// The counters, without the seed.
    pub fn summary(&self) -> String {
        format!(
            "committed {}, elections {}, crashes {}, corruptions {}, recoveries {}, io errors {}, \
             partitions {}, reads {} served / {} failed, snapshots {} taken / {} sent / {} restored, \
             membership changes {}, leadership transfers {} done of {} asked, \
             messages {} delivered / {} dropped",
            self.committed,
            self.elections,
            self.crashes,
            self.corruptions,
            self.recoveries,
            self.io_errors,
            self.partitions,
            self.reads_served,
            self.reads_failed,
            self.snapshots,
            self.snapshots_sent,
            self.restores,
            self.reconfigs,
            self.handovers,
            self.transfers,
            self.delivered,
            self.dropped
        )
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "seed {}: {}", self.seed, self.summary())
    }
}

/// Runs one seed to the end: `Err` describes the first violated property.
pub fn run(seed: u64, cfg: &SimConfig) -> Result<Report, Error> {
    let mut sim = Sim::new(seed, cfg.clone());
    while sim.now < cfg.ticks + cfg.heal_ticks && sim.watch.check.violation().is_none() {
        sim.tick();
    }
    sim.converged();
    match sim.watch.check.into_violation() {
        Some(failure) => Err(Error {
            seed,
            tick: sim.now,
            failure,
        }),
        None => Ok(sim.watch.report),
    }
}

/// splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// Uniform in `0..n` (0 when `n == 0`).
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn range(&mut self, (lo, hi): (u64, u64)) -> u64 {
        lo + self.below(hi.saturating_sub(lo) + 1)
    }
    fn chance(&mut self, ppm: u32) -> bool {
        self.below(1_000_000) < ppm as u64
    }
}

/// The state machine of a replica: a hash of every entry applied, in order.
fn fold(digest: u64, e: &LogEntry) -> u64 {
    let mut h = digest ^ e.index.rotate_left(21) ^ e.term.rotate_left(42);
    for &b in &e.data {
        h = (h ^ b as u64).wrapping_mul(0x0100_0000_01b3);
    }
    h.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (h >> 29)
}

/// Records replica observations and retains the first violated Raft property.
#[derive(Debug, Default)]
pub struct Checker {
    leaders: BTreeMap<Term, NodeId>,
    /// Each committed entry, with the lowest term it was seen committed in.
    committed: BTreeMap<Index, (LogEntry, Term)>,
    /// The state machine (digest) after each index, as first seen.
    states: BTreeMap<Index, u64>,
    /// The committed configurations by the index of their entry. Index 0 is
    /// the initial one, when known.
    configs: BTreeMap<Index, Vec<NodeId>>,
    violation: Option<Failure>,
}

/// A log as the simulator sees it: where it starts, and its entries.
pub type LogView = (Index, Vec<LogEntry>);

/// How many servers two voter sets differ by.
fn distance(a: &[NodeId], b: &[NodeId]) -> usize {
    a.iter().filter(|x| !b.contains(x)).count() + b.iter().filter(|x| !a.contains(x)).count()
}

impl Checker {
    /// A checker for a cluster that starts with the voters `initial`.
    pub fn new(initial: Vec<NodeId>) -> Self {
        Checker {
            configs: BTreeMap::from([(0, initial)]),
            ..Checker::default()
        }
    }

    /// The configuration entry at `index` committed with `voters`. It must
    /// differ from the committed configurations around it by one server.
    pub fn config(&mut self, index: Index, voters: Vec<NodeId>) {
        let before = self.configs.range(..index).next_back();
        let after = self.configs.range(index + 1..).next();
        for (&other, v) in before.into_iter().chain(after) {
            let by = distance(v, &voters);
            if by != 1 {
                self.fail(Failure::ConfigDistance { other, index, by });
                return;
            }
        }
        self.configs.insert(index, voters);
    }

    /// `id` uses the voters `voters` where it is at `index`, with no
    /// configuration entry of its log beyond that: they must be the ones
    /// committed at that index. This covers a snapshot it takes or installs,
    /// and the configuration a node derives from its log. No voters at all
    /// is what a node without configuration, and without a configuration
    /// entry in its log, knows.
    pub fn config_at(&mut self, id: NodeId, index: Index, voters: &[NodeId]) {
        if let Some((&at, committed)) = self.configs.range(..=index).next_back() {
            if committed != voters && !(voters.is_empty() && at == 0) {
                self.fail(Failure::ConfigMismatch {
                    replica: id,
                    index,
                    voters: voters.to_vec(),
                    committed: committed.clone(),
                });
            }
        }
    }

    /// `id` leads `term`; returns whether that is news. A new leader must
    /// hold every entry committed in an earlier term.
    pub fn leader(&mut self, id: NodeId, term: Term, log: &dyn Fn() -> LogView) -> bool {
        match self.leaders.entry(term) {
            Entry::Occupied(o) if *o.get() == id => false,
            Entry::Occupied(o) => {
                let first = *o.get();
                self.fail(Failure::TwoLeaders {
                    term,
                    first,
                    second: id,
                });
                false
            }
            Entry::Vacant(v) => {
                v.insert(id);
                let (base, entries) = log();
                // Entries a snapshot covers are checked through the states.
                for (&i, (e, t)) in self.committed.range(base + 1..) {
                    if *t < term && entries.get((i - base - 1) as usize) != Some(e) {
                        self.fail(Failure::MissingCommitted {
                            replica: id,
                            term,
                            index: i,
                        });
                        break;
                    }
                }
                true
            }
        }
    }

    /// `id` has state `digest` after applying up to index `n`: every replica
    /// must agree on it.
    pub fn state(&mut self, id: NodeId, n: Index, digest: u64) {
        match self.states.entry(n) {
            Entry::Vacant(v) => {
                v.insert(digest);
            }
            Entry::Occupied(o) if *o.get() == digest => {}
            Entry::Occupied(o) => {
                let expected = *o.get();
                self.fail(Failure::StateMismatch {
                    replica: id,
                    index: n,
                    digest,
                    expected,
                });
            }
        }
    }

    /// `id`, in `term`, sees `entries` committed.
    pub fn commit(&mut self, id: NodeId, term: Term, entries: &[LogEntry]) {
        for e in entries {
            match self.committed.entry(e.index) {
                Entry::Vacant(v) => {
                    v.insert((e.clone(), term));
                    if let Some(voters) = e.voters() {
                        self.config(e.index, voters);
                    }
                }
                Entry::Occupied(mut o) if o.get().0 == *e => {
                    let lowest = &mut o.get_mut().1;
                    *lowest = (*lowest).min(term);
                }
                Entry::Occupied(_) => {
                    self.fail(Failure::CommitMismatch {
                        replica: id,
                        index: e.index,
                    });
                    return;
                }
            }
        }
    }

    /// The highest index seen committed.
    fn top(&self) -> Index {
        self.committed.last_key_value().map_or(0, |(&i, _)| i)
    }

    /// `id` applies `e` as its `n`-th entry.
    pub fn apply(&mut self, id: NodeId, n: Index, e: &LogEntry) {
        if e.index != n || self.committed.get(&n).map(|c| &c.0) != Some(e) {
            self.fail(Failure::ApplyMismatch {
                replica: id,
                index: e.index,
                applied: n,
            });
        }
    }

    /// The first violation observed, if any.
    #[must_use]
    pub fn violation(&self) -> Option<&Failure> {
        self.violation.as_ref()
    }

    /// Consumes the oracle, returning its first violation.
    #[must_use]
    pub fn into_violation(self) -> Option<Failure> {
        self.violation
    }

    fn fail(&mut self, failure: Failure) {
        if self.violation.is_none() {
            self.violation = Some(failure);
        }
    }

    /// Checks log matching across the overlapping portions of the logs.
    pub fn logs(&mut self, logs: &[LogView]) {
        if let Err(failure) = log_matching(logs) {
            self.fail(failure);
        }
    }

    /// Restores an eight-byte state digest and validates its configuration.
    /// Malformed state records a violation and returns zero.
    pub fn restored(&mut self, id: NodeId, snapshot: &Snapshot) -> u64 {
        let digest = match <[u8; 8]>::try_from(snapshot.data.as_slice()) {
            Ok(bytes) => u64::from_le_bytes(bytes),
            Err(source) => {
                self.fail(Failure::SnapshotState {
                    replica: id,
                    bytes: snapshot.data.len(),
                    source,
                });
                return 0;
            }
        };
        self.state(id, snapshot.index, digest);
        self.config_at(id, snapshot.index, &snapshot.voters);
        digest
    }

    /// Returns whether an injected disk fault explains a replica error.
    /// Unexpected errors are retained as violations.
    #[must_use]
    pub fn failed(&mut self, id: NodeId, injected: u64, error: RaftError) -> bool {
        if injected > 0 && error.io_error().is_some() {
            return true;
        }
        self.fail(Failure::Replica {
            replica: id,
            operation: "failed",
            source: error,
        });
        false
    }

    /// Records a read request result; a leader that is not ready may refuse it.
    #[must_use]
    pub fn asked(&mut self, id: NodeId, result: Result<u64, RaftError>) -> Option<u64> {
        match result {
            Ok(read) => Some(read),
            Err(RaftError::NotReady) => None,
            Err(source) => {
                self.fail(Failure::Replica {
                    replica: id,
                    operation: "read",
                    source,
                });
                None
            }
        }
    }

    /// Validates a read answer against the request's commit floor and applied state.
    pub fn answered(&mut self, id: NodeId, floor: Option<Index>, applied: Index, read: &ReadState) {
        let Some(committed) = floor else {
            self.fail(Failure::UnknownRead {
                replica: id,
                read: read.id,
            });
            return;
        };
        if let Some(index) = read.index {
            if index < committed {
                self.fail(Failure::StaleRead {
                    replica: id,
                    index,
                    floor: committed,
                });
            } else if applied < index {
                self.fail(Failure::UnappliedRead { replica: id, index });
            }
        }
    }

    /// Records a failed attempt to corrupt a replica's persistent log.
    pub fn corrupted(&mut self, id: NodeId, result: Result<(), CorruptionError>) {
        if let Err(source) = result {
            self.fail(Failure::Corruption { replica: id, source });
        }
    }
}

/// The entries of `log` after index `floor` (which is at least its base).
fn after(log: &LogView, floor: Index) -> &[LogEntry] {
    &log.1[(floor - log.0) as usize..]
}

/// Log matching over every pair of `logs`, on the part both still have.
pub fn log_matching(logs: &[LogView]) -> Result<(), Failure> {
    for (a, x) in logs.iter().enumerate() {
        for y in &logs[a + 1..] {
            let floor = x.0.max(y.0);
            let (xs, ys) = (
                after(x, floor.min(x.0 + x.1.len() as Index)),
                after(y, floor.min(y.0 + y.1.len() as Index)),
            );
            let common = xs.len().min(ys.len());
            let same = (0..common).rev().find(|&i| xs[i].term == ys[i].term);
            if let Some(i) = same.filter(|&i| xs[..=i] != ys[..=i]) {
                return Err(Failure::LogMismatch {
                    term: xs[i].term,
                    index: floor + i as Index + 1,
                });
            }
        }
    }
    Ok(())
}

/// Failure to select or modify a simulated persistent log.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CorruptionError {
    /// No log file was selected from the directory.
    #[error("no log file selected in {}", dir.display())]
    NoFile { dir: PathBuf },
    /// The selected log has no bytes to corrupt.
    #[error("empty log {}", path.display())]
    Empty { path: PathBuf },
    /// The simulated filesystem refused the operation.
    #[error("log corruption I/O: {0}")]
    Io(#[from] std::io::Error),
}

/// Flips a bit in a simulated Raft log. `pick(n)` selects an index in `0..n`.
///
/// # Errors
/// Returns an error if no nonempty log is selected, a filesystem operation
/// fails, or the selector chooses a bit outside the file.
pub fn corrupt_log(env: &MemEnv, dir: &Path, pick: &mut dyn FnMut(u64) -> u64) -> Result<(), CorruptionError> {
    let logs: Vec<String> = env
        .list(dir)?
        .into_iter()
        .filter(|name| name.starts_with("raft-"))
        .collect();
    let name = logs
        .get(pick(logs.len() as u64) as usize)
        .ok_or_else(|| CorruptionError::NoFile { dir: dir.to_path_buf() })?;
    let path = dir.join(name);
    let len = env.read_all(&path)?.len() as u64;
    if len == 0 {
        return Err(CorruptionError::Empty { path });
    }
    env.flip_bit(&path, pick(len.saturating_mul(8)))?;
    Ok(())
}

struct Replica {
    env: MemEnv,
    node: Option<Node>,
    down_until: u64,
    track: Track,
}

#[derive(Default)]
struct Track {
    /// Index the state machine is at in this incarnation: entries applied,
    /// or the snapshot it was restored from plus the entries after it.
    applied: Index,
    /// The state machine: a hash of everything applied, see [`fold`].
    digest: u64,
    /// Commit index already reported to the checker in this incarnation.
    seen_commit: Index,
    /// Corrupted and not yet caught up (counts against the minority bound).
    damaged: bool,
}

struct Sim {
    cfg: SimConfig,
    rng: Rng,
    now: u64,
    dir: PathBuf,
    /// The voters the cluster started with, `1..=n`.
    initial: Vec<NodeId>,
    replicas: Vec<Replica>,
    /// In-flight messages by (delivery tick, send order).
    queue: BTreeMap<(u64, u64), Message>,
    sent: u64,
    /// Until when, and which side each replica is on.
    partition: Option<(u64, Vec<bool>)>,
    watch: Watch,
    payload: u64,
}

struct Watch {
    check: Checker,
    /// Reads asked and not yet answered, by (replica, id): the highest index
    /// known to be committed when each was asked.
    reads: BTreeMap<(usize, u64), Index>,
    /// The target of the last transfer a leader accepted, until the next
    /// election.
    transfer: Option<NodeId>,
    report: Report,
}

impl Sim {
    fn new(seed: u64, cfg: SimConfig) -> Self {
        let mut rng = Rng(seed);
        let fewest = cfg.replicas.min(3);
        let count = match cfg.voters {
            0 => rng.range((fewest, cfg.replicas)),
            n => n.min(cfg.replicas),
        };
        let initial: Vec<NodeId> = (1..=count).collect();
        let replicas = (0..cfg.replicas)
            .map(|_| Replica {
                env: MemEnv::new(),
                node: None,
                down_until: 0,
                track: Track::default(),
            })
            .collect();
        Sim {
            rng,
            now: 0,
            dir: PathBuf::from("/raft"),
            watch: Watch {
                check: Checker::new(initial.clone()),
                reads: BTreeMap::new(),
                transfer: None,
                report: Report {
                    seed,
                    ..Report::default()
                },
            },
            initial,
            replicas,
            queue: BTreeMap::new(),
            sent: 0,
            partition: None,
            payload: 0,

            cfg,
        }
    }

    fn faulty(&self) -> bool {
        self.now < self.cfg.ticks
    }

    /// One tick of simulated time.
    fn tick(&mut self) {
        if self.now == self.cfg.ticks {
            self.heal();
        }
        if self.faulty() {
            self.inject();
        }
        for i in 0..self.replicas.len() {
            if self.replicas[i].node.is_none() && self.replicas[i].down_until <= self.now {
                self.start(i);
            }
        }
        for i in 0..self.replicas.len() {
            let Replica { node, track, .. } = &mut self.replicas[i];
            let Some(active) = node else { continue };
            match active.tick() {
                Ok(out) => {
                    self.watch.observe(active, track);
                    if let Some(snapshot) = &out.snapshot {
                        self.watch.restore(active.id(), track, snapshot);
                    }
                    for entry in &out.committed {
                        track.applied += 1;
                        self.watch.check.apply(active.id(), track.applied, entry);
                        track.digest = fold(track.digest, entry);
                        self.watch.check.state(active.id(), track.applied, track.digest);
                    }
                    for read in &out.reads {
                        self.watch.answered(i, track, read);
                    }
                    if self.rng.chance(self.cfg.faults.snapshot) {
                        if let Err(error) = self.watch.take_snapshot(active, track) {
                            self.failed(i, error);
                        }
                    }
                    self.send(out.messages);
                }
                Err(error) => self.failed(i, error),
            }
        }
        if (self.now < self.cfg.ticks + self.cfg.heal_ticks / 2) && self.rng.chance(self.cfg.faults.propose) {
            self.propose();
        }
        if (self.now < self.cfg.ticks + self.cfg.heal_ticks / 2) && self.rng.chance(self.cfg.faults.read) {
            self.read();
        }
        if (self.now < self.cfg.ticks + self.cfg.heal_ticks / 2) && self.rng.chance(self.cfg.faults.membership) {
            self.reconfigure();
        }
        if (self.now < self.cfg.ticks + self.cfg.heal_ticks / 2) && self.rng.chance(self.cfg.faults.transfer) {
            self.hand_over();
        }
        self.deliver();
        if self.now.is_multiple_of(16) {
            self.watch.check.logs(&self.logs());
        }
        self.now += 1;
    }

    fn logs(&self) -> Vec<LogView> {
        self.replicas
            .iter()
            .filter_map(|r| r.node.as_ref().map(|n| (n.snapshot_index(), n.log_snapshot().1)))
            .collect()
    }

    fn inject(&mut self) {
        let f = self.cfg.faults.clone();
        if self.partition.as_ref().is_some_and(|(until, _)| *until <= self.now) {
            self.partition = None;
        }
        if self.partition.is_none() && self.rng.chance(f.partition) {
            let sides = self.replicas.iter().map(|_| self.rng.next() & 1 == 1).collect();
            self.partition = Some((self.now + self.rng.range((10, 100)), sides));
            self.watch.report.partitions += 1;
        }
        // A server that no live node counts as a voter cannot hold anyone up.
        let voting: Vec<NodeId> = (self.replicas.iter())
            .filter_map(|r| r.node.as_ref())
            .flat_map(Node::voters)
            .collect();
        let bound = (self.fewest_voters() as usize).saturating_sub(1) / 2;
        for i in 0..self.replicas.len() {
            let up = self.replicas[i].node.is_some();
            if up && self.rng.chance(f.crash) {
                let damaged = (self.replicas.iter().enumerate())
                    .filter(|(replica_index, r)| r.track.damaged && voting.contains(&(*replica_index as NodeId + 1)))
                    .count();
                let corrupt = self.rng.chance(f.corrupt) && damaged < bound;
                self.crash(i, corrupt);
            } else if up && self.rng.chance(f.io_error) {
                let n = self.rng.below(8);
                self.replicas[i].env.fail_after(n);
            }
        }
    }

    /// Faults stop: partitions heal, disks stop failing, everyone restarts.
    fn heal(&mut self) {
        self.partition = None;
        for r in &mut self.replicas {
            r.env.heal();
            r.down_until = r.down_until.min(self.now);
        }
    }

    /// The smallest voter set the cluster can have: the operator never goes
    /// below 3 voters (or all the servers, if there are fewer), and without
    /// an operator it stays at its initial size.
    fn fewest_voters(&self) -> u64 {
        match self.cfg.faults.membership {
            0 => self.initial.len() as u64,
            _ => self.cfg.replicas.min(3),
        }
    }

    fn start(&mut self, i: usize) {
        let id = i as NodeId + 1;
        let base = match id <= self.initial.len() as NodeId {
            true => Config::cluster(id, self.initial.clone()),
            false => Config::joiner(id),
        };
        let seed = self.rng.next();
        let cfg = Config {
            seed,
            pre_vote: self.rng.next() & 1 == 0,
            // Tiny chunks exercise snapshot delivery over the faulty network.
            snapshot_chunk: [0, 3, 5][(seed >> 33) as usize % 3],
            ..base
        };
        let env: Arc<dyn Env> = Arc::new(self.replicas[i].env.clone());
        match FileStorage::open_with_env(env, &self.dir).and_then(|storage| Node::new(cfg, storage)) {
            Ok(node) => {
                let replica = &mut self.replicas[i];
                replica.track = Track {
                    damaged: node.recovering(),
                    ..Track::default()
                };
                replica.node = Some(node);
            }
            Err(error) => self.failed(i, error),
        }
    }

    /// The process dies, then the power goes out; optionally a bit of a log
    /// file rots while the replica is down.
    fn crash(&mut self, i: usize, corrupt: bool) {
        let rng = &mut self.rng;
        let replica = &mut self.replicas[i];
        replica.node = None;
        self.watch.reads.retain(|&(id, _), _| id != i);
        replica
            .env
            .crash(&mut |unsynced| rng.below(unsynced as u64 + 1) as usize);
        if corrupt {
            // Corruption is a separate fault; pending I/O failures must not prevent it.
            replica.env.heal();
            self.watch.check.corrupted(
                i as NodeId + 1,
                corrupt_log(&replica.env, &self.dir, &mut |n| rng.below(n)),
            );
            replica.track.damaged = true;
            self.watch.report.corruptions += 1;
        }
        replica.down_until = self.now + rng.range(self.cfg.faults.downtime);
        self.watch.report.crashes += 1;
    }

    /// A replica returned an error: expected only from an injected I/O fault,
    /// on which the process crashes.
    fn failed(&mut self, i: usize, error: RaftError) {
        let replica = &self.replicas[i];
        let injected = replica.env.injected();
        self.watch.report.io_errors += u64::from(self.watch.check.failed(i as NodeId + 1, injected, error));
        // A failed disk stays failed through a power cycle; recovery can fail too.
        self.crash(i, false);
    }

    fn ask_leader<T>(&mut self, request: impl FnOnce(&Node, &mut Rng) -> Result<T, RaftError>) -> Option<T> {
        let (i, node, track) = newest_leader(&mut self.replicas)?;
        match request(node, &mut self.rng) {
            Ok(value) => {
                self.watch.observe(node, track);
                Some(value)
            }
            Err(RaftError::NotReady | RaftError::NotLeader(_) | RaftError::BadConfig(_)) => None,
            Err(error) => {
                self.failed(i, error);
                None
            }
        }
    }

    /// The operator asks the leader for one membership change: it adds a
    /// learner, promotes one, removes a voter or drops a learner. A leader
    /// refuses when a change is pending, when a learner has not caught up, or
    /// when it has just lost its leadership; that is normal.
    fn reconfigure(&mut self) {
        let replicas = self.cfg.replicas;
        let fewest = self.fewest_voters();
        self.ask_leader(|node, rng| {
            let (voters, learners) = (node.voters(), node.learners());
            let outside = (1..=replicas).filter(|id| !voters.contains(id) && !learners.contains(id));
            let mut ops: Vec<(Op, NodeId)> = outside.map(|id| (Op::AddLearner, id)).collect();
            ops.extend(
                learners
                    .iter()
                    .flat_map(|&id| [(Op::AddVoter, id), (Op::RemoveLearner, id)]),
            );
            if voters.len() as u64 > fewest {
                ops.extend(voters.iter().map(|&id| (Op::RemoveVoter, id)));
            }
            if ops.is_empty() {
                return Ok(());
            }
            let (op, id) = ops[rng.below(ops.len() as u64) as usize];
            match op {
                Op::AddLearner => node.add_learner(id),
                Op::RemoveLearner => node.remove_learner(id),
                Op::AddVoter => node.add_voter(id).map(|_| ()),
                Op::RemoveVoter => node.remove_voter(id).map(|_| ()),
            }
        });
    }

    /// The operator asks the leader to hand leadership to another voter. A
    /// leader only refuses for a target that is not a voter or is itself,
    /// which this never asks for, so it takes the request.
    fn hand_over(&mut self) {
        let target = self.ask_leader(|node, rng| {
            let others: Vec<NodeId> = node.voters().into_iter().filter(|&id| id != node.id()).collect();
            if others.is_empty() {
                return Ok(None);
            }
            let target = others[rng.below(others.len() as u64) as usize];
            node.transfer_leadership(target).map(|()| Some(target))
        });
        if let Some(Some(id)) = target {
            self.watch.report.transfers += 1;
            self.watch.transfer = Some(id);
        }
    }

    fn propose(&mut self) {
        self.payload += 1;
        let data = self.payload.to_le_bytes().to_vec();
        self.ask_leader(|node, _| node.propose(data));
    }

    /// A client asks a leader, any leader: a stale one that still believes
    /// it leads must never answer.
    fn read(&mut self) {
        let leaders: Vec<(usize, &Node)> = self
            .replicas
            .iter()
            .enumerate()
            .filter_map(|(i, replica)| replica.node.as_ref().map(|node| (i, node)))
            .filter(|(_, node)| node.role() == NodeState::Leader)
            .collect();
        if leaders.is_empty() {
            return;
        }
        let (i, node) = leaders[self.rng.below(leaders.len() as u64) as usize];
        if let Some(read) = self.watch.check.asked(node.id(), node.read_index()) {
            self.watch.reads.insert((i, read), self.watch.check.top());
        }
    }

    fn send(&mut self, messages: Vec<Message>) {
        let f = &self.cfg.faults;
        for m in messages {
            self.watch.report.snapshots_sent += (m.msg_type == MsgType::InstallSnapshot) as u64;
            let faulty = self.now < self.cfg.ticks;
            if faulty && self.rng.chance(f.drop) {
                self.watch.report.dropped += 1;
                continue;
            }
            let copies = 1 + (faulty && self.rng.chance(f.duplicate)) as usize;
            for _ in 0..copies {
                let at = self.now + self.rng.range((1, f.max_delay));
                self.sent += 1;
                self.queue.insert((at, self.sent), m.clone());
            }
        }
    }

    fn cut(&self, a: NodeId, b: NodeId) -> bool {
        (self.partition.as_ref()).is_some_and(|(_, side)| side[a as usize - 1] != side[b as usize - 1])
    }

    fn deliver(&mut self) {
        while let Some(first) = self.queue.first_entry() {
            if first.key().0 > self.now {
                break;
            }
            let (_, message) = first.remove_entry();
            let to = message.to as usize - 1;
            let cut = self.cut(message.from, message.to);
            let Replica { node, track, .. } = &mut self.replicas[to];
            match (node, cut) {
                (Some(active), false) => {
                    self.watch.report.delivered += 1;
                    match active.step(message) {
                        Ok(replies) => {
                            self.watch.observe(active, track);
                            self.send(replies);
                        }
                        Err(error) => self.failed(to, error),
                    }
                }
                _ => self.watch.report.dropped += 1,
            }
        }
    }

    /// After healing: every replica up, one leader, and the voters of its
    /// configuration caught up, with identical logs (past the newest
    /// snapshot), commit indices and state machines. Servers that are not
    /// voters, such as the removed ones, are not expected to.
    fn converged(&mut self) {
        let up: Vec<&Node> = self.replicas.iter().filter_map(|r| r.node.as_ref()).collect();
        let leaders = up.iter().filter(|n| n.role() == NodeState::Leader).count();
        let leader = up.iter().find(|n| n.role() == NodeState::Leader);
        let voters = leader.map_or_else(Vec::new, |n| n.voters());
        // A leader that is not among its own voters has not stepped down.
        let leads_itself = leader.is_some_and(|n| voters.contains(&n.id()));
        let members: Vec<usize> = (0..self.replicas.len())
            .filter(|&i| voters.contains(&(i as NodeId + 1)))
            .collect();
        let nodes: Vec<&Node> = members.iter().filter_map(|&i| self.replicas[i].node.as_ref()).collect();
        let logs: Vec<LogView> = nodes.iter().map(|n| (n.snapshot_index(), n.log_snapshot().1)).collect();
        let commits: Vec<Index> = nodes.iter().map(|n| n.commit_index()).collect();
        let recovering = nodes.iter().filter(|n| n.recovering()).count();
        let machines: Vec<(Index, u64)> = members
            .iter()
            .map(|&i| (self.replicas[i].track.applied, self.replicas[i].track.digest))
            .collect();
        let floor = logs.iter().map(|l| l.0).max().unwrap_or(0);
        let lasts: Vec<Index> = logs.iter().map(|l| l.0 + l.1.len() as Index).collect();
        let ok = (up.len() == self.replicas.len())
            && (leaders == 1)
            && leads_itself
            && (recovering == 0)
            && lasts.windows(2).all(|w| w[0] == w[1])
            && logs.windows(2).all(|w| after(&w[0], floor) == after(&w[1], floor))
            && commits.windows(2).all(|w| w[0] == w[1])
            && machines.windows(2).all(|w| w[0] == w[1]);
        if !ok {
            let replicas: Vec<_> = up
                .iter()
                .map(|n| ReplicaState {
                    id: n.id(),
                    role: n.role(),
                    term: n.term(),
                    voters: n.voters(),
                    commit: n.commit_index(),
                    recovering: n.recovering(),
                })
                .collect();
            self.watch.check.fail(Failure::NoConvergence {
                up: up.len(),
                total: self.replicas.len(),
                leaders,
                state: Box::new(ConvergenceState {
                    voters,
                    recovering,
                    lasts,
                    commits,
                    machines,
                    replicas,
                }),
            });
            return;
        }
        self.watch.report.committed = commits[0];
        self.watch.report.reconfigs = self.watch.check.configs.len() as u64 - 1;
    }
}

/// What the operator asks of a leader.
#[derive(Clone, Copy)]
enum Op {
    AddLearner,
    AddVoter,
    RemoveVoter,
    RemoveLearner,
}

fn newest_leader(replicas: &mut [Replica]) -> Option<(usize, &Node, &mut Track)> {
    replicas
        .iter_mut()
        .enumerate()
        .filter_map(|(i, replica)| match replica {
            Replica {
                node: Some(node),
                track,
                ..
            } if node.role() == NodeState::Leader => Some((i, &*node, track)),
            _ => None,
        })
        .max_by_key(|(_, node, _)| node.term())
}

impl Watch {
    fn restore(&mut self, id: NodeId, track: &mut Track, snapshot: &Snapshot) {
        track.digest = self.check.restored(id, snapshot);
        track.applied = snapshot.index;
        self.report.restores += 1;
    }

    fn take_snapshot(&mut self, node: &Node, track: &Track) -> Result<(), RaftError> {
        if track.applied > node.snapshot_index() {
            node.compact(track.applied, track.digest.to_le_bytes().to_vec())?;
            self.report.snapshots += 1;
        }
        Ok(())
    }

    fn observe(&mut self, node: &Node, track: &mut Track) {
        let (id, term, commit) = (node.id(), node.term(), node.commit_index());
        let view = || (node.snapshot_index(), node.log_snapshot().1);
        if node.role() == NodeState::Leader && self.check.leader(id, term, &view) {
            self.report.elections += 1;
            self.report.handovers += u64::from(self.transfer.take() == Some(id));
        }
        if commit > track.seen_commit {
            // A snapshot's entries are absent from the remaining log.
            let log = view();
            let from = track.seen_commit.max(log.0);
            self.check
                .commit(id, term, &log.1[(from - log.0) as usize..(commit - log.0) as usize]);
            track.seen_commit = commit;
        }
        if !node.config_pending() {
            self.check.config_at(id, commit, &node.voters());
        }
        if track.damaged && !node.recovering() {
            track.damaged = false;
            self.report.recoveries += 1;
        }
    }

    fn answered(&mut self, i: usize, track: &Track, read: &ReadState) {
        self.check
            .answered(i as NodeId + 1, self.reads.remove(&(i, read.id)), track.applied, read);
        match read.index {
            Some(_) => self.report.reads_served += 1,
            None => self.report.reads_failed += 1,
        }
    }
}
