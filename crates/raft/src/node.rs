//! Deterministic Raft node (Ongaro & Ousterhout): leader election, log
//! replication, majority-quorum commit. Driven by `tick()` (logical time) and
//! `step(msg)`; every event advances a Lamport clock and every message
//! carries it, so nothing depends on the wall clock.
//!
//! Durability: term, vote and entries are written to [`Storage`] *before* the
//! in-memory state changes and before any message that depends on them is
//! returned, so a node that crashes and restarts never votes twice in a term
//! nor forgets an entry it acknowledged.
//!
//! Pre-vote (Raft thesis §9.6): a node whose election timer fires first asks
//! its peers whether they would vote for it, without changing its term. Only
//! with a majority of promises does it campaign. A node cut off from the
//! cluster therefore never inflates its term, and does not depose a healthy
//! leader when it comes back. A peer refuses while it hears from a leader, so
//! a node that merely lost contact cannot win either.
//!
//! Protocol-aware recovery: if storage reports the log damaged
//! ([`DurableState::recovering`]), entries this node acknowledged may be gone,
//! and some of them may have been committed with its help. Such a node never
//! grants a vote and never campaigns, so every election quorum still overlaps
//! every commit quorum in an intact node, and an elected leader holds every
//! committed entry. The node leaves this state once an AppendEntries from the
//! leader of its current term has left it with that leader's whole log, and
//! the exit is made durable first. A single-node cluster has no one to copy
//! from, so a damaged single node stays stuck: that is the correct fail-stop.
//!
//! ReadIndex (Raft thesis §6.4): [`Node::read_index`] gives a linearizable
//! read without writing to the log. The leader notes its commit index, then
//! confirms it is still the leader by getting one AppendEntries of a later
//! round acknowledged by a majority. When the state machine has applied up to
//! that index, `tick()` releases the read, which may then be served from local
//! state. A leader cut off from the majority never confirms, so it can never
//! serve a stale read. A new leader has no entry of its own term committed
//! yet, and then `read_index` asks the caller to retry shortly.
//!
//! Snapshots and log compaction: the application owns the state machine, so
//! it decides when to snapshot. [`Node::compact`] takes the serialized state
//! machine as of an applied index, stores it durably and drops the log up to
//! there. A leader whose follower needs entries it has dropped sends the
//! snapshot instead (`InstallSnapshot`), in chunks of at most
//! [`Config::snapshot_chunk`] bytes, one in flight per follower: the follower
//! answers each with how many bytes it holds, and the leader goes on from
//! there. A chunk that is lost, repeated or out of order, a follower that
//! restarted, and a leader that took a newer snapshot all cost a resend and
//! nothing else; a follower that has not heard an answer within a heartbeat
//! gets the chunk again. The follower collects the chunks in memory and, when
//! it holds all of them, stores the snapshot; `tick()` hands it to the
//! application as [`TickOutcome::snapshot`] to restore the state machine from,
//! before any entries after it. After a restart the first tick does the same
//! with the stored snapshot.
//!
//! Membership changes (Raft thesis section 4.1, one server at a time): the
//! cluster configuration is a voter set held in [`crate::EntryKind::Config`] log
//! entries. A configuration is in effect as soon as its entry is in the log,
//! committed or not, and a truncated entry takes it back to the one before.
//! The leader changes the voter set by one server per entry
//! ([`Node::add_voter`], [`Node::remove_voter`]), so the old and the new
//! majorities always overlap. It refuses a change while an earlier one is not
//! committed, and before it has committed an entry of its own term: without
//! that, two leaders in different terms could pick different configurations
//! on the same log prefix. A new server first joins as a learner
//! ([`Node::add_learner`]): it gets the log but does not vote or count toward
//! any quorum, and [`Node::add_voter`] waits until it has caught up, so a
//! slow newcomer cannot stall commits. A node that is not a voter never votes
//! and never campaigns, and as long as a node hears from a leader, vote
//! traffic from a server outside the voter set is ignored, so a removed server
//! cannot depose it (with pre-vote on, which is the default, it cannot disturb
//! a cluster that has a leader either way). Without a leader the traffic is
//! answered: a server that has not heard that another was added may need that
//! one to win. Granting a vote needs no membership, only the candidate's own
//! voter set decides whether it counts. A server whose removal is still
//! uncommitted keeps campaigning, see `is_member`. A leader that
//! commits its own removal steps down. Until the cluster has a configuration
//! entry the configured voters apply ([`Config::voters`]); an empty list makes
//! a node that waits to be added ([`Config::joiner`]).
//!
//! Leadership transfer (Raft thesis section 3.10): [`Node::transfer_leadership`]
//! hands leadership to a voter, so that a leader can be taken out of service
//! without the cluster waiting out an election timeout. The leader takes no
//! writes or membership changes meanwhile, so the log stops growing; it keeps
//! replicating to the target, and once the target holds the whole log it sends
//! `TimeoutNow`. The target then campaigns at once, with no pre-vote, and as
//! its log is as good as the leader's it wins, the old leader stepping down
//! on seeing the higher term. A transfer that has not made the target leader
//! within an election timeout is abandoned, and the leader takes writes again.
//! Only liveness depends on any of it: a `TimeoutNow` is just a reason to
//! campaign, and campaigning is always safe.
//!
//! A new leader appends an empty entry of its term at once (Raft thesis
//! section 6.4). Entries of earlier terms commit only together with an entry
//! of the leader's own term, so without it they could stay uncommitted, and
//! stale entries on a follower unreplaced, until a client happened to write.
//! Applications must ignore entries with empty data.
//!
//! Committed entries are handed out by `tick()` in index order, exactly once
//! per process lifetime (after a restart they are replayed from just after the
//! snapshot, or from index 1 without one, as the commit index is re-learned).

use crate::clock::LamportClock;
use crate::error::{Error, LogError, Result};
use crate::log::{Log, LogEntry};
use crate::message::{Message, MsgType};
use crate::quorum::{is_majority, quorum};
use crate::storage::{DurableState, Snapshot, Storage};
use crate::{Index, NodeId, Term};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Maximum entries shipped in one AppendEntries.
pub const MAX_BATCH: usize = 64;

/// The default [`Config::snapshot_chunk`]: 1 MiB.
pub const SNAPSHOT_CHUNK: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeState {
    Follower,
    /// Collecting pre-vote promises; the term has not changed yet.
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, Default)]
pub struct TickOutcome {
    /// Messages to deliver to peers.
    pub messages: Vec<Message>,
    /// A snapshot to restore the state machine from, before applying
    /// `committed`, which then follows it: set after a restart and when the
    /// leader sent a snapshot. It replaces the state machine's state.
    pub snapshot: Option<Arc<Snapshot>>,
    /// Newly committed entries, to apply to the state machine in order.
    pub committed: Vec<LogEntry>,
    /// Reads that are decided, see [`Node::read_index`].
    pub reads: Vec<ReadState>,
}

/// The end of a [`Node::read_index`] request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadState {
    /// The id `read_index` returned.
    pub id: u64,
    /// `Some(i)`: the leader was confirmed with commit index `i`, and every
    /// entry up to `i` has been handed out by `tick` (`TickOutcome::committed`
    /// of this or an earlier tick). Once the caller has applied them, a read
    /// of the state machine is linearizable. `None`: leadership was lost
    /// before it was confirmed; retry on the current leader.
    pub index: Option<Index>,
}

/// Leader: how much of its snapshot a follower has acknowledged.
struct SnapOut {
    /// The snapshot this is about, by the index it ends at.
    index: Index,
    /// Where the next chunk starts.
    offset: usize,
    /// The tick a chunk was last sent on.
    sent: u64,
}

/// Leader: leadership is being handed to `target`.
#[derive(Clone, Copy)]
struct Transfer {
    target: NodeId,
    /// The tick it started on.
    started: u64,
}

/// Follower: a snapshot that is being received.
struct Incoming {
    /// Which snapshot: who sends it, in which term, the index it ends at and
    /// its length. Two servers' snapshots at one index may differ in bytes.
    key: (NodeId, Term, Index, u64),
    /// The bytes received so far, from the start.
    data: Vec<u8>,
}

/// A read waiting for a majority to confirm the leader.
struct PendingRead {
    id: u64,
    index: Index,
    /// Round of the AppendEntries that confirms it (`None`: not yet sent).
    round: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    /// The voters until the log holds a configuration entry (or a snapshot
    /// that knows one). Empty for a node that waits to be added to a cluster.
    pub voters: Vec<NodeId>,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub heartbeat_interval: u64,
    pub seed: u64,
    /// Ask for pre-votes before campaigning.
    pub pre_vote: bool,
    /// The most bytes of a snapshot a leader sends in one message (0: the
    /// whole snapshot, in one).
    pub snapshot_chunk: usize,
}

impl Config {
    pub fn single(id: NodeId) -> Self {
        Config {
            id,
            voters: vec![id],
            election_timeout_min: 5,
            election_timeout_max: 10,
            heartbeat_interval: 2,
            seed: 0x1234_5678_9abc_def0,
            pre_vote: true,
            snapshot_chunk: SNAPSHOT_CHUNK,
        }
    }

    /// A node that is not in any cluster yet: it votes for nobody and never
    /// campaigns, and learns the configuration from the leader that adds it
    /// ([`Node::add_learner`], then [`Node::add_voter`]).
    pub fn joiner(id: NodeId) -> Self {
        Config::cluster(id, Vec::new())
    }

    pub fn cluster(id: NodeId, voters: Vec<NodeId>) -> Self {
        Config {
            id,
            voters,
            election_timeout_min: 10,
            election_timeout_max: 20,
            heartbeat_interval: 3,
            seed: 0x0fed_cba9_8765_4321,
            pre_vote: true,
            snapshot_chunk: SNAPSHOT_CHUNK,
        }
    }
}

struct Inner {
    role: NodeState,
    term: Term,
    voted_for: Option<NodeId>,
    leader_id: Option<NodeId>,
    log: Log,
    commit_index: Index,
    last_applied: Index,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    votes: BTreeSet<NodeId>,
    pre_votes: BTreeSet<NodeId>,
    next_index: BTreeMap<NodeId, Index>,
    match_index: BTreeMap<NodeId, Index>,
    rng: u64,
    clock: LamportClock,
    recovering: bool,
    next_read_id: u64,
    /// Last read round sent as leader.
    read_round: u64,
    /// The highest read round each peer acknowledged as leader.
    read_acked: BTreeMap<NodeId, u64>,
    reads: Vec<PendingRead>,
    /// Confirmed reads, released by the next tick.
    reads_ready: Vec<(u64, Index)>,
    /// Reads abandoned because this node stopped being leader.
    reads_failed: Vec<u64>,
    /// The snapshot at the log's base, which a leader sends to a follower
    /// that needs entries below it.
    snapshot: Option<Arc<Snapshot>>,
    /// A snapshot the next tick hands to the application.
    install: Option<Arc<Snapshot>>,
    /// Ticks so far.
    ticks: u64,
    /// Leader only: the followers that are being sent the snapshot.
    snap_out: BTreeMap<NodeId, SnapOut>,
    /// A snapshot being received from the leader.
    incoming: Option<Incoming>,
    /// Leader only: the transfer of leadership that is under way.
    transfer: Option<Transfer>,
    /// Leader only: servers that get the log without being voters, so that
    /// they can catch up before they are added.
    learners: BTreeSet<NodeId>,
}

pub struct Node {
    cfg: Config,
    /// `cfg.voters`, ascending and deduplicated: the voters until the log
    /// knows a configuration.
    initial: Vec<NodeId>,
    storage: Arc<dyn Storage>,
    state: Mutex<Inner>,
}

/// The xorshift state of one node. `(seed ^ id) | 1` would give nodes 2 and 3
/// the same stream, because `|1` drops the bit that tells their ids apart, so
/// they would keep timing out together. The splitmix64 finalizer keeps the
/// streams of different ids unrelated.
fn node_rng(seed: u64, id: NodeId) -> u64 {
    let mut z = seed ^ id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) | 1
}

/// Randomized election timeout in `[min, max]` (xorshift64*, deterministic).
fn random_timeout(cfg: &Config, rng: &mut u64) -> u64 {
    let mut x = *rng;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *rng = x;
    let r = x.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 32;
    let span = cfg
        .election_timeout_max
        .saturating_sub(cfg.election_timeout_min)
        .saturating_add(1);
    cfg.election_timeout_min.max(1) + r % span
}

impl Node {
    pub fn new(cfg: Config, storage: Arc<dyn Storage>) -> Result<Self> {
        if !cfg.voters.is_empty() && !cfg.voters.contains(&cfg.id) {
            return Err(Error::NotConfigured);
        }
        let DurableState {
            term,
            voted_for,
            log,
            recovering,
            snapshot,
        } = storage.load()?;
        if log.base_index() != snapshot.as_ref().map_or(0, |s| s.index) {
            return Err(crate::StorageError::SnapshotBaseMismatch {
                base: log.base_index(),
                snapshot: snapshot.as_ref().map_or(0, |s| s.index),
            }
            .into());
        }
        let initial: BTreeSet<NodeId> = cfg.voters.iter().copied().collect();
        let mut rng = node_rng(cfg.seed, cfg.id);
        let election_timeout = random_timeout(&cfg, &mut rng);
        Ok(Node {
            initial: initial.into_iter().collect(),
            storage,
            state: Mutex::new(Inner {
                role: NodeState::Follower,
                term,
                voted_for,
                leader_id: None,
                commit_index: log.base_index(),
                last_applied: log.base_index(),
                log,
                election_elapsed: 0,
                election_timeout,
                heartbeat_elapsed: 0,
                votes: BTreeSet::new(),
                pre_votes: BTreeSet::new(),
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                rng,
                clock: LamportClock::new(),
                recovering,
                next_read_id: 0,
                read_round: 0,
                read_acked: BTreeMap::new(),
                reads: Vec::new(),
                reads_ready: Vec::new(),
                reads_failed: Vec::new(),
                install: snapshot.clone(),
                snapshot,
                ticks: 0,
                snap_out: BTreeMap::new(),
                incoming: None,
                transfer: None,
                learners: BTreeSet::new(),
            }),
            cfg,
        })
    }

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }

    pub fn role(&self) -> NodeState {
        self.state.lock().role
    }

    pub fn term(&self) -> Term {
        self.state.lock().term
    }

    /// Last known leader of the current term.
    pub fn leader(&self) -> Option<NodeId> {
        self.state.lock().leader_id
    }

    pub fn commit_index(&self) -> Index {
        self.state.lock().commit_index
    }

    pub fn logical_time(&self) -> u64 {
        self.state.lock().clock.now()
    }

    /// The log was damaged: no voting or campaigning until caught up.
    pub fn recovering(&self) -> bool {
        self.state.lock().recovering
    }

    /// Index of the last entry the snapshot covers (0: no snapshot).
    pub fn snapshot_index(&self) -> Index {
        self.state.lock().log.base_index()
    }

    /// The voters in effect: the last configuration in the log, committed or
    /// not.
    pub fn voters(&self) -> Vec<NodeId> {
        let s = self.state.lock();
        self.voters_of(&s).to_vec()
    }

    /// Whether the log holds a configuration entry that is not committed yet.
    /// A leader starts no other membership change meanwhile.
    pub fn config_pending(&self) -> bool {
        let s = self.state.lock();
        s.log.config_index() > s.commit_index
    }

    /// The servers this leader replicates to without them voting.
    pub fn learners(&self) -> Vec<NodeId> {
        self.state.lock().learners.iter().copied().collect()
    }

    /// The voters in effect, ascending.
    fn voters_of<'a>(&'a self, s: &'a Inner) -> &'a [NodeId] {
        match s.log.voters() {
            [] => &self.initial,
            voters => voters,
        }
    }

    /// The voters in effect at `index`, which the log must still hold.
    fn voters_at<'a>(&'a self, s: &'a Inner, index: Index) -> &'a [NodeId] {
        match s.log.voters_at(index) {
            [] => &self.initial,
            voters => voters,
        }
    }

    fn is_voter(&self, s: &Inner) -> bool {
        self.voters_of(s).binary_search(&self.cfg.id).is_ok()
    }

    /// Whether `id` takes part in elections: it is a voter, or it is a voter
    /// of the committed configuration and an uncommitted change removes it.
    /// The latter matters: the leader that appended the removal may be gone,
    /// with the entry on the removed server (which has the longest log) and
    /// nowhere else, and the voters that remain cannot win without its vote.
    /// Safe, because a candidate counts the votes it needs in its own latest
    /// configuration, which differs from the committed one by one server. A
    /// removal that is committed ends it.
    fn is_member(&self, s: &Inner, id: NodeId) -> bool {
        let pending = s.log.config_index() > s.commit_index;
        let voter = |voters: &[NodeId]| voters.binary_search(&id).is_ok();
        voter(self.voters_of(s)) | (pending & voter(self.voters_at(s, s.commit_index)))
    }

    /// How many of `votes` are voters in the configuration in effect.
    fn counted(&self, s: &Inner, votes: &BTreeSet<NodeId>) -> usize {
        let voters = self.voters_of(s);
        votes.iter().filter(|v| voters.binary_search(v).is_ok()).count()
    }

    /// The voters other than this node.
    fn others(&self, s: &Inner) -> Vec<NodeId> {
        (self.voters_of(s).iter().copied())
            .filter(|&v| v != self.cfg.id)
            .collect()
    }

    /// Current term and the log: the entries after the snapshot.
    pub fn log_snapshot(&self) -> (Term, Vec<LogEntry>) {
        let s = self.state.lock();
        (s.term, s.log.entries().to_vec())
    }

    /// Snapshots the state machine: `data` is its state after applying every
    /// entry up to `index`, which must be above the current snapshot and not
    /// beyond what [`Node::tick`] has handed out. The snapshot is stored
    /// durably, then the log up to `index` is dropped.
    pub fn compact(&self, index: Index, data: Vec<u8>) -> Result<()> {
        let mut s = self.state.lock();
        if index > s.last_applied {
            return Err(Error::BadSnapshot("index is not applied yet"));
        }
        // An applied index is in the log unless the snapshot already covers it.
        let Some(term) = s.log.get(index).map(|entry| entry.term) else {
            return Err(Error::BadSnapshot("index is not above the snapshot"));
        };
        let voters = self.voters_at(&s, index).to_vec();
        let snapshot = Arc::new(Snapshot {
            index,
            term,
            voters,
            data,
        });
        s.log.install_snapshot_with(index, term, snapshot.voters.clone(), || {
            self.storage.install_snapshot(snapshot.clone())
        })?;
        s.snapshot = Some(snapshot);
        s.clock.tick();
        Ok(())
    }

    /// Hands leadership to the voter `target` (see the module docs). Leader
    /// only, and the target must be a voter other than this node. It returns
    /// at once, with the transfer started: [`Node::leader`] is the target
    /// once it has taken over, and [`Node::transferring`] says whether the
    /// transfer is still going. Until then this node refuses `propose` and
    /// membership changes with [`Error::NotReady`]. A new request replaces
    /// the one under way.
    pub fn transfer_leadership(&self, target: NodeId) -> Result<()> {
        let mut s = self.state.lock();
        if s.role != NodeState::Leader {
            return Err(Error::NotLeader(s.leader_id));
        }
        if target == self.cfg.id {
            return Err(Error::Transfer("the target is this node"));
        }
        if !self.voters_of(&s).contains(&target) {
            return Err(Error::Transfer("the target is not a voter"));
        }
        s.transfer = Some(Transfer {
            target,
            started: s.ticks,
        });
        Ok(())
    }

    /// The server leadership is being handed to, if this node leads and is
    /// handing it over.
    pub fn transferring(&self) -> Option<NodeId> {
        self.state.lock().transfer.map(|t| t.target)
    }

    /// Appends `data` to the leader's log (durably); it commits once a
    /// majority has it. Returns its index.
    pub fn propose(&self, data: Vec<u8>) -> Result<Index> {
        let mut s = self.state.lock();
        if s.role != NodeState::Leader {
            return Err(Error::NotLeader(s.leader_id));
        }
        if s.transfer.is_some() {
            return Err(Error::NotReady);
        }
        let entry = LogEntry::new(s.log.last_index() + 1, s.term, data);
        let batch = std::slice::from_ref(&entry);
        s.log.append_with(batch, || self.storage.append_entries(batch))?;
        s.clock.tick();
        Ok(entry.index)
    }

    /// Starts replicating the log to `id`, which does not vote or count
    /// toward any quorum. Leader only. Once it has caught up,
    /// [`Node::add_voter`] makes it a voter.
    pub fn add_learner(&self, id: NodeId) -> Result<()> {
        let mut s = self.state.lock();
        if s.role != NodeState::Leader {
            return Err(Error::NotLeader(s.leader_id));
        }
        if id == self.cfg.id {
            return Err(Error::BadConfig("this node is the leader"));
        }
        if self.voters_of(&s).contains(&id) {
            return Err(Error::BadConfig("already a voter"));
        }
        s.learners.insert(id);
        self.sync_targets(&mut s);
        Ok(())
    }

    /// Stops replicating to the learner `id`.
    pub fn remove_learner(&self, id: NodeId) -> Result<()> {
        let mut s = self.state.lock();
        if s.role != NodeState::Leader {
            return Err(Error::NotLeader(s.leader_id));
        }
        if !s.learners.remove(&id) {
            return Err(Error::BadConfig("not a learner"));
        }
        self.sync_targets(&mut s);
        Ok(())
    }

    /// Makes the learner `id` a voter: appends the configuration entry and
    /// returns its index. It takes effect on this leader at once and is
    /// committed by a majority of the new voter set. Leader only; refused
    /// unless `id` is a learner that holds everything committed, while the
    /// leader has committed an entry of its term and no other change is
    /// uncommitted.
    pub fn add_voter(&self, id: NodeId) -> Result<Index> {
        let mut s = self.state.lock();
        self.may_change_config(&mut s)?;
        if self.voters_of(&s).contains(&id) {
            return Err(Error::BadConfig("already a voter"));
        }
        if !s.learners.contains(&id) {
            return Err(Error::BadConfig("not a learner, add it as one first"));
        }
        if s.match_index.get(&id).copied().unwrap_or(0) < s.commit_index {
            return Err(Error::BadConfig("the learner has not caught up"));
        }
        let mut voters = self.voters_of(&s).to_vec();
        voters.push(id);
        voters.sort_unstable();
        let index = self.append_config(&mut s, &voters)?;
        s.learners.remove(&id);
        Ok(index)
    }

    /// Removes the voter `id`, itself included: appends the configuration
    /// entry and returns its index. A leader that removes itself steps down
    /// once the entry is committed. Same conditions as [`Node::add_voter`]
    /// (but `id` is a voter, and not the last one).
    pub fn remove_voter(&self, id: NodeId) -> Result<Index> {
        let mut s = self.state.lock();
        self.may_change_config(&mut s)?;
        let voters = self.voters_of(&s);
        if !voters.contains(&id) {
            return Err(Error::BadConfig("not a voter"));
        }
        if voters.len() == 1 {
            return Err(Error::BadConfig("cannot remove the last voter"));
        }
        let remaining_voters: Vec<NodeId> = voters.iter().copied().filter(|&v| v != id).collect();
        self.append_config(&mut s, &remaining_voters)
    }

    /// The leader may start a membership change: it has committed an entry of
    /// its own term, and the last change is committed.
    fn may_change_config(&self, s: &mut Inner) -> Result<()> {
        if s.role != NodeState::Leader {
            return Err(Error::NotLeader(s.leader_id));
        }
        if s.transfer.is_some() {
            return Err(Error::NotReady);
        }
        self.need_current_term_commit(s)?;
        if s.log.config_index() > s.commit_index {
            return Err(Error::BadConfig("the previous change is not committed yet"));
        }
        Ok(())
    }

    /// Appends the configuration entry `voters` to the leader's log.
    fn append_config(&self, s: &mut Inner, voters: &[NodeId]) -> Result<Index> {
        let entry = LogEntry::config(s.log.last_index() + 1, s.term, voters);
        let batch = std::slice::from_ref(&entry);
        s.log.append_with(batch, || self.storage.append_entries(batch))?;
        s.clock.tick();
        self.sync_targets(s);
        Ok(entry.index)
    }

    /// Leader: replicate to the servers that need the log. Those are the
    /// voters, the learners, and the voters of the committed configuration:
    /// a server removed by an uncommitted change keeps getting entries until
    /// the change commits, as it may be needed to commit it. Progress of the
    /// ones that stay is kept.
    fn sync_targets(&self, s: &mut Inner) {
        let mut wanted: BTreeSet<NodeId> = (self.voters_of(s).iter())
            .chain(self.voters_at(s, s.commit_index))
            .chain(&s.learners)
            .copied()
            .collect();
        wanted.remove(&self.cfg.id);
        s.next_index.retain(|p, _| wanted.contains(p));
        s.match_index.retain(|p, _| wanted.contains(p));
        s.read_acked.retain(|p, _| wanted.contains(p));
        s.snap_out.retain(|p, _| wanted.contains(p));
        let next = s.log.last_index() + 1;
        for p in wanted {
            s.next_index.entry(p).or_insert(next);
            s.match_index.entry(p).or_insert(0);
            s.read_acked.entry(p).or_insert(0);
        }
    }

    /// Stops being leader without a term change, because the configuration
    /// that excludes this node is committed.
    fn step_down(s: &mut Inner) {
        s.role = NodeState::Follower;
        s.leader_id = None;
        s.election_elapsed = 0;
        s.learners.clear();
        s.next_index.clear();
        s.match_index.clear();
        s.read_acked.clear();
        s.snap_out.clear();
        s.transfer = None;
    }

    /// A leader that has no committed entry of its own term does not know its
    /// commit index is current. It appended one when it was elected, so this
    /// only asks the caller to retry until that has committed.
    fn need_current_term_commit(&self, s: &Inner) -> Result<()> {
        match s.log.term_at(s.commit_index) == Some(s.term) {
            true => Ok(()),
            false => Err(Error::NotReady),
        }
    }

    /// Starts a linearizable read and returns its id; the answer arrives in
    /// [`TickOutcome::reads`] (see [`ReadState`]). Ids are unique within one
    /// process lifetime.
    ///
    /// Leader only. `Err(NotReady)` means the leader has no committed entry
    /// of its own term yet, which it needs to know its commit index is
    /// current; the empty entry it appended when elected is on its way, so
    /// retry after a few ticks.
    pub fn read_index(&self) -> Result<u64> {
        let mut s = self.state.lock();
        if s.role != NodeState::Leader {
            return Err(Error::NotLeader(s.leader_id));
        }
        self.need_current_term_commit(&s)?;
        s.next_read_id += 1;
        s.clock.tick();
        let (id, index) = (s.next_read_id, s.commit_index);
        if self.others(&s).is_empty() {
            s.reads_ready.push((id, index));
        } else {
            s.reads.push(PendingRead { id, index, round: None });
        }
        Ok(id)
    }

    /// A node that is no longer leader will never confirm its pending reads.
    fn fail_unconfirmed_reads(s: &mut Inner) {
        if s.role != NodeState::Leader {
            let ids: Vec<u64> = s.reads.drain(..).map(|r| r.id).collect();
            s.reads_failed.extend(ids);
        }
    }

    /// Moves reads whose round a majority has acknowledged to `reads_ready`.
    fn confirm_reads(&self, s: &mut Inner) {
        let voters = self.voters_of(s);
        let n = voters.len();
        let me = usize::from(voters.contains(&self.cfg.id));
        let acked: Vec<u64> = (voters.iter())
            .filter(|&&v| v != self.cfg.id)
            .map(|v| s.read_acked.get(v).copied().unwrap_or(0))
            .collect();
        let confirmed = |r: &PendingRead| {
            let acks = acked.iter().filter(|&&a| Some(a) >= r.round).count();
            r.round.is_some() & is_majority(me + acks, n)
        };
        let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut s.reads).into_iter().partition(confirmed);
        s.reads = waiting;
        s.reads_ready.extend(ready.into_iter().map(|r| (r.id, r.index)));
    }

    /// Advances logical time by one tick: heartbeats / replication as leader,
    /// election timeout otherwise. Returns messages and newly committed entries.
    pub fn tick(&self) -> Result<TickOutcome> {
        let mut s = self.state.lock();
        let mut messages = Vec::new();
        s.ticks += 1;
        Self::fail_unconfirmed_reads(&mut s);
        if s.role == NodeState::Leader {
            s.heartbeat_elapsed += 1;
            // Reads wait for a round that starts after they were asked.
            let reads_due = s.reads.iter().any(|r| r.round.is_none());
            if (s.heartbeat_elapsed >= self.cfg.heartbeat_interval) | reads_due {
                s.heartbeat_elapsed = 0;
                let round = if reads_due {
                    s.read_round += 1;
                    s.read_round
                } else {
                    0
                };
                for r in s.reads.iter_mut().filter(|r| r.round.is_none()) {
                    r.round = Some(round);
                }
                let targets: Vec<NodeId> = s.next_index.keys().copied().collect();
                for p in targets {
                    // A chunk of a snapshot went out less than a heartbeat
                    // ago, and its answer sends the next one: do not repeat it.
                    let waiting = (s.snap_out.get(&p)).is_some_and(|o| s.ticks - o.sent < self.cfg.heartbeat_interval);
                    if waiting & !reads_due {
                        continue;
                    }
                    let mut m = self.replicate(&mut s, p);
                    m.read_ctx = round;
                    messages.push(Self::send(&mut s, m));
                }
            }
            self.drive_transfer(&mut s, &mut messages);
            self.maybe_commit(&mut s);
        } else {
            s.election_elapsed += 1;
            if s.election_elapsed >= s.election_timeout {
                // The leader's lease is over, whether or not this node may
                // campaign: others may need its vote.
                s.leader_id = None;
                if s.recovering | !self.is_member(&s, self.cfg.id) {
                    s.election_elapsed = 0;
                } else {
                    self.start_election(&mut s, &mut messages)?;
                }
            }
        }
        let committed = s.log.entries_after(s.last_applied, s.commit_index)?;
        let snapshot = s.install.take();
        s.last_applied = s.commit_index;
        // A confirmed read's index is a commit index from before this tick,
        // and the tick has just handed out everything up to the commit index.
        let mut reads: Vec<ReadState> = (std::mem::take(&mut s.reads_ready).into_iter())
            .map(|(id, index)| ReadState { id, index: Some(index) })
            .collect();
        reads.extend(s.reads_failed.drain(..).map(|id| ReadState { id, index: None }));
        Ok(TickOutcome {
            messages,
            snapshot,
            committed,
            reads,
        })
    }

    /// Handles one message from a peer; returns the replies to send.
    pub fn step(&self, msg: Message) -> Result<Vec<Message>> {
        let mut s = self.state.lock();
        // Only voters take part in elections. A server that was removed, or
        // has not learned yet that it was added, must not move anybody's
        // term. Appends and snapshots come from whoever leads, and replies
        // are matched against the leader's own targets. A message from this
        // node itself is a transport mistake.
        let vote_traffic = matches!(
            msg.msg_type,
            MsgType::RequestVote | MsgType::RequestVoteReply | MsgType::PreVote | MsgType::PreVoteReply
        );
        // While a leader is heard from, vote traffic from a server outside the
        // configuration is ignored (Raft thesis section 4.2.3). Without a
        // leader it is not: a server this node has not heard was added may be
        // the only one that can win.
        let outsider = vote_traffic & s.leader_id.is_some() & !self.is_member(&s, msg.from);
        if outsider | (msg.from == self.cfg.id) {
            return Ok(Vec::new());
        }
        s.clock.observe(msg.lc);
        // Asking for, or promising, a pre-vote is not a term change.
        let pre = match msg.msg_type {
            MsgType::PreVote => true,
            MsgType::PreVoteReply => msg.vote_granted,
            _ => false,
        };
        if (msg.term > s.term) & !pre {
            self.storage.save_vote(msg.term, None)?;
            s.term = msg.term;
            s.voted_for = None;
            s.leader_id = None;
            s.role = NodeState::Follower;
            s.learners.clear();
            s.incoming = None;
            s.transfer = None;
        }
        let replies: Vec<Message> = if msg.term < s.term {
            self.stale_reply(&s, &msg).into_iter().collect()
        } else {
            match msg.msg_type {
                MsgType::RequestVote => vec![self.on_request_vote(&mut s, &msg)?],
                MsgType::RequestVoteReply => {
                    self.on_vote_reply(&mut s, &msg)?;
                    Vec::new()
                }
                MsgType::AppendEntries => {
                    let mut reply = self.on_append(&mut s, &msg)?;
                    reply.read_ctx = msg.read_ctx;
                    vec![reply]
                }
                MsgType::AppendEntriesReply | MsgType::InstallSnapshotReply => {
                    self.on_append_reply(&mut s, &msg).into_iter().collect()
                }
                MsgType::InstallSnapshot => {
                    let mut reply = self.on_install_snapshot(&mut s, &msg)?;
                    reply.read_ctx = msg.read_ctx;
                    vec![reply]
                }
                MsgType::TimeoutNow => self.on_timeout_now(&mut s, &msg)?,
                MsgType::PreVote => vec![self.on_pre_vote(&s, &msg)],
                MsgType::PreVoteReply => self.on_pre_vote_reply(&mut s, &msg)?,
            }
        };
        Self::fail_unconfirmed_reads(&mut s);
        Ok(replies.into_iter().map(|m| Self::send(&mut s, m)).collect())
    }

    fn send(s: &mut Inner, mut m: Message) -> Message {
        m.lc = s.clock.stamp();
        m
    }

    fn stale_reply(&self, s: &Inner, msg: &Message) -> Option<Message> {
        match msg.msg_type {
            MsgType::RequestVote => Some(Message::request_vote_reply(self.cfg.id, msg.from, s.term, false)),
            MsgType::AppendEntries => Some(Message::append_entries_reply(self.cfg.id, msg.from, s.term, false, 0)),
            MsgType::PreVote => Some(Message::pre_vote_reply(self.cfg.id, msg.from, s.term, false)),
            MsgType::InstallSnapshot => Some(Message::install_snapshot_reply(self.cfg.id, msg.from, s.term, false, 0)),
            MsgType::RequestVoteReply
            | MsgType::AppendEntriesReply
            | MsgType::PreVoteReply
            | MsgType::InstallSnapshotReply
            | MsgType::TimeoutNow => None,
        }
    }

    /// A transfer is under way: once the target holds the whole log, tell it
    /// to campaign (again on every tick until it has, which costs nothing: a
    /// copy that arrives after it started campaigning is of an older term and
    /// is ignored), and give up when it has taken too long.
    fn drive_transfer(&self, s: &mut Inner, out: &mut Vec<Message>) {
        let Some(Transfer { target, started }) = s.transfer else {
            return;
        };
        if s.ticks - started >= self.cfg.election_timeout_min {
            s.transfer = None;
        } else if s.match_index.get(&target).copied().unwrap_or(0) >= s.log.last_index() {
            let m = Message::timeout_now(self.cfg.id, target, s.term);
            out.push(Self::send(s, m));
        }
    }

    /// The leader this node follows asks it to campaign now. Voters that
    /// hold the whole log of the leader, as this one does, win.
    fn on_timeout_now(&self, s: &mut Inner, msg: &Message) -> Result<Vec<Message>> {
        let mut out = Vec::new();
        let asked = (s.leader_id == Some(msg.from)) & self.is_voter(s) & !s.recovering;
        if asked {
            self.campaign(s, &mut out)?;
        }
        Ok(out)
    }

    /// An election timeout: ask for pre-votes, or campaign right away when
    /// pre-vote is off or there is nobody to ask.
    fn start_election(&self, s: &mut Inner, out: &mut Vec<Message>) -> Result<()> {
        let others = self.others(s);
        if !self.cfg.pre_vote | others.is_empty() {
            return self.campaign(s, out);
        }
        s.role = NodeState::PreCandidate;
        s.leader_id = None;
        s.pre_votes.clear();
        s.pre_votes.insert(self.cfg.id);
        s.election_elapsed = 0;
        s.election_timeout = random_timeout(&self.cfg, &mut s.rng);
        let (term, last_index, last_term) = (s.term + 1, s.log.last_index(), s.log.last_term());
        for p in others {
            let m = Message::pre_vote(self.cfg.id, p, term, last_index, last_term);
            out.push(Self::send(s, m));
        }
        Ok(())
    }

    /// Promises a vote for `msg.from` in `msg.term` if it could win one, and
    /// changes nothing: not the term, not the vote, not the election timer.
    /// Refused while a leader is heard from (or this node is the leader), and
    /// when this node is recovering.
    fn on_pre_vote(&self, s: &Inner, msg: &Message) -> Message {
        let up_to_date = (msg.last_log_term, msg.last_log_index) >= (s.log.last_term(), s.log.last_index());
        // A follower forgets its leader when its own election timer fires,
        // so a known leader means one heard from within a timeout.
        let leased = s.leader_id.is_some();
        let granted = (msg.term > s.term) & up_to_date & !leased & !s.recovering;
        let term = if granted { msg.term } else { s.term };
        Message::pre_vote_reply(self.cfg.id, msg.from, term, granted)
    }

    /// Counts a promise; with a majority, starts the real campaign.
    fn on_pre_vote_reply(&self, s: &mut Inner, msg: &Message) -> Result<Vec<Message>> {
        let mut out = Vec::new();
        let current = (s.role == NodeState::PreCandidate) & msg.vote_granted & (msg.term == s.term + 1);
        if current {
            s.pre_votes.insert(msg.from);
            if is_majority(self.counted(s, &s.pre_votes), self.voters_of(s).len()) {
                self.campaign(s, &mut out)?;
            }
        }
        Ok(out)
    }

    fn campaign(&self, s: &mut Inner, out: &mut Vec<Message>) -> Result<()> {
        let term = s.term + 1;
        self.storage.save_vote(term, Some(self.cfg.id))?;
        s.term = term;
        s.voted_for = Some(self.cfg.id);
        s.leader_id = None;
        s.role = NodeState::Candidate;
        s.votes.clear();
        s.votes.insert(self.cfg.id);
        s.pre_votes.clear();
        s.election_elapsed = 0;
        s.election_timeout = random_timeout(&self.cfg, &mut s.rng);
        let (last_index, last_term) = (s.log.last_index(), s.log.last_term());
        for p in self.others(s) {
            let m = Message::request_vote(self.cfg.id, p, term, last_index, last_term);
            out.push(Self::send(s, m));
        }
        self.maybe_win(s)
    }

    /// Becomes leader on a majority of votes, with an empty entry of the new
    /// term appended first (see the module docs).
    fn maybe_win(&self, s: &mut Inner) -> Result<()> {
        if !is_majority(self.counted(s, &s.votes), self.voters_of(s).len()) {
            return Ok(());
        }
        let noop = LogEntry::new(s.log.last_index() + 1, s.term, Vec::new());
        let batch = std::slice::from_ref(&noop);
        s.log.append_with(batch, || self.storage.append_entries(batch))?;
        s.role = NodeState::Leader;
        s.leader_id = Some(self.cfg.id);
        s.learners.clear();
        s.next_index.clear();
        s.match_index.clear();
        s.read_acked.clear();
        s.snap_out.clear();
        s.transfer = None;
        s.read_round = 0;
        self.sync_targets(s);
        // Heartbeat on the very next tick.
        s.heartbeat_elapsed = self.cfg.heartbeat_interval;
        Ok(())
    }

    /// Commits the highest index stored on a majority, if it is from the
    /// current term (Raft §5.4.2: older entries commit only indirectly).
    fn maybe_commit(&self, s: &mut Inner) {
        let mut matched: Vec<Index> = (self.voters_of(s).iter())
            .map(|v| match *v == self.cfg.id {
                true => s.log.last_index(),
                false => s.match_index.get(v).copied().unwrap_or(0),
            })
            .collect();
        matched.sort_unstable();
        let candidate = matched[matched.len() - quorum(matched.len())];
        if candidate > s.commit_index && s.log.term_at(candidate) == Some(s.term) {
            let pending = s.log.config_index() > s.commit_index;
            s.commit_index = candidate;
            // A configuration entry just committed: servers it removed need
            // no more entries, and a leader it removed hands over.
            if pending & (s.log.config_index() <= candidate) {
                if self.is_voter(s) {
                    self.sync_targets(s);
                } else {
                    Self::step_down(s);
                }
            }
        }
    }

    /// What `peer` needs next: entries, or when it needs entries this log no
    /// longer has, the chunk of the snapshot that starts where `peer` has
    /// told us it is (at the start, if it has not).
    fn replicate(&self, s: &mut Inner, peer: NodeId) -> Message {
        let Some(snap) = s.snapshot.clone().filter(|snap| s.next_index[&peer] <= snap.index) else {
            s.snap_out.remove(&peer);
            return self.append_for(s, peer);
        };
        let offset = (s.snap_out.get(&peer))
            .filter(|o| o.index == snap.index)
            .map_or(0, |o| o.offset);
        let out = SnapOut {
            index: snap.index,
            offset,
            sent: s.ticks,
        };
        s.snap_out.insert(peer, out);
        let chunk = match self.cfg.snapshot_chunk {
            0 => usize::MAX,
            n => n,
        };
        let end = offset.saturating_add(chunk).min(snap.data.len());
        let range = (offset, end);
        let mut m = Message::install_snapshot_chunk(self.cfg.id, peer, s.term, &snap, range, s.commit_index);
        m.leader_last_index = s.log.last_index();
        m
    }

    /// AppendEntries for `peer`; its `next_index` must be above the base.
    fn append_for(&self, s: &Inner, peer: NodeId) -> Message {
        let prev = s.next_index[&peer] - 1;
        let prev_term = s.log.term_at(prev).unwrap_or(0);
        let entries = s.log.entries();
        let start = ((prev - s.log.base_index()) as usize).min(entries.len());
        let end = start.saturating_add(MAX_BATCH).min(entries.len());
        let mut m = Message::append_entries(
            self.cfg.id,
            peer,
            s.term,
            prev,
            prev_term,
            entries[start..end].to_vec(),
            s.commit_index,
        );
        m.leader_last_index = s.log.last_index();
        m
    }

    fn on_request_vote(&self, s: &mut Inner, msg: &Message) -> Result<Message> {
        let up_to_date = (msg.last_log_term, msg.last_log_index) >= (s.log.last_term(), s.log.last_index());
        let free = s.voted_for.unwrap_or(msg.from) == msg.from;
        let granted = up_to_date & free & !s.recovering;
        if granted {
            self.storage.save_vote(s.term, Some(msg.from))?;
            s.voted_for = Some(msg.from);
            s.election_elapsed = 0;
        }
        Ok(Message::request_vote_reply(self.cfg.id, msg.from, s.term, granted))
    }

    fn on_vote_reply(&self, s: &mut Inner, msg: &Message) -> Result<()> {
        if (s.role == NodeState::Candidate) & msg.vote_granted {
            s.votes.insert(msg.from);
            self.maybe_win(s)?;
        }
        Ok(())
    }

    fn on_append(&self, s: &mut Inner, msg: &Message) -> Result<Message> {
        s.role = NodeState::Follower;
        s.leader_id = Some(msg.from);
        s.election_elapsed = 0;
        if s.log.term_at(msg.last_log_index) != Some(msg.last_log_term) {
            // Our last index lets the leader skip back quickly.
            let hint = s.log.last_index();
            return Ok(Message::append_entries_reply(
                self.cfg.id,
                msg.from,
                s.term,
                false,
                hint,
            ));
        }
        s.log.check_append(&msg.entries)?;
        if s.log.first_conflict(&msg.entries).unwrap_or(Index::MAX) <= s.commit_index {
            return Err(Error::LogInconsistency(LogError::TruncatesCommitted));
        }
        s.log
            .append_with(&msg.entries, || self.storage.append_entries(&msg.entries))?;
        let last_new = msg.entries.last().map_or(msg.last_log_index, |e| e.index);
        s.commit_index = s.commit_index.max(msg.commit_index.min(last_new));
        // Our log now matches the leader's up to `last_new`; entries past it
        // may be stale leftovers, so they do not count.
        if s.recovering & (last_new >= msg.leader_last_index) {
            self.storage.mark_repaired()?;
            s.recovering = false;
        }
        Ok(Message::append_entries_reply(
            self.cfg.id,
            msg.from,
            s.term,
            true,
            last_new,
        ))
    }

    /// Takes a chunk of the leader's snapshot, and the snapshot once it holds
    /// all of it, unless this node already committed everything it covers.
    /// The application gets it on the next tick. A chunk that does not
    /// continue what this node holds (the first one, a repeat, one after a
    /// gap, a different snapshot) is answered with how much it does hold, and
    /// the leader goes on from there.
    fn on_install_snapshot(&self, s: &mut Inner, msg: &Message) -> Result<Message> {
        s.role = NodeState::Follower;
        s.leader_id = Some(msg.from);
        s.election_elapsed = 0;
        let Some(chunk) = msg.snapshot.as_ref() else {
            return Err(Error::BadSnapshot("InstallSnapshot without a snapshot"));
        };
        let (index, term) = (chunk.index, s.term);
        let (offset, total) = (msg.snap_offset, msg.snap_total);
        let reply = |matched| Message::install_snapshot_reply(self.cfg.id, msg.from, term, true, matched);
        if index <= s.commit_index {
            // Committed entries are the same on every node, so this log
            // matches the leader's up to its commit index.
            s.incoming = None;
            return Ok(reply(s.commit_index));
        }
        if offset.saturating_add(chunk.data.len() as u64) > total {
            return Err(Error::BadSnapshot("a chunk reaches beyond the end of the snapshot"));
        }
        let progress = |have| Message::install_snapshot_progress(self.cfg.id, msg.from, term, index, (have, total));
        let key = (msg.from, term, index, total);
        let mut incoming = match (s.incoming.take().filter(|i| i.key == key), offset) {
            (Some(incoming), _) => incoming,
            (None, 0) => Incoming { key, data: Vec::new() },
            (None, _) => return Ok(progress(0)),
        };
        if offset == incoming.data.len() as u64 {
            incoming.data.extend_from_slice(&chunk.data);
        }
        let have = incoming.data.len() as u64;
        if have < total {
            s.incoming = Some(incoming);
            return Ok(progress(have));
        }
        let snapshot = Arc::new(Snapshot {
            data: incoming.data,
            voters: chunk.voters.clone(),
            ..**chunk
        });
        s.log
            .install_snapshot_with(index, snapshot.term, snapshot.voters.clone(), || {
                self.storage.install_snapshot(snapshot.clone())
            })?;
        s.commit_index = index;
        s.last_applied = index;
        s.snapshot = Some(snapshot.clone());
        s.install = Some(snapshot);
        if s.recovering & (index >= msg.leader_last_index) {
            self.storage.mark_repaired()?;
            s.recovering = false;
        }
        Ok(reply(index))
    }

    /// A follower holds `snap_offset` bytes of the snapshot: send it the rest.
    /// An answer about a snapshot that is not being sent to it is old news.
    fn on_snapshot_progress(&self, s: &mut Inner, msg: &Message) -> Option<Message> {
        let len = s.snapshot.as_ref().map_or(0, |snap| snap.data.len() as u64);
        let out =
            (s.snap_out.get_mut(&msg.from)).filter(|o| (o.index == msg.last_log_index) & (len == msg.snap_total))?;
        out.offset = msg.snap_offset as usize;
        Some(self.replicate(s, msg.from))
    }

    fn on_append_reply(&self, s: &mut Inner, msg: &Message) -> Option<Message> {
        if s.role != NodeState::Leader {
            return None;
        }
        // A reply from a server that is no longer replicated to is old news.
        let current = *s.next_index.get(&msg.from)?;
        // Any reply of this term shows the follower accepted this leader
        // after the round named in `read_ctx` began.
        if msg.read_ctx > 0 {
            let acked = s.read_acked.entry(msg.from).or_insert(0);
            *acked = (*acked).max(msg.read_ctx);
            self.confirm_reads(s);
        }
        // How far a follower is in a snapshot is not a log position. An
        // answer that is not that says the transfer is over.
        let snapshot_reply = msg.msg_type == MsgType::InstallSnapshotReply;
        if snapshot_reply & msg.success & (msg.snap_offset < msg.snap_total) {
            return self.on_snapshot_progress(s, msg);
        }
        if snapshot_reply {
            s.snap_out.remove(&msg.from);
        }
        let next = if msg.success {
            // Trust the reply even if it is lower than before: a follower
            // that lost entries to storage damage reports what it really has
            // (a reordered older reply only causes a harmless resend).
            s.match_index.insert(msg.from, msg.match_index);
            self.maybe_commit(s);
            msg.match_index + 1
        } else {
            (current - 1).min(msg.match_index.saturating_add(1)).max(1)
        };
        // Committing may have removed this server from the targets, or made
        // this node step down.
        *s.next_index.get_mut(&msg.from)? = next;
        let more = (next <= s.log.last_index()) | !msg.success;
        more.then(|| self.replicate(s, msg.from))
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, Node, NodeState};
    use crate::error::{Error, LogError};
    use crate::message::{Message, MsgType};
    use crate::storage::{FileStorage, MemoryStorage};
    use flashkv::env::{Env, FaultEnv};
    use flashkv::memenv::MemEnv;
    use std::path::Path;
    use std::sync::Arc;

    fn classic(id: u64, voters: Vec<u64>) -> Config {
        Config {
            pre_vote: false,
            ..Config::cluster(id, voters)
        }
    }

    /// A leader of {1, 2, 3} that has compacted its log up to 2, so peer 3,
    /// which never answered, can only catch up through a snapshot.
    fn snapshotting_leader() -> (Node, u64) {
        let cfg = Config {
            snapshot_chunk: 4,
            ..classic(1, vec![1, 2, 3])
        };
        let node = Node::new(cfg, MemoryStorage::new()).expect("node starts");
        while node.role() != NodeState::Candidate {
            node.tick().expect("tick before the election");
        }
        let term = node.term();
        node.step(Message::request_vote_reply(2, 1, term, true)).expect("vote");
        node.propose(b"x".to_vec()).expect("proposal");
        node.step(Message::append_entries_reply(2, 1, term, true, 2))
            .expect("ack");
        assert_eq!(node.tick().expect("commit tick").committed.len(), 2);
        node.compact(2, b"0123456789".to_vec()).expect("compaction");
        (node, term)
    }

    fn sent_to_3(node: &Node) -> Vec<Message> {
        let out = node.tick().expect("leader tick");
        out.messages.into_iter().filter(|m| m.to == 3).collect()
    }

    #[test]
    fn tick_holds_back_a_repeated_chunk_but_not_a_read_round() {
        let (node, term) = snapshotting_leader();
        assert!(sent_to_3(&node).is_empty() && sent_to_3(&node).is_empty());
        let first = sent_to_3(&node);
        assert_eq!((first[0].msg_type, first[0].snap_offset), (MsgType::InstallSnapshot, 0));
        assert!(sent_to_3(&node).is_empty());
        let next = node
            .step(Message::install_snapshot_progress(3, 1, term, 2, (4, 10)))
            .expect("chunk answer");
        assert_eq!(next[0].snap_offset, 4);
        // The second tick is a heartbeat, but that chunk went out a moment ago.
        assert!(sent_to_3(&node).is_empty() && sent_to_3(&node).is_empty());
        let id = node.read_index().expect("read");
        let round = sent_to_3(&node);
        assert_eq!(round.len(), 1);
        assert_eq!((round[0].snap_offset, round[0].read_ctx), (4, 1));
        let mut ack = Message::install_snapshot_progress(3, 1, term, 2, (8, 10));
        ack.read_ctx = 1;
        node.step(ack).expect("partial answer");
        let reads = node.tick().expect("tick").reads;
        assert_eq!((reads[0].id, reads[0].index), (id, Some(2)));
    }

    #[test]
    fn tick_never_campaigns_for_a_node_outside_the_configuration() {
        let joiner = Node::new(Config::joiner(4), MemoryStorage::new()).expect("node starts");
        for _ in 0..200 {
            assert!(joiner.tick().expect("tick").messages.is_empty());
        }
        assert_eq!((joiner.role(), joiner.term()), (NodeState::Follower, 0));
    }

    #[test]
    fn tick_reports_a_storage_failure_while_campaigning() {
        let fault = FaultEnv::new(Arc::new(MemEnv::new()));
        let env: Arc<dyn Env> = Arc::new(fault.clone());
        let storage = FileStorage::open_with_env(env, Path::new("node")).expect("store opens");
        let node = Node::new(classic(1, vec![1, 2, 3]), storage).expect("node starts");
        fault.fail_after(0);
        let mut outcome = Ok(());
        for _ in 0..1000 {
            if let Err(error) = node.tick() {
                outcome = Err(error);
                break;
            }
        }
        let error = outcome.expect_err("the election cannot persist its vote");
        assert!(matches!(error, Error::Storage(_)));
    }

    #[test]
    fn tick_propagates_an_invalid_apply_range() {
        let node = Node::new(Config::single(1), MemoryStorage::new()).expect("node starts");
        node.state.lock().commit_index = 5;
        let error = node.tick().map(|_| ()).expect_err("commit index is beyond the log");
        assert!(matches!(
            error,
            Error::LogInconsistency(LogError::InvalidRange {
                from: 0,
                to: 5,
                last: 0
            })
        ));
    }
}
