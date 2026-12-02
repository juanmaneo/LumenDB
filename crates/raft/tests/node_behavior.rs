use lumen_raft::node::SNAPSHOT_CHUNK;
use lumen_raft::*;
use std::sync::Arc;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

fn entry(index: Index, term: Term, data: &[u8]) -> LogEntry {
    LogEntry::new(index, term, data.to_vec())
}

/// A cluster member that campaigns right away (no pre-vote phase).
fn classic(id: NodeId, voters: Vec<NodeId>) -> Config {
    Config {
        pre_vote: false,
        ..Config::cluster(id, voters)
    }
}

/// Ticks until `node` starts an election; returns that tick's messages.
fn campaign(node: &Node) -> Vec<Message> {
    let mut out = node.tick().unwrap();
    while node.role() != NodeState::Candidate {
        out = node.tick().unwrap();
    }
    out.messages
}

fn leader_of(node: &Node, ticks: usize) {
    for _ in 0..ticks {
        node.tick().unwrap();
    }
    assert_eq!(node.role(), NodeState::Leader);
}

/// Nodes 1..=n; messages to or from a `down` node are dropped.
struct Net {
    nodes: Vec<Node>,
    applied: Vec<Vec<LogEntry>>,
    reads: Vec<Vec<ReadState>>,
    snapshots: Vec<Vec<Arc<Snapshot>>>,
}

impl Net {
    fn new(n: u64) -> Self {
        Self::with_pre_vote(n, true)
    }

    fn with_pre_vote(n: u64, pre_vote: bool) -> Self {
        Self::with_config(n, pre_vote, SNAPSHOT_CHUNK)
    }

    /// Snapshots travel in chunks of `chunk` bytes.
    fn with_config(n: u64, pre_vote: bool, chunk: usize) -> Self {
        let voters: Vec<NodeId> = (1..=n).collect();
        let nodes: Vec<Node> = voters
            .iter()
            .map(|&id| {
                let cfg = Config {
                    pre_vote,
                    snapshot_chunk: chunk,
                    ..Config::cluster(id, voters.clone())
                };
                Node::new(cfg, MemoryStorage::new()).unwrap()
            })
            .collect();
        Net {
            applied: vec![Vec::new(); nodes.len()],
            reads: vec![Vec::new(); nodes.len()],
            snapshots: vec![Vec::new(); nodes.len()],
            nodes,
        }
    }

    fn node(&self, id: NodeId) -> &Node {
        &self.nodes[(id - 1) as usize]
    }

    fn run(&mut self, ticks: usize, down: &[NodeId]) {
        for _ in 0..ticks {
            let mut q = VecDeque::new();
            for (i, n) in self.nodes.iter().enumerate() {
                let out = n.tick().unwrap();
                self.applied[i].extend(out.committed);
                self.reads[i].extend(out.reads);
                self.snapshots[i].extend(out.snapshot);
                q.extend(out.messages);
            }
            while let Some(m) = q.pop_front() {
                if down.contains(&m.to) | down.contains(&m.from) {
                    continue;
                }
                q.extend(self.node(m.to).step(m).unwrap());
            }
        }
    }

    fn leaders(&self, down: &[NodeId]) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter(|n| (n.role() == NodeState::Leader) & !down.contains(&n.id()))
            .map(|n| n.id())
            .collect()
    }
}

#[test]
fn single_node_elects_and_commits() {
    let node = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
    assert_eq!(
        (node.role(), node.id(), node.term(), node.commit_index()),
        (NodeState::Follower, 1, 0, 0)
    );
    leader_of(&node, 20);
    assert_eq!(node.leader(), Some(1));
    // Its own empty entry came first, and committed by itself.
    assert_eq!(node.commit_index(), 1);
    assert_eq!(node.propose(b"cmd-1".to_vec()).unwrap(), 2);
    let committed = node.tick().unwrap().committed;
    assert_eq!(committed, vec![entry(2, node.term(), b"cmd-1")]);
    assert!(node.tick().unwrap().committed.is_empty(), "applied once");
    assert_eq!(node.commit_index(), 2);
    let (term, entries) = node.log_snapshot();
    assert!(term >= 1 && entries.len() == 2 && entries[0].data.is_empty());
    assert!(node.logical_time() > 0);
}

#[test]
fn configuration_errors() {
    let mut cfg = Config::single(1);
    cfg.voters = vec![2];
    assert!(matches!(
        Node::new(cfg, MemoryStorage::new()).err(),
        Some(Error::NotConfigured)
    ));
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    assert!(matches!(node.propose(b"x".to_vec()), Err(Error::NotLeader(None))));
    // A message from this node itself is a transport mistake.
    for m in [
        Message::request_vote(1, 1, 1, 0, 0),
        Message::pre_vote(1, 1, 1, 0, 0),
        Message::request_vote_reply(1, 1, 1, true),
        Message::pre_vote_reply(1, 1, 1, true),
        Message::append_entries(1, 1, 1, 0, 0, vec![], 0),
    ] {
        assert!(node.step(m).unwrap().is_empty());
    }
    assert_eq!((node.term(), node.logical_time()), (0, 0));
    // While a leader is heard from, vote traffic from outside the voter
    // set is ignored without moving the term, but a voter is answered.
    node.step(Message::append_entries(2, 1, 1, 0, 0, vec![], 0)).unwrap();
    for m in [
        Message::request_vote(9, 1, 5, 0, 0),
        Message::pre_vote(9, 1, 5, 0, 0),
        Message::request_vote_reply(9, 1, 5, true),
        Message::pre_vote_reply(9, 1, 5, true),
    ] {
        assert!(node.step(m).unwrap().is_empty());
    }
    assert_eq!((node.term(), node.leader()), (1, Some(2)));
    assert!(!node.step(Message::pre_vote(3, 1, 5, 0, 0)).unwrap().is_empty());
    // Once the leader has been silent for a timeout, anybody who asks is
    // answered: the server that asks may be the one that was added.
    while node.leader().is_some() {
        node.tick().unwrap();
    }
    assert!(node.step(Message::request_vote(9, 1, 7, 0, 0)).unwrap()[0].vote_granted);
    assert_eq!(node.term(), 7);
    // An empty voter list is a node that waits to be added.
    let joiner = Node::new(Config::joiner(4), MemoryStorage::new()).unwrap();
    assert!(joiner.voters().is_empty() && joiner.learners().is_empty());
}

#[test]
fn timeout_respects_bounds() {
    let mut cfg = classic(1, vec![1, 2]);
    cfg.election_timeout_min = 10;
    cfg.election_timeout_max = 20;
    let node = Node::new(cfg, MemoryStorage::new()).unwrap();
    let elapsed = (1..=20)
        .find(|_| {
            node.tick().unwrap();
            node.role() == NodeState::Candidate
        })
        .expect("the node campaigns by its maximum election timeout");
    assert!((10..=20).contains(&elapsed));

    let mut immediate = classic(1, vec![1, 2]);
    immediate.election_timeout_min = 0;
    immediate.election_timeout_max = 0;
    let node = Node::new(immediate, MemoryStorage::new()).unwrap();
    node.tick().unwrap();
    assert_eq!(node.role(), NodeState::Candidate);
}

#[test]
fn cluster_replicates_survives_leader_loss_and_repairs_logs() {
    let mut net = Net::new(3);
    net.run(60, &[]);
    let leaders = net.leaders(&[]);
    assert_eq!(leaders.len(), 1);
    let old = leaders[0];
    let old_term = net.node(old).term();
    for i in 0..3u8 {
        net.node(old).propose(vec![i]).unwrap();
    }
    net.run(10, &[]);
    for applied in &net.applied {
        assert_eq!(applied.len(), 4, "its empty entry and three proposals");
    }
    // Partition the leader away: the others elect a new one.
    net.run(80, &[old]);
    let new = net.leaders(&[old]);
    assert_eq!(new.len(), 1);
    assert_ne!(new[0], old);
    assert!(net.node(new[0]).term() > old_term);
    assert_eq!(
        net.node(old).role(),
        NodeState::Leader,
        "isolated, still thinks it leads"
    );
    net.node(old).propose(b"lost".to_vec()).unwrap();
    net.node(new[0]).propose(b"kept".to_vec()).unwrap();
    net.run(10, &[old]);
    // Heal: the old leader steps down and its uncommitted entry is replaced.
    net.run(30, &[]);
    assert_eq!(net.node(old).role(), NodeState::Follower);
    assert_eq!(net.node(old).leader(), Some(new[0]));
    let reference = net.node(new[0]).log_snapshot().1;
    // Two empty entries, one per leader, the three proposals and "kept".
    assert_eq!(reference.len(), 6);
    assert_eq!(reference[5].data, b"kept");
    for n in &net.nodes {
        assert_eq!(n.log_snapshot().1, reference);
        assert_eq!(n.commit_index(), 6);
    }
    for applied in &net.applied {
        assert_eq!(applied, &reference);
    }
}

#[test]
fn stale_messages_are_rejected_or_ignored() {
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    assert!(node.step(Message::request_vote(2, 1, 5, 0, 0)).unwrap()[0].vote_granted);
    assert_eq!(node.term(), 5);
    let r = node.step(Message::request_vote(3, 1, 3, 0, 0)).unwrap();
    assert!(!r[0].vote_granted && r[0].term == 5 && r[0].lc > 0);
    let r = node.step(Message::append_entries(2, 1, 3, 0, 0, vec![], 0)).unwrap();
    assert!(!r[0].success);
    assert!(node
        .step(Message::request_vote_reply(2, 1, 3, true))
        .unwrap()
        .is_empty());
    assert!(node
        .step(Message::append_entries_reply(2, 1, 3, true, 1))
        .unwrap()
        .is_empty());
}

#[test]
fn voting_rules() {
    let storage = MemoryStorage::with_state(DurableState {
        term: 2,
        voted_for: None,
        log: {
            let mut l = Log::new();
            l.append(&[entry(1, 2, b"a"), entry(2, 2, b"b")]).unwrap();
            l
        },
        recovering: false,
        snapshot: None,
    });
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), storage.clone()).unwrap();
    // Candidate log is behind (older last term / shorter): refused.
    assert!(!node.step(Message::request_vote(2, 1, 2, 5, 1)).unwrap()[0].vote_granted);
    assert!(!node.step(Message::request_vote(2, 1, 2, 1, 2)).unwrap()[0].vote_granted);
    // Up to date: granted, repeatable for the same candidate, not for another.
    assert!(node.step(Message::request_vote(2, 1, 2, 2, 2)).unwrap()[0].vote_granted);
    assert!(node.step(Message::request_vote(2, 1, 2, 2, 2)).unwrap()[0].vote_granted);
    assert!(!node.step(Message::request_vote(3, 1, 2, 9, 9)).unwrap()[0].vote_granted);
    assert_eq!(storage.load().unwrap().voted_for, Some(2));
    // Restart: the durable vote is kept.
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), storage).unwrap();
    assert!(!node.step(Message::request_vote(3, 1, 2, 9, 9)).unwrap()[0].vote_granted);
}

#[test]
fn candidate_counts_votes() {
    let node = Node::new(classic(1, vec![1, 2, 3, 4, 5]), MemoryStorage::new()).unwrap();
    // Vote replies to a follower are ignored.
    assert!(node
        .step(Message::request_vote_reply(2, 1, 0, true))
        .unwrap()
        .is_empty());
    let msgs = campaign(&node);
    assert_eq!(msgs.len(), 4);
    assert!(msgs.iter().all(|m| m.msg_type == MsgType::RequestVote));
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, false)).unwrap();
    node.step(Message::request_vote_reply(3, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Candidate);
    node.step(Message::request_vote_reply(4, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    // Appends replies to a non-leader are ignored.
    let f = Node::new(Config::cluster(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    assert!(f
        .step(Message::append_entries_reply(2, 1, 0, true, 1))
        .unwrap()
        .is_empty());
}

#[test]
fn follower_append_rules() {
    let node = Node::new(Config::cluster(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    let ok = node
        .step(Message::append_entries(
            1,
            2,
            1,
            0,
            0,
            vec![entry(1, 1, b"a"), entry(2, 1, b"b")],
            1,
        ))
        .unwrap();
    assert!(ok[0].success && ok[0].match_index == 2);
    assert_eq!((node.commit_index(), node.leader()), (1, Some(1)));
    // Previous entry mismatch: rejected with our last index as a hint.
    let r = node.step(Message::append_entries(1, 2, 1, 5, 1, vec![], 9)).unwrap();
    assert!(!r[0].success && r[0].match_index == 2);
    // Heartbeat advances commit, bounded by what we have.
    node.step(Message::append_entries(1, 2, 1, 1, 1, vec![], 9)).unwrap();
    assert_eq!(node.commit_index(), 1);
    node.step(Message::append_entries(1, 2, 1, 2, 1, vec![], 9)).unwrap();
    assert_eq!(node.commit_index(), 2);
    assert_eq!(node.tick().unwrap().committed.len(), 2);
    // Malformed batch.
    assert!(node
        .step(Message::append_entries(1, 2, 1, 2, 1, vec![entry(4, 1, b"x")], 2))
        .is_err());
    // Overwriting a committed entry is refused.
    assert!(node
        .step(Message::append_entries(1, 2, 2, 1, 1, vec![entry(2, 2, b"z")], 2))
        .is_err());
    assert_eq!(node.log_snapshot().1[1].data, b"b");
}

#[test]
fn leader_backs_off_and_resends() {
    let node = Node::new(classic(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    node.step(Message::append_entries(2, 1, 1, 0, 0, vec![entry(1, 1, b"a")], 0))
        .unwrap();
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    node.propose(b"b".to_vec()).unwrap();
    // The log: "a" from the old leader, the new leader's empty entry, "b".
    // Peer 2 reports a gap: resend from its hint.
    let r = node.step(Message::append_entries_reply(2, 1, t, false, 0)).unwrap();
    assert_eq!((r[0].last_log_index, r[0].entries.len()), (0, 3));
    // Peer 2 caught up fully: nothing more to send, everything commits
    // (entry 1 indirectly, through the current-term entries).
    let r = node.step(Message::append_entries_reply(2, 1, t, true, 3)).unwrap();
    assert!(r.is_empty());
    assert_eq!(node.commit_index(), 3);
    // Peer 3 has only entry 1: the rest is sent right away.
    let r = node.step(Message::append_entries_reply(3, 1, t, true, 1)).unwrap();
    assert_eq!((r[0].last_log_index, r[0].entries.len()), (1, 2));
    assert_eq!(r[0].leader_last_index, 3);
    // Peer 2 lost entries since it acknowledged 3: believe it and resend.
    let r = node.step(Message::append_entries_reply(2, 1, t, true, 0)).unwrap();
    assert_eq!((r[0].last_log_index, r[0].entries.len()), (0, 3));
    assert_eq!(node.commit_index(), 3, "commit never goes back");
}

#[test]
fn old_term_entries_need_a_current_term_entry() {
    let mut log = Log::new();
    log.append(&[entry(1, 1, b"old")]).unwrap();
    let storage = MemoryStorage::with_state(DurableState {
        term: 1,
        voted_for: None,
        log,
        recovering: false,
        snapshot: None,
    });
    let node = Node::new(classic(1, vec![1, 2, 3]), storage).unwrap();
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    // The log is the old entry and the leader's own empty entry. A
    // majority holding the old entry does not commit it...
    node.step(Message::append_entries_reply(2, 1, t, true, 1)).unwrap();
    assert_eq!(node.commit_index(), 0);
    // ... a majority holding an entry of this term commits both.
    node.step(Message::append_entries_reply(2, 1, t, true, 2)).unwrap();
    assert_eq!(node.commit_index(), 2);
}

/// Storage whose calls start failing after a budget.
struct Failing {
    inner: Arc<MemoryStorage>,
    budget: AtomicU64,
}

impl Failing {
    fn new(budget: u64) -> Arc<Self> {
        Self::with_state(budget, DurableState::default())
    }
    fn with_state(budget: u64, state: DurableState) -> Arc<Self> {
        Arc::new(Failing {
            inner: MemoryStorage::with_state(state),
            budget: AtomicU64::new(budget),
        })
    }
    fn spend(&self) -> Result<()> {
        let left = self.budget.load(Ordering::SeqCst);
        self.budget.store(left.saturating_sub(1), Ordering::SeqCst);
        (left > 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("disk gone").into())
    }
}

impl Storage for Failing {
    fn load(&self) -> Result<DurableState> {
        self.spend()?;
        self.inner.load()
    }
    fn save_vote(&self, term: Term, voted_for: Option<NodeId>) -> Result<()> {
        self.spend()?;
        self.inner.save_vote(term, voted_for)
    }
    fn append_entries(&self, entries: &[LogEntry]) -> Result<()> {
        self.spend()?;
        self.inner.append_entries(entries)
    }
    fn mark_repaired(&self) -> Result<()> {
        self.spend()?;
        self.inner.mark_repaired()
    }
    fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> Result<()> {
        self.spend()?;
        self.inner.install_snapshot(snapshot)
    }
}

#[test]
fn storage_failures_surface_and_leave_state_unchanged() {
    let cfg = || Config::cluster(1, vec![1, 2, 3]);
    assert!(Node::new(cfg(), Failing::new(0)).is_err());

    let n = Node::new(cfg(), Failing::new(1)).unwrap();
    assert!(n.step(Message::append_entries(2, 1, 4, 0, 0, vec![], 0)).is_err());
    assert_eq!(n.term(), 0);

    let n = Node::new(cfg(), Failing::new(1)).unwrap();
    assert!(n.step(Message::request_vote(2, 1, 0, 0, 0)).is_err());

    let n = Node::new(cfg(), Failing::new(2)).unwrap();
    n.step(Message::append_entries(2, 1, 0, 0, 0, vec![entry(1, 0, b"a")], 0))
        .unwrap();
    assert!(n
        .step(Message::append_entries(2, 1, 0, 1, 0, vec![entry(2, 0, b"b")], 0))
        .is_err());
    assert_eq!(n.log_snapshot().1.len(), 1);
    // Starting an election.
    let n = Node::new(classic(1, vec![1, 2, 3]), Failing::new(1)).unwrap();
    let errs = (0..40).filter(|_| n.tick().is_err()).count();
    assert!(errs > 0);
    assert_eq!((n.term(), n.role()), (0, NodeState::Follower));
    // A pre-vote majority whose campaign cannot save the vote.
    let n = Node::new(cfg(), Failing::new(1)).unwrap();
    pre_campaign(&n);
    assert!(n.step(Message::pre_vote_reply(2, 1, 1, true)).is_err());
    assert_eq!((n.term(), n.role()), (0, NodeState::PreCandidate));
    // The empty entry that makes a node leader: it does not lead without it.
    let n = Node::new(Config::single(1), Failing::new(2)).unwrap();
    let errs = (0..40).filter(|_| n.tick().is_err()).count();
    assert!(errs > 0);
    assert_eq!(n.role(), NodeState::Candidate);
    assert!(n.log_snapshot().1.is_empty());

    let n = Node::new(Config::single(1), Failing::new(3)).unwrap();
    leader_of(&n, 20);
    assert!(n.propose(b"x".to_vec()).is_err());
    assert_eq!(n.log_snapshot().1.len(), 1);
    // Winning with a vote that arrives by message.
    let n = Node::new(classic(1, vec![1, 2, 3]), Failing::new(2)).unwrap();
    campaign(&n);
    let t = n.term();
    assert!(n.step(Message::request_vote_reply(2, 1, t, true)).is_err());
    assert_eq!(n.role(), NodeState::Candidate);
    // Leaving the recovering state: the entries are kept, the flag too.
    let damaged = DurableState {
        recovering: true,
        ..DurableState::default()
    };
    let catch_up = || Message::append_entries(2, 1, 0, 0, 0, vec![entry(1, 0, b"a")], 0);
    let n = Node::new(cfg(), Failing::with_state(2, damaged.clone())).unwrap();
    assert!(n.step(catch_up()).is_err());
    assert!(n.recovering());
    assert_eq!(n.log_snapshot().1.len(), 1);
    let n = Node::new(cfg(), Failing::with_state(3, damaged)).unwrap();
    assert!(n.step(catch_up()).unwrap()[0].success);
    assert!(!n.recovering());
}

/// A leader of node 1 in a classic cluster of three, term returned: its
/// own empty entry (index 1, term `t`) and one of "x" (index 2) are
/// acknowledged by node 2 and committed.
fn committed_leader() -> (Node, Term) {
    let node = Node::new(classic(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    node.propose(b"x".to_vec()).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 2)).unwrap();
    assert_eq!(node.commit_index(), 2);
    (node, t)
}

#[test]
fn read_index_waits_for_a_commit_in_the_term_and_a_majority() {
    let node = Node::new(classic(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    assert!(matches!(node.read_index(), Err(Error::NotLeader(None))));
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    // Nothing of this term is committed yet, not even the leader's own
    // empty entry.
    assert!(matches!(node.read_index(), Err(Error::NotReady)));
    assert!(matches!(node.read_index(), Err(Error::NotReady)));
    let log = node.log_snapshot().1;
    assert_eq!((log.len(), log[0].term, log[0].data.len()), (1, t, 0));
    node.step(Message::append_entries_reply(2, 1, t, true, 1)).unwrap();
    assert_eq!(node.commit_index(), 1);
    // Reads asked before a tick share the round that tick starts.
    let a = node.read_index().unwrap();
    let b = node.read_index().unwrap();
    let sent = node.tick().unwrap().messages;
    assert!(sent
        .iter()
        .all(|m| m.msg_type == MsgType::AppendEntries && m.read_ctx == 1));
    assert_eq!(sent.len(), 2);
    // An acknowledgement of an older round does not count, and neither
    // does one without a round.
    let reply = |from, ctx| {
        let mut m = Message::append_entries_reply(from, 1, t, true, 1);
        m.read_ctx = ctx;
        m
    };
    node.step(reply(2, 0)).unwrap();
    assert!(node.tick().unwrap().reads.is_empty());
    // One acknowledgement of round 1 is a majority of three with the leader.
    node.step(reply(3, 1)).unwrap();
    let reads = node.tick().unwrap().reads;
    assert_eq!(
        reads,
        vec![ReadState { id: a, index: Some(1) }, ReadState { id: b, index: Some(1) }]
    );
    assert!(node.tick().unwrap().reads.is_empty(), "released once");
    // A reply to a later round also confirms the reads of earlier ones.
    let c = node.read_index().unwrap();
    node.tick().unwrap();
    let d = node.read_index().unwrap();
    node.tick().unwrap();
    node.step(reply(2, 3)).unwrap();
    let ids: Vec<u64> = node.tick().unwrap().reads.iter().map(|r| r.id).collect();
    assert_eq!(ids, vec![c, d]);
    // The reply is echoed by a follower, and a stale one is ignored.
    let f = Node::new(classic(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    let mut m = Message::append_entries(1, 2, 1, 0, 0, vec![], 0);
    m.read_ctx = 7;
    assert_eq!(f.step(m).unwrap()[0].read_ctx, 7);
    assert!(f.step(reply(1, 5)).unwrap().is_empty());
}

#[test]
fn read_index_fails_when_leadership_is_lost() {
    let (node, t) = committed_leader();
    let id = node.read_index().unwrap();
    // Deposed before a majority confirmed it.
    node.step(Message::request_vote(3, 1, t + 1, 9, 9)).unwrap();
    assert_eq!(node.role(), NodeState::Follower);
    assert_eq!(node.tick().unwrap().reads, vec![ReadState { id, index: None }]);
    assert!(matches!(node.read_index(), Err(Error::NotLeader(None))));
    // A confirmed read survives losing leadership: it was confirmed
    // while this node led.
    let (node, t) = committed_leader();
    let id = node.read_index().unwrap();
    node.tick().unwrap();
    let mut m = Message::append_entries_reply(3, 1, t, true, 2);
    m.read_ctx = 1;
    node.step(m).unwrap();
    node.step(Message::request_vote(2, 1, t + 1, 9, 9)).unwrap();
    assert_eq!(node.tick().unwrap().reads, vec![ReadState { id, index: Some(2) }]);
}

#[test]
fn single_node_reads_need_no_round() {
    let node = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
    leader_of(&node, 20);
    assert_eq!(node.commit_index(), 1);
    let id = node.read_index().unwrap();
    let out = node.tick().unwrap();
    assert_eq!(out.reads, vec![ReadState { id, index: Some(1) }]);
    assert!(out.messages.is_empty());
}

#[test]
fn a_cut_off_leader_cannot_serve_reads() {
    let mut net = Net::new(3);
    net.run(60, &[]);
    let old = net.leaders(&[])[0];
    net.node(old).propose(b"x".to_vec()).unwrap();
    net.run(10, &[]);
    // A read through the connected leader completes within a few ticks.
    let id = net.node(old).read_index().unwrap();
    net.run(5, &[]);
    assert_eq!(net.reads[(old - 1) as usize], vec![ReadState { id, index: Some(2) }]);
    // Cut off, it still believes it leads but cannot confirm a read.
    let stale = net.node(old).read_index().unwrap();
    net.run(80, &[old]);
    assert_eq!(net.node(old).role(), NodeState::Leader);
    assert_eq!(net.reads[(old - 1) as usize].len(), 1, "nothing was released");
    let new = net.leaders(&[old])[0];
    assert_ne!(new, old);
    // Once it hears from the new leader, the read fails instead of being
    // answered from a possibly stale state.
    net.run(30, &[]);
    assert_eq!(
        net.reads[(old - 1) as usize].last(),
        Some(&ReadState { id: stale, index: None })
    );
    assert_eq!(net.node(old).role(), NodeState::Follower);
}

fn snapshot_of(index: Index, term: Term, voters: &[NodeId], data: &[u8]) -> Snapshot {
    Snapshot {
        index,
        term,
        voters: voters.to_vec(),
        data: data.to_vec(),
    }
}

/// An InstallSnapshot message for a cluster of nodes 1, 2 and 3.
fn install_msg(
    from: NodeId,
    to: NodeId,
    term: Term,
    index: Index,
    snap_term: Term,
    data: &[u8],
    commit: Index,
) -> Message {
    let snapshot = Arc::new(snapshot_of(index, snap_term, &[1, 2, 3], data));
    Message::install_snapshot(from, to, term, snapshot, commit)
}

#[test]
fn compaction_drops_the_log_and_a_restart_restores_the_snapshot() {
    let storage = MemoryStorage::new();
    let node = Node::new(Config::single(1), storage.clone()).unwrap();
    leader_of(&node, 20);
    for i in 0..3u8 {
        node.propose(vec![i]).unwrap();
    }
    let t = node.term();
    assert_eq!(node.tick().unwrap().committed.len(), 3);
    let cannot =
        |index, why| assert!(matches!(node.compact(index, vec![]), Err(Error::BadSnapshot(actual)) if actual == why));
    cannot(9, "index is not applied yet");
    cannot(0, "index is not above the snapshot");
    node.compact(2, b"state at 2".to_vec()).unwrap();
    assert_eq!(
        (node.snapshot_index(), node.log_snapshot().1),
        (2, vec![entry(3, t, &[1]), entry(4, t, &[2])])
    );
    cannot(2, "index is not above the snapshot");
    cannot(1, "index is not above the snapshot");
    // Taking a snapshot of its own state is not something to restore.
    assert!(node.tick().unwrap().snapshot.is_none());
    assert_eq!(
        storage.load().unwrap().snapshot.as_deref(),
        Some(&snapshot_of(2, t, &[1], b"state at 2"))
    );
    // After a restart the first tick hands out the snapshot, once, and
    // the entries after it follow when the commit index is learned again.
    drop(node);
    let node = Node::new(Config::single(1), storage.clone()).unwrap();
    assert_eq!((node.commit_index(), node.snapshot_index()), (2, 2));
    let out = node.tick().unwrap();
    assert_eq!(out.snapshot.as_deref(), Some(&snapshot_of(2, t, &[1], b"state at 2")));
    assert!(out.committed.is_empty());
    assert!(node.tick().unwrap().snapshot.is_none());
    leader_of(&node, 20);
    assert_eq!(node.propose(b"n".to_vec()).unwrap(), 6, "after its new empty entry");
    let committed: Vec<Index> = node.tick().unwrap().committed.iter().map(|e| e.index).collect();
    // (`leader_of` already handed out 3 to 5)
    assert_eq!(committed, vec![6]);
    // A snapshot that does not match the log is refused at start.
    let bad = MemoryStorage::with_state(DurableState {
        snapshot: Some(Arc::new(snapshot_of(5, 1, &[], b"x"))),
        ..DurableState::default()
    });
    let err = Node::new(Config::single(1), bad).err().unwrap();
    assert!(matches!(
        err,
        Error::Storage(crate::StorageError::SnapshotBaseMismatch { base: 0, snapshot: 5 })
    ));
}

#[test]
fn leader_sends_the_snapshot_to_a_follower_that_needs_compacted_entries() {
    let (node, t) = committed_leader();
    node.propose(b"y".to_vec()).unwrap();
    node.propose(b"z".to_vec()).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 4)).unwrap();
    assert_eq!(node.tick().unwrap().committed.len(), 4);
    node.compact(4, b"state at 4".to_vec()).unwrap();
    // Peer 3 never got anything: it needs entry 1. Peer 2 is current.
    let ask_read = node.read_index().unwrap();
    let sent = (0..3).flat_map(|_| node.tick().unwrap().messages).collect::<Vec<_>>();
    let to = |peer| sent.iter().find(|m| m.to == peer).unwrap();
    let (snap, append) = (to(3), to(2));
    assert_eq!(snap.msg_type, MsgType::InstallSnapshot);
    assert_eq!((snap.term, snap.last_log_index, snap.last_log_term), (t, 4, t));
    assert_eq!((snap.commit_index, snap.leader_last_index), (4, 4));
    assert_eq!(snap.snapshot.as_ref().unwrap().data, b"state at 4");
    assert_eq!((append.msg_type, append.last_log_index), (MsgType::AppendEntries, 4));
    // The snapshot carries the read round too: its reply confirms the read.
    assert_eq!((snap.read_ctx, append.read_ctx), (1, 1));
    let mut reply = Message::install_snapshot_reply(3, 1, t, true, 4);
    reply.read_ctx = 1;
    assert!(
        node.step(reply.clone()).unwrap().is_empty(),
        "nothing after the snapshot yet"
    );
    assert_eq!(
        node.tick().unwrap().reads,
        vec![ReadState {
            id: ask_read,
            index: Some(4)
        }]
    );
    // With an entry after it, the reply is answered with appends from there.
    node.propose(b"w".to_vec()).unwrap();
    reply.read_ctx = 0;
    let next = node.step(reply).unwrap();
    assert_eq!(next[0].msg_type, MsgType::AppendEntries);
    assert_eq!((next[0].last_log_index, next[0].entries.len()), (4, 1));
    // A follower that rejects an append is sent the snapshot again when
    // it needs compacted entries.
    let r = node.step(Message::append_entries_reply(3, 1, t, false, 0)).unwrap();
    assert_eq!(r[0].msg_type, MsgType::InstallSnapshot);
    // A snapshot message from a stale leader is answered with our term.
    let stale = node.step(install_msg(2, 1, t - 1, 9, 9, b"", 9)).unwrap();
    assert_eq!(
        (stale[0].msg_type, stale[0].success, stale[0].term),
        (MsgType::InstallSnapshotReply, false, t)
    );
    // ... and a reply of a stale term is ignored.
    assert!(node
        .step(Message::install_snapshot_reply(2, 1, t - 1, true, 9))
        .unwrap()
        .is_empty());
}

#[test]
fn follower_installs_a_snapshot_in_each_case() {
    let node_with = |entries: &[LogEntry]| {
        let storage = MemoryStorage::new();
        let node = Node::new(classic(2, vec![1, 2, 3]), storage.clone()).unwrap();
        node.step(Message::append_entries(1, 2, 1, 0, 0, entries.to_vec(), 0))
            .unwrap();
        (node, storage)
    };
    let install = |node: &Node, index, term, leader_last| {
        let mut m = install_msg(1, 2, 1, index, term, b"S", index);
        m.leader_last_index = leader_last;
        let r = node.step(m).unwrap();
        (r[0].msg_type, r[0].success, r[0].match_index)
    };
    let log = |last: Index| (1..=last).map(|i| entry(i, 1, b"e")).collect::<Vec<_>>();
    // The log agrees with the snapshot: the entries after it are kept.
    let (node, storage) = node_with(&log(5));
    assert_eq!(install(&node, 3, 1, 5), (MsgType::InstallSnapshotReply, true, 3));
    assert_eq!((node.commit_index(), node.snapshot_index()), (3, 3));
    assert_eq!(node.log_snapshot().1, vec![entry(4, 1, b"e"), entry(5, 1, b"e")]);
    assert_eq!(
        storage.load().unwrap().snapshot.as_deref(),
        Some(&snapshot_of(3, 1, &[1, 2, 3], b"S"))
    );
    // The application gets it on the next tick, once, with nothing after.
    let out = node.tick().unwrap();
    assert_eq!(out.snapshot.as_deref(), Some(&snapshot_of(3, 1, &[1, 2, 3], b"S")));
    assert!(out.committed.is_empty() && node.tick().unwrap().snapshot.is_none());
    // One it already covers is acknowledged with its commit index.
    for index in [1, 3] {
        assert_eq!(install(&node, index, 1, 5), (MsgType::InstallSnapshotReply, true, 3));
    }
    assert!(node.tick().unwrap().snapshot.is_none());
    // Entries after the snapshot commit as usual.
    node.step(Message::append_entries(1, 2, 1, 5, 1, vec![], 5)).unwrap();
    assert_eq!(node.tick().unwrap().committed.len(), 2);
    // The log disagrees at the snapshot's index, or is shorter: replaced.
    let (node, _) = node_with(&log(3));
    assert_eq!(install(&node, 3, 2, 3), (MsgType::InstallSnapshotReply, true, 3));
    assert!(node.log_snapshot().1.is_empty());
    let (node, _) = node_with(&log(1));
    install(&node, 5, 1, 5);
    assert_eq!((node.snapshot_index(), node.log_snapshot().1.len()), (5, 0));
    // An append after the snapshot continues from it; one that needs
    // compacted entries is told where this log ends.
    let r = node
        .step(Message::append_entries(1, 2, 1, 5, 1, vec![entry(6, 1, b"f")], 6))
        .unwrap();
    assert!(r[0].success && r[0].match_index == 6);
    let r = node.step(Message::append_entries(1, 2, 1, 2, 1, vec![], 6)).unwrap();
    assert!(!r[0].success && r[0].match_index == 6);
}

#[test]
fn a_snapshot_ends_recovery_when_it_covers_the_leaders_log() {
    let damaged_node = || {
        let node = Node::new(Config::cluster(1, vec![1, 2, 3]), damaged(1, &[entry(1, 1, b"a")])).unwrap();
        assert!(node.recovering());
        node
    };
    let install = |node: &Node, leader_last| {
        let mut m = install_msg(2, 1, 1, 4, 1, b"S", 4);
        m.leader_last_index = leader_last;
        node.step(m).unwrap();
    };
    let node = damaged_node();
    install(&node, 9);
    assert!(node.recovering(), "the leader has more");
    let node = damaged_node();
    install(&node, 4);
    assert!(!node.recovering());
}

#[test]
fn snapshot_storage_failures_leave_the_node_unchanged() {
    let cfg = || Config::cluster(2, vec![1, 2, 3]);
    let snapshot = || install_msg(1, 2, 0, 4, 0, b"S", 4);
    let n = Node::new(cfg(), Failing::new(1)).unwrap();
    assert!(n.step(snapshot()).is_err());
    assert_eq!((n.snapshot_index(), n.commit_index()), (0, 0));
    assert!(n.tick().unwrap().snapshot.is_none());
    // The snapshot is in, but leaving recovery failed: it stays recovering.
    let recovering = DurableState {
        recovering: true,
        ..DurableState::default()
    };
    let n = Node::new(cfg(), Failing::with_state(2, recovering)).unwrap();
    let mut m = snapshot();
    m.leader_last_index = 4;
    assert!(n.step(m).is_err());
    assert!(n.recovering());
    assert_eq!(n.snapshot_index(), 4);

    // (the budget covers load, the vote, the empty entry and two proposals)
    let n = Node::new(Config::single(1), Failing::new(5)).unwrap();
    leader_of(&n, 20);
    n.propose(b"a".to_vec()).unwrap();
    n.propose(b"b".to_vec()).unwrap();
    n.tick().unwrap();
    assert_eq!(
        n.compact(1, vec![]).unwrap_err().io_error().unwrap().kind(),
        std::io::ErrorKind::Other
    );
    assert_eq!(n.snapshot_index(), 0);
}

#[test]
fn a_lagging_follower_catches_up_through_a_snapshot() {
    let mut net = Net::new(3);
    net.run(60, &[]);
    let leader = net.leaders(&[])[0];
    let lag = (1..=3).find(|&i| i != leader).unwrap();
    for i in 0..10u8 {
        net.node(leader).propose(vec![i]).unwrap();
    }
    let before = net.node(lag).commit_index();
    net.run(20, &[lag]);
    let applied = net.applied[(leader - 1) as usize].len() as Index;
    assert!(applied >= 10 && net.node(lag).commit_index() == before);
    // The leader snapshots and drops its log: the entries the follower
    // misses exist only in the snapshot now.
    net.node(leader).compact(applied, b"state".to_vec()).unwrap();
    assert!(net.node(leader).log_snapshot().1.is_empty());
    net.run(30, &[]);
    assert_eq!(net.node(lag).snapshot_index(), applied);
    assert_eq!(net.snapshots[(lag - 1) as usize].len(), 1);
    assert_eq!(net.snapshots[(lag - 1) as usize][0].data, b"state");
    assert_eq!(net.node(lag).commit_index(), applied);
    net.node(leader).propose(b"after".to_vec()).unwrap();
    net.run(20, &[]);
    let want = net.node(leader).log_snapshot().1;
    assert_eq!(want.len(), 1);
    assert_eq!(net.node(lag).log_snapshot().1, want);
    assert_eq!(net.node(lag).commit_index(), applied + 1);
    assert_eq!(net.applied[(lag - 1) as usize].last(), want.last());
}

/// Chunk `[offset, end)` of a snapshot of ten bytes that ends at `index`,
/// from node 1 in term 1 to node 2.
fn chunk_of(index: Index, (offset, end): (usize, usize)) -> Message {
    let snap = Arc::new(snapshot_of(index, 1, &[1, 2, 3], b"0123456789"));
    Message::install_snapshot_chunk(1, 2, 1, &snap, (offset, end), index)
}

/// What `node` answers to `m`, a message of a snapshot transfer:
/// (success, match index, snapshot index, offset, total).
fn answer(node: &Node, m: Message) -> (bool, Index, Index, u64, u64) {
    let r = node.step(m).unwrap();
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].msg_type, MsgType::InstallSnapshotReply);
    (
        r[0].success,
        r[0].match_index,
        r[0].last_log_index,
        r[0].snap_offset,
        r[0].snap_total,
    )
}

#[test]
fn a_follower_assembles_a_snapshot_from_chunks() {
    let storage = MemoryStorage::new();
    let node = Node::new(classic(2, vec![1, 2, 3]), storage.clone()).unwrap();
    let have = |n: u64| (true, 0, 5, n, 10);
    assert_eq!(answer(&node, chunk_of(5, (0, 4))), have(4));
    // Nothing is installed, or handed out, before the last byte is in.
    assert_eq!((node.snapshot_index(), node.commit_index()), (0, 0));
    assert!(node.tick().unwrap().snapshot.is_none());
    assert!(storage.load().unwrap().snapshot.is_none());
    // A repeat and a chunk after a gap are answered with what is held.
    assert_eq!(answer(&node, chunk_of(5, (0, 4))), have(4));
    assert_eq!(answer(&node, chunk_of(5, (6, 10))), have(4));
    // The next one continues, and repeating it is harmless.
    assert_eq!(answer(&node, chunk_of(5, (4, 8))), have(8));
    assert_eq!(answer(&node, chunk_of(5, (4, 8))), have(8));
    // The last one completes it: installed whole, as one message would.
    assert_eq!(answer(&node, chunk_of(5, (8, 10))), (true, 5, 0, 0, 0));
    assert_eq!((node.snapshot_index(), node.commit_index()), (5, 5));
    let whole = snapshot_of(5, 1, &[1, 2, 3], b"0123456789");
    assert_eq!(node.tick().unwrap().snapshot.as_deref(), Some(&whole));
    assert_eq!(storage.load().unwrap().snapshot.as_deref(), Some(&whole));
    assert_eq!(node.voters(), vec![1, 2, 3]);
    // A chunk that arrives late, or of an older snapshot, finds it covered.
    for m in [chunk_of(5, (4, 8)), chunk_of(3, (0, 4))] {
        assert_eq!(answer(&node, m), (true, 5, 0, 0, 0));
    }
    assert!(node.tick().unwrap().snapshot.is_none());
}

#[test]
fn a_chunk_of_another_snapshot_makes_the_transfer_start_over() {
    let node = Node::new(classic(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    let have = |index: Index, n: u64, total: u64| (true, 0, index, n, total);
    // A chunk from the middle, with nothing held (a restarted follower):
    // the leader is asked for the start.
    assert_eq!(answer(&node, chunk_of(5, (4, 8))), have(5, 0, 10));
    assert_eq!(answer(&node, chunk_of(5, (0, 4))), have(5, 4, 10));
    // The leader took a newer snapshot: its first chunk replaces what is
    // held, and the rest of the old one is not taken for part of it.
    assert_eq!(answer(&node, chunk_of(6, (0, 4))), have(6, 4, 10));
    assert_eq!(answer(&node, chunk_of(5, (4, 8))), have(5, 0, 10));
    // The same index but another length, or sender, is another snapshot.
    let shorter = Arc::new(snapshot_of(5, 1, &[1, 2, 3], b"01234567"));
    let first = Message::install_snapshot_chunk(1, 2, 1, &shorter, (0, 4), 5);
    assert_eq!(answer(&node, first), have(5, 4, 8));
    assert_eq!(answer(&node, chunk_of(5, (4, 8))), have(5, 0, 10));
    assert_eq!(answer(&node, chunk_of(5, (0, 4))), have(5, 4, 10));
    let third = Message {
        from: 3,
        ..chunk_of(5, (4, 8))
    };
    assert_eq!(answer(&node, third), have(5, 0, 10));
    // A later term starts over too: its leader's bytes may differ.
    assert_eq!(answer(&node, chunk_of(5, (0, 4))), have(5, 4, 10));
    let later = Message {
        term: 2,
        ..chunk_of(5, (4, 8))
    };
    let r = node.step(later).unwrap();
    assert_eq!((r[0].term, r[0].snap_offset), (2, 0));
    // Commits that overtake the snapshot make it moot.
    assert_eq!(
        answer(
            &node,
            Message {
                term: 2,
                ..chunk_of(7, (0, 4))
            }
        ),
        have(7, 4, 10)
    );
    let log: Vec<LogEntry> = (1..=6).map(|i| entry(i, 2, b"e")).collect();
    node.step(Message::append_entries(1, 2, 2, 0, 0, log, 6)).unwrap();
    assert_eq!(node.commit_index(), 6);
    assert_eq!(
        answer(
            &node,
            Message {
                term: 2,
                ..chunk_of(6, (4, 8))
            }
        ),
        (true, 6, 0, 0, 0)
    );
    assert_eq!(
        answer(
            &node,
            Message {
                term: 2,
                ..chunk_of(7, (4, 8))
            }
        ),
        have(7, 0, 10)
    );
}

#[test]
fn chunks_must_lie_within_the_snapshot_and_an_empty_snapshot_is_whole() {
    let node = Node::new(classic(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    let beyond = "a chunk reaches beyond the end of the snapshot";
    assert!(matches!(node.step(Message {
                snap_offset: 8,
                ..chunk_of(5, (0, 4))
            }), Err(Error::BadSnapshot(why)) if why == beyond));
    assert!(matches!(node.step(Message {
                snap_offset: u64::MAX,
                ..chunk_of(5, (0, 4))
            }), Err(Error::BadSnapshot(why)) if why == beyond));
    assert!(matches!(node.step(Message {
                snap_total: 3,
                ..chunk_of(5, (0, 4))
            }), Err(Error::BadSnapshot(why)) if why == beyond));
    assert_eq!(node.snapshot_index(), 0);
    // Only data counts: a chunk of nothing at the end is in range.
    assert_eq!(answer(&node, chunk_of(5, (0, 4))), (true, 0, 5, 4, 10));
    // An empty snapshot, which is the cluster's configuration and nothing
    // else, is complete in its one message.
    let empty = Arc::new(snapshot_of(7, 1, &[1, 2, 3], b""));
    let m = Message::install_snapshot_chunk(1, 2, 1, &empty, (0, 0), 7);
    assert_eq!(answer(&node, m), (true, 7, 0, 0, 0));
    assert_eq!(node.snapshot_index(), 7);
    assert!(node.tick().unwrap().snapshot.unwrap().data.is_empty());
}

/// A leader of node 1 in a classic cluster of three, with a snapshot of
/// ten bytes at index 2 (peer 3 needs it) sent in chunks of `chunk` bytes.
fn snapshotting_leader(chunk: usize) -> (Node, Term) {
    let cfg = Config {
        snapshot_chunk: chunk,
        ..classic(1, vec![1, 2, 3])
    };
    let node = Node::new(cfg, MemoryStorage::new()).unwrap();
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    node.propose(b"x".to_vec()).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 2)).unwrap();
    assert_eq!(node.tick().unwrap().committed.len(), 2);
    node.compact(2, b"0123456789".to_vec()).unwrap();
    (node, t)
}

/// What `node` sends to peer 3 on its next tick.
fn tick_for_3(node: &Node) -> Vec<Message> {
    let out = node.tick().unwrap();
    out.messages.into_iter().filter(|m| m.to == 3).collect()
}

/// (offset, total, data) of a chunk of a snapshot ending at 2.
fn chunk_data(m: &Message) -> (u64, u64, Vec<u8>) {
    assert_eq!(
        (m.msg_type, m.last_log_index, m.commit_index),
        (MsgType::InstallSnapshot, 2, 2)
    );
    assert_eq!(m.leader_last_index, 2);
    (m.snap_offset, m.snap_total, m.snapshot.as_ref().unwrap().data.clone())
}

#[test]
fn a_leader_sends_a_snapshot_one_chunk_at_a_time_and_repeats_a_lost_one() {
    let (node, t) = snapshotting_leader(4);
    let ack = |from, index, have| {
        node.step(Message::install_snapshot_progress(from, 1, t, index, (have, 10)))
            .unwrap()
    };
    assert!(tick_for_3(&node).is_empty());
    assert!(tick_for_3(&node).is_empty());
    let first = tick_for_3(&node);
    assert_eq!(first.len(), 1);
    assert_eq!(chunk_data(&first[0]), (0, 10, b"0123".to_vec()));
    // The follower says what it holds, and gets the chunk after it at once.
    assert!(tick_for_3(&node).is_empty());
    let next = ack(3, 2, 4);
    assert_eq!(next.len(), 1);
    assert_eq!((next[0].to, chunk_data(&next[0])), (3, (4, 10, b"4567".to_vec())));
    // The next heartbeat would repeat it, but it went out a moment ago.
    assert!(tick_for_3(&node).is_empty());
    assert!(tick_for_3(&node).is_empty(), "the heartbeat of the third tick");
    assert!(tick_for_3(&node).is_empty());
    assert!(tick_for_3(&node).is_empty());
    // Silence for a whole heartbeat: that chunk was lost, send it again.
    let again = tick_for_3(&node);
    assert_eq!(again.len(), 1);
    assert_eq!(chunk_data(&again[0]), (4, 10, b"4567".to_vec()));
    // A repeated answer is answered by the same chunk again, not skipped.
    let next = ack(3, 2, 8);
    assert_eq!(chunk_data(&next[0]), (8, 10, b"89".to_vec()));
    // Answers about no transfer to that peer, another snapshot or another
    // length are ignored.
    assert!(ack(2, 2, 4).is_empty());
    assert!(ack(3, 9, 4).is_empty());
    let other_length = Message::install_snapshot_progress(3, 1, t, 2, (4, 11));
    assert!(node.step(other_length).unwrap().is_empty());
    // Done: nothing more is sent, the follower is current, and the
    // heartbeat after it carries entries again.
    assert!(node
        .step(Message::install_snapshot_reply(3, 1, t, true, 2))
        .unwrap()
        .is_empty());
    node.propose(b"y".to_vec()).unwrap();
    let after = (0..3).flat_map(|_| tick_for_3(&node)).collect::<Vec<_>>();
    assert_eq!(after.len(), 1);
    assert_eq!(
        (after[0].msg_type, after[0].last_log_index),
        (MsgType::AppendEntries, 2)
    );
    assert_eq!(after[0].entries.len(), 1);
}

#[test]
fn a_new_snapshot_in_the_middle_of_a_transfer_restarts_it() {
    let (node, t) = snapshotting_leader(4);
    assert!(tick_for_3(&node).is_empty() && tick_for_3(&node).is_empty());
    assert_eq!(chunk_data(&tick_for_3(&node)[0]).0, 0);
    let r = node
        .step(Message::install_snapshot_progress(3, 1, t, 2, (4, 10)))
        .unwrap();
    assert_eq!(chunk_data(&r[0]).0, 4);

    node.propose(b"y".to_vec()).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 3)).unwrap();
    assert_eq!(node.tick().unwrap().committed.len(), 1);
    node.compact(3, b"ABCDEFGHIJ".to_vec()).unwrap();
    // The answer for the old one gets the first chunk of the new one.
    let r = node
        .step(Message::install_snapshot_progress(3, 1, t, 2, (8, 10)))
        .unwrap();
    assert_eq!(r.len(), 1);
    assert_eq!((r[0].last_log_index, r[0].snap_offset, r[0].snap_total), (3, 0, 10));
    assert_eq!(r[0].snapshot.as_ref().unwrap().data, b"ABCD");

    let r = node
        .step(Message::install_snapshot_progress(3, 1, t, 3, (4, 10)))
        .unwrap();
    assert_eq!((r[0].last_log_index, r[0].snap_offset), (3, 4));
    assert_eq!(r[0].snapshot.as_ref().unwrap().data, b"EFGH");
}

#[test]
fn a_snapshot_goes_in_one_message_when_chunks_are_off_or_big_enough() {
    for chunk in [0, 10, 11, usize::MAX] {
        let (node, _) = snapshotting_leader(chunk);
        assert!(tick_for_3(&node).is_empty() && tick_for_3(&node).is_empty());
        let m = &tick_for_3(&node)[0];
        assert_eq!(chunk_data(m), (0, 10, b"0123456789".to_vec()), "chunk {chunk}");
    }
    let (node, _) = snapshotting_leader(9);
    assert!(tick_for_3(&node).is_empty() && tick_for_3(&node).is_empty());
    assert_eq!(chunk_data(&tick_for_3(&node)[0]).2, b"012345678");
}

#[test]
fn snapshot_answers_confirm_reads_and_a_read_round_is_not_held_back() {
    let (node, t) = snapshotting_leader(4);
    assert!(tick_for_3(&node).is_empty() && tick_for_3(&node).is_empty());
    assert_eq!(chunk_data(&tick_for_3(&node)[0]).0, 0);
    let r = node
        .step(Message::install_snapshot_progress(3, 1, t, 2, (4, 10)))
        .unwrap();
    assert_eq!(chunk_data(&r[0]).0, 4);
    // A read asked now starts a round at once, to peer 3 as well, though
    // it was just sent a chunk.
    let id = node.read_index().unwrap();
    let m = tick_for_3(&node);
    assert_eq!(m.len(), 1);
    assert_eq!((chunk_data(&m[0]).0, m[0].read_ctx), (4, 1));
    // Its answer, partial as it is, shows the leader is still accepted.
    let mut ack = Message::install_snapshot_progress(3, 1, t, 2, (8, 10));
    ack.read_ctx = 1;
    let r = node.step(ack).unwrap();
    assert_eq!(chunk_data(&r[0]).0, 8);
    let reads = node.tick().unwrap().reads;
    assert_eq!(reads, vec![ReadState { id, index: Some(2) }]);
}

#[test]
fn a_leader_that_stops_leading_forgets_its_transfers() {
    let (node, t) = snapshotting_leader(4);
    assert!(tick_for_3(&node).is_empty() && tick_for_3(&node).is_empty());
    assert_eq!(chunk_data(&tick_for_3(&node)[0]).0, 0);
    // A leader of a later term takes over; this node follows it, and
    // answers for its own transfer are not for it any more.
    node.step(Message::append_entries(2, 1, t + 1, 0, 0, vec![], 0))
        .unwrap();
    assert_eq!(node.role(), NodeState::Follower);
    assert!(node
        .step(Message::install_snapshot_progress(3, 1, t + 1, 2, (4, 10)))
        .unwrap()
        .is_empty());
}

#[test]
fn a_lagging_follower_catches_up_through_a_snapshot_in_chunks() {
    for chunk in [1, 3, 7, 20, 21] {
        let mut net = Net::with_config(3, true, chunk);
        net.run(60, &[]);
        let leader = net.leaders(&[])[0];
        let lag = (1..=3).find(|&i| i != leader).unwrap();
        for i in 0..10u8 {
            net.node(leader).propose(vec![i]).unwrap();
        }
        net.run(20, &[lag]);
        let applied = net.applied[(leader - 1) as usize].len() as Index;
        assert!(applied >= 10 && net.node(lag).commit_index() < applied);
        let state = b"the state of the machine";
        net.node(leader).compact(applied, state.to_vec()).unwrap();
        net.run(30, &[]);
        let got = &net.snapshots[(lag - 1) as usize];
        assert_eq!(got.len(), 1, "chunk {chunk}");
        assert_eq!(got[0].data, state);
        assert_eq!(got[0].index, applied);
        assert_eq!(net.node(lag).snapshot_index(), applied);
        assert_eq!(net.node(lag).commit_index(), applied);
        net.node(leader).propose(b"after".to_vec()).unwrap();
        net.run(20, &[]);
        assert_eq!(net.node(lag).log_snapshot().1, net.node(leader).log_snapshot().1);
    }
}

#[test]
fn leadership_moves_to_the_target_and_nobody_else_is_disturbed() {
    // Pre-vote is on: a plain election would be refused while a leader is
    // heard from, so the target's campaign is not one of those.
    let mut net = Net::new(3);
    net.run(60, &[]);
    let old = net.leaders(&[])[0];
    let target = (1..=3).find(|&i| i != old).unwrap();
    let term = net.node(old).term();
    net.node(old).propose(b"before".to_vec()).unwrap();
    net.run(10, &[]);
    net.node(old).transfer_leadership(target).unwrap();
    assert_eq!(net.node(old).transferring(), Some(target));
    // The leader takes no writes and no membership changes while it does.
    assert!(matches!(net.node(old).propose(b"x".to_vec()), Err(Error::NotReady)));
    assert!(matches!(net.node(old).remove_voter(target), Err(Error::NotReady)));
    assert!(matches!(net.node(old).add_voter(9), Err(Error::NotReady)));
    net.run(1, &[]);
    assert_eq!(net.leaders(&[]), vec![target]);
    net.run(5, &[]);
    // One election, the target's, and everybody follows it.
    for n in &net.nodes {
        assert_eq!(n.term(), term + 1);
        assert_eq!(n.leader(), Some(target));
    }
    assert_eq!(net.node(old).role(), NodeState::Follower);
    assert_eq!(net.node(old).transferring(), None);
    assert!(matches!(net.node(old).propose(b"x".to_vec()), Err(Error::NotLeader(Some(hint))) if hint == target));

    net.node(target).propose(b"after".to_vec()).unwrap();
    net.run(10, &[]);
    let want = net.node(target).log_snapshot().1;
    assert_eq!(want.last().unwrap().data, b"after");
    for (n, applied) in net.nodes.iter().zip(&net.applied) {
        assert_eq!(n.log_snapshot().1, want);
        assert_eq!(applied, &want);
    }
}

#[test]
fn a_transfer_waits_for_the_target_to_have_the_log_and_is_abandoned_in_time() {
    let node = Node::new(classic(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();

    assert!(matches!(node.transfer_leadership(2), Err(Error::NotLeader(None))));
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    assert!(matches!(
        node.transfer_leadership(1),
        Err(Error::Transfer("the target is this node"))
    ));
    assert!(matches!(
        node.transfer_leadership(9),
        Err(Error::Transfer("the target is not a voter"))
    ));
    assert_eq!(node.transferring(), None);
    let timeouts = |node: &Node| {
        let out = node.tick().unwrap();
        out.messages
            .into_iter()
            .filter(|m| m.msg_type == MsgType::TimeoutNow)
            .collect::<Vec<_>>()
    };
    node.transfer_leadership(3).unwrap();
    assert_eq!(node.transferring(), Some(3));
    // Peer 3 does not have the leader's entry yet: it is not told.
    assert!(timeouts(&node).is_empty());
    node.step(Message::append_entries_reply(3, 1, t, true, 1)).unwrap();
    let now = timeouts(&node);
    assert_eq!((now.len(), now[0].to, now[0].term, now[0].lc > 0), (1, 3, t, true));
    // It is told again until it takes over: a lost message costs a tick.
    assert_eq!(timeouts(&node).len(), 1);
    // A target that never has the log: the transfer ends after an election
    // timeout, and the leader takes writes and changes again.
    node.transfer_leadership(2).unwrap();
    assert!(matches!(node.propose(b"x".to_vec()), Err(Error::NotReady)));
    for _ in 0..9 {
        assert!(timeouts(&node).is_empty());
    }
    assert_eq!(node.transferring(), Some(2));
    assert!(timeouts(&node).is_empty());
    assert_eq!(node.transferring(), None);
    node.propose(b"x".to_vec()).unwrap();
    // Another request replaces one under way.
    node.transfer_leadership(2).unwrap();
    node.transfer_leadership(3).unwrap();
    assert_eq!(node.transferring(), Some(3));
    // A leader that steps down by a higher term has nothing to hand over.
    node.step(Message::request_vote(2, 1, t + 1, 99, 99)).unwrap();
    assert_eq!((node.role(), node.transferring()), (NodeState::Follower, None));
}

#[test]
fn only_a_voter_that_follows_the_sender_campaigns_on_timeout_now() {
    let follower = |cfg: Config, storage: Arc<dyn Storage>| {
        let node = Node::new(cfg, storage).unwrap();
        node.step(Message::append_entries(1, node.id(), 1, 0, 0, vec![], 0))
            .unwrap();
        assert_eq!(node.leader(), Some(1));
        node
    };
    let ask = |node: &Node, from: NodeId, term: Term| node.step(Message::timeout_now(from, node.id(), term)).unwrap();
    // Its leader asks: it campaigns, in the next term, at once.
    let node = follower(Config::cluster(2, vec![1, 2, 3]), MemoryStorage::new());
    let votes = ask(&node, 1, 1);
    assert_eq!((node.role(), node.term()), (NodeState::Candidate, 2));
    assert_eq!(votes.len(), 2);
    assert!(votes.iter().all(|m| m.msg_type == MsgType::RequestVote && m.term == 2));
    // Somebody that is not its leader asks: nothing happens.
    let node = follower(Config::cluster(2, vec![1, 2, 3]), MemoryStorage::new());
    assert!(ask(&node, 3, 1).is_empty());
    assert_eq!((node.role(), node.term()), (NodeState::Follower, 1));
    // A request of an older term is stale.
    assert!(ask(&node, 1, 0).is_empty());
    assert_eq!((node.role(), node.term()), (NodeState::Follower, 1));
    // A server that is not a voter, or is recovering, does not campaign.
    let learner = follower(Config::joiner(4), MemoryStorage::new());
    assert!(ask(&learner, 1, 1).is_empty());
    assert_eq!((learner.role(), learner.term()), (NodeState::Follower, 1));
    let recovering = Node::new(Config::cluster(2, vec![1, 2, 3]), damaged(1, &[entry(1, 1, b"a")])).unwrap();
    // (the leader has more than this node holds, so it stays recovering)
    let mut hello = Message::append_entries(1, 2, 1, 1, 1, vec![], 0);
    hello.leader_last_index = 9;
    recovering.step(hello).unwrap();
    assert!(recovering.recovering() && recovering.leader() == Some(1));
    assert!(ask(&recovering, 1, 1).is_empty());
    assert_eq!((recovering.role(), recovering.term()), (NodeState::Follower, 1));
    // A campaign that cannot be made durable is an error.
    let cfg = Config::cluster(2, vec![1, 2, 3]);
    let node = Node::new(cfg, Failing::new(2)).unwrap();
    node.step(Message::append_entries(1, 2, 0, 0, 0, vec![], 0)).unwrap();
    assert_eq!(
        node.step(Message::timeout_now(1, 2, 0))
            .unwrap_err()
            .io_error()
            .unwrap()
            .kind(),
        std::io::ErrorKind::Other
    );
}

/// Ticks `node` until it asks for pre-votes; returns those messages.
fn pre_campaign(node: &Node) -> Vec<Message> {
    loop {
        let out = node.tick().unwrap().messages;
        if node.role() == NodeState::PreCandidate {
            return out;
        }
    }
}

#[test]
fn pre_vote_changes_nothing_until_a_majority_promises() {
    let storage = MemoryStorage::new();
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), storage.clone()).unwrap();
    let asks = pre_campaign(&node);
    assert_eq!(asks.len(), 2);
    assert!(asks.iter().all(|m| m.msg_type == MsgType::PreVote && m.term == 1));
    // Asking changed neither the term nor the vote, in memory or on disk.
    assert_eq!((node.term(), storage.load().unwrap().term), (0, 0));
    assert_eq!(storage.load().unwrap().voted_for, None);
    // Refusals (same term, or an older one) change nothing either.
    assert!(node.step(Message::pre_vote_reply(2, 1, 0, false)).unwrap().is_empty());
    assert_eq!(node.role(), NodeState::PreCandidate);
    // A promise for a term that is not the one asked for is ignored.
    assert!(node.step(Message::pre_vote_reply(2, 1, 7, true)).unwrap().is_empty());
    assert_eq!(node.role(), NodeState::PreCandidate);
    // One promise makes a majority of three: the real campaign starts.
    let votes = node.step(Message::pre_vote_reply(2, 1, 1, true)).unwrap();
    assert_eq!((node.role(), node.term()), (NodeState::Candidate, 1));
    assert_eq!(votes.len(), 2);
    assert!(votes.iter().all(|m| m.msg_type == MsgType::RequestVote && m.term == 1));
    assert_eq!(storage.load().unwrap().voted_for, Some(1));
    // A late promise from the other peer changes nothing.
    assert!(node.step(Message::pre_vote_reply(3, 1, 1, true)).unwrap().is_empty());
    // Promises to a node that is not asking are ignored.
    let follower = Node::new(Config::cluster(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    assert!(follower
        .step(Message::pre_vote_reply(2, 1, 1, true))
        .unwrap()
        .is_empty());
    assert_eq!(follower.role(), NodeState::Follower);
    // Without a majority of promises, a five-node asker keeps asking.
    let five = Node::new(Config::cluster(1, vec![1, 2, 3, 4, 5]), MemoryStorage::new()).unwrap();
    pre_campaign(&five);
    five.step(Message::pre_vote_reply(2, 1, 1, true)).unwrap();
    assert_eq!((five.role(), five.term()), (NodeState::PreCandidate, 0));
    // A refusal from a node in a later term makes the asker catch up.
    five.step(Message::pre_vote_reply(3, 1, 9, false)).unwrap();
    assert_eq!((five.role(), five.term()), (NodeState::Follower, 9));
}

#[test]
fn pre_vote_is_granted_only_to_a_candidate_that_could_win() {
    let mut log = Log::new();
    log.append(&[entry(1, 2, b"a"), entry(2, 2, b"b")]).unwrap();
    let state = |recovering| DurableState {
        term: 2,
        voted_for: Some(3),
        log: log.clone(),
        recovering,
        snapshot: None,
    };
    let node = |recovering| {
        let s = MemoryStorage::with_state(state(recovering));
        (Node::new(Config::cluster(1, vec![1, 2, 3]), s.clone()).unwrap(), s)
    };
    let ask = |n: &Node, term, idx, last_term| {
        let r = n.step(Message::pre_vote(2, 1, term, idx, last_term)).unwrap();
        (r[0].msg_type, r[0].vote_granted, r[0].term)
    };
    let (n, s) = node(false);
    // Promised: next term, log at least as up to date. Nothing changes,
    // not even the vote it already gave in this term.
    assert_eq!(ask(&n, 3, 2, 2), (MsgType::PreVoteReply, true, 3));
    assert_eq!(ask(&n, 3, 5, 3), (MsgType::PreVoteReply, true, 3));
    assert_eq!((n.term(), s.load().unwrap().voted_for), (2, Some(3)));
    // Refused with our own term: log behind, or not a later term.
    assert_eq!(ask(&n, 3, 1, 2), (MsgType::PreVoteReply, false, 2));
    assert_eq!(ask(&n, 3, 9, 1), (MsgType::PreVoteReply, false, 2));
    assert_eq!(ask(&n, 2, 9, 9), (MsgType::PreVoteReply, false, 2));
    assert_eq!(ask(&n, 1, 9, 9), (MsgType::PreVoteReply, false, 2));
    // Refused while a leader is heard from, even with a better log.
    n.step(Message::append_entries(3, 1, 2, 2, 2, vec![], 0)).unwrap();
    assert_eq!(ask(&n, 3, 9, 9), (MsgType::PreVoteReply, false, 2));
    // ... and by a leader itself.
    let leader = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
    leader_of(&leader, 20);
    let l = Node::new(classic(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    campaign(&l);
    let t = l.term();
    l.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    assert_eq!(l.role(), NodeState::Leader);
    let r = l.step(Message::pre_vote(2, 1, t + 1, 9, 9)).unwrap();
    assert!(!r[0].vote_granted && r[0].term == t);
    // A recovering node never promises.
    let (n, _) = node(true);
    assert_eq!(ask(&n, 3, 9, 9), (MsgType::PreVoteReply, false, 2));
}

/// What pre-vote is for: a node cut off from the cluster keeps its term,
/// so it cannot depose the leader when it comes back.
#[test]
fn isolated_node_does_not_disturb_the_cluster_when_it_returns() {
    let run = |pre_vote: bool| {
        let mut net = Net::with_pre_vote(3, pre_vote);
        net.run(60, &[]);
        let leader = net.leaders(&[])[0];
        let (term, loner) = (net.node(leader).term(), (1..=3).find(|&i| i != leader).unwrap());
        net.run(300, &[loner]);
        let isolated_term = net.node(loner).term();
        net.run(60, &[]);
        let after = (net.leaders(&[]), net.node(leader).term());
        (term, isolated_term, after, leader)
    };
    let (term, isolated, (leaders, now), leader) = run(true);
    assert_eq!((isolated, now, leaders), (term, term, vec![leader]), "pre-vote on");
    let (term, isolated, (_, now), _) = run(false);
    assert!(
        isolated > term + 5 && now >= isolated,
        "classic: {term} {isolated} {now}"
    );
}

fn damaged(term: Term, entries: &[LogEntry]) -> Arc<MemoryStorage> {
    let mut log = Log::new();
    log.append(entries).unwrap();
    MemoryStorage::with_state(DurableState {
        term,
        voted_for: None,
        log,
        recovering: true,
        snapshot: None,
    })
}

#[test]
fn recovering_node_neither_votes_nor_campaigns() {
    let storage = damaged(2, &[entry(1, 2, b"a")]);
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), storage.clone()).unwrap();
    assert!(node.recovering());
    for _ in 0..200 {
        assert!(node.tick().unwrap().messages.is_empty());
    }
    assert_eq!((node.role(), node.term()), (NodeState::Follower, 2));
    // Even a candidate far ahead is refused, in this term and the next.
    assert!(!node.step(Message::request_vote(2, 1, 2, 9, 9)).unwrap()[0].vote_granted);
    assert!(!node.step(Message::request_vote(2, 1, 3, 9, 9)).unwrap()[0].vote_granted);
    assert_eq!(storage.load().unwrap().voted_for, None);
}

#[test]
fn recovering_node_rejoins_once_it_has_the_leaders_whole_log() {
    // Our damaged log kept a stale entry 2 the leader does not have.
    let storage = damaged(2, &[entry(1, 2, b"a"), entry(2, 2, b"stale")]);
    let node = Node::new(Config::cluster(1, vec![1, 2, 3]), storage.clone()).unwrap();
    let append = |prev: Index, prev_term: Term, entries: Vec<LogEntry>, leader_last: Index| {
        let mut m = Message::append_entries(2, 1, 3, prev, prev_term, entries, 0);
        m.leader_last_index = leader_last;
        node.step(m).unwrap()
    };
    // Matches up to 1 only: the leftover entry 2 does not count.
    assert!(append(1, 2, vec![], 2)[0].success);
    assert!(node.recovering());
    // A partial batch is not enough either.
    assert!(append(1, 2, vec![entry(2, 3, b"b")], 3)[0].success);
    assert!(node.recovering() && storage.load().unwrap().recovering);
    assert!(append(2, 3, vec![entry(3, 3, b"c")], 3)[0].success);
    assert!(!node.recovering() && !storage.load().unwrap().recovering);
    // Back to normal: votes are granted again.
    let r = node.step(Message::request_vote(3, 1, 4, 3, 3)).unwrap();
    assert!(r[0].vote_granted);
}

#[test]
fn damaged_follower_catches_up_in_a_cluster() {
    let mut net = Net::new(3);
    net.run(60, &[]);
    let leader = net.leaders(&[])[0];
    for i in 0..5u8 {
        net.node(leader).propose(vec![i]).unwrap();
    }
    net.run(10, &[]);
    // A follower restarts having lost all but its first entry; the
    // leader still believes it has all 5.
    let f = (1..=3).find(|&id| id != leader).unwrap();
    let (term, entries) = net.node(f).log_snapshot();
    let voters: Vec<NodeId> = (1..=3).collect();
    net.nodes[(f - 1) as usize] = Node::new(Config::cluster(f, voters), damaged(term, &entries[..1])).unwrap();
    assert!(net.node(f).recovering());
    for i in 5..8u8 {
        net.node(leader).propose(vec![i]).unwrap();
    }
    net.run(20, &[]);
    assert!(!net.node(f).recovering());
    assert_eq!(net.node(f).log_snapshot().1, net.node(leader).log_snapshot().1);
    assert_eq!(net.node(f).commit_index(), 9, "the empty entry, eight proposals");
}

impl Net {
    /// Nodes `1..=voters` form the cluster; the `joiners` after them
    /// wait to be added.
    fn joined(voters: u64, joiners: u64) -> Self {
        let mut net = Net::new(voters);
        for id in voters + 1..=voters + joiners {
            net.nodes
                .push(Node::new(Config::joiner(id), MemoryStorage::new()).unwrap());
            net.applied.push(Vec::new());
            net.reads.push(Vec::new());
            net.snapshots.push(Vec::new());
        }
        net
    }
}

fn refused<T>(result: Result<T>, why: &'static str) {
    assert!(matches!(result, Err(Error::BadConfig(actual)) if actual == why));
}

#[test]
fn a_server_joins_as_a_learner_and_is_promoted() {
    let mut net = Net::joined(3, 1);
    net.run(60, &[]);
    let leader = net.leaders(&[])[0];
    let follower = (1..=3).find(|&i| i != leader).unwrap();
    // Only the leader changes the cluster.
    let f = net.node(follower);
    let not_leader = |error| matches!(error, Error::NotLeader(Some(hint)) if hint == leader);
    assert!(not_leader(f.add_learner(4).unwrap_err()));
    assert!(not_leader(f.remove_learner(4).unwrap_err()));
    assert!(not_leader(f.add_voter(4).unwrap_err()));
    assert!(not_leader(f.remove_voter(1).unwrap_err()));

    refused(net.node(leader).add_learner(leader), "this node is the leader");
    refused(net.node(leader).add_learner(follower), "already a voter");
    refused(net.node(leader).remove_learner(4), "not a learner");
    refused(net.node(leader).add_voter(4), "not a learner, add it as one first");
    refused(net.node(leader).add_voter(follower), "already a voter");
    refused(net.node(leader).remove_voter(9), "not a voter");
    // A learner gets the log, and does not vote or campaign.
    net.node(leader).add_learner(4).unwrap();
    assert_eq!(net.node(leader).learners(), vec![4]);
    net.run(40, &[]);
    let joiner = net.node(4);
    assert_eq!(joiner.log_snapshot().1, net.node(leader).log_snapshot().1);
    assert_eq!(
        (joiner.role(), joiner.term()),
        (NodeState::Follower, net.node(leader).term())
    );
    assert!(joiner.voters().is_empty());
    assert_eq!(net.node(leader).voters(), vec![1, 2, 3]);

    net.node(leader).remove_learner(4).unwrap();
    assert!(net.node(leader).learners().is_empty());
    net.node(leader).add_learner(4).unwrap();
    net.run(40, &[]);
    // Promoted: in effect on the leader at once, committed by a majority
    // of the four, and one change at a time.
    let index = net.node(leader).add_voter(4).unwrap();
    assert_eq!(net.node(leader).voters(), vec![1, 2, 3, 4]);
    assert!(net.node(leader).learners().is_empty() && net.node(leader).config_pending());
    refused(
        net.node(leader).remove_voter(follower),
        "the previous change is not committed yet",
    );
    net.run(40, &[]);
    assert!(!net.node(leader).config_pending());
    for n in &net.nodes {
        assert_eq!(n.voters(), vec![1, 2, 3, 4]);
        assert!(n.commit_index() >= index);
    }
    // The new voter takes part: of the four, the leader and node 4 are
    // not a majority, and with one more of the old ones they are.
    let old: Vec<NodeId> = (1..=3).filter(|&i| i != leader).collect();
    let four = net.node(leader).propose(b"four".to_vec()).unwrap();
    net.run(20, &old);
    assert!(net.node(leader).commit_index() < four);
    net.run(30, &old[..1]);
    assert_eq!(net.node(leader).commit_index(), four);
    assert_eq!(net.node(4).commit_index(), four);
    assert!(net.node(4).log_snapshot().1.last().is_some_and(|e| e.data == b"four"));
}

#[test]
fn a_removed_server_is_replicated_to_until_the_change_commits_and_then_left_alone() {
    let (node, t) = committed_leader();
    // Who the leader sends to within one heartbeat interval.
    let targets = |node: &Node| {
        let mut to: Vec<NodeId> = (0..3)
            .flat_map(|_| node.tick().unwrap().messages)
            .map(|m| m.to)
            .collect();
        to.sort_unstable();
        to.dedup();
        to
    };
    assert_eq!(targets(&node), vec![2, 3]);
    let index = node.remove_voter(3).unwrap();
    assert_eq!((index, node.voters(), node.config_pending()), (3, vec![1, 2], true));
    // Node 3 may be needed to commit it, so it still gets entries.
    assert_eq!(targets(&node), vec![2, 3]);
    // A majority of the new two commits it: node 1 and node 2.
    node.step(Message::append_entries_reply(2, 1, t, true, 3)).unwrap();
    assert_eq!((node.commit_index(), node.config_pending()), (3, false));
    assert_eq!(targets(&node), vec![2]);
    // A late reply from the removed server is old news.
    assert!(node
        .step(Message::append_entries_reply(3, 1, t, true, 3))
        .unwrap()
        .is_empty());
    assert!(node
        .step(Message::append_entries_reply(9, 1, t, false, 0))
        .unwrap()
        .is_empty());
    // Its votes and requests count for nothing, as it is no member now.
    assert!(node.step(Message::request_vote(3, 1, t + 1, 9, 9)).unwrap().is_empty());
    assert_eq!(node.term(), t);
}

#[test]
fn a_leader_that_removes_itself_steps_down_when_the_change_commits() {
    let mut net = Net::new(3);
    net.run(60, &[]);
    let old = net.leaders(&[])[0];
    let term = net.node(old).term();
    let l = net.node(old);
    let index = l.remove_voter(old).unwrap();
    assert_eq!(l.role(), NodeState::Leader, "until it commits");
    assert!(!l.voters().contains(&old));
    net.run(1, &[]);
    net.run(60, &[]);
    assert!(net.node(old).commit_index() >= index);
    assert_eq!(net.node(old).role(), NodeState::Follower);
    assert_eq!(net.node(old).leader(), None);
    let new = net.leaders(&[]);
    assert_eq!(new.len(), 1);
    assert_ne!(new[0], old);
    assert!(net.node(new[0]).term() > term);
    // It stays out: it never campaigns, and the others never count it.
    let after = net.node(new[0]).term();
    net.run(300, &[]);
    assert_eq!((net.leaders(&[]), net.node(new[0]).term()), (new, after));
    assert_eq!(net.node(old).role(), NodeState::Follower);
}

#[test]
fn a_server_that_is_being_removed_keeps_its_place_until_the_change_commits() {
    // Node 2 holds an uncommitted entry that removes it, and nothing else
    // knows about that entry: it may still have to lead.
    let node = Node::new(classic(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    let append = |entries: Vec<LogEntry>, commit| {
        node.step(Message::append_entries(1, 2, 1, 0, 0, entries, commit))
            .unwrap();
    };
    append(vec![entry(1, 1, b"a"), LogEntry::config(2, 1, &[1, 3])], 1);
    assert_eq!(node.voters(), vec![1, 3]);
    assert!(node.config_pending());
    // No leader in earshot: it campaigns, though it is not in the voter
    // set it uses, and only the votes of that set count.
    let asks = campaign(&node);
    assert_eq!(asks.iter().map(|m| m.to).collect::<Vec<_>>(), vec![1, 3]);
    let t = node.term();
    node.step(Message::request_vote_reply(1, 2, t, true)).unwrap();
    assert_eq!(
        node.role(),
        NodeState::Candidate,
        "one vote of two: it does not count itself"
    );
    node.step(Message::request_vote_reply(3, 2, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    // It commits its own removal with 1 and 3 together, then hands over.
    node.step(Message::append_entries_reply(1, 2, t, true, 3)).unwrap();
    assert_eq!(node.role(), NodeState::Leader, "the entry needs both of the two");
    node.step(Message::append_entries_reply(3, 2, t, true, 3)).unwrap();
    assert_eq!((node.role(), node.leader()), (NodeState::Follower, None));
}

#[test]
fn votes_from_servers_outside_the_configuration_do_not_count() {
    // The log holds an uncommitted configuration without node 2, which
    // is still a voter of the committed one. Node 1 campaigns with it.
    let mut log = Log::new();
    log.append(&[LogEntry::config(1, 1, &[1, 3, 5])]).unwrap();
    let storage = MemoryStorage::with_state(DurableState {
        term: 1,
        log,
        ..DurableState::default()
    });
    let node = Node::new(classic(1, vec![1, 2, 3]), storage).unwrap();
    let asks = campaign(&node);
    assert_eq!(asks.iter().map(|m| m.to).collect::<Vec<_>>(), vec![3, 5]);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Candidate, "node 2 is not a voter of [1, 3, 5]");
    node.step(Message::request_vote_reply(3, 1, t, true)).unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    // Pre-votes are counted the same way.
    let node = Node::new(Config::cluster(1, vec![1, 3, 5]), MemoryStorage::new()).unwrap();
    pre_campaign(&node);
    node.step(Message::pre_vote_reply(9, 1, 1, true)).unwrap();
    assert_eq!(node.role(), NodeState::PreCandidate);
}

#[test]
fn nodes_without_a_place_never_campaign() {
    let joiner = Node::new(Config::joiner(4), MemoryStorage::new()).unwrap();
    for _ in 0..200 {
        assert!(joiner.tick().unwrap().messages.is_empty());
    }
    assert_eq!((joiner.role(), joiner.term()), (NodeState::Follower, 0));
    // A node that the log removed does not either, once that committed.
    let node = Node::new(classic(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    node.step(Message::append_entries(
        1,
        2,
        1,
        0,
        0,
        vec![entry(1, 1, b"a"), LogEntry::config(2, 1, &[1, 3])],
        2,
    ))
    .unwrap();
    assert!(!node.config_pending());
    for _ in 0..200 {
        assert!(node.tick().unwrap().messages.is_empty());
    }
    assert_eq!(node.role(), NodeState::Follower);
    // The configured voters are kept ascending and without duplicates.
    let node = Node::new(Config::cluster(1, vec![3, 1, 2, 2]), MemoryStorage::new()).unwrap();
    assert_eq!(node.voters(), vec![1, 2, 3]);
}

#[test]
fn membership_changes_wait_for_an_entry_of_the_leaders_term() {
    let node = Node::new(classic(1, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    assert!(matches!(node.remove_voter(3), Err(Error::NotLeader(None))));
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    // Its own empty entry is not committed yet.
    assert!(matches!(node.remove_voter(3), Err(Error::NotReady)));
    node.add_learner(4).unwrap();
    assert!(matches!(node.add_voter(4), Err(Error::NotReady)));
    node.step(Message::append_entries_reply(2, 1, t, true, 1)).unwrap();
    // The learner must have everything committed.
    assert!(matches!(
        node.add_voter(4),
        Err(Error::BadConfig("the learner has not caught up"))
    ));
    node.step(Message::append_entries_reply(4, 1, t, true, 1)).unwrap();
    assert_eq!(node.add_voter(4).unwrap(), 2);
    let pending = "the previous change is not committed yet";
    assert!(matches!(node.add_voter(4), Err(Error::BadConfig(why)) if why == pending));
    assert_eq!(node.voters(), vec![1, 2, 3, 4]);
    assert!(node.learners().is_empty());
    // Four voters: the entry commits with three of them.
    node.step(Message::append_entries_reply(2, 1, t, true, 2)).unwrap();
    assert!(node.config_pending());
    node.step(Message::append_entries_reply(4, 1, t, true, 2)).unwrap();
    assert!(!node.config_pending());
    assert!(matches!(node.add_voter(4), Err(Error::BadConfig("already a voter"))));
    // The last voter is never removed.
    let single = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
    leader_of(&single, 20);
    assert!(matches!(
        single.remove_voter(1),
        Err(Error::BadConfig("cannot remove the last voter"))
    ));
}

#[test]
fn a_configuration_entry_that_cannot_be_stored_is_not_in_effect() {
    // The budget covers the load, the vote and the leader's empty entry.
    let node = Node::new(classic(1, vec![1, 2, 3]), Failing::new(3)).unwrap();
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 1)).unwrap();
    assert_eq!(
        node.remove_voter(3).unwrap_err().io_error().unwrap().kind(),
        std::io::ErrorKind::Other
    );
    assert_eq!((node.voters(), node.log_snapshot().1.len()), (vec![1, 2, 3], 1));
    // The same promoting a learner: it stays a learner.
    let node = Node::new(classic(1, vec![1, 2, 3]), Failing::new(3)).unwrap();
    campaign(&node);
    let t = node.term();
    node.step(Message::request_vote_reply(2, 1, t, true)).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 1)).unwrap();
    node.add_learner(4).unwrap();
    node.step(Message::append_entries_reply(4, 1, t, true, 1)).unwrap();
    assert_eq!(
        node.add_voter(4).unwrap_err().io_error().unwrap().kind(),
        std::io::ErrorKind::Other
    );
    assert_eq!((node.voters(), node.learners()), (vec![1, 2, 3], vec![4]));
}

#[test]
fn the_configuration_travels_with_snapshots() {
    // A leader of one adds node 2, and snapshots after that.
    let storage = MemoryStorage::new();
    let node = Node::new(Config::single(1), storage.clone()).unwrap();
    leader_of(&node, 20);
    let t = node.term();
    node.add_learner(2).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, 1)).unwrap();
    let index = node.add_voter(2).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, index)).unwrap();
    assert!(!node.config_pending());
    node.tick().unwrap();
    node.propose(b"after".to_vec()).unwrap();
    node.step(Message::append_entries_reply(2, 1, t, true, index + 1))
        .unwrap();
    node.tick().unwrap();
    node.compact(index + 1, b"state".to_vec()).unwrap();
    let stored = storage.load().unwrap().snapshot.unwrap();
    assert_eq!(stored.voters, vec![1, 2]);
    // The log no longer holds the entry; after a restart the snapshot
    // says who the voters are, not the configured list.
    drop(node);
    let node = Node::new(Config::single(1), storage).unwrap();
    assert_eq!(node.voters(), vec![1, 2]);
    // A follower that installs a snapshot takes its configuration.
    let follower = Node::new(classic(2, vec![1, 2, 3]), MemoryStorage::new()).unwrap();
    let snapshot = Arc::new(snapshot_of(5, 1, &[2, 3, 4], b"S"));
    follower.step(Message::install_snapshot(1, 2, 1, snapshot, 5)).unwrap();
    assert_eq!(follower.voters(), vec![2, 3, 4]);
    // The snapshot message must carry a snapshot, and entries a valid
    // configuration.
    let empty = Message {
        msg_type: MsgType::InstallSnapshot,
        ..Message::request_vote(1, 2, 1, 0, 0)
    };
    assert!(matches!(
        follower.step(empty),
        Err(Error::BadSnapshot("InstallSnapshot without a snapshot"))
    ));
    let bad = LogEntry {
        kind: crate::EntryKind::Config,
        ..entry(6, 1, b"not voters")
    };
    let err = follower.step(Message::append_entries(1, 2, 1, 5, 1, vec![bad], 0));
    assert!(matches!(
        err,
        Err(Error::LogInconsistency(LogError::BadConfig { index: 6 }))
    ));
}
