use flashkv::memenv::MemEnv;
use lumen_raft::{
    Config, DurableState, Error, FileStorage, Gossip, Log, LogEntry, Member, MemoryStorage, Message, NetOptions, Node,
    NodeId, NodeState, Result, Snapshot, Status, Storage, Swim, Term, Transport,
};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

struct ControlledStorage {
    inner: Arc<MemoryStorage>,
    appends: AtomicUsize,
    snapshots: AtomicUsize,
    fail_append: AtomicBool,
    fail_snapshot: AtomicBool,
}

impl ControlledStorage {
    fn new(state: DurableState) -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStorage::with_state(state),
            appends: AtomicUsize::new(0),
            snapshots: AtomicUsize::new(0),
            fail_append: AtomicBool::new(false),
            fail_snapshot: AtomicBool::new(false),
        })
    }
}

impl Storage for ControlledStorage {
    fn load(&self) -> Result<DurableState> {
        self.inner.load()
    }

    fn save_vote(&self, term: Term, voted_for: Option<NodeId>) -> Result<()> {
        self.inner.save_vote(term, voted_for)
    }

    fn append_entries(&self, entries: &[LogEntry]) -> Result<()> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        if self.fail_append.load(Ordering::SeqCst) {
            return Err(io::Error::other("append failed").into());
        }
        self.inner.append_entries(entries)
    }

    fn mark_repaired(&self) -> Result<()> {
        self.inner.mark_repaired()
    }

    fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> Result<()> {
        self.snapshots.fetch_add(1, Ordering::SeqCst);
        if self.fail_snapshot.load(Ordering::SeqCst) {
            return Err(io::Error::other("snapshot failed").into());
        }
        self.inner.install_snapshot(snapshot)
    }
}

fn single() -> Config {
    Config {
        election_timeout_min: 1,
        election_timeout_max: 1,
        ..Config::single(1)
    }
}

#[test]
fn invalid_local_append_is_rejected_before_storage_is_called() {
    let mut log = Log::new();
    log.append(&[LogEntry::new(1, 9, b"future term".to_vec())]).unwrap();
    let storage = ControlledStorage::new(DurableState {
        term: 1,
        log: log.clone(),
        ..DurableState::default()
    });
    let node = Node::new(single(), storage.clone()).unwrap();

    assert!(matches!(node.tick(), Err(Error::LogInconsistency(_))));
    assert_eq!(storage.appends.load(Ordering::SeqCst), 0);
    assert_eq!(node.role(), NodeState::Candidate);
    assert_eq!(node.log_snapshot().1, log.entries());
    let saved = storage.load().unwrap();
    assert_eq!(saved.log, log);
    // The campaign's successful vote is still durable; only the invalid
    // leadership no-op must be rejected before trying to persist it.
    assert_eq!((node.term(), saved.term, saved.voted_for), (2, 2, Some(1)));
}

#[test]
fn failed_proposal_and_compaction_leave_the_log_unchanged() {
    let storage = ControlledStorage::new(DurableState::default());
    let node = Node::new(single(), storage.clone()).unwrap();
    node.tick().unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    let before = storage.load().unwrap();
    let view = node.log_snapshot();

    storage.fail_append.store(true, Ordering::SeqCst);
    assert_eq!(
        node.propose(b"value".to_vec()).unwrap_err().io_error().unwrap().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(node.log_snapshot(), view);
    assert_eq!(storage.load().unwrap(), before);

    storage.fail_append.store(false, Ordering::SeqCst);
    assert_eq!(node.propose(b"value".to_vec()).unwrap(), 2);
    assert_eq!(node.tick().unwrap().committed.len(), 2);
    let before = storage.load().unwrap();
    let view = node.log_snapshot();
    storage.fail_snapshot.store(true, Ordering::SeqCst);
    assert_eq!(
        node.compact(2, b"state".to_vec())
            .unwrap_err()
            .io_error()
            .unwrap()
            .kind(),
        io::ErrorKind::Other
    );
    assert_eq!(node.snapshot_index(), 0);
    assert_eq!(node.log_snapshot(), view);
    assert_eq!(storage.load().unwrap(), before);

    storage.fail_snapshot.store(false, Ordering::SeqCst);
    node.compact(2, b"state".to_vec()).unwrap();
    assert_eq!(node.snapshot_index(), 2);
    assert!(node.log_snapshot().1.is_empty());
    assert_eq!(storage.load().unwrap().snapshot.unwrap().data, b"state");
    let calls = storage.snapshots.load(Ordering::SeqCst);
    assert!(matches!(node.compact(2, vec![]), Err(Error::BadSnapshot(_))));
    assert_eq!(storage.snapshots.load(Ordering::SeqCst), calls);
}

#[test]
fn failed_follower_append_is_not_acknowledged_or_applied() {
    let storage = ControlledStorage::new(DurableState::default());
    let node = Node::new(Config::cluster(2, vec![1, 2, 3]), storage.clone()).unwrap();
    let entry = LogEntry::new(1, 0, b"command".to_vec());
    let append = Message::append_entries(1, 2, 0, 0, 0, vec![entry.clone()], 1);
    storage.fail_append.store(true, Ordering::SeqCst);
    assert_eq!(
        node.step(append.clone()).unwrap_err().io_error().unwrap().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(storage.load().unwrap(), DurableState::default());
    assert!(node.log_snapshot().1.is_empty());
    assert_eq!(node.commit_index(), 0);
    assert!(node.tick().unwrap().committed.is_empty());

    storage.fail_append.store(false, Ordering::SeqCst);
    assert!(node.step(append).unwrap()[0].success);
    assert_eq!(node.tick().unwrap().committed, vec![entry]);
    assert!(node.tick().unwrap().committed.is_empty());
}

#[test]
fn failed_snapshot_install_can_be_retried_without_publishing_it() {
    let storage = ControlledStorage::new(DurableState::default());
    let node = Node::new(Config::cluster(2, vec![1, 2, 3]), storage.clone()).unwrap();
    node.step(Message::append_entries(1, 2, 3, 0, 0, vec![], 0)).unwrap();
    let before = storage.load().unwrap();
    let snapshot = Arc::new(Snapshot {
        index: 5,
        term: 3,
        voters: vec![1, 2, 3],
        data: b"snapshot".to_vec(),
    });
    let install = Message::install_snapshot(1, 2, 3, snapshot.clone(), 5);
    storage.fail_snapshot.store(true, Ordering::SeqCst);
    assert_eq!(
        node.step(install.clone()).unwrap_err().io_error().unwrap().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(storage.load().unwrap(), before);
    assert_eq!((node.snapshot_index(), node.commit_index()), (0, 0));
    assert!(node.tick().unwrap().snapshot.is_none());

    storage.fail_snapshot.store(false, Ordering::SeqCst);
    assert!(node.step(install).unwrap()[0].success);
    assert_eq!(node.tick().unwrap().snapshot, Some(snapshot.clone()));
    assert!(node.tick().unwrap().snapshot.is_none());
    assert_eq!(storage.load().unwrap().snapshot, Some(snapshot));
}

#[test]
fn file_storage_validation_precedes_io_and_failed_writes_can_be_retried() {
    let env = MemEnv::new();
    let dir = Path::new("/raft-error-propagation");
    let storage = FileStorage::open_with_env(Arc::new(env.clone()), dir).unwrap();
    let original = LogEntry::new(1, 1, b"original".to_vec());
    storage.append_entries(std::slice::from_ref(&original)).unwrap();
    let before = storage.load().unwrap();
    let generation = storage.generation();

    env.fail_after(0);
    assert!(matches!(
        storage.append_entries(&[LogEntry::new(3, 1, vec![])]),
        Err(Error::LogInconsistency(_))
    ));
    assert_eq!(env.injected(), 0, "invalid batches must not attempt I/O");
    assert_eq!(storage.load().unwrap(), before);
    assert_eq!(storage.generation(), generation);

    let tail = LogEntry::new(2, 1, b"tail".to_vec());
    env.fail_after(1); // Append succeeds, but syncing the tail fails.
    assert!(matches!(
        storage.append_entries(std::slice::from_ref(&tail)),
        Err(Error::Storage(_))
    ));
    assert_eq!(storage.load().unwrap(), before);
    env.heal();
    storage.append_entries(std::slice::from_ref(&tail)).unwrap();
    assert!(storage.generation() > generation, "a failed tail requires a rewrite");

    let before = storage.load().unwrap();
    let generation = storage.generation();
    let replacement = LogEntry::new(2, 2, b"replacement".to_vec());
    env.fail_after(4); // The new log is synced, but the state-file rewrite fails.
    assert!(matches!(
        storage.append_entries(std::slice::from_ref(&replacement)),
        Err(Error::Storage(_))
    ));
    assert_eq!(storage.load().unwrap(), before);
    assert_eq!(storage.generation(), generation);
    env.heal();
    storage.append_entries(std::slice::from_ref(&replacement)).unwrap();
    drop(storage);
    env.crash(&mut |_| 0);
    let reopened = FileStorage::open_with_env(Arc::new(env), dir).unwrap();
    assert_eq!(reopened.load().unwrap().log.entries(), &[original, replacement]);
}

#[test]
fn transport_bind_reports_address_errors() {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let occupied = TcpListener::bind(addr).unwrap();
    let err = Transport::bind(occupied.local_addr().unwrap(), NetOptions::default())
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
    let transport = Transport::bind(addr, NetOptions::default()).unwrap();
    assert_ne!(transport.local_addr().port(), 0);
    transport.shutdown().unwrap();
}

fn member(id: NodeId, incarnation: u64, status: Status) -> Member {
    Member {
        id,
        incarnation,
        status,
    }
}

#[test]
fn swim_keeps_self_present_and_members_ordered() {
    let mut swim = Swim::new(5, &[9, 1, 5, 9]);
    assert_eq!(swim.members().iter().map(|m| m.id).collect::<Vec<_>>(), vec![1, 5, 9]);
    swim.merge(&[member(5, 7, Status::Suspect), member(1, 1, Status::Dead)]);
    assert_eq!(swim.incarnation(), 8);
    assert_eq!(swim.get(5), Some(&member(5, 8, Status::Alive)));
    assert_eq!(swim.alive_count(), 2);
    swim.merge(&[member(5, 6, Status::Dead), member(0, 0, Status::Alive)]);
    assert_eq!(swim.incarnation(), 8);
    assert_eq!(
        swim.members().iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![0, 1, 5, 9]
    );
    assert_eq!(swim.alive_count(), 3);
}

#[test]
fn swim_probe_and_suspicion_follow_the_latest_member_state() {
    let mut swim = Swim::new(1, &[]);
    swim.merge(&[member(2, 0, Status::Alive)]);
    assert!(swim
        .tick()
        .iter()
        .any(|(to, g)| *to == 2 && matches!(g, Gossip::Ping { .. })));
    // Replacing gossiped state must not lose an outstanding probe.
    swim.merge(&[member(2, 1, Status::Alive)]);
    for _ in 0..2 * lumen_raft::swim::SUSPECT_TICKS {
        swim.tick();
    }
    assert_eq!(swim.get(2), Some(&member(2, 1, Status::Suspect)));
    swim.merge(&[member(2, 2, Status::Alive)]);
    for _ in 0..lumen_raft::swim::DEAD_TICKS {
        swim.tick();
    }
    assert_eq!(
        swim.get(2),
        Some(&member(2, 2, Status::Suspect)),
        "the old suspicion was cleared"
    );
    for _ in 0..lumen_raft::swim::DEAD_TICKS {
        swim.tick();
    }
    assert_eq!(swim.get(2), Some(&member(2, 2, Status::Dead)));
}
