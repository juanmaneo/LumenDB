use lumen_raft::node::Config;
use lumen_raft::server::{Error, Server, ServerOptions, StateMachine};
use lumen_raft::storage::{DurableState, MemoryStorage, Storage};
use lumen_raft::{Error as RaftError, Index, LogEntry, NetOptions, Node, NodeId, SendError, Snapshot, Transport};
use lumen_raft::{Message, NodeState};
use parking_lot::Mutex;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

mod spawn_failures;

const LONG: Duration = Duration::from_secs(20);

#[derive(Default)]
struct Totals {
    sum: u64,
    applied: Vec<Index>,
    restores: u64,
}

/// Sums the numbers proposed to it; the test reads `totals`.
#[derive(Clone, Default)]
struct Counter {
    totals: Arc<Mutex<Totals>>,
}

impl StateMachine for Counter {
    type Error = std::convert::Infallible;
    fn apply(&mut self, e: &LogEntry) -> std::result::Result<(), Self::Error> {
        let mut t = self.totals.lock();
        t.sum += u64::from_le_bytes(e.data[..8].try_into().unwrap());
        t.applied.push(e.index);
        Ok(())
    }
    fn restore(&mut self, s: &Snapshot) -> std::result::Result<(), Self::Error> {
        let mut t = self.totals.lock();
        t.sum = u64::from_le_bytes(s.data[..8].try_into().unwrap());
        t.restores += 1;
        Ok(())
    }
    fn snapshot(&mut self) -> std::result::Result<Vec<u8>, Self::Error> {
        Ok(self.totals.lock().sum.to_le_bytes().to_vec())
    }
}

#[derive(Debug, thiserror::Error)]
enum AppFailure {
    #[error("apply failed")]
    Apply,
    #[error("restore failed")]
    Restore,
    #[error("snapshot failed")]
    Snapshot,
}

/// A state machine that fails where it is told to.
#[derive(Default, Clone)]
struct Fails {
    apply: bool,
    restore: bool,
    snapshot: bool,
}

impl StateMachine for Fails {
    type Error = AppFailure;
    fn apply(&mut self, _: &LogEntry) -> std::result::Result<(), Self::Error> {
        self.apply.then_some(()).map_or(Ok(()), |()| Err(AppFailure::Apply))
    }
    fn restore(&mut self, _: &Snapshot) -> std::result::Result<(), Self::Error> {
        self.restore.then_some(()).map_or(Ok(()), |()| Err(AppFailure::Restore))
    }
    fn snapshot(&mut self) -> std::result::Result<Vec<u8>, Self::Error> {
        self.snapshot
            .then_some(())
            .map_or(Ok(Vec::new()), |()| Err(AppFailure::Snapshot))
    }
}

/// A server and the totals its state machine keeps.
struct Member {
    server: Server<std::convert::Infallible>,
    counter: Counter,
}

impl Member {
    fn with_app<T>(&self, f: impl FnOnce(&Totals) -> T) -> T {
        f(&self.counter.totals.lock())
    }
}

impl std::ops::Deref for Member {
    type Target = Server<std::convert::Infallible>;
    fn deref(&self) -> &Self::Target {
        &self.server
    }
}

fn opts(snapshot_every: u64) -> ServerOptions {
    ServerOptions {
        tick: Duration::from_millis(4),
        snapshot_every,
        net: NetOptions {
            retry_after: Duration::from_millis(10),
            ..NetOptions::default()
        },
    }
}

fn transport() -> Transport {
    Transport::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap(), opts(0).net).unwrap()
}

/// `voters` servers `1..=voters` that know each other, and `joiners`
/// more that wait to be added; every server knows every address.
fn cluster(voters: u64, joiners: u64, snapshot_every: u64) -> Vec<Member> {
    let ids: Vec<NodeId> = (1..=voters + joiners).collect();
    let transports: Vec<Transport> = ids.iter().map(|_| transport()).collect();
    let addrs: Vec<SocketAddr> = transports.iter().map(Transport::local_addr).collect();
    let initial: Vec<NodeId> = (1..=voters).collect();
    let servers: Vec<Member> = transports
        .into_iter()
        .zip(&ids)
        .map(|(t, &id)| {
            // Slow elections, so that a busy machine does not cause any.
            let cfg = Config {
                election_timeout_min: 50,
                election_timeout_max: 100,
                ..match id <= voters {
                    true => Config::cluster(id, initial.clone()),
                    false => Config::joiner(id),
                }
            };
            let node = Node::new(cfg, MemoryStorage::new()).unwrap();
            let counter = Counter::default();
            let server = Server::start(node, t, counter.clone(), opts(snapshot_every)).unwrap();
            Member { server, counter }
        })
        .collect();
    for s in &servers {
        for (&peer, &addr) in ids.iter().zip(&addrs) {
            s.set_peer(peer, addr).unwrap();
        }
    }
    servers
}

fn wait_until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(start.elapsed() < LONG, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

/// The leader of `servers`, once there is exactly one that is up.
fn find_leader<'a>(servers: &'a [Member], down: &[NodeId]) -> &'a Member {
    wait_until("a single leader", || {
        let up = servers.iter().filter(|s| !down.contains(&s.node().id()));
        let mut leaders = up.filter(|s| s.node().role() == NodeState::Leader);
        let first = leaders.next()?;
        // A stale leader may linger a moment after a change; two is not stable.
        leaders.next().is_none().then_some(first)
    })
}

/// Waits until `follower` has heard from the leader `leader_id`: the
/// leader commits with a quorum, so having applied an entry says nothing
/// of the other follower, which may not have been told who leads yet.
fn wait_for_leader_hint(follower: &Member, leader_id: NodeId) {
    wait_until("the follower to know the leader", || {
        (follower.node().leader() == Some(leader_id)).then_some(())
    });
}

fn number(n: u64) -> Vec<u8> {
    n.to_le_bytes().to_vec()
}

#[test]
fn a_cluster_over_tcp_replicates_and_applies() {
    let servers = cluster(3, 0, 0);
    let leader = find_leader(&servers, &[]);
    let mut last = 0;
    for n in 1..=20 {
        last = leader.propose(number(n)).unwrap();
    }
    for s in &servers {
        s.wait_applied(last, LONG).unwrap();
        assert_eq!(s.with_app(|c| c.sum), 210);
        // Only entries with data reach the application, in order.
        assert_eq!(s.with_app(|c| c.applied.len()), 20);
    }
    // Followers do not take proposals.
    let follower = servers.iter().find(|s| s.node().id() != leader.node().id()).unwrap();
    assert!(
        matches!(follower.propose(number(1)), Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == leader.node().id())
    );
    assert!(leader.transport().stats().sent > 0);

    assert!(matches!(
        leader.wait_applied(last + 100, Duration::from_millis(30)),
        Err(Error::Raft(RaftError::Timeout))
    ));
}

#[test]
fn a_read_barrier_makes_local_reads_linearizable() {
    let servers = cluster(3, 0, 0);
    let leader = find_leader(&servers, &[]);
    let index = leader.propose(number(5)).unwrap();
    leader.wait_applied(index, LONG).unwrap();
    // Applied means committed, so the leader's own entries are too.
    leader.read_barrier(LONG).unwrap();
    assert_eq!(leader.with_app(|c| c.sum), 5);
    let follower = servers.iter().find(|s| s.node().id() != leader.node().id()).unwrap();
    let leader_id = leader.node().id();
    wait_for_leader_hint(follower, leader_id);
    assert!(
        matches!(follower.read_barrier(LONG), Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == leader_id)
    );
}

/// A leader whose followers are all down. The test plays the follower
/// `peer` through `observer`, so it decides which heartbeats are answered.
struct Stalled {
    servers: Vec<Member>,
    leader_id: NodeId,
    peer: NodeId,
    observer: Transport,
}

impl Stalled {
    fn leader(&self) -> &Member {
        self.servers
            .iter()
            .find(|s| s.node().id() == self.leader_id)
            .expect("the leader is one of the servers")
    }
}

fn stalled() -> Stalled {
    let servers = cluster(3, 0, 0);
    let leader = find_leader(&servers, &[]);
    let leader_id = leader.node().id();
    let index = leader.propose(number(1)).unwrap();
    leader.wait_applied(index, LONG).unwrap();
    let peer = servers
        .iter()
        .map(|s| s.node().id())
        .find(|&id| id != leader_id)
        .expect("the cluster has followers");
    // A live follower would campaign against the leader once the
    // heartbeats stop, so the followers are stopped, not only cut off.
    for s in servers.iter().filter(|s| s.node().id() != leader_id) {
        s.shutdown().unwrap();
    }
    let observer = transport();
    observer.set_peer(leader_id, leader.local_addr()).unwrap();
    leader.set_peer(peer, observer.local_addr()).unwrap();
    Stalled {
        servers,
        leader_id,
        peer,
        observer,
    }
}

/// Waits until the leader sends a heartbeat that belongs to a read round.
fn await_read_round(observer: &Transport) {
    wait_until("a read round", || {
        observer
            .recv_timeout(Duration::from_millis(50))
            .expect("the observer transport runs")
            .filter(|m| m.read_ctx > 0)
            .map(|_| ())
    });
}

#[test]
fn a_read_barrier_nobody_confirms_times_out() {
    let s = stalled();
    assert!(matches!(
        s.leader().read_barrier(Duration::from_millis(40)),
        Err(Error::Raft(RaftError::Timeout))
    ));
}

#[test]
fn a_pending_read_barrier_fails_when_the_server_stops() {
    let s = stalled();
    let leader = s.leader();
    thread::scope(|scope| {
        let waiter = scope.spawn(|| leader.read_barrier(LONG));
        await_read_round(&s.observer);
        leader.shutdown().unwrap();
        assert!(matches!(
            waiter.join().expect("the barrier does not panic"),
            Err(Error::Raft(RaftError::Stopped))
        ));
    });
}

#[test]
fn a_read_round_that_loses_leadership_fails_with_the_new_leader() {
    let s = stalled();
    let leader = s.leader();
    let term = leader.node().term();
    thread::scope(|scope| {
        let waiter = scope.spawn(|| leader.read_barrier(LONG));
        await_read_round(&s.observer);
        // A higher term from the peer makes the leader step down. Sent
        // until the barrier returns, so the test does not depend on when
        // the leader reads the message.
        while !waiter.is_finished() {
            s.observer
                .send(&Message::append_entries(
                    s.peer,
                    s.leader_id,
                    term + 1,
                    0,
                    0,
                    Vec::new(),
                    0,
                ))
                .expect("queue higher-term append");
            thread::sleep(Duration::from_millis(5));
        }
        assert!(matches!(
            waiter.join().expect("the barrier does not panic"),
            Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == s.peer
        ));
    });
}

#[test]
fn leadership_is_handed_to_the_server_asked() {
    let servers = cluster(3, 0, 0);
    let old = find_leader(&servers, &[]);
    let first = old.propose(number(1)).unwrap();
    old.wait_applied(first, LONG).unwrap();
    let old_id = old.node().id();
    let target = servers.iter().find(|s| s.node().id() != old_id).unwrap();
    let target_id = target.node().id();
    wait_for_leader_hint(target, old_id);

    assert!(matches!(
        old.transfer_leadership(old_id, LONG),
        Err(Error::Raft(RaftError::Transfer("the target is this node")))
    ));
    assert!(matches!(
        old.transfer_leadership(9, LONG),
        Err(Error::Raft(RaftError::Transfer("the target is not a voter")))
    ));
    assert!(
        matches!(target.transfer_leadership(old_id, LONG), Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == old_id)
    );
    old.transfer_leadership(target_id, LONG).unwrap();
    // Done means the old leader has heard from the new one.
    assert_eq!(old.node().leader(), Some(target_id));
    assert_eq!(old.node().role(), NodeState::Follower);
    assert_eq!(target.node().role(), NodeState::Leader);
    let second = target.propose(number(10)).unwrap();
    for s in &servers {
        s.wait_applied(second, LONG).unwrap();
        assert_eq!(s.with_app(|c| c.sum), 11);
    }
    assert!(matches!(old.propose(number(1)), Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == target_id));
}

#[test]
fn a_transfer_that_does_not_complete_is_reported() {
    let servers = cluster(3, 0, 0);
    let leader = find_leader(&servers, &[]);
    let index = leader.propose(number(1)).unwrap();
    for s in &servers {
        s.wait_applied(index, LONG).unwrap();
    }
    let leader_id = leader.node().id();
    let target = servers.iter().find(|s| s.node().id() != leader_id).unwrap();
    // The target is gone: it takes over from nobody. Within an election
    // timeout the leader gives up, and says so.
    target.shutdown().unwrap();
    let target_id = target.node().id();
    assert!(matches!(
        leader.transfer_leadership(target_id, LONG),
        Err(Error::Raft(RaftError::Transfer("the target did not take over in time")))
    ));
    assert_eq!(leader.node().transferring(), None);

    assert!(matches!(
        leader.transfer_leadership(target_id, Duration::from_millis(20)),
        Err(Error::Raft(RaftError::Timeout))
    ));
    // The timed-out transfer is still pending: a new one must start from none, so
    // that seeing it pending proves the waiter below holds it.
    wait_until("the timed-out transfer to end", || {
        leader.node().transferring().is_none().then_some(())
    });

    thread::scope(|scope| {
        let waiter = scope.spawn(|| leader.transfer_leadership(target_id, LONG));
        wait_until("the transfer to start", || leader.node().transferring());
        leader.shutdown().unwrap();
        assert!(matches!(waiter.join().unwrap(), Err(Error::Raft(RaftError::Stopped))));
    });
    assert!(matches!(
        leader.transfer_leadership(target_id, LONG),
        Err(Error::Raft(RaftError::Stopped))
    ));
}

#[test]
fn the_cluster_survives_losing_its_leader() {
    let servers = cluster(3, 0, 0);
    let old = find_leader(&servers, &[]);
    let first = old.propose(number(1)).unwrap();
    for s in &servers {
        s.wait_applied(first, LONG).unwrap();
    }
    let old_id = old.node().id();
    old.shutdown().unwrap();
    let new = find_leader(&servers, &[old_id]);
    assert_ne!(new.node().id(), old_id);
    let second = new.propose(number(10)).unwrap();
    new.wait_applied(second, LONG).unwrap();
    assert_eq!(new.with_app(|c| c.sum), 11);

    assert!(matches!(old.propose(number(1)), Err(Error::Raft(RaftError::Stopped))));
    assert!(matches!(
        old.wait_applied(99, Duration::from_millis(10)),
        Err(Error::Raft(RaftError::Stopped))
    ));
    assert!(matches!(
        old.read_barrier(Duration::from_millis(10)),
        Err(Error::Raft(RaftError::Stopped))
    ));
    assert!(old.failure().is_none(), "it was stopped, it did not fail");
    old.shutdown().unwrap();
}

#[test]
fn snapshots_compact_the_log_and_bring_a_new_server_up() {
    let servers = cluster(3, 1, 8);
    let leader = find_leader(&servers[..3], &[]);
    let mut last = 0;
    for n in 1..=40 {
        last = leader.propose(number(n)).unwrap();
    }
    leader.wait_applied(last, LONG).unwrap();
    wait_until("a snapshot", || (leader.node().snapshot_index() > 0).then_some(()));
    // The new server joins as a learner, which needs the snapshot, and
    // is promoted once it has caught up.
    let newcomer = &servers[3];
    leader.node().add_learner(4).unwrap();
    newcomer.wait_applied(last, LONG).unwrap();
    assert_eq!(newcomer.with_app(|c| c.sum), 820);
    assert!(
        newcomer.with_app(|c| c.restores) >= 1,
        "it was restored from a snapshot"
    );
    // (Refused while the learner is still catching up.)
    wait_until("promotion", || match leader.node().add_voter(4) {
        Ok(_) => Some(()),
        Err(RaftError::BadConfig("the learner has not caught up") | RaftError::NotReady) => None,
        Err(e) => panic!("promotion refused: {e}"),
    });
    wait_until("the new configuration", || {
        servers
            .iter()
            .all(|s| s.node().voters() == vec![1, 2, 3, 4])
            .then_some(())
    });

    let more = leader.propose(number(1000)).unwrap();
    for s in &servers {
        s.wait_applied(more, LONG).unwrap();
        assert_eq!(s.with_app(|c| c.sum), 1820);
    }

    leader.node().remove_voter(4).unwrap();
    wait_until("removal", || (leader.node().voters() == vec![1, 2, 3]).then_some(()));
}

/// Storage that fails every write after the first `allowed` ones.
struct Breaks {
    inner: Arc<MemoryStorage>,
    allowed: AtomicU64,
}

impl Breaks {
    fn new(allowed: u64) -> Arc<Self> {
        Arc::new(Breaks {
            inner: MemoryStorage::new(),
            allowed: AtomicU64::new(allowed),
        })
    }
    /// Runs `f` on the storage while writes are allowed.
    fn through<T>(&self, f: impl FnOnce(&MemoryStorage) -> lumen_raft::Result<T>) -> lumen_raft::Result<T> {
        let left = self.allowed.load(Ordering::SeqCst);
        if left == 0 {
            return Err(std::io::Error::other("disk gone").into());
        }
        self.allowed.store(left - 1, Ordering::SeqCst);
        f(&self.inner)
    }
}

impl Storage for Breaks {
    fn load(&self) -> lumen_raft::Result<DurableState> {
        self.inner.load()
    }
    fn save_vote(&self, term: u64, voted_for: Option<NodeId>) -> lumen_raft::Result<()> {
        self.through(|s| s.save_vote(term, voted_for))
    }
    fn append_entries(&self, entries: &[LogEntry]) -> lumen_raft::Result<()> {
        self.through(|s| s.append_entries(entries))
    }
    fn mark_repaired(&self) -> lumen_raft::Result<()> {
        self.through(|s| s.mark_repaired())
    }
    fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> lumen_raft::Result<()> {
        self.through(|s| s.install_snapshot(snapshot))
    }
}

#[test]
fn the_failing_storage_lets_writes_through_until_its_budget_is_spent() {
    let b = Breaks::new(3);
    b.mark_repaired().unwrap();
    b.append_entries(&[]).unwrap();
    b.install_snapshot(Arc::new(Snapshot {
        index: 1,
        term: 1,
        voters: vec![1],
        data: Vec::new(),
    }))
    .unwrap();
    assert_eq!(
        b.save_vote(1, None).unwrap_err().io_error().unwrap().kind(),
        std::io::ErrorKind::Other
    );
    assert_eq!(b.load().unwrap().term, 0);
}

fn start(cfg: Config, storage: Arc<Breaks>, snapshot_every: u64) -> Member {
    let node = Node::new(cfg, storage).unwrap();
    let counter = Counter::default();
    let server = Server::start(node, transport(), counter.clone(), opts(snapshot_every)).unwrap();
    Member { server, counter }
}

fn stopped_by<E: std::error::Error + Send + Sync + 'static>(server: &Server<E>) -> Arc<Error<E>> {
    wait_until("the server to fail", || server.failure())
}

#[test]
fn a_storage_error_stops_the_server_wherever_it_happens() {
    // Starting an election, in a tick.
    let electing = start(Config::single(1), Breaks::new(0), 0);
    assert_eq!(stopped_by(&electing).io_error().unwrap().kind(), io::ErrorKind::Other);
    assert!(matches!(electing.propose(number(1)), Err(Error::Failed(_))));
    assert!(matches!(
        electing.wait_applied(1, Duration::from_millis(10)),
        Err(Error::Failed(_))
    ));
    // Taking a snapshot, in a tick: the vote, the leader's empty entry
    // and one proposal are written, the snapshot is the fourth write.
    let snapshotting = start(Config::single(1), Breaks::new(3), 2);
    wait_until("leadership", || {
        (snapshotting.node().role() == NodeState::Leader).then_some(())
    });
    snapshotting.propose(number(1)).unwrap();
    assert_eq!(
        stopped_by(&snapshotting).io_error().unwrap().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(snapshotting.node().snapshot_index(), 0);
    // Handling a message, as a follower that never campaigns on its own:
    // a peer asks for a vote in a later term and it cannot be saved.
    let patient = Config {
        election_timeout_min: 1_000_000,
        election_timeout_max: 1_000_000,
        ..Config::cluster(1, vec![1, 2])
    };
    let follower = start(patient, Breaks::new(0), 0);
    let peer = transport();
    peer.set_peer(1, follower.local_addr()).unwrap();
    wait_until("the server to fail", || {
        peer.send(&Message::request_vote(2, 1, 9, 0, 0))
            .expect("queue vote request");
        follower.failure()
    });
    assert_eq!(follower.node().term(), 0, "memory kept the old term");
}

#[test]
fn a_state_machine_that_fails_stops_the_server() {
    let run = |fails: Fails, snapshot_every: u64, preload: &dyn Fn(&Node)| {
        let node = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
        preload(&node);
        let s = Server::start(node, transport(), fails, opts(snapshot_every)).unwrap();
        wait_until("leadership", || (s.node().role() == NodeState::Leader).then_some(()));

        assert!(matches!(s.propose(number(1)), Ok(_) | Err(Error::Failed(_))));
        let why = stopped_by(&s);
        assert!(matches!(s.propose(number(2)), Err(Error::Failed(_))));
        why
    };
    let nothing = |_: &Node| {};
    let fails = Fails::default();
    let apply = Fails {
        apply: true,
        ..fails.clone()
    };
    assert!(matches!(&*run(apply, 0, &nothing), Error::App(AppFailure::Apply)));
    let snapshot = Fails {
        snapshot: true,
        ..fails.clone()
    };
    assert!(matches!(&*run(snapshot, 2, &nothing), Error::App(AppFailure::Snapshot)));
    // A stored snapshot is restored by the first tick.
    let restore = Fails { restore: true, ..fails };
    let storage = MemoryStorage::new();
    let node = Node::new(Config::single(1), storage.clone()).unwrap();
    wait_for_leader(&node);
    node.propose(number(1)).unwrap();
    node.tick().unwrap();
    node.compact(2, number(1)).unwrap();
    let restarted = Node::new(Config::single(1), storage).unwrap();
    let s = Server::start(restarted, transport(), restore, opts(0)).unwrap();
    assert!(matches!(&*stopped_by(&s), Error::App(AppFailure::Restore)));
}

/// A state machine that holds the server inside `apply` until the test lets go.
struct Gate {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl StateMachine for Gate {
    type Error = std::convert::Infallible;
    fn apply(&mut self, _: &LogEntry) -> std::result::Result<(), Self::Error> {
        self.entered.send(()).expect("the test listens");
        self.release.recv().expect("the test lets go");
        Ok(())
    }
    fn restore(&mut self, _: &Snapshot) -> std::result::Result<(), Self::Error> {
        Ok(())
    }
    fn snapshot(&mut self) -> std::result::Result<Vec<u8>, Self::Error> {
        Ok(Vec::new())
    }
}

#[test]
fn a_reply_that_a_stopped_transport_cannot_send_stops_the_server() {
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let patient = Config {
        election_timeout_min: 1_000_000,
        election_timeout_max: 1_000_000,
        ..Config::cluster(1, vec![1, 2])
    };
    let node = Node::new(patient, MemoryStorage::new()).unwrap();
    let gate = Gate {
        entered: entered_tx,
        release: release_rx,
    };
    let s = Server::start(node, transport(), gate, opts(0)).unwrap();
    let peer = transport();
    peer.set_peer(1, s.local_addr()).unwrap();
    peer.send(&Message::append_entries(
        2,
        1,
        1,
        0,
        0,
        vec![LogEntry::new(1, 1, number(7))],
        1,
    ))
    .expect("queue append");
    // The server is held in the state machine while the next message arrives.
    entered.recv_timeout(LONG).expect("the entry reaches the state machine");
    peer.send(&Message::request_vote(2, 1, 9, 0, 0))
        .expect("queue vote request");
    wait_until("both messages to arrive", || {
        (s.transport().stats().received >= 2).then_some(())
    });
    s.transport().shutdown().expect("the transport stops cleanly");
    release.send(()).expect("the state machine waits");
    // The vote request is still in the inbox, and its reply has nowhere to go.
    assert!(matches!(
        &*stopped_by(&s),
        Error::Send(SendError::Stopped { source: None })
    ));
}

/// Ticks `node` until it leads.
fn wait_for_leader(node: &Node) {
    while node.role() != NodeState::Leader {
        node.tick().unwrap();
    }
    node.tick().unwrap();
}

#[test]
fn messages_a_peer_should_not_send_are_dropped() {
    let node = Node::new(Config::cluster(1, vec![1, 2]), MemoryStorage::new()).unwrap();
    let counter = Counter::default();
    let s = Server::start(node, transport(), counter.clone(), opts(0)).unwrap();
    let peer = transport();
    peer.set_peer(1, s.local_addr()).unwrap();
    // An InstallSnapshot without a snapshot is an error of the node.
    let bad = Message {
        msg_type: lumen_raft::MsgType::InstallSnapshot,
        ..Message::request_vote(2, 1, 1, 0, 0)
    };
    for _ in 0..5 {
        peer.send(&bad).expect("queue malformed message");
    }

    let append = Message::append_entries(2, 1, 1, 0, 0, vec![LogEntry::new(1, 1, number(7))], 1);
    wait_until("the entry to be applied", || {
        peer.send(&append).expect("queue append");
        match s.wait_applied(1, Duration::from_millis(20)) {
            Ok(()) => Some(()),
            Err(Error::Raft(RaftError::Timeout)) => None,
            Err(e) => panic!("the entry was not applied: {e}"),
        }
    });
    assert_eq!(counter.totals.lock().sum, 7);
    assert!(s.failure().is_none());
}

#[test]
fn shutdown_is_idempotent_and_drop_stops_the_threads() {
    let servers = cluster(1, 0, 0);
    let addr = servers[0].local_addr();
    servers[0].shutdown().unwrap();
    servers[0].shutdown().unwrap();
    assert_eq!(servers[0].transport().peers().len(), 0);
    drop(servers);

    wait_until("the port to close", || match std::net::TcpStream::connect(addr) {
        Ok(_) => None,
        Err(e) => {
            assert_eq!(e.kind(), io::ErrorKind::ConnectionRefused, "the port should be closed");
            Some(())
        }
    });
    let o = ServerOptions::default();
    assert!(o.tick > Duration::ZERO && o.snapshot_every > 0);
}

#[test]
fn setting_a_peer_after_shutdown_returns_stopped() {
    let server = cluster(1, 0, 0).pop().expect("single server").server;
    server.shutdown().expect("shutdown succeeds");
    let addr = "127.0.0.1:1".parse::<SocketAddr>().expect("address parses");
    assert!(matches!(server.set_peer(2, addr), Err(Error::Raft(RaftError::Stopped))));
}

#[test]
fn zero_snapshot_interval_keeps_the_log_uncompacted() {
    let server = cluster(1, 0, 0).pop().expect("single server").server;
    wait_until("the single-node leader", || {
        (server.node().role() == NodeState::Leader).then_some(())
    });
    let index = server.propose(number(1)).expect("leader accepts proposal");
    server.wait_applied(index, LONG).expect("proposal is applied");
    assert_eq!(server.node().snapshot_index(), 0, "zero disables snapshots");
    assert_eq!(
        server.node().log_snapshot().1.last().map(|entry| entry.index),
        Some(index)
    );
    assert!(server.shutdown().is_ok(), "server shutdown should succeed");
}

#[test]
fn stopping_the_transport_from_outside_stops_the_server() {
    let node = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
    let counter = Counter::default();
    let server = Server::start(node, transport(), counter, opts(0)).unwrap();
    server.transport().shutdown().unwrap();
    let why = wait_until("the server to notice the stopped transport", || server.failure());
    assert!(
        matches!(&*why, Error::Raft(RaftError::Stopped)),
        "a transport stopped without a failure should stop the server with Stopped"
    );
    assert!(matches!(server.propose(number(1)), Err(Error::Failed(_))));
    assert!(matches!(
        server.wait_applied(1, Duration::from_millis(10)),
        Err(Error::Failed(_))
    ));
}
