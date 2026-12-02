//! A running Raft node: [`Server`] ticks a [`Node`] on a clock, moves its
//! messages through a [`Transport`], and hands what commits to the
//! application's [`StateMachine`], which it also snapshots to keep the log
//! short.
//!
//! One thread does all of it, in a loop: wait for a message for the rest of
//! the tick, step the node with it and send the replies; when the tick is
//! due, tick the node, send its messages, restore a snapshot it hands over,
//! apply the entries that committed, release the reads that were confirmed,
//! and compact when enough entries have piled up. Committed entries reach the
//! application on ticks, so apply lags a commit by at most one tick.
//!
//! A storage error stops the server (the Raft state on disk can no longer be
//! trusted to match memory); [`Server::failure`] says why, and every call
//! then fails with [`Error::Failed`], retaining the original typed cause. A message that is merely bad, such as
//! one a peer should not have sent, is dropped.
//!
//! Addresses are static: [`Server::set_peer`] says where each node lives,
//! including nodes not in the cluster yet, which has to be done before the
//! leader adds one and on the node that is added (it must reach the leader).

use crate::error::{find_io_error, Error as RaftError, WorkerPanic};
use crate::log::{EntryKind, LogEntry};
use crate::net::{NetOptions, Transport};
use crate::node::{Node, NodeState};
use crate::storage::Snapshot;
use crate::{Index, NodeId};
use parking_lot::{Condvar, Mutex};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Errors at the running-server boundary. Application errors remain concrete.
#[derive(Debug, thiserror::Error)]
pub enum Error<E: std::error::Error + Send + Sync + 'static> {
    #[error("{0}")]
    Raft(#[from] RaftError),
    #[error("state machine: {0}")]
    App(#[source] E),
    #[error("server I/O: {0}")]
    Io(#[from] io::Error),
    #[error("transport: {0}")]
    Transport(#[source] Arc<crate::net::Error>),
    #[error("{0}")]
    WorkerPanic(#[source] WorkerPanic),
    #[error("the server failed: {0}")]
    Failed(#[source] Arc<Self>),
}

impl<E: std::error::Error + Send + Sync + 'static> Error<E> {
    /// The I/O cause, including causes nested inside application errors.
    pub fn io_error(&self) -> Option<&io::Error> {
        find_io_error(self)
    }
}

pub type Result<T, E> = std::result::Result<T, Error<E>>;

/// The replicated state machine of an application.
///
/// The methods may fail, but only for reasons that are local to this node,
/// such as a full disk: an entry that is bad in itself must be rejected the
/// same way on every node, which is the state machine's business. An `Err`
/// stops the server (see [`Server::failure`]), as this node's state can no
/// longer follow the log.
pub trait StateMachine: Send + 'static {
    type Error: std::error::Error + Send + Sync + 'static;
    /// Applies a committed entry that carries application data. Entries
    /// arrive in index order, once per run of the process: after a restart
    /// they are replayed from the snapshot, so a state machine that keeps
    /// its state on disk must skip what it has (`entry.index` says).
    fn apply(&mut self, entry: &LogEntry) -> std::result::Result<(), Self::Error>;

    /// Replaces the state with the one in `snapshot`. Called before the
    /// entries after it, at the start of a run when there is a stored
    /// snapshot, and when the leader sends one.
    fn restore(&mut self, snapshot: &Snapshot) -> std::result::Result<(), Self::Error>;

    /// The state after every entry applied so far, serialized.
    fn snapshot(&mut self) -> std::result::Result<Vec<u8>, Self::Error>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerOptions {
    /// Real time per logical tick: election timeouts and heartbeats are
    /// counted in these.
    pub tick: Duration,
    /// Snapshot once this many entries have been applied since the last
    /// snapshot (0: never).
    pub snapshot_every: u64,
    pub net: NetOptions,
}

impl Default for ServerOptions {
    fn default() -> Self {
        ServerOptions {
            tick: Duration::from_millis(20),
            snapshot_every: 10_000,
            net: NetOptions::default(),
        }
    }
}

/// What the loop publishes for the callers that wait.
struct State<E: std::error::Error + Send + Sync + 'static> {
    /// The index up to which the state machine has the entries.
    applied: Index,
    /// Ids of the reads somebody waits for, and the outcomes that arrived.
    waiting: BTreeSet<u64>,
    reads: BTreeMap<u64, Option<Index>>,
    /// Why the server stopped, if it stopped by itself.
    failure: Option<Arc<Error<E>>>,
    stopped: bool,
}

impl<E: std::error::Error + Send + Sync + 'static> Default for State<E> {
    fn default() -> Self {
        Self {
            applied: 0,
            waiting: BTreeSet::new(),
            reads: BTreeMap::new(),
            failure: None,
            stopped: false,
        }
    }
}

impl<E: std::error::Error + Send + Sync + 'static> State<E> {
    fn running(&self) -> Result<(), E> {
        if let Some(error) = &self.failure {
            Err(Error::Failed(error.clone()))
        } else if self.stopped {
            Err(RaftError::Stopped.into())
        } else {
            Ok(())
        }
    }
}

struct Inner<E: std::error::Error + Send + Sync + 'static> {
    node: Node,
    transport: Transport,
    app: Mutex<Box<dyn StateMachine<Error = E>>>,
    state: Mutex<State<E>>,
    changed: Condvar,
    stop: AtomicBool,
    opts: ServerOptions,
}

pub struct Server<E: std::error::Error + Send + Sync + 'static> {
    inner: Arc<Inner<E>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl<E: std::error::Error + Send + Sync + 'static> Server<E> {
    /// Starts the loop. `transport` is shared with nobody else. The
    /// application keeps its own handle on its state, if it reads it.
    pub fn start(
        node: Node,
        transport: Transport,
        app: impl StateMachine<Error = E>,
        opts: ServerOptions,
    ) -> Result<Self, E> {
        let inner = Arc::new(Inner {
            node,
            transport,
            app: Mutex::new(Box::new(app)),
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            stop: AtomicBool::new(false),
            opts,
        });
        let thread = {
            let worker_inner = inner.clone();
            thread::Builder::new().name("raft-server".into()).spawn(move || {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(|| worker_inner.run())) {
                    worker_inner.fail(Error::WorkerPanic(WorkerPanic::from_payload(&*payload)));
                }
            })?
        };
        Ok(Server {
            inner,
            thread: Mutex::new(Some(thread)),
        })
    }

    /// The Raft node: its role, leader, voters, and the membership calls
    /// (`add_learner`, `add_voter`, ...).
    ///
    /// Direct node calls bypass this server's failure recorder. On a storage
    /// error, the caller must stop the server and retain the returned error.
    pub fn node(&self) -> &Node {
        &self.inner.node
    }

    /// Where messages for node `id` go; see the module docs.
    pub fn set_peer(&self, id: NodeId, addr: SocketAddr) -> Result<(), E> {
        self.running()?;
        self.inner.transport.set_peer(id, addr)?;
        Ok(())
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.inner.transport.local_addr()
    }

    pub fn transport(&self) -> &Transport {
        &self.inner.transport
    }

    /// Appends `data` to the log (leader only) and returns its index; once
    /// [`Server::wait_applied`] says it is applied, a majority has it.
    pub fn propose(&self, data: Vec<u8>) -> Result<Index, E> {
        self.running()?;
        match self.inner.node.propose(data) {
            Err(error @ RaftError::Storage(_)) => Err(Error::Failed(self.inner.fail(error.into()))),
            result => result.map_err(Error::Raft),
        }
    }

    /// Waits until the state machine has every entry up to `index`.
    pub fn wait_applied(&self, index: Index, timeout: Duration) -> Result<(), E> {
        let deadline = Instant::now() + timeout;
        let mut st = self.inner.state.lock();
        loop {
            st.running()?;
            if st.applied >= index {
                return Ok(());
            }
            if self.inner.changed.wait_until(&mut st, deadline).timed_out() {
                st.running()?;
                return Err(RaftError::Timeout.into());
            }
        }
    }

    /// A linearizable read barrier ([`Node::read_index`]): leader only.
    /// When it returns, the state machine reflects everything committed
    /// before the call, so reading its state then is linearizable.
    pub fn read_barrier(&self, timeout: Duration) -> Result<(), E> {
        let deadline = Instant::now() + timeout;
        let mut st = self.inner.state.lock();
        st.running()?;
        let id = self.inner.node.read_index()?;
        st.waiting.insert(id);
        loop {
            st.running()?;
            match st.reads.remove(&id) {
                Some(Some(_)) => return Ok(()),
                Some(None) => return Err(RaftError::NotLeader(self.inner.node.leader()).into()),
                None => {}
            }
            if self.inner.changed.wait_until(&mut st, deadline).timed_out() {
                st.waiting.remove(&id);
                st.running()?;
                return Err(RaftError::Timeout.into());
            }
        }
    }

    /// Hands leadership to the voter `target` ([`Node::transfer_leadership`])
    /// and waits until this node hears from it as the leader. Leader only. It
    /// fails with [`RaftError::Transfer`] if the request is refused or the target
    /// did not take over within an election timeout (this node leads again),
    /// and with [`RaftError::Timeout`] if `timeout` passes first.
    pub fn transfer_leadership(&self, target: NodeId, timeout: Duration) -> Result<(), E> {
        let deadline = Instant::now() + timeout;
        let node = &self.inner.node;
        let mut st = self.inner.state.lock();
        st.running()?;
        node.transfer_leadership(target)?;
        loop {
            st.running()?;
            if node.leader() == Some(target) {
                return Ok(());
            }
            if (node.role() == NodeState::Leader) & node.transferring().is_none() {
                return Err(RaftError::Transfer("the target did not take over in time").into());
            }
            if self.inner.changed.wait_until(&mut st, deadline).timed_out() {
                st.running()?;
                return Err(RaftError::Timeout.into());
            }
        }
    }

    /// Why the server stopped by itself, if it did.
    pub fn failure(&self) -> Option<Arc<Error<E>>> {
        self.inner.state.lock().failure.clone()
    }

    /// Stops the loop and the transport. Idempotent; also done on drop.
    pub fn shutdown(&self) -> Result<(), E> {
        // Serialize concurrent shutdowns until all workers have been joined.
        let mut thread = self.thread.lock();
        self.inner.stop.store(true, Ordering::SeqCst);
        self.inner.state.lock().stopped = true;
        self.inner.changed.notify_all();
        if let Some(t) = thread.take() {
            if let Err(payload) = t.join() {
                self.inner
                    .fail(Error::WorkerPanic(WorkerPanic::from_payload(&*payload)));
            }
        }
        if let Err(error) = self.inner.transport.shutdown() {
            self.inner.fail(Error::Transport(error));
        }
        match self.failure() {
            Some(error) => Err(Error::Failed(error)),
            None => Ok(()),
        }
    }

    fn running(&self) -> Result<(), E> {
        self.inner.state.lock().running()
    }
}

impl<E: std::error::Error + Send + Sync + 'static> Drop for Server<E> {
    fn drop(&mut self) {
        // Drop cannot report failures; explicit shutdown returns them.
        let _ = self.shutdown();
    }
}

impl<E: std::error::Error + Send + Sync + 'static> Inner<E> {
    fn run(&self) {
        let mut next_tick = Instant::now() + self.opts.tick;
        while !self.stop.load(Ordering::SeqCst) {
            if let Some(error) = self.transport.failure() {
                self.fail(Error::Transport(error));
                return;
            }
            let wait = next_tick.saturating_duration_since(Instant::now());
            if let Some(msg) = self.transport.recv_timeout(wait) {
                if let Err(e) = self.step(msg) {
                    self.fail(e);
                    return;
                }
            }
            if Instant::now() >= next_tick {
                next_tick = Instant::now() + self.opts.tick;
                if let Err(e) = self.tick() {
                    self.fail(e);
                    return;
                }
            }
        }
    }

    /// Steps the node with a message from a peer. A storage error is the
    /// server's end; any other error is the message's fault.
    fn step(&self, msg: crate::Message) -> Result<(), E> {
        match self.node.step(msg) {
            Ok(replies) => replies.iter().for_each(|m| {
                self.transport.send(m);
            }),
            Err(e @ RaftError::Storage(_)) => return Err(e.into()),
            Err(_) => {}
        }
        Ok(())
    }

    fn tick(&self) -> Result<(), E> {
        let out = self.node.tick()?;
        for m in &out.messages {
            self.transport.send(m);
        }
        let mut app = self.app.lock();
        let mut applied = None;
        if let Some(snapshot) = &out.snapshot {
            app.restore(snapshot).map_err(Error::App)?;
            applied = Some(snapshot.index);
        }
        for e in &out.committed {
            if (e.kind == EntryKind::Normal) & !e.data.is_empty() {
                app.apply(e).map_err(Error::App)?;
            }
            applied = Some(e.index);
        }
        let applied_now = {
            let mut st = self.state.lock();
            st.applied = applied.unwrap_or(st.applied);
            // Only the reads somebody still waits for are kept.
            let State { waiting, reads, .. } = &mut *st;
            reads.extend(
                (out.reads.iter())
                    .filter(|r| waiting.remove(&r.id))
                    .map(|r| (r.id, r.index)),
            );
            st.applied
        };
        self.changed.notify_all();
        let since = applied_now.saturating_sub(self.node.snapshot_index());
        if (self.opts.snapshot_every > 0) & (since >= self.opts.snapshot_every) {
            let data = app.snapshot().map_err(Error::App)?;
            self.node.compact(applied_now, data)?;
        }
        Ok(())
    }

    /// The loop ends with `e`; waiters are told.
    fn fail(&self, e: Error<E>) -> Arc<Error<E>> {
        let mut st = self.state.lock();
        let failure = st.failure.get_or_insert_with(|| Arc::new(e)).clone();
        st.stopped = true;
        self.stop.store(true, Ordering::SeqCst);
        self.changed.notify_all();
        failure
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Config;
    use crate::storage::{DurableState, MemoryStorage, Storage};
    use crate::{Message, NodeState};
    use std::sync::atomic::AtomicU64;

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
        // A barrier nobody can confirm times out, and leaves nothing behind.
        let alone = cluster(3, 0, 0);
        let l = find_leader(&alone, &[]);
        let index = l.propose(number(1)).unwrap();
        l.wait_applied(index, LONG).unwrap();
        for s in alone.iter().filter(|s| s.node().id() != l.node().id()) {
            s.shutdown().unwrap();
        }
        assert!(matches!(
            l.read_barrier(Duration::from_millis(40)),
            Err(Error::Raft(RaftError::Timeout))
        ));
        assert!(l.inner.state.lock().waiting.is_empty());
        thread::scope(|scope| {
            // Leadership is lost before the barrier is confirmed: the loop
            // reports the read as failed.
            let waiter = scope.spawn(|| l.read_barrier(LONG));
            let id = wait_until("the barrier to wait", || l.inner.state.lock().waiting.first().copied());
            {
                let mut st = l.inner.state.lock();
                st.waiting.remove(&id);
                st.reads.insert(id, None);
            }
            l.inner.changed.notify_all();
            assert!(
                matches!(waiter.join().unwrap(), Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == l.node().id())
            );

            let waiter = scope.spawn(|| l.read_barrier(LONG));
            wait_until("the barrier to wait", || {
                (!l.inner.state.lock().waiting.is_empty()).then_some(())
            });
            l.shutdown().unwrap();
            assert!(matches!(waiter.join().unwrap(), Err(Error::Raft(RaftError::Stopped))));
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
        assert!(
            matches!(old.propose(number(1)), Err(Error::Raft(RaftError::NotLeader(Some(hint)))) if hint == target_id)
        );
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
        wait_until("promotion", || leader.node().add_voter(4).ok());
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
        fn through<T>(&self, f: impl FnOnce(&MemoryStorage) -> crate::Result<T>) -> crate::Result<T> {
            let left = self.allowed.load(Ordering::SeqCst);
            if left == 0 {
                return Err(std::io::Error::other("disk gone").into());
            }
            self.allowed.store(left - 1, Ordering::SeqCst);
            f(&self.inner)
        }
    }

    impl Storage for Breaks {
        fn load(&self) -> crate::Result<DurableState> {
            self.inner.load()
        }
        fn save_vote(&self, term: u64, voted_for: Option<NodeId>) -> crate::Result<()> {
            self.through(|s| s.save_vote(term, voted_for))
        }
        fn append_entries(&self, entries: &[LogEntry]) -> crate::Result<()> {
            self.through(|s| s.append_entries(entries))
        }
        fn mark_repaired(&self) -> crate::Result<()> {
            self.through(|s| s.mark_repaired())
        }
        fn install_snapshot(&self, snapshot: Arc<Snapshot>) -> crate::Result<()> {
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
        let s = start(Config::single(1), Breaks::new(0), 0);
        assert_eq!(stopped_by(&s).io_error().unwrap().kind(), io::ErrorKind::Other);
        assert!(matches!(s.propose(number(1)), Err(Error::Failed(_))));
        assert!(matches!(
            s.wait_applied(1, Duration::from_millis(10)),
            Err(Error::Failed(_))
        ));
        // Taking a snapshot, in a tick: the vote, the leader's empty entry
        // and one proposal are written, the snapshot is the fourth write.
        let s = start(Config::single(1), Breaks::new(3), 2);
        wait_until("leadership", || (s.node().role() == NodeState::Leader).then_some(()));
        s.propose(number(1)).unwrap();
        assert_eq!(stopped_by(&s).io_error().unwrap().kind(), io::ErrorKind::Other);
        assert_eq!(s.node().snapshot_index(), 0);
        // Handling a message, as a follower that never campaigns on its own:
        // a peer asks for a vote in a later term and it cannot be saved.
        let patient = Config {
            election_timeout_min: 1_000_000,
            election_timeout_max: 1_000_000,
            ..Config::cluster(1, vec![1, 2])
        };
        let s = start(patient, Breaks::new(0), 0);
        let peer = transport();
        peer.set_peer(1, s.local_addr()).unwrap();
        wait_until("the server to fail", || {
            peer.send(&Message::request_vote(2, 1, 9, 0, 0));
            s.failure()
        });
        assert_eq!(s.node().term(), 0, "memory kept the old term");
    }

    #[test]
    fn a_state_machine_that_fails_stops_the_server() {
        let run = |fails: Fails, snapshot_every: u64, preload: &dyn Fn(&Node)| {
            let node = Node::new(Config::single(1), MemoryStorage::new()).unwrap();
            preload(&node);
            let s = Server::start(node, transport(), fails, opts(snapshot_every)).unwrap();
            wait_until("leadership", || (s.node().role() == NodeState::Leader).then_some(()));

            let _ = s.propose(number(1));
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
        let node = Node::new(Config::single(1), storage).unwrap();
        let s = Server::start(node, transport(), restore, opts(0)).unwrap();
        assert!(matches!(&*stopped_by(&s), Error::App(AppFailure::Restore)));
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
            msg_type: crate::MsgType::InstallSnapshot,
            ..Message::request_vote(2, 1, 1, 0, 0)
        };
        for _ in 0..5 {
            assert!(peer.send(&bad));
        }

        let append = Message::append_entries(2, 1, 1, 0, 0, vec![LogEntry::new(1, 1, number(7))], 1);
        wait_until("the entry to be applied", || {
            peer.send(&append);
            s.wait_applied(1, Duration::from_millis(20)).ok()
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

        wait_until("the port to close", || {
            std::net::TcpStream::connect(addr).is_err().then_some(())
        });
        let o = ServerOptions::default();
        assert!(o.tick > Duration::ZERO && o.snapshot_every > 0);
    }
}
