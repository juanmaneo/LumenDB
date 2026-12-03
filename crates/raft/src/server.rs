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
use crate::net::{NetOptions, SendError, Transport};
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
    #[error("send message: {0}")]
    Send(#[from] SendError),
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
            if Instant::now() >= deadline {
                return Err(RaftError::Timeout.into());
            }
            self.inner.changed.wait_until(&mut st, deadline);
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
            if Instant::now() >= deadline {
                st.waiting.remove(&id);
                return Err(RaftError::Timeout.into());
            }
            self.inner.changed.wait_until(&mut st, deadline);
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
            if Instant::now() >= deadline {
                return Err(RaftError::Timeout.into());
            }
            self.inner.changed.wait_until(&mut st, deadline);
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
            match self.transport.recv_timeout(wait) {
                Ok(Some(msg)) => {
                    if let Err(e) = self.step(msg) {
                        self.fail(e);
                        return;
                    }
                }
                Ok(None) => {}
                // Server::shutdown joins this thread before it stops the transport, so
                // a stopped transport here was failed or stopped by the caller. Either
                // way the server cannot carry messages any more.
                Err(stopped) => {
                    let error = match stopped.failure() {
                        Some(failure) => Error::Transport(failure),
                        None => RaftError::Stopped.into(),
                    };
                    self.fail(error);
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
            Ok(replies) => {
                for message in &replies {
                    self.send(message)?;
                }
            }
            Err(e @ RaftError::Storage(_)) => return Err(e.into()),
            Err(_) => {}
        }
        Ok(())
    }

    fn send(&self, message: &crate::Message) -> Result<(), E> {
        match self.transport.send(message) {
            // Raft retries after ordinary packet loss, including peers not yet
            // registered during membership changes and bounded queue pressure.
            Ok(()) | Err(SendError::UnknownPeer { .. } | SendError::QueueFull { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    fn tick(&self) -> Result<(), E> {
        let out = self.node.tick()?;
        for message in &out.messages {
            self.send(message)?;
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
    use super::{Error, Inner, Server, ServerOptions, State, StateMachine};
    use crate::error::WorkerPanic;
    use crate::net::{NetOptions, SendError, Transport};
    use crate::node::{Config, Node};
    use crate::storage::{MemoryStorage, Snapshot, Storage};
    use crate::LogEntry;
    use parking_lot::{Condvar, Mutex};
    use std::io;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use std::thread;

    struct Idle;

    impl StateMachine for Idle {
        type Error = io::Error;
        fn apply(&mut self, _: &LogEntry) -> Result<(), io::Error> {
            Ok(())
        }
        fn restore(&mut self, _: &Snapshot) -> Result<(), io::Error> {
            Ok(())
        }
        fn snapshot(&mut self) -> Result<Vec<u8>, io::Error> {
            Ok(Vec::new())
        }
    }

    fn inner(node: Node, opts: ServerOptions) -> Arc<Inner<io::Error>> {
        let transport = Transport::bind("127.0.0.1:0".parse().expect("address parses"), NetOptions::default())
            .expect("transport binds");
        Arc::new(Inner {
            node,
            transport,
            app: Mutex::new(Box::new(Idle)),
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            stop: AtomicBool::new(false),
            opts,
        })
    }

    #[test]
    fn tick_compacts_after_restoring_and_applying() {
        let storage = MemoryStorage::new();
        storage
            .install_snapshot(Arc::new(Snapshot {
                index: 1,
                ..Snapshot::default()
            }))
            .expect("the initial snapshot persists");
        let cfg = Config {
            election_timeout_min: 1,
            election_timeout_max: 1,
            ..Config::single(1)
        };
        let node = Node::new(cfg, storage).expect("node starts with a snapshot");
        let opts = ServerOptions {
            snapshot_every: 1,
            ..ServerOptions::default()
        };
        let server_inner = inner(node, opts);
        server_inner
            .tick()
            .expect("the first tick restores the snapshot and elects a leader");
        let index = server_inner
            .node
            .propose(vec![1])
            .expect("the leader accepts application data");
        server_inner
            .tick()
            .expect("the next tick applies and compacts the entry");
        assert_eq!(
            server_inner.node.snapshot_index(),
            index,
            "compaction must include the applied entry"
        );
    }

    #[test]
    fn shutdown_records_a_panicked_server_thread() {
        let server = Server {
            inner: inner(
                Node::new(Config::single(1), MemoryStorage::new()).expect("node starts"),
                ServerOptions::default(),
            ),
            thread: Mutex::new(Some(thread::spawn(|| {
                // Not a literal, so that the panic below happens at run time.
                fn deliberate() -> Result<(), &'static str> {
                    Err("deliberate")
                }
                deliberate().expect("deliberate server panic");
            }))),
        };
        let error = server.shutdown().expect_err("the panic is a failure");
        assert!(
            matches!(error, Error::Failed(cause) if matches!(&*cause, Error::WorkerPanic(WorkerPanic { .. }))),
            "shutdown must report the recorded worker panic"
        );
    }

    #[test]
    fn tick_propagates_a_failed_send() {
        let mut cfg = Config::cluster(1, vec![1, 2]);
        cfg.election_timeout_min = 1;
        cfg.election_timeout_max = 1;
        let node = Node::new(cfg, MemoryStorage::new()).expect("node starts");
        let server_inner = inner(node, ServerOptions::default());
        server_inner.transport.shutdown().expect("transport stops");
        let error = server_inner.tick().expect_err("the pre-vote cannot be sent");
        assert!(matches!(error, Error::Send(SendError::Stopped { .. })));
    }

    #[test]
    fn idle_state_machine_accepts_everything() {
        let mut app = Idle;
        app.apply(&LogEntry::new(1, 1, Vec::new())).expect("apply succeeds");
        app.restore(&Snapshot::default()).expect("restore succeeds");
        assert!(app.snapshot().expect("snapshot succeeds").is_empty());
    }
}
