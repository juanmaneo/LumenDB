//! A TCP transport for [`Message`]s, on `std::net` only.
//!
//! Raft needs no reliable delivery: it already copes with lost, duplicated
//! and reordered messages, which is what the simulator throws at it. So the
//! transport is deliberately lossy, and never blocks the node:
//!
//! - [`Transport::send`] encodes the message ([`crate::wire`]) and queues it
//!   for the peer's writer thread. A full queue, an unknown peer, a peer that
//!   is down and a failed write all just drop it.
//! - One writer thread per peer owns an outgoing connection, opened on the
//!   first message and again after a failure. After a failed connect it drops
//!   what arrives for [`NetOptions::retry_after`] instead of retrying each
//!   one.
//! - A listener thread accepts connections, one reader thread each. A reader
//!   decodes frames into the inbox, [`Transport::recv_timeout`], and drops
//!   the connection on a bad checksum, an oversized frame or garbage; the
//!   sender simply reconnects.
//!
//! Every drop is counted ([`Transport::stats`]).
//!
//! **Authentication.** With [`NetOptions::secret`] set, every connection
//! first proves that both ends know the secret, and everything on it is
//! checked (see [`crate::auth`]): a stranger can neither join nor inject a
//! message, and a message cannot be altered or replayed on the way. Without
//! it, a message says who it is from, and the transport believes it. Either
//! way there is **no encryption**: run it on a trusted network, or wrap it (a
//! VPN, or stunnel). Every node of a cluster must have the same setting. With
//! a secret, any node that holds it can pose as any other.

use crate::auth::{AuthStream, Secret};
use crate::error::{find_io_error, WorkerPanic};
use crate::message::Message;
use crate::wire::{decode, encode, read_frame, MAX_FRAME};
use crate::NodeId;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Clone, Default)]
struct SocketFaults {
    #[cfg(test)]
    next: Arc<Mutex<BTreeMap<&'static str, io::Error>>>,
}

impl SocketFaults {
    // Not generic: a generic body would get one copy per instantiation, and each copy
    // would count the injected-failure branch as missed unless that exact type faults.
    //
    // Both fault sources fold into one `Option` instead of each having its own early
    // return: the unit-test build never sets the coverage environment variable, so a
    // separate coverage branch would always count as missed there.
    fn check(&self, _operation: &'static str) -> io::Result<()> {
        let fault = None;
        #[cfg(test)]
        let fault = fault.or_else(|| self.next.lock().remove(_operation));
        #[cfg(coverage)]
        let fault = fault.or_else(|| coverage_fault(_operation));
        fault.map_or(Ok(()), Err)
    }

    fn run<T>(&self, operation: &'static str, action: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        self.check(operation).and_then(|()| action())
    }

    #[cfg(test)]
    fn fail_next(&self, operation: &'static str, kind: io::ErrorKind) {
        self.next
            .lock()
            .insert(operation, io::Error::new(kind, "injected socket failure"));
    }
}

#[cfg(coverage)]
/// `LUMEN_RAFT_NET_COVERAGE_FAULT` names an operation, optionally followed by `:not-connected`
/// to inject `NotConnected` instead of a generic failure.
fn coverage_fault(operation: &'static str) -> Option<io::Error> {
    static CLAIMED: AtomicBool = AtomicBool::new(false);
    let requested = std::env::var("LUMEN_RAFT_NET_COVERAGE_FAULT").unwrap_or_default();
    injected_fault(&requested, operation, &CLAIMED)
}

// Split out of `coverage_fault` so that unit tests run this logic too: the environment is
// process-wide, and the unit-test binary never sets it.
#[cfg(any(coverage, test))]
fn injected_fault(requested: &str, operation: &'static str, claimed: &AtomicBool) -> Option<io::Error> {
    let (name, kind) = requested.split_once(':').unwrap_or((requested, ""));
    if name != operation {
        return None;
    }
    if claimed.swap(true, Ordering::SeqCst) {
        return None;
    }
    Some(match (operation, kind) {
        ("inbound.accept", _) => io::Error::from(io::ErrorKind::Interrupted),
        (_, "not-connected") => io::Error::from(io::ErrorKind::NotConnected),
        _ => io::Error::other("coverage-injected socket failure"),
    })
}

fn close_inbound(faults: &SocketFaults, conn: &TcpStream) -> io::Result<()> {
    #[cfg(coverage)]
    let injected = coverage_fault("inbound.shutdown");
    #[cfg(not(coverage))]
    let injected = None;
    close_inbound_with_error(faults, conn, injected)
}

fn close_inbound_with_error(faults: &SocketFaults, conn: &TcpStream, injected: Option<io::Error>) -> io::Result<()> {
    if let Some(error) = injected {
        // A socket reporting NotConnected is already closed, so the real call still runs.
        if error.kind() == io::ErrorKind::NotConnected {
            let _ = conn.shutdown(Shutdown::Both);
        }
        return Err(error);
    }
    faults.run("inbound.shutdown", || conn.shutdown(Shutdown::Both))
}

fn bind_listener(addr: SocketAddr, faults: &SocketFaults) -> io::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(addr)?;
    faults.run("listener.set_nonblocking", || listener.set_nonblocking(true))?;
    let local = faults.run("listener.local_addr", || listener.local_addr())?;
    Ok((listener, local))
}

fn configure_inbound_stream(stream: &TcpStream, faults: &SocketFaults) -> io::Result<TcpStream> {
    faults.run("inbound.set_nonblocking", || stream.set_nonblocking(false))?;
    faults.run("inbound.set_nodelay", || stream.set_nodelay(true))?;
    faults.run("inbound.try_clone", || stream.try_clone())
}

fn configure_outbound_stream(
    stream: TcpStream,
    opts: &NetOptions,
    counters: &Counters,
    faults: &SocketFaults,
) -> io::Result<AuthStream> {
    faults.run("outbound.set_nodelay", || stream.set_nodelay(true))?;
    faults.run("outbound.set_write_timeout", || {
        stream.set_write_timeout(Some(opts.write_timeout))
    })?;
    let Some(secret) = &opts.secret else {
        return Ok(AuthStream::plain(stream));
    };
    faults.run("outbound.set_read_timeout", || {
        stream.set_read_timeout(Some(opts.handshake_timeout))
    })?;
    AuthStream::connect(stream, secret, PURPOSE).inspect_err(|_| Counters::bump(&counters.auth_failed))
}

/// What the handshake of a connection between nodes is for: see
/// [`crate::auth`].
const PURPOSE: &str = "raft";

/// Queue, connection, and authentication limits for a TCP transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NetOptions {
    /// The largest frame a reader accepts. It must cover the largest message:
    /// a batch of entries, and a chunk of a snapshot (`Config::snapshot_chunk`),
    /// or the whole snapshot where chunking is off.
    pub max_frame: usize,
    /// Messages queued for one peer before new ones are dropped.
    pub outbox: usize,
    /// Maximum time spent establishing a TCP connection.
    pub connect_timeout: Duration,
    /// A write that stalls this long fails the connection.
    pub write_timeout: Duration,
    /// After a failed connect, messages for that peer are dropped this long.
    pub retry_after: Duration,
    /// The secret every node shares, if connections are to be authenticated:
    /// a node without it cannot be heard, and does not hear.
    pub secret: Option<Secret>,
    /// The longest a handshake may take (with a secret only). A peer that
    /// is silent for this long, or has the wrong secret or none, costs the
    /// connection, and the messages for it are dropped like those for a
    /// peer that is down.
    pub handshake_timeout: Duration,
}

impl Default for NetOptions {
    fn default() -> Self {
        NetOptions {
            max_frame: MAX_FRAME,
            outbox: 1024,
            connect_timeout: Duration::from_millis(500),
            write_timeout: Duration::from_secs(5),
            retry_after: Duration::from_millis(100),
            secret: None,
            handshake_timeout: Duration::from_secs(2),
        }
    }
}

/// What the transport did, since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetStats {
    /// Messages handed to a peer's connection.
    pub sent: u64,
    /// Messages decoded and put in the inbox.
    pub received: u64,
    /// Dropped before enqueueing: unknown peer, full queue, or stopped transport.
    pub dropped_unqueued: u64,
    /// Dropped because the peer could not be reached.
    pub dropped_unreachable: u64,
    /// Failed TCP connects to a peer. The peer is retried after a delay.
    pub connect_errors: u64,
    /// Failed writes: the message is lost, the connection is closed.
    pub write_errors: u64,
    /// Inbound connections closed for sending bad frames (or, with a secret,
    /// records that fail their check).
    pub bad_frames: u64,
    /// Connections, inbound or outbound, whose handshake failed: the peer
    /// has another secret, none, or did not answer in time.
    pub auth_failed: u64,
}

#[derive(Default)]
struct Counters {
    sent: AtomicU64,
    received: AtomicU64,
    dropped_unqueued: AtomicU64,
    dropped_unreachable: AtomicU64,
    connect_errors: AtomicU64,
    write_errors: AtomicU64,
    bad_frames: AtomicU64,
    auth_failed: AtomicU64,
}

impl Counters {
    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Fatal transport infrastructure failures. Ordinary failed deliveries are
/// still counted drops; they are not fatal to Raft.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{operation}: {source}")]
    Io {
        operation: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("{0}")]
    WorkerPanic(#[source] WorkerPanic),
}

impl Error {
    pub fn io_error(&self) -> Option<&io::Error> {
        find_io_error(self)
    }
}

/// A message rejected before entering a peer's delivery queue.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SendError {
    /// No address is registered for the destination.
    #[error("unknown peer {peer}")]
    UnknownPeer { peer: NodeId },
    /// The destination's bounded queue cannot accept another message yet.
    #[error("outbox for peer {peer} is full")]
    QueueFull { peer: NodeId },
    /// The transport or its writer stopped. An infrastructure failure, if
    /// present, is retained as the source.
    #[error("transport stopped")]
    Stopped {
        #[source]
        source: Option<Arc<Error>>,
    },
}

/// The transport no longer delivers messages. `source` is the failure that
/// stopped it, if one did.
#[derive(Debug, thiserror::Error)]
#[error("transport stopped")]
pub struct Stopped {
    #[source]
    source: Option<Arc<Error>>,
}

impl Stopped {
    /// The failure that stopped the transport, if one did.
    pub fn failure(&self) -> Option<Arc<Error>> {
        self.source.clone()
    }
}

struct Shared {
    stop: AtomicBool,
    counters: Counters,
    /// Inbound connections by id, so that shutdown can unblock their readers.
    inbound: Mutex<BTreeMap<u64, TcpStream>>,
    next_inbound: AtomicU64,
    readers: Mutex<Vec<JoinHandle<()>>>,
    failure: Mutex<Option<Arc<Error>>>,
    faults: SocketFaults,
}

impl Shared {
    fn fail(&self, error: Error) {
        self.failure.lock().get_or_insert_with(|| Arc::new(error));
        self.stop.store(true, Ordering::SeqCst);
    }

    fn join(&self, thread: JoinHandle<()>) {
        self.settle(thread.join());
    }

    // Not generic, so every worker type shares this one copy of the panic branch.
    fn settle(&self, outcome: thread::Result<()>) {
        if let Err(payload) = outcome {
            self.fail(Error::WorkerPanic(WorkerPanic::from_payload(&*payload)));
        }
    }
}

fn spawn_worker(shared: Arc<Shared>, task: impl FnOnce() + Send + 'static) -> io::Result<JoinHandle<()>> {
    let faults = shared.faults.clone();
    faults.run("worker.spawn", move || {
        thread::Builder::new().name("raft-transport".into()).spawn(move || {
            shared.settle(catch_unwind(AssertUnwindSafe(task)));
        })
    })
}

struct Peer {
    addr: SocketAddr,
    queue: SyncSender<Vec<u8>>,
}

/// A lossy TCP message transport owning and joining all of its workers.
pub struct Transport {
    local: SocketAddr,
    opts: NetOptions,
    shared: Arc<Shared>,
    inbox: Mutex<Receiver<Message>>,
    peers: Mutex<BTreeMap<NodeId, Peer>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Transport {
    /// Listens on `addr` (use port 0 to let the system pick one, see
    /// [`Transport::local_addr`]).
    pub fn bind(addr: SocketAddr, opts: NetOptions) -> io::Result<Self> {
        Self::bind_with_faults(addr, opts, SocketFaults::default())
    }

    fn bind_with_faults(addr: SocketAddr, opts: NetOptions, faults: SocketFaults) -> io::Result<Self> {
        let (listener, local) = bind_listener(addr, &faults)?;
        let shared = Arc::new(Shared {
            stop: AtomicBool::new(false),
            counters: Counters::default(),
            inbound: Mutex::new(BTreeMap::new()),
            next_inbound: AtomicU64::new(0),
            readers: Mutex::new(Vec::new()),
            failure: Mutex::new(None),
            faults,
        });
        let (inbox_tx, inbox) = mpsc::channel();
        let acceptor = {
            let worker_shared = shared.clone();
            let worker_opts = opts.clone();
            // `inbox_tx` is dropped only when this closure ends, after the failure is
            // recorded: a receiver that sees the disconnect then also sees its cause.
            spawn_worker(worker_shared.clone(), move || {
                if let Err(source) = accept_loop(listener, &worker_shared, &inbox_tx, worker_opts) {
                    worker_shared.fail(Error::Io {
                        operation: "accept connection",
                        source,
                    });
                }
            })?
        };
        Ok(Transport {
            local,
            opts,
            shared,
            inbox: Mutex::new(inbox),
            peers: Mutex::new(BTreeMap::new()),
            threads: Mutex::new(vec![acceptor]),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Where messages for node `id` go. Setting it again moves the peer; the
    /// messages still queued for the old address are lost.
    pub fn set_peer(&self, id: NodeId, addr: SocketAddr) -> io::Result<()> {
        let mut threads = self.threads.lock();
        if self.shared.stop.load(Ordering::SeqCst) {
            return Err(io::Error::new(io::ErrorKind::NotConnected, "transport stopped"));
        }
        let (queue, rx) = mpsc::sync_channel(self.opts.outbox);
        let (shared, opts) = (self.shared.clone(), self.opts.clone());
        let writer = spawn_worker(shared.clone(), move || write_loop(addr, rx, shared, opts))?;
        threads.push(writer);
        // Publish the replacement only after its worker was successfully started.
        self.peers.lock().insert(id, Peer { addr, queue });
        Ok(())
    }

    /// Forgets node `id`: nothing is sent to it from now on.
    pub fn remove_peer(&self, id: NodeId) {
        self.peers.lock().remove(&id);
    }

    /// The peers and where they are.
    pub fn peers(&self) -> BTreeMap<NodeId, SocketAddr> {
        self.peers.lock().iter().map(|(&id, p)| (id, p.addr)).collect()
    }

    /// Queues `msg` for `msg.to`. Success is not a promise of delivery.
    ///
    /// # Errors
    /// Returns [`SendError::UnknownPeer`] for an unregistered destination,
    /// [`SendError::QueueFull`] for backpressure, or [`SendError::Stopped`]
    /// when the transport or writer has stopped. Every rejection increments
    /// [`NetStats::dropped_unqueued`].
    pub fn send(&self, msg: &Message) -> Result<(), SendError> {
        let peers = self.peers.lock();
        let queued = if self.shared.stop.load(Ordering::SeqCst) {
            Err(SendError::Stopped { source: self.failure() })
        } else if let Some(peer) = peers.get(&msg.to) {
            peer.queue.try_send(encode(msg)).map_err(|error| match error {
                TrySendError::Full(_) => SendError::QueueFull { peer: msg.to },
                TrySendError::Disconnected(_) => SendError::Stopped { source: self.failure() },
            })
        } else {
            Err(SendError::UnknownPeer { peer: msg.to })
        };
        if queued.is_err() {
            Counters::bump(&self.shared.counters.dropped_unqueued);
        }
        queued
    }

    /// The next message received, or `None` if `timeout` passes first.
    ///
    /// # Errors
    /// Returns [`Stopped`] once the transport has shut down or its acceptor failed.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Option<Message>, Stopped> {
        match self.inbox.lock().recv_timeout(timeout) {
            Ok(msg) => Ok(Some(msg)),
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Disconnected) => Err(Stopped { source: self.failure() }),
        }
    }

    pub fn stats(&self) -> NetStats {
        let c = &self.shared.counters;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        NetStats {
            sent: get(&c.sent),
            received: get(&c.received),
            dropped_unqueued: get(&c.dropped_unqueued),
            dropped_unreachable: get(&c.dropped_unreachable),
            connect_errors: get(&c.connect_errors),
            write_errors: get(&c.write_errors),
            bad_frames: get(&c.bad_frames),
            auth_failed: get(&c.auth_failed),
        }
    }

    /// The first fatal infrastructure failure, shared with shutdown callers.
    pub fn failure(&self) -> Option<Arc<Error>> {
        self.shared.failure.lock().clone()
    }

    /// Stops and joins all workers, including inbound readers. Idempotent;
    /// returns the first failure even on subsequent calls.
    pub fn shutdown(&self) -> Result<(), Arc<Error>> {
        let mut threads = self.threads.lock();
        self.shared.stop.store(true, Ordering::SeqCst);
        self.peers.lock().clear();
        // The acceptor first: after it, no connection is registered anymore.
        for t in threads.drain(..) {
            self.shared.join(t);
        }
        for conn in self.shared.inbound.lock().values() {
            if let Err(source) = close_inbound(&self.shared.faults, conn) {
                // An already disconnected peer needs no further closing.
                if source.kind() != io::ErrorKind::NotConnected {
                    self.shared.fail(Error::Io {
                        operation: "close inbound connection",
                        source,
                    });
                    let _ = conn.shutdown(Shutdown::Both);
                }
            }
        }
        for reader in self.shared.readers.lock().drain(..) {
            self.shared.join(reader);
        }
        self.shared.inbound.lock().clear();
        match self.failure() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        // Drop cannot return an error; callers needing it use shutdown.
        let _ = self.shutdown();
    }
}

/// Accepts connections until told to stop, a reader thread for each.
fn accept_loop(
    listener: TcpListener,
    shared: &Arc<Shared>,
    inbox: &mpsc::Sender<Message>,
    opts: NetOptions,
) -> io::Result<()> {
    while !shared.stop.load(Ordering::SeqCst) {
        // Reap completed readers so reconnects do not accumulate handles.
        {
            let mut readers = shared.readers.lock();
            let mut i = 0;
            while i < readers.len() {
                if readers[i].is_finished() {
                    shared.join(readers.swap_remove(i));
                } else {
                    i += 1;
                }
            }
        }
        let accepted = shared.faults.run("inbound.accept", || listener.accept());
        match accepted {
            Ok((stream, _)) => {
                // Not inheriting the listener's mode is not guaranteed.
                let inbound = configure_inbound_stream(&stream, &shared.faults)?;
                let id = shared.next_inbound.fetch_add(1, Ordering::Relaxed);
                shared.inbound.lock().insert(id, inbound);
                let reader_result = {
                    let worker_shared = shared.clone();
                    let worker_inbox = inbox.clone();
                    let worker_opts = opts.clone();
                    spawn_worker(worker_shared.clone(), move || {
                        serve_inbound(stream, &worker_inbox, &worker_opts, &worker_shared.counters);
                        worker_shared.inbound.lock().remove(&id);
                    })
                };
                match reader_result {
                    Ok(reader_thread) => shared.readers.lock().push(reader_thread),
                    Err(error) => {
                        shared.inbound.lock().remove(&id);
                        return Err(error);
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Authenticates an inbound connection if there is a secret, then reads it.
fn serve_inbound(stream: TcpStream, inbox: &mpsc::Sender<Message>, opts: &NetOptions, counters: &Counters) {
    let input = match &opts.secret {
        None => AuthStream::plain(stream),
        Some(secret) => match AuthStream::accept(stream, secret, PURPOSE, opts.handshake_timeout) {
            Ok(input) => input,
            Err(_) => return Counters::bump(&counters.auth_failed),
        },
    };
    read_loop(input, inbox, opts.max_frame, counters);
}

/// Decodes frames from `input` into `inbox` until the stream ends, a frame
/// is bad, or the inbox is gone.
fn read_loop(mut input: AuthStream, inbox: &mpsc::Sender<Message>, max: usize, counters: &Counters) {
    loop {
        let frame = match read_frame(&mut input, max) {
            Ok(Some(frame)) => frame,
            Ok(None) => return,
            Err(e) => {
                // A peer that closed or reset the connection is not a bad one.
                let damaged = e.kind() == io::ErrorKind::InvalidData;
                counters.bad_frames.fetch_add(u64::from(damaged), Ordering::Relaxed);
                return;
            }
        };
        let Ok(msg) = decode(&frame) else {
            Counters::bump(&counters.bad_frames);
            return;
        };
        // The receiver lives in `Transport`, whose `Drop` joins every reader before the
        // receiver is dropped, so this send cannot fail while a reader runs.
        let _ = inbox.send(msg);
        Counters::bump(&counters.received);
    }
}

/// Sends the frames queued for one peer over a connection it keeps open.
fn write_loop(addr: SocketAddr, queue: Receiver<Vec<u8>>, shared: Arc<Shared>, opts: NetOptions) {
    let mut conn: Option<AuthStream> = None;
    let mut retry_at = Instant::now();
    let counters = &shared.counters;
    for frame in queue {
        if shared.stop.load(Ordering::SeqCst) {
            return;
        }
        if conn.is_none() && Instant::now() >= retry_at {
            // Raft tolerates lost messages: a failed connect is not propagated out of
            // this worker. It is counted, the peer is retried after `retry_after`, and
            // the messages meanwhile are counted as unreachable.
            match connect(addr, &opts, counters, &shared.faults) {
                Ok(stream) => conn = Some(stream),
                Err(_) => {
                    Counters::bump(&counters.connect_errors);
                    retry_at = Instant::now() + opts.retry_after;
                }
            }
        }
        let Some(stream) = conn.as_mut() else {
            Counters::bump(&counters.dropped_unreachable);
            continue;
        };
        match stream.write_all(&frame) {
            Ok(()) => Counters::bump(&counters.sent),
            Err(_) => {
                Counters::bump(&counters.write_errors);
                conn = None;
            }
        }
    }
}

/// Opens a connection to `addr`; with a secret, one that has passed the
/// handshake.
fn connect(addr: SocketAddr, opts: &NetOptions, counters: &Counters, faults: &SocketFaults) -> io::Result<AuthStream> {
    let stream = faults.run("outbound.connect", || {
        TcpStream::connect_timeout(&addr, opts.connect_timeout)
    })?;
    configure_outbound_stream(stream, opts, counters, faults)
}

#[cfg(test)]
mod tests {
    use super::{
        bind_listener, close_inbound_with_error, connect, injected_fault, spawn_worker, Counters, Error, NetOptions,
        Peer, SendError, Shared, SocketFaults, Transport,
    };
    use crate::auth::AuthStream;
    use crate::message::Message;
    use crate::wire::encode;
    use flashkv::log::frame;
    use parking_lot::Mutex;
    use std::collections::BTreeMap;
    use std::io::{self, Read, Write};
    use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    fn new_shared() -> Arc<Shared> {
        Arc::new(Shared {
            stop: AtomicBool::new(false),
            counters: Counters::default(),
            inbound: Mutex::new(BTreeMap::new()),
            next_inbound: Default::default(),
            readers: Mutex::new(Vec::new()),
            failure: Mutex::new(None),
            faults: SocketFaults::default(),
        })
    }

    fn deliberate_panic() {
        std::hint::black_box(Err::<(), &str>("deliberate")).expect("deliberate worker panic");
    }

    /// One task type whether it panics or not: `spawn_worker` is generic over
    /// the task, and a path that only one task type takes is missed by the others.
    fn task(panics: bool) -> impl FnOnce() + Send + 'static {
        move || {
            if panics {
                deliberate_panic();
            }
        }
    }

    #[test]
    fn bind_listener_on_an_occupied_address_reports_addr_in_use() {
        let taken = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = taken.local_addr().expect("listener has an address");
        let error = bind_listener(address, &SocketFaults::default()).expect_err("the port is taken");
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    }

    #[test]
    fn injected_fault_is_claimed_once_by_the_named_operation() {
        let claimed = AtomicBool::new(false);
        assert!(injected_fault("", "inbound.accept", &claimed).is_none());
        assert!(injected_fault("listener.local_addr", "inbound.accept", &claimed).is_none());
        let accept = injected_fault("inbound.accept", "inbound.accept", &claimed);
        assert_eq!(accept.map(|e| e.kind()), Some(io::ErrorKind::Interrupted));
        assert!(injected_fault("inbound.accept", "inbound.accept", &claimed).is_none());

        let claimed = AtomicBool::new(false);
        let refused = injected_fault("inbound.shutdown:not-connected", "inbound.shutdown", &claimed);
        assert_eq!(refused.map(|e| e.kind()), Some(io::ErrorKind::NotConnected));
        let claimed = AtomicBool::new(false);
        let other = injected_fault("outbound.connect", "outbound.connect", &claimed);
        assert_eq!(other.map(|e| e.kind()), Some(io::ErrorKind::Other));
    }

    #[test]
    fn shared_failure_preserves_only_the_first_error_and_stops() {
        let shared = new_shared();
        shared.fail(Error::WorkerPanic(crate::error::WorkerPanic {
            message: String::from("first"),
        }));
        shared.fail(Error::WorkerPanic(crate::error::WorkerPanic {
            message: String::from("next"),
        }));
        assert!(shared.stop.load(Ordering::SeqCst), "a failure stops the transport");
        assert!(
            matches!(shared.failure.lock().as_deref(), Some(Error::WorkerPanic(panic)) if panic.message == "first"),
            "the first transport failure must remain authoritative"
        );
    }

    #[test]
    fn join_records_a_panicked_thread() {
        let shared = new_shared();
        shared.join(std::thread::spawn(task(false)));
        assert!(shared.failure.lock().is_none(), "a quiet thread is no failure");
        shared.join(std::thread::spawn(task(true)));
        assert!(
            matches!(shared.failure.lock().as_deref(), Some(Error::WorkerPanic(_))),
            "a panicked joined thread must be recorded as the failure"
        );
        assert!(
            shared.stop.load(Ordering::SeqCst),
            "the failure must stop the transport"
        );
    }

    #[test]
    fn spawn_worker_records_a_panicking_task() {
        let shared = new_shared();
        let quiet = spawn_worker(shared.clone(), task(false)).expect("worker spawns");
        quiet.join().expect("the worker ends quietly");
        assert!(shared.failure.lock().is_none(), "a quiet task is no failure");
        let worker = spawn_worker(shared.clone(), task(true)).expect("worker spawns");
        worker.join().expect("the worker catches its own panic");
        assert!(
            matches!(shared.failure.lock().as_deref(), Some(Error::WorkerPanic(_))),
            "a panicking task must be recorded as the failure"
        );
    }

    fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let sender =
            TcpStream::connect(listener.local_addr().expect("listener address is available")).expect("sender connects");
        let (receiver, _) = listener.accept().expect("listener accepts");
        (sender, receiver)
    }

    /// Runs `read_loop` over `bytes` and then the end of the stream; the counters and what arrived.
    fn read_all(bytes: &[u8]) -> (Counters, Vec<Message>) {
        let (mut sender, receiver) = connected_pair();
        sender.write_all(bytes).expect("sender writes");
        sender.shutdown(Shutdown::Write).expect("sender closes its write half");
        let (inbox, received) = mpsc::channel();
        let counters = Counters::default();
        super::read_loop(
            AuthStream::plain(receiver),
            &inbox,
            NetOptions::default().max_frame,
            &counters,
        );
        (counters, received.try_iter().collect())
    }

    fn counts(counters: &Counters) -> (u64, u64) {
        (
            counters.received.load(Ordering::Relaxed),
            counters.bad_frames.load(Ordering::Relaxed),
        )
    }

    #[test]
    fn listener_setup_propagates_each_socket_setup_failure() {
        let address = "127.0.0.1:0".parse().expect("listen address parses");
        for operation in ["listener.set_nonblocking", "listener.local_addr"] {
            let faults = SocketFaults::default();
            faults.fail_next(operation, io::ErrorKind::Other);
            let error = bind_listener(address, &faults).expect_err("injected listener setup failure propagates");
            assert_eq!(error.kind(), io::ErrorKind::Other);
        }
    }

    #[test]
    fn outbound_socket_setup_propagates_each_option_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let address = listener.local_addr().expect("listener address is available");
        for operation in [
            "outbound.set_nodelay",
            "outbound.set_write_timeout",
            "outbound.set_read_timeout",
        ] {
            let faults = SocketFaults::default();
            faults.fail_next(operation, io::ErrorKind::Other);
            let options = NetOptions {
                secret: Some(crate::auth::Secret::new(b"a test secret of 16 bytes").expect("secret is long enough")),
                ..NetOptions::default()
            };
            let result = connect(address, &options, &Counters::default(), &faults);
            assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::Other));
            let _peer = listener.accept().expect("listener accepts the connected peer");
        }
    }

    #[test]
    fn accepted_socket_setup_failures_stop_the_transport_and_propagate() {
        for operation in ["inbound.set_nonblocking", "inbound.set_nodelay", "inbound.try_clone"] {
            let faults = SocketFaults::default();
            faults.fail_next(operation, io::ErrorKind::Other);
            let transport = Transport::bind_with_faults(
                "127.0.0.1:0".parse().expect("listen address parses"),
                NetOptions::default(),
                faults,
            )
            .expect("transport binds before accepting");
            let _peer = TcpStream::connect(transport.local_addr()).expect("peer connects");
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while transport.failure().is_none() && std::time::Instant::now() < deadline {
                thread::yield_now();
            }
            let error = transport
                .shutdown()
                .expect_err("accepted socket setup failure propagates");
            assert!(
                matches!(error.as_ref(), Error::Io { operation: "accept connection", source }
                if source.kind() == io::ErrorKind::Other)
            );
        }
    }

    #[test]
    fn transport_bind_propagates_a_listener_setup_failure() {
        let faults = SocketFaults::default();
        faults.fail_next("listener.set_nonblocking", io::ErrorKind::Other);
        let bound = Transport::bind_with_faults(
            "127.0.0.1:0".parse().expect("listen address parses"),
            NetOptions::default(),
            faults,
        );
        assert!(matches!(bound, Err(error) if error.kind() == io::ErrorKind::Other));
    }

    #[test]
    fn a_worker_thread_that_cannot_start_fails_its_caller() {
        let shared = new_shared();
        shared.faults.fail_next("worker.spawn", io::ErrorKind::Other);
        let error = spawn_worker(shared.clone(), task(false)).expect_err("injected spawn failure propagates");
        assert_eq!(error.kind(), io::ErrorKind::Other);

        let faults = SocketFaults::default();
        faults.fail_next("worker.spawn", io::ErrorKind::Other);
        let bound = Transport::bind_with_faults(
            "127.0.0.1:0".parse().expect("listen address parses"),
            NetOptions::default(),
            faults,
        );
        assert!(matches!(bound, Err(error) if error.kind() == io::ErrorKind::Other));

        let transport = Transport::bind(
            "127.0.0.1:0".parse().expect("listen address parses"),
            NetOptions::default(),
        )
        .expect("transport binds");
        transport.shared.faults.fail_next("worker.spawn", io::ErrorKind::Other);
        let error = transport
            .set_peer(2, "127.0.0.1:9".parse().expect("peer address parses"))
            .expect_err("writer thread that cannot start fails set_peer");
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(
            transport.peers().is_empty(),
            "the peer is not published without its writer"
        );
        transport.shutdown().expect("transport shuts down");
    }

    #[test]
    fn a_reader_thread_that_cannot_start_stops_the_transport() {
        let transport = Transport::bind(
            "127.0.0.1:0".parse().expect("listen address parses"),
            NetOptions::default(),
        )
        .expect("transport binds");
        transport.shared.faults.fail_next("worker.spawn", io::ErrorKind::Other);
        let _peer = TcpStream::connect(transport.local_addr()).expect("peer connects");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while transport.failure().is_none() && std::time::Instant::now() < deadline {
            thread::yield_now();
        }
        let error = transport
            .shutdown()
            .expect_err("reader thread start failure propagates");
        assert!(
            matches!(error.as_ref(), Error::Io { operation: "accept connection", source }
            if source.kind() == io::ErrorKind::Other)
        );
    }

    #[test]
    fn a_fatal_accept_error_fails_the_transport() {
        let faults = SocketFaults::default();
        faults.fail_next("inbound.accept", io::ErrorKind::Other);
        let transport = Transport::bind_with_faults(
            "127.0.0.1:0".parse().expect("listen address parses"),
            NetOptions::default(),
            faults,
        )
        .expect("transport binds");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while transport.failure().is_none() && std::time::Instant::now() < deadline {
            thread::yield_now();
        }
        let error = transport.shutdown().expect_err("a fatal accept error propagates");
        assert!(
            matches!(error.as_ref(), Error::Io { operation: "accept connection", source }
            if source.kind() == io::ErrorKind::Other)
        );
    }

    #[test]
    fn interrupted_accept_retries_and_accepts_the_pending_peer() {
        let faults = SocketFaults::default();
        faults.fail_next("inbound.accept", io::ErrorKind::Interrupted);
        let transport = Transport::bind_with_faults(
            "127.0.0.1:0".parse().expect("listen address parses"),
            NetOptions::default(),
            faults,
        )
        .expect("transport binds");
        let _peer = TcpStream::connect(transport.local_addr()).expect("peer connects");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while transport.shared.inbound.lock().is_empty() && std::time::Instant::now() < deadline {
            thread::yield_now();
        }
        assert!(
            !transport.shared.inbound.lock().is_empty(),
            "the retried accept registers the peer"
        );
        transport.shutdown().expect("transport shuts down");
    }

    #[test]
    fn injected_inbound_shutdown_errors_close_only_disconnected_sockets() {
        for kind in [io::ErrorKind::Other, io::ErrorKind::NotConnected] {
            let (mut peer, inbound) = connected_pair();
            let error = close_inbound_with_error(&SocketFaults::default(), &inbound, Some(io::Error::from(kind)))
                .expect_err("the injected close error is returned");
            assert_eq!(error.kind(), kind);
            if kind == io::ErrorKind::NotConnected {
                let mut byte = [0];
                assert_eq!(peer.read(&mut byte).expect("the disconnected socket is shut down"), 0);
            }
        }
    }

    #[test]
    fn inbound_shutdown_propagates_real_errors_and_ignores_disconnected_sockets() {
        for (kind, should_fail) in [(io::ErrorKind::Other, true), (io::ErrorKind::NotConnected, false)] {
            let faults = SocketFaults::default();
            faults.fail_next("inbound.shutdown", kind);
            let transport = Transport::bind_with_faults(
                "127.0.0.1:0".parse().expect("listen address parses"),
                NetOptions::default(),
                faults,
            )
            .expect("transport binds");
            let (peer, inbound) = connected_pair();
            transport.shared.inbound.lock().insert(0, inbound);
            let result = transport.shutdown();
            assert_eq!(result.is_err(), should_fail);
            if should_fail {
                assert!(matches!(result.expect_err("shutdown error propagates").as_ref(),
                    Error::Io { operation: "close inbound connection", source }
                    if source.kind() == io::ErrorKind::Other));
            }
            drop(peer);
        }
    }

    #[test]
    fn read_loop_delivers_frames_until_the_stream_ends() {
        let message = Message::request_vote(1, 2, 3, 4, 5);
        let (counters, messages) = read_all(&encode(&message));
        assert_eq!(counts(&counters), (1, 0));
        assert_eq!(messages, vec![message]);
    }

    #[test]
    fn read_loop_stops_at_a_damaged_frame() {
        let mut bytes = encode(&Message::request_vote(1, 2, 3, 4, 5));
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let (counters, messages) = read_all(&bytes);
        assert_eq!(counts(&counters), (0, 1));
        assert!(messages.is_empty());
    }

    #[test]
    fn read_loop_stops_at_a_truncated_frame() {
        let bytes = encode(&Message::request_vote(1, 2, 3, 4, 5));
        let (counters, messages) = read_all(&bytes[..bytes.len() - 1]);
        assert_eq!(counts(&counters), (0, 0));
        assert!(messages.is_empty());
    }

    #[test]
    fn read_loop_stops_at_a_message_it_cannot_decode() {
        let mut bytes = Vec::new();
        frame(&mut bytes, &[0xff]);
        let (counters, messages) = read_all(&bytes);
        assert_eq!(counts(&counters), (0, 1));
        assert!(messages.is_empty());
    }

    #[test]
    fn zero_write_timeout_is_counted_as_an_outbound_connection_error() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
        let options = NetOptions {
            write_timeout: Duration::ZERO,
            ..NetOptions::default()
        };
        let transport =
            Transport::bind("127.0.0.1:0".parse().expect("local address parses"), options).expect("transport binds");
        transport
            .set_peer(2, listener.local_addr().expect("listener address is available"))
            .expect("peer worker starts");
        transport
            .send(&Message::request_vote(1, 2, 3, 4, 5))
            .expect("message enters the peer queue");

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while transport.stats().connect_errors == 0 && std::time::Instant::now() < deadline {
            thread::yield_now();
        }
        assert_eq!(transport.stats().connect_errors, 1);
        transport.shutdown().expect("transport shuts down cleanly");
    }

    #[test]
    fn send_reports_a_full_then_a_disconnected_peer_queue() {
        let (queue, receiver) = mpsc::sync_channel(1);
        let (inbox_sender, inbox) = mpsc::channel();
        drop(inbox_sender);
        let mut peers = BTreeMap::new();
        peers.insert(
            2,
            Peer {
                addr: "127.0.0.1:1".parse::<SocketAddr>().expect("peer address parses"),
                queue,
            },
        );
        let transport = Transport {
            local: "127.0.0.1:0".parse().expect("local address parses"),
            opts: NetOptions::default(),
            shared: new_shared(),
            inbox: Mutex::new(inbox),
            peers: Mutex::new(peers),
            threads: Mutex::new(Vec::new()),
        };

        let message = Message::request_vote(1, 2, 3, 4, 5);
        transport.send(&message).expect("the queue has room for one message");
        let full = transport.send(&message);
        assert!(matches!(full, Err(SendError::QueueFull { peer: 2 })), "{full:?}");
        drop(receiver);
        let gone = transport.send(&message);
        assert!(matches!(gone, Err(SendError::Stopped { source: None })), "{gone:?}");
        assert_eq!(transport.stats().dropped_unqueued, 2);
    }
}
