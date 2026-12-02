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

/// What the handshake of a connection between nodes is for: see
/// [`crate::auth`].
const PURPOSE: &str = "raft";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NetOptions {
    /// The largest frame a reader accepts. It must cover the largest message:
    /// a batch of entries, and a chunk of a snapshot (`Config::snapshot_chunk`),
    /// or the whole snapshot where chunking is off.
    pub max_frame: usize,
    /// Messages queued for one peer before new ones are dropped.
    pub outbox: usize,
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
    /// Dropped because the peer's queue was full or the peer is unknown.
    pub dropped_unqueued: u64,
    /// Dropped because the peer could not be reached.
    pub dropped_unreachable: u64,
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

struct Shared {
    stop: AtomicBool,
    counters: Counters,
    /// Inbound connections by id, so that shutdown can unblock their readers.
    inbound: Mutex<BTreeMap<u64, TcpStream>>,
    next_inbound: AtomicU64,
    readers: Mutex<Vec<JoinHandle<()>>>,
    failure: Mutex<Option<Arc<Error>>>,
}

impl Shared {
    fn fail(&self, error: Error) {
        self.failure.lock().get_or_insert_with(|| Arc::new(error));
        self.stop.store(true, Ordering::SeqCst);
    }

    fn join(&self, thread: JoinHandle<()>) {
        if let Err(payload) = thread.join() {
            self.fail(Error::WorkerPanic(WorkerPanic::from_payload(&*payload)));
        }
    }
}

fn spawn_worker(shared: Arc<Shared>, task: impl FnOnce() + Send + 'static) -> io::Result<JoinHandle<()>> {
    thread::Builder::new().name("raft-transport".into()).spawn(move || {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(task)) {
            shared.fail(Error::WorkerPanic(WorkerPanic::from_payload(&*payload)));
        }
    })
}

struct Peer {
    addr: SocketAddr,
    queue: SyncSender<Vec<u8>>,
}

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
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let local = listener.local_addr()?;
        let shared = Arc::new(Shared {
            stop: AtomicBool::new(false),
            counters: Counters::default(),
            inbound: Mutex::new(BTreeMap::new()),
            next_inbound: AtomicU64::new(0),
            readers: Mutex::new(Vec::new()),
            failure: Mutex::new(None),
        });
        let (inbox_tx, inbox) = mpsc::channel();
        let acceptor = {
            let worker_shared = shared.clone();
            let worker_opts = opts.clone();
            spawn_worker(worker_shared.clone(), move || {
                if let Err(source) = accept_loop(listener, &worker_shared, inbox_tx, worker_opts) {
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

    /// Queues `msg` for `msg.to`; `false` if it was dropped right away
    /// (unknown peer, or its queue is full). `true` is no promise of delivery.
    pub fn send(&self, msg: &Message) -> bool {
        let queued = match self.peers.lock().get(&msg.to) {
            Some(p) => p.queue.try_send(encode(msg)),
            None => Err(TrySendError::Disconnected(Vec::new())),
        };
        // A full or closed queue drops the message. Raft tolerates lost messages,
        // so the drop is counted and reported as `false` rather than returned as an error.
        if queued.is_err() {
            Counters::bump(&self.shared.counters.dropped_unqueued);
        }
        queued.is_ok()
    }

    /// The next message received, waiting up to `timeout`.
    // The Option API intentionally treats timeout and transport shutdown alike; callers
    // observe shutdown through `failure` and `shutdown` instead.
    #[allow(clippy::manual_ok_err)]
    pub fn recv_timeout(&self, timeout: Duration) -> Option<Message> {
        match self.inbox.lock().recv_timeout(timeout) {
            Ok(msg) => Some(msg),
            // A disconnected inbox means the transport stopped; `failure` and
            // `shutdown` report why.
            Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => None,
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
            if let Err(source) = conn.shutdown(Shutdown::Both) {
                // An already disconnected peer needs no further closing.
                if source.kind() != io::ErrorKind::NotConnected {
                    self.shared.fail(Error::Io {
                        operation: "close inbound connection",
                        source,
                    });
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
    inbox: mpsc::Sender<Message>,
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
        match listener.accept() {
            Ok((stream, _)) => {
                // Not inheriting the listener's mode is not guaranteed.
                stream.set_nonblocking(false)?;
                stream.set_nodelay(true)?;
                let id = shared.next_inbound.fetch_add(1, Ordering::Relaxed);
                shared.inbound.lock().insert(id, stream.try_clone()?);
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
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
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
        // The inbox is gone only once the transport is shutting down; nothing reads a message then.
        if inbox.send(msg).is_err() {
            return;
        }
        Counters::bump(&counters.received);
    }
}

/// Sends the frames queued for one peer over a connection it keeps open.
// Raft tolerates lost messages; connection errors are represented by the unreachable
// counter and a later retry, not propagated out of this worker.
#[allow(clippy::manual_ok_err)]
fn write_loop(addr: SocketAddr, queue: Receiver<Vec<u8>>, shared: Arc<Shared>, opts: NetOptions) {
    let mut conn: Option<AuthStream> = None;
    let mut retry_at = Instant::now();
    let counters = &shared.counters;
    for frame in queue {
        if shared.stop.load(Ordering::SeqCst) {
            return;
        }
        if conn.is_none() && Instant::now() >= retry_at {
            conn = match connect(addr, &opts, counters) {
                Ok(stream) => Some(stream),
                // Raft tolerates lost messages: an unreachable peer is retried
                // later and its messages are counted as unreachable meanwhile.
                Err(_) => None,
            };
            retry_at = Instant::now() + opts.retry_after * u32::from(conn.is_none());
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
fn connect(addr: SocketAddr, opts: &NetOptions, counters: &Counters) -> io::Result<AuthStream> {
    let stream = TcpStream::connect_timeout(&addr, opts.connect_timeout)?;
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(opts.write_timeout))?;
    let Some(secret) = &opts.secret else {
        return Ok(AuthStream::plain(stream));
    };
    // Only the handshake reads on this connection: it waits this long for the
    // other side.
    stream.set_read_timeout(Some(opts.handshake_timeout))?;
    AuthStream::connect(stream, secret, PURPOSE).inspect_err(|_| Counters::bump(&counters.auth_failed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::LogEntry;
    use std::io::Read;

    const LONG: Duration = Duration::from_secs(10);

    fn local() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    fn transport(opts: NetOptions) -> Transport {
        Transport::bind(local(), opts).unwrap()
    }

    fn fast() -> NetOptions {
        NetOptions {
            retry_after: Duration::from_millis(20),
            ..NetOptions::default()
        }
    }

    /// Polls until `cond` holds.
    fn wait_until(what: &str, cond: impl Fn() -> bool) {
        let start = Instant::now();
        while !cond() {
            assert!(start.elapsed() < LONG, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(2));
        }
    }

    fn vote(from: NodeId, to: NodeId, term: u64) -> Message {
        Message::request_vote(from, to, term, 7, 3)
    }

    /// Whether the other side closes (or resets) `s` without a word.
    fn closed_by_peer(mut s: TcpStream) -> bool {
        let mut b = [0u8; 1];
        s.set_read_timeout(Some(LONG)).unwrap();
        s.read(&mut b).unwrap_or(0) == 0
    }

    fn secret() -> Secret {
        Secret::new(b"net-test-secret-0123456789").unwrap()
    }

    fn other_secret() -> Secret {
        Secret::new(b"another-net-secret-0123456789").unwrap()
    }

    /// Options with a secret. A handshake that is meant to succeed gets
    /// `LONG`, so that a loaded machine does not fail it; one that is meant
    /// to time out gets less.
    fn secured(secret: &Secret, handshake_timeout: Duration) -> NetOptions {
        NetOptions {
            secret: Some(secret.clone()),
            handshake_timeout,
            ..fast()
        }
    }

    #[test]
    fn two_transports_exchange_messages_in_order() {
        let (a, b) = (transport(fast()), transport(fast()));
        a.set_peer(2, b.local_addr()).unwrap();
        b.set_peer(1, a.local_addr()).unwrap();
        assert_eq!(a.peers(), BTreeMap::from([(2, b.local_addr())]));
        for term in 1..=50 {
            assert!(a.send(&vote(1, 2, term)));
        }
        for term in 1..=50 {
            assert_eq!(b.recv_timeout(LONG), Some(vote(1, 2, term)));
        }

        let big = Message::append_entries(2, 1, 1, 0, 0, vec![LogEntry::new(1, 1, vec![7; 3 << 20])], 0);
        assert!(b.send(&big));
        assert_eq!(a.recv_timeout(LONG), Some(big));
        assert_eq!(
            a.recv_timeout(Duration::from_millis(30)),
            None,
            "nothing else is coming"
        );
        wait_until("the counters", || a.stats().sent == 50 && b.stats().received == 50);
        assert_eq!((a.stats().received, b.stats().sent), (1, 1));
        assert_eq!(a.stats().write_errors + b.stats().write_errors, 0);
    }

    #[test]
    fn messages_to_unknown_peers_and_full_queues_are_dropped() {
        let t = transport(fast());
        assert!(!t.send(&vote(1, 9, 1)));
        assert_eq!(t.stats().dropped_unqueued, 1);
        // A peer whose writer never runs, with room for one message.
        let (queue, _held) = mpsc::sync_channel(1);
        t.peers.lock().insert(5, Peer { addr: local(), queue });
        assert!(t.send(&vote(1, 5, 1)));
        assert!(!t.send(&vote(1, 5, 2)));
        assert_eq!(t.stats().dropped_unqueued, 2);

        t.remove_peer(5);
        assert!(!t.send(&vote(1, 5, 3)));
        assert!(t.peers().is_empty());
    }

    #[test]
    fn a_peer_that_is_down_is_retried_after_a_while() {
        let b = transport(fast());
        let addr = b.local_addr();
        drop(b);
        let a = transport(fast());
        a.set_peer(2, addr).unwrap();
        assert!(a.send(&vote(1, 2, 1)));
        wait_until("the first drop", || a.stats().dropped_unreachable == 1);
        // Within the retry delay, no new attempt: dropped at once.
        assert!(a.send(&vote(1, 2, 2)));
        wait_until("the second drop", || a.stats().dropped_unreachable == 2);

        let b = Transport::bind(addr, fast()).unwrap();
        let start = Instant::now();
        while b.recv_timeout(Duration::from_millis(20)).is_none() {
            assert!(start.elapsed() < LONG, "never reconnected");
            a.send(&vote(1, 2, 3));
        }
        assert!(a.stats().sent >= 1);
    }

    #[test]
    fn a_peer_that_hangs_up_costs_messages_not_the_connection_attempt() {
        let l = TcpListener::bind(local()).unwrap();
        let addr = l.local_addr().unwrap();
        let closer = thread::spawn(move || {
            for s in l.incoming().take(4) {
                drop(s);
            }
        });
        let a = transport(fast());
        a.set_peer(2, addr).unwrap();
        let big = Message::append_entries(1, 2, 1, 0, 0, vec![LogEntry::new(1, 1, vec![1; 1 << 20])], 0);
        let start = Instant::now();
        while a.stats().write_errors == 0 {
            let stats = a.stats();
            assert!(start.elapsed() < LONG, "no write ever failed: {stats:?}");
            a.send(&big);
            thread::sleep(Duration::from_millis(2));
        }
        drop(a);
        // Free the listener's thread: connect until it has seen four.
        while !closer.is_finished() {
            let _ = TcpStream::connect(addr);
        }
        closer.join().unwrap();
    }

    #[test]
    fn bad_frames_close_the_connection_and_good_ones_still_arrive() {
        let t = transport(NetOptions {
            max_frame: 1 << 16,
            ..fast()
        });
        let good = encode(&vote(3, 1, 4));
        let connect = || TcpStream::connect(t.local_addr()).unwrap();

        let mut flipped = good.clone();
        flipped[12] ^= 1;
        let mut s = connect();
        s.write_all(&flipped).unwrap();
        assert!(closed_by_peer(s));
        // A frame beyond the limit.
        let mut s = connect();
        s.write_all(&[0, 0, 0, 0, 1, 0, 1, 0]).unwrap();
        assert!(closed_by_peer(s));
        // An intact frame around bytes that are no message.
        let mut junk = Vec::new();
        flashkv::log::frame(&mut junk, b"not a message");
        let mut s = connect();
        s.write_all(&junk).unwrap();
        assert!(closed_by_peer(s));
        wait_until("three bad frames", || t.stats().bad_frames == 3);

        let mut s = connect();
        s.write_all(&good).unwrap();
        assert_eq!(t.recv_timeout(LONG), Some(vote(3, 1, 4)));
        // A connection that hangs up half way through a frame is no bad frame.
        let mut s = connect();
        s.write_all(&good[..good.len() - 1]).unwrap();
        drop(s);
        let mut s = connect();
        s.write_all(&good).unwrap();
        s.write_all(&good).unwrap();
        assert!(t.recv_timeout(LONG).is_some() && t.recv_timeout(LONG).is_some());
        assert_eq!(t.stats().bad_frames, 3);
    }

    #[test]
    fn authenticated_transports_exchange_messages_both_ways() {
        let s = secret();
        let (a, b) = (transport(secured(&s, LONG)), transport(secured(&s, LONG)));
        a.set_peer(2, b.local_addr()).unwrap();
        b.set_peer(1, a.local_addr()).unwrap();
        for term in 1..=50 {
            assert!(a.send(&vote(1, 2, term)));
        }
        for term in 1..=50 {
            assert_eq!(b.recv_timeout(LONG), Some(vote(1, 2, term)));
        }
        // A message of many records.
        let big = Message::append_entries(2, 1, 1, 0, 0, vec![LogEntry::new(1, 1, vec![7; 3 << 20])], 0);
        assert!(b.send(&big));
        assert_eq!(a.recv_timeout(LONG), Some(big));
        wait_until("the counters", || a.stats().sent == 50 && b.stats().sent == 1);
        for t in [&a, &b] {
            let stats = t.stats();
            assert_eq!(
                stats.auth_failed + stats.bad_frames + stats.write_errors,
                0,
                "{stats:?}"
            );
        }
    }

    #[test]
    fn a_peer_with_another_secret_is_refused_by_both_sides() {
        let (a, b) = (
            transport(secured(&secret(), LONG)),
            transport(secured(&other_secret(), LONG)),
        );
        a.set_peer(2, b.local_addr()).unwrap();
        assert!(a.send(&vote(1, 2, 1)));
        wait_until("both sides to refuse", || {
            a.stats().auth_failed == 1 && b.stats().auth_failed == 1 && a.stats().dropped_unreachable == 1
        });
        assert_eq!(b.recv_timeout(Duration::from_millis(30)), None);
        assert_eq!((a.stats().sent, b.stats().received), (0, 0));
    }

    #[test]
    fn a_node_with_a_secret_and_one_without_do_not_hear_each_other() {
        let s = secret();
        // It has a secret, the other end does not speak the handshake: it
        // waits for a challenge that never comes.
        let (a, plain) = (transport(secured(&s, Duration::from_millis(150))), transport(fast()));
        a.set_peer(2, plain.local_addr()).unwrap();
        assert!(a.send(&vote(1, 2, 1)));
        wait_until("the handshake to time out", || a.stats().auth_failed == 1);
        assert_eq!(plain.recv_timeout(Duration::from_millis(30)), None);
        assert_eq!(plain.stats().bad_frames, 0);
        // It has none, and sends a frame where the proof should be.
        let (plain, b) = (transport(fast()), transport(secured(&s, LONG)));
        plain.set_peer(2, b.local_addr()).unwrap();
        let frame = Message::append_entries(1, 2, 1, 0, 0, vec![LogEntry::new(1, 1, vec![7; 1000])], 0);
        assert!(plain.send(&frame));
        wait_until("the proof to fail", || b.stats().auth_failed == 1);
        assert_eq!(b.recv_timeout(Duration::from_millis(30)), None);
        assert_eq!(b.stats().received, 0);
    }

    #[test]
    fn records_that_fail_their_check_close_the_connection() {
        let s = secret();
        let t = transport(secured(&s, LONG));
        let handshake = || {
            let raw = TcpStream::connect(t.local_addr()).unwrap();
            raw.set_read_timeout(Some(LONG)).unwrap();
            let authenticated = AuthStream::connect(raw.try_clone().unwrap(), &s, PURPOSE).unwrap();
            assert!(authenticated.is_authenticated());
            (raw, authenticated)
        };
        // Bytes that are no record: far too long a length.
        let (mut raw, _stream) = handshake();
        raw.write_all(&[0xAA; 100]).unwrap();
        assert!(closed_by_peer(raw));
        // A record of the right shape that was not made with the key.
        let (mut raw, _stream) = handshake();
        let mut forged = 5u32.to_le_bytes().to_vec();
        forged.extend_from_slice(&[0; 5 + 32]);
        raw.write_all(&forged).unwrap();
        assert!(closed_by_peer(raw));
        wait_until("two bad records", || t.stats().bad_frames == 2);

        let (_raw, mut stream) = handshake();
        stream.write_all(&encode(&vote(3, 1, 4))).unwrap();
        assert_eq!(t.recv_timeout(LONG), Some(vote(3, 1, 4)));
        assert_eq!(t.stats().auth_failed, 0);
    }

    #[test]
    fn finished_connections_are_forgotten() {
        let t = transport(fast());
        let mut s = TcpStream::connect(t.local_addr()).unwrap();
        s.write_all(&encode(&vote(3, 1, 4))).unwrap();
        assert!(t.recv_timeout(LONG).is_some());
        assert_eq!(t.shared.inbound.lock().len(), 1);
        drop(s);
        wait_until("the connection to be forgotten", || t.shared.inbound.lock().is_empty());
    }

    #[test]
    fn the_reader_stops_when_the_inbox_is_gone() {
        let l = TcpListener::bind(local()).unwrap();
        let mut client = TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let (server, _) = l.accept().unwrap();
        let (tx, rx) = mpsc::channel();
        drop(rx);
        client.write_all(&encode(&vote(3, 1, 4))).unwrap();
        let counters = Counters::default();
        read_loop(AuthStream::plain(server), &tx, MAX_FRAME, &counters);
        assert_eq!(counters.received.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn peers_can_move_and_shutdown_is_final() {
        let (a, b, c) = (transport(fast()), transport(fast()), transport(fast()));
        a.set_peer(2, b.local_addr()).unwrap();
        assert!(a.send(&vote(1, 2, 1)));
        assert!(b.recv_timeout(LONG).is_some());

        a.set_peer(2, c.local_addr()).unwrap();
        assert_eq!(a.peers()[&2], c.local_addr());
        assert!(a.send(&vote(1, 2, 2)));
        assert_eq!(c.recv_timeout(LONG), Some(vote(1, 2, 2)));
        assert_eq!(b.recv_timeout(Duration::from_millis(30)), None);

        a.shutdown().unwrap();
        a.shutdown().unwrap();
        assert!(!a.send(&vote(1, 2, 3)));

        let addr = a.local_addr();
        wait_until("the listener to close", || TcpStream::connect(addr).is_err());

        let s = TcpStream::connect(b.local_addr()).unwrap();
        let mut s2 = s.try_clone().unwrap();
        wait_until("the connection", || !b.shared.inbound.lock().is_empty());
        drop(b);
        let mut byte = [0u8; 1];
        s2.set_read_timeout(Some(LONG)).unwrap();
        assert_eq!(s2.read(&mut byte).unwrap_or(0), 0);
    }

    #[test]
    fn options_have_sane_defaults_and_a_bad_address_is_an_error() {
        let o = NetOptions::default();
        assert_eq!(o.max_frame, MAX_FRAME);
        assert!(o.outbox > 0 && o.retry_after < o.write_timeout);
        assert!(o.secret.is_none() && !o.handshake_timeout.is_zero());
        // An address that is not this machine's.
        let elsewhere: SocketAddr = "192.0.2.1:0".parse().unwrap();
        assert!(Transport::bind(elsewhere, NetOptions::default()).is_err());
        assert_eq!(NetStats::default().sent, 0);
    }
}
