//! A transport that cannot start its threads or accept connections reports it
//! through the public API.
//!
//! Each test runs again in a child process, whose thread or descriptor limit is
//! lowered with `prlimit`, so the next thread it starts is refused by the
//! operating system with `EAGAIN`, or the next descriptor with `EMFILE`.
//!
//! The descriptor limit is never lowered to none: the child has to open one
//! more file when it exits. Instead every unused descriptor below the limit is
//! taken by a filler that the test drops before it ends.
//!
//! These tests live in the server test binary, so that the server code they
//! reach is measured together with the rest of its tests.

use lumen_raft::node::Config;
use lumen_raft::server::{Error, Server, ServerOptions, StateMachine};
use lumen_raft::storage::MemoryStorage;
use lumen_raft::Error as RaftError;
use lumen_raft::{LogEntry, NetOptions, Node, Snapshot, Transport};
use std::convert::Infallible;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const CHILD: &str = "LUMEN_SPAWN_CHILD";
/// The path of these tests in the test binary, which `--exact` needs.
const MODULE: &str = "spawn_failures::";
/// The line in which a child reports the address it listens on.
const LISTEN: &str = "LUMEN_LISTEN ";
/// The Linux error of a thread or process that the user may not start.
const EAGAIN: i32 = 11;
/// The Linux error of a process that has no file descriptor left.
const EMFILE: i32 = 24;

/// Runs the test `name` of this binary in a child process, and checks that it passed.
fn in_child(name: &str) {
    let exe = std::env::current_exe().expect("the test binary has a path");
    let output = Command::new(exe)
        .args(["--exact", &format!("{MODULE}{name}"), "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .expect("the test binary runs");
    assert!(
        output.status.success(),
        "{name} failed in its child process:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Lowers the thread limit of this process to one. Only the threads that
/// start after this call are refused.
fn refuse_new_threads() {
    prlimit("--nproc=1");
}

/// Leaves this process exactly `spare` free descriptors: every hole below the
/// highest descriptor in use is filled, and the limit is set just above it.
/// The fillers must stay alive while the shortage is needed.
fn leave_descriptors(spare: i32) -> Vec<File> {
    let highest = highest_descriptor();
    let mut fillers = Vec::new();
    loop {
        let filler = File::open("/dev/null").expect("/dev/null opens");
        if filler.as_raw_fd() > highest {
            break;
        }
        fillers.push(filler);
    }
    prlimit(&format!("--nofile={}", highest + 1 + spare));
    fillers
}

fn highest_descriptor() -> i32 {
    fs::read_dir("/proc/self/fd")
        .expect("the descriptor table is listed")
        .map(|entry| {
            entry
                .expect("the descriptor table is readable")
                .file_name()
                .to_string_lossy()
                .parse::<i32>()
                .expect("a descriptor is a number")
        })
        .max()
        .expect("a process has descriptors")
}

fn prlimit(limit: &str) {
    let status = Command::new("prlimit")
        .arg(format!("--pid={}", std::process::id()))
        .arg(limit)
        .status()
        .expect("prlimit (util-linux) runs");
    assert!(status.success(), "prlimit must lower the limit {limit}");
}

fn listen() -> SocketAddr {
    "127.0.0.1:0".parse().expect("a socket address")
}

/// A state machine that keeps nothing: these tests only need a running server.
#[derive(Clone, Copy)]
struct Nothing;

impl StateMachine for Nothing {
    type Error = Infallible;
    fn apply(&mut self, _: &LogEntry) -> Result<(), Self::Error> {
        Ok(())
    }
    fn restore(&mut self, _: &Snapshot) -> Result<(), Self::Error> {
        Ok(())
    }
    fn snapshot(&mut self) -> Result<Vec<u8>, Self::Error> {
        Ok(Vec::new())
    }
}

/// A state machine that holds the server inside `apply` until the test lets go.
struct Gate {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl StateMachine for Gate {
    type Error = Infallible;
    fn apply(&mut self, _: &LogEntry) -> Result<(), Self::Error> {
        self.entered.send(()).expect("the test listens");
        self.release.recv().expect("the test lets go");
        Ok(())
    }
    fn restore(&mut self, _: &Snapshot) -> Result<(), Self::Error> {
        Ok(())
    }
    fn snapshot(&mut self) -> Result<Vec<u8>, Self::Error> {
        Ok(Vec::new())
    }
}

/// A started single-node server, so that its threads already exist.
fn started_server(opts: ServerOptions) -> Server<Infallible> {
    let transport = Transport::bind(listen(), NetOptions::default()).expect("the transport binds before the limit");
    let node = Node::new(Config::cluster(1, vec![1]), MemoryStorage::new()).expect("the node is valid");
    Server::start(node, transport, Nothing, opts).expect("the server starts before the limit")
}

#[test]
fn a_transport_whose_acceptor_cannot_start_does_not_bind() {
    let name = "a_transport_whose_acceptor_cannot_start_does_not_bind";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    refuse_new_threads();
    let result = Transport::bind(listen(), NetOptions::default());
    assert!(
        result.is_err(),
        "binding must fail when the acceptor thread cannot start"
    );
    let error = result.err().expect("the acceptor thread cannot start");
    assert_eq!(
        error.raw_os_error(),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
}

#[test]
fn a_transport_whose_reader_cannot_start_fails_and_says_why() {
    let name = "a_transport_whose_reader_cannot_start_fails_and_says_why";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let transport = Transport::bind(listen(), NetOptions::default()).expect("the transport binds before the limit");
    refuse_new_threads();
    // The acceptor takes the connection and then cannot start its reader.
    let _connection = TcpStream::connect(transport.local_addr()).expect("the connection is accepted by the kernel");
    let stopped = transport
        .recv_timeout(Duration::from_secs(10))
        .expect_err("the transport must stop when its acceptor fails");
    let failure = stopped.failure().expect("the stop must carry the failure");
    let cause = failure.io_error().map(io::Error::raw_os_error);
    assert_eq!(
        cause,
        Some(Some(EAGAIN)),
        "the cause must be the refused thread: {failure}"
    );
}

#[test]
fn a_server_whose_peer_writer_cannot_start_refuses_the_peer() {
    let name = "a_server_whose_peer_writer_cannot_start_refuses_the_peer";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let server = started_server(ServerOptions::default());
    let peer: SocketAddr = "127.0.0.1:9".parse().expect("a socket address");
    server
        .set_peer(3, peer)
        .expect("a peer is set while its writer can start");
    refuse_new_threads();
    let error = server
        .set_peer(2, peer)
        .expect_err("setting a peer must fail when its writer cannot start");
    assert_eq!(
        error.io_error().and_then(io::Error::raw_os_error),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
    server.shutdown().expect("a refused writer does not fail the transport");
    assert!(
        matches!(server.set_peer(2, peer), Err(Error::Raft(RaftError::Stopped))),
        "a stopped server refuses peers"
    );
}

#[test]
fn a_transport_that_cannot_duplicate_a_connection_fails_and_says_why() {
    let name = "a_transport_that_cannot_duplicate_a_connection_fails_and_says_why";
    if std::env::var_os(CHILD).is_none() {
        return connect_once_the_child_refuses_descriptors(name);
    }
    let transport = Transport::bind(listen(), NetOptions::default()).expect("the transport binds before the limit");
    // The accepted connection takes the last descriptor: its duplicate for shutdown is refused.
    let _fillers = leave_descriptors(1);
    println!("{LISTEN}{}", transport.local_addr());
    let stopped = transport
        .recv_timeout(Duration::from_secs(10))
        .expect_err("the transport must stop when its acceptor fails");
    let failure = stopped.failure().expect("the stop must carry the failure");
    let cause = failure.io_error().map(io::Error::raw_os_error);
    assert_eq!(
        cause,
        Some(Some(EMFILE)),
        "the cause must be the refused descriptor: {failure}"
    );
}

#[test]
fn a_server_whose_transport_cannot_accept_stops_and_says_why() {
    let name = "a_server_whose_transport_cannot_accept_stops_and_says_why";
    if std::env::var_os(CHILD).is_none() {
        return connect_once_the_child_refuses_descriptors(name);
    }
    // A tick longer than the test keeps the loop waiting on its inbox, so that it
    // learns of the failure from the inbox disconnecting.
    let server = started_server(ServerOptions {
        tick: Duration::from_secs(3600),
        ..ServerOptions::default()
    });
    let _fillers = leave_descriptors(0);
    // The parent connects only now: the connection must be accepted by a listener that cannot.
    println!("{LISTEN}{}", server.local_addr());
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.failure().is_none() {
        assert!(
            Instant::now() < deadline,
            "the server must stop when its transport cannot accept"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let error = server
        .shutdown()
        .expect_err("shutdown must report the transport failure");
    assert_eq!(
        error.io_error().and_then(io::Error::raw_os_error),
        Some(EMFILE),
        "the cause must be the refused descriptor: {error}"
    );
}

#[test]
fn a_server_busy_in_its_state_machine_stops_once_the_transport_has_failed() {
    let name = "a_server_busy_in_its_state_machine_stops_once_the_transport_has_failed";
    if std::env::var_os(CHILD).is_none() {
        return connect_once_the_child_refuses_descriptors(name);
    }
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let transport = Transport::bind(listen(), NetOptions::default()).expect("the transport binds before the limit");
    let node = Node::new(Config::cluster(1, vec![1]), MemoryStorage::new()).expect("the node is valid");
    let gate = Gate {
        entered: entered_tx,
        release: release_rx,
    };
    let server = Server::start(node, transport, gate, ServerOptions::default()).expect("the server starts");
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.propose(vec![1]).is_err() {
        assert!(Instant::now() < deadline, "the node must become the leader");
        thread::sleep(Duration::from_millis(5));
    }
    entered
        .recv_timeout(Duration::from_secs(10))
        .expect("the entry reaches the state machine");
    let _fillers = leave_descriptors(0);
    println!("{LISTEN}{}", server.local_addr());
    // The server is held in the state machine, so it cannot learn of the failure by its inbox.
    while server.transport().failure().is_none() {
        assert!(
            Instant::now() < deadline,
            "the transport must fail when it cannot accept"
        );
        thread::sleep(Duration::from_millis(5));
    }
    release.send(()).expect("the state machine waits");
    while server.failure().is_none() {
        assert!(
            Instant::now() < deadline,
            "the server must stop on the transport failure"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let error = server
        .shutdown()
        .expect_err("shutdown must report the transport failure");
    assert_eq!(
        error.io_error().and_then(io::Error::raw_os_error),
        Some(EMFILE),
        "the cause must be the refused descriptor: {error}"
    );
}

/// The parent side of the test above: it waits for the child to refuse
/// descriptors and listen, connects once, and checks the child's verdict.
fn connect_once_the_child_refuses_descriptors(name: &str) {
    let exe = std::env::current_exe().expect("the test binary has a path");
    let mut child = Command::new(exe)
        .args(["--exact", &format!("{MODULE}{name}"), "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("the test binary runs");
    let mut stdout = BufReader::new(child.stdout.take().expect("the child's stdout is piped"));
    let addr = loop {
        let mut line = String::new();
        let read = stdout.read_line(&mut line).expect("the child's output is readable");
        assert!(read > 0, "the child ended before it listened");
        if let Some((_, rest)) = line.split_once(LISTEN) {
            break rest
                .trim()
                .parse::<SocketAddr>()
                .expect("the child reports its address");
        }
    };
    // Refused only once the listener has already failed, which is the outcome under test.
    let _connection = match TcpStream::connect(addr) {
        Ok(connection) => Some(connection),
        Err(error) => {
            assert_eq!(
                error.kind(),
                io::ErrorKind::ConnectionRefused,
                "the kernel accepts the connection: {error}"
            );
            None
        }
    };
    let mut rest = String::new();
    stdout
        .read_to_string(&mut rest)
        .expect("the child's output is readable");
    let status = child.wait().expect("the child finishes");
    assert!(status.success(), "{name} failed in its child process:\n{rest}");
}
