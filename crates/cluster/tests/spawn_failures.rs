//! A node that cannot start its threads fails to open, through the public API.
//!
//! The test runs again in a child process. The child binds the transport first
//! (its acceptor is a thread too), then lowers its own thread limit with
//! `prlimit`, so the next thread that the node starts is refused by the
//! operating system with `EAGAIN`.
//!
//! The descriptor tests lower the limit of the child the same way, but never
//! to none: the child has to open one more file when it exits. Instead every
//! unused descriptor below the limit is taken by a filler that the test drops
//! before it ends.

use lumen_cluster::{ClientServer, ClusterOptions, ReplicatedDb};
use raft::{NetOptions, ServerOptions, Transport};
use std::error::Error as StdError;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

const CHILD: &str = "LUMEN_SPAWN_CHILD";
/// The Linux error of a thread or process that the user may not start.
const EAGAIN: i32 = 11;
/// The Linux error of a process that has no file descriptor left.
const EMFILE: i32 = 24;
/// The line in which a child reports the address it listens on.
const LISTEN: &str = "LUMEN_LISTEN ";

fn options() -> ClusterOptions {
    let mut db = tsvdb::DbOptions::default();
    db.kv.background = false;
    ClusterOptions {
        raft: ServerOptions {
            tick: Duration::from_millis(4),
            ..ServerOptions::default()
        },
        election_timeout: (50, 100),
        heartbeat: 3,
        snapshot_chunk: raft::node::SNAPSHOT_CHUNK,
        db,
    }
}

fn scratch_dir(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("lumen-spawn-{}-{name}", std::process::id()))
}

/// Runs the test `name` of this binary in a child process, and checks that it passed.
fn in_child(name: &str) {
    in_child_output(name);
}

/// [`in_child`], and what the child printed.
fn in_child_output(name: &str) -> Output {
    let exe = std::env::current_exe().expect("the test binary has a path");
    let output = Command::new(exe)
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .expect("the test binary runs");
    assert!(
        output.status.success(),
        "{name} failed in its child process:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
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

/// The parent side of a descriptor test: it waits for the child to leave
/// itself few descriptors and listen, connects once, and checks the child's
/// verdict.
fn connect_once_the_child_is_short_of_descriptors(name: &str) {
    let exe = std::env::current_exe().expect("the test binary has a path");
    let mut child = Command::new(exe)
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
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

/// The child side: serves clients with `spare` descriptors left, and says
/// why the listener stopped.
fn serve_short_of_descriptors(name: &str, spare: i32) {
    let dir = scratch_dir(name);
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("a socket address");
    let db = Arc::new(ReplicatedDb::open(&dir, 1, listen, &[1], &[], options()).expect("the node opens"));
    let server = ClientServer::start(db.clone(), listen, Duration::from_secs(1)).expect("the client listener starts");
    let fillers = leave_descriptors(spare);
    // The parent connects only now, to a listener that cannot take it.
    println!("{LISTEN}{}", server.local_addr());
    server.wait_shutdown();
    let error = server.stop().expect_err("the listener cannot serve the client");
    assert_eq!(
        os_error(&error),
        Some(EMFILE),
        "the cause must be the refused descriptor: {error}"
    );
    drop(fillers);
    // With no descriptor spare, the node's own acceptor is refused too and the node reports it.
    let shutdown = db.shutdown();
    if spare == 0 {
        let node_error = shutdown.expect_err("the node's acceptor is refused as well");
        assert_eq!(os_error(&node_error), Some(EMFILE), "the node's cause: {node_error}");
    } else {
        shutdown.expect("the node shuts down");
    }
    // Dropping the node writes a note into the directory, so it must go first.
    drop(db);
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}

/// Lowers the thread limit of this process to one. Only the threads that
/// start after this call are refused.
fn refuse_new_threads() {
    prlimit("--nproc=1");
}

fn prlimit(limit: &str) {
    let status = Command::new("prlimit")
        .arg(format!("--pid={}", std::process::id()))
        .arg(limit)
        .status()
        .expect("prlimit (util-linux) runs");
    assert!(status.success(), "prlimit must lower the limit {limit}");
}

/// Binds a transport, then lowers the thread limit. The acceptor of the
/// transport is a thread too, so it has to start first.
fn bind_then_refuse_threads() -> Transport {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("a socket address");
    let transport = Transport::bind(listen, NetOptions::default()).expect("the transport binds before the limit");
    refuse_new_threads();
    transport
}

/// The OS error code of the I/O error at the root of `error`'s cause chain.
fn os_error(error: &(dyn StdError + 'static)) -> Option<i32> {
    let mut cause = Some(error);
    while let Some(current) = cause {
        if let Some(io_error) = current.downcast_ref::<io::Error>() {
            return io_error.raw_os_error();
        }
        cause = current.source();
    }
    None
}

#[test]
fn a_peer_whose_writer_cannot_start_fails_the_open() {
    let name = "a_peer_whose_writer_cannot_start_fails_the_open";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let dir = scratch_dir(name);
    let transport = bind_then_refuse_threads();
    let peer: SocketAddr = "127.0.0.1:9".parse().expect("a socket address");
    let result = ReplicatedDb::open_on(&dir, 1, transport, &[], &[(2, peer)], options());
    assert!(
        result.is_err(),
        "opening must fail when the writer of a peer cannot start"
    );
    let error = result.err().expect("the peer writer cannot start");
    assert_eq!(
        os_error(&error),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_client_listener_whose_acceptor_cannot_start_fails() {
    let name = "a_client_listener_whose_acceptor_cannot_start_fails";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let dir = scratch_dir(name);
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("a socket address");
    // The node starts all its threads before the limit is lowered.
    let db = ReplicatedDb::open(&dir, 1, listen, &[1], &[], options()).expect("the node opens before the limit");
    refuse_new_threads();
    let result = ClientServer::start_with(Arc::new(db), listen, Duration::from_secs(1), None);
    assert!(
        result.is_err(),
        "starting the client server must fail when its acceptor thread cannot start"
    );
    let error = result.err().expect("the acceptor thread cannot start");
    assert_eq!(
        os_error(&error),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}

/// A client listener whose handler thread for one connection was refused, and
/// that has noticed. The node is returned to be shut down by the caller.
fn listener_that_lost_a_handler(dir: &std::path::Path) -> (Arc<ReplicatedDb>, ClientServer) {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("a socket address");
    let db = Arc::new(ReplicatedDb::open(dir, 1, listen, &[1], &[], options()).expect("the node opens"));
    let server = ClientServer::start(db.clone(), listen, Duration::from_secs(1)).expect("the client listener starts");
    refuse_new_threads();

    let _client = std::net::TcpStream::connect(server.local_addr()).expect("the client connects");
    server.wait_shutdown();
    (db, server)
}

#[test]
fn a_client_connection_whose_handler_cannot_start_fails_the_listener() {
    let name = "a_client_connection_whose_handler_cannot_start_fails_the_listener";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let dir = scratch_dir(name);
    let (db, server) = listener_that_lost_a_handler(&dir);
    let error = server.stop().expect_err("the handler thread cannot start");
    assert_eq!(
        os_error(&error),
        Some(EAGAIN),
        "the cause must be the refused handler thread: {error}"
    );
    db.shutdown().expect("the node shuts down");
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_listener_dropped_with_a_failure_reports_it_on_stderr() {
    let name = "a_listener_dropped_with_a_failure_reports_it_on_stderr";
    if std::env::var_os(CHILD).is_none() {
        let output = in_child_output(name);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("client server shutdown failed"),
            "the child must report the failure:\n{stderr}"
        );
        return;
    }
    let dir = scratch_dir(name);
    let (db, server) = listener_that_lost_a_handler(&dir);
    drop(server);
    db.shutdown().expect("the node shuts down");
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_client_listener_that_cannot_accept_fails_and_says_why() {
    let name = "a_client_listener_that_cannot_accept_fails_and_says_why";
    if std::env::var_os(CHILD).is_none() {
        return connect_once_the_child_is_short_of_descriptors(name);
    }
    serve_short_of_descriptors(name, 0);
}

#[test]
fn a_client_connection_that_cannot_be_duplicated_fails_the_listener() {
    let name = "a_client_connection_that_cannot_be_duplicated_fails_the_listener";
    if std::env::var_os(CHILD).is_none() {
        return connect_once_the_child_is_short_of_descriptors(name);
    }
    // The accepted connection takes the last descriptor: its duplicate for shutdown is refused.
    serve_short_of_descriptors(name, 1);
}

#[test]
fn a_server_that_cannot_start_fails_the_open() {
    let name = "a_server_that_cannot_start_fails_the_open";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let dir = scratch_dir(name);
    let transport = bind_then_refuse_threads();
    let result = ReplicatedDb::open_on(&dir, 1, transport, &[], &[], options());
    assert!(
        result.is_err(),
        "opening must fail when the Raft server thread cannot start"
    );
    let error = result.err().expect("the Raft server thread cannot start");
    assert_eq!(
        os_error(&error),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}
