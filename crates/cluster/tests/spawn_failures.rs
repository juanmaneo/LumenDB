//! A node that cannot start its threads fails to open, through the public API.
//!
//! The test runs again in a child process. The child binds the transport first
//! (its acceptor is a thread too), then lowers its own thread limit with
//! `prlimit`, so the next thread that the node starts is refused by the
//! operating system with `EAGAIN`.

use lumen_cluster::{ClientServer, ClusterOptions, ReplicatedDb};
use raft::{NetOptions, ServerOptions, Transport};
use std::error::Error as StdError;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

const CHILD: &str = "LUMEN_SPAWN_CHILD";
/// The Linux error of a thread or process that the user may not start.
const EAGAIN: i32 = 11;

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
}

/// Lowers the thread limit of this process to one. Only the threads that
/// start after this call are refused.
fn refuse_new_threads() {
    let status = Command::new("prlimit")
        .arg(format!("--pid={}", std::process::id()))
        .arg("--nproc=1")
        .status()
        .expect("prlimit (util-linux) runs");
    assert!(status.success(), "prlimit must lower the thread limit");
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
    let Err(error) = ReplicatedDb::open_on(&dir, 1, transport, &[], &[(2, peer)], options()) else {
        panic!("opening must fail when the writer of a peer cannot start");
    };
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
    let Err(error) = ClientServer::start_with(Arc::new(db), listen, Duration::from_secs(1), None) else {
        panic!("starting the client server must fail when its acceptor thread cannot start");
    };
    assert_eq!(
        os_error(&error),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_client_connection_whose_handler_cannot_start_fails_the_listener() {
    let name = "a_client_connection_whose_handler_cannot_start_fails_the_listener";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let dir = scratch_dir(name);
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("a socket address");
    let db = Arc::new(ReplicatedDb::open(&dir, 1, listen, &[1], &[], options()).expect("the node opens"));
    let server = ClientServer::start(db.clone(), listen, Duration::from_secs(1)).expect("the client listener starts");
    refuse_new_threads();

    let _client = std::net::TcpStream::connect(server.local_addr()).expect("the client connects");
    server.wait_shutdown();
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
fn a_server_that_cannot_start_fails_the_open() {
    let name = "a_server_that_cannot_start_fails_the_open";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    let dir = scratch_dir(name);
    let transport = bind_then_refuse_threads();
    let Err(error) = ReplicatedDb::open_on(&dir, 1, transport, &[], &[], options()) else {
        panic!("opening must fail when the Raft server thread cannot start");
    };
    assert_eq!(
        os_error(&error),
        Some(EAGAIN),
        "the cause must be the refused thread: {error}"
    );
    // Best-effort: the directory is in the temp dir and a leftover is harmless.
    let _ = fs::remove_dir_all(&dir);
}
