//! A transport that cannot start its threads reports it through the public API.
//!
//! Each test runs again in a child process, whose thread limit is lowered with
//! `prlimit`, so the next thread it starts is refused by the operating system
//! with `EAGAIN`.

use lumen_raft::{NetOptions, Transport};
use std::io;
use std::net::TcpStream;
use std::process::Command;
use std::time::Duration;

const CHILD: &str = "LUMEN_SPAWN_CHILD";
/// The Linux error of a thread or process that the user may not start.
const EAGAIN: i32 = 11;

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

fn listen() -> std::net::SocketAddr {
    "127.0.0.1:0".parse().expect("a socket address")
}

#[test]
fn a_transport_whose_acceptor_cannot_start_does_not_bind() {
    let name = "a_transport_whose_acceptor_cannot_start_does_not_bind";
    if std::env::var_os(CHILD).is_none() {
        return in_child(name);
    }
    refuse_new_threads();
    let Err(error) = Transport::bind(listen(), NetOptions::default()) else {
        panic!("binding must fail when the acceptor thread cannot start");
    };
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
    let Err(stopped) = transport.recv_timeout(Duration::from_secs(10)) else {
        panic!("the transport must stop when its acceptor fails");
    };
    let failure = stopped.failure().expect("the stop must carry the failure");
    let cause = failure.io_error().map(io::Error::raw_os_error);
    assert_eq!(
        cause,
        Some(Some(EAGAIN)),
        "the cause must be the refused thread: {failure}"
    );
}
