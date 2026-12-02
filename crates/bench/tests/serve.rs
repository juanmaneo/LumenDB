//! `bench serve` as a process: its startup line, its client port, its exit
//! and its secret file.

#[path = "support/command.rs"]
mod command;
#[path = "support/failure.rs"]
mod failure;
#[path = "support/node.rs"]
mod node;
#[path = "support/scratch.rs"]
mod scratch;

use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::time::Duration;

use cluster::{Client, Reply, Request};
use command::{cmd, ok};
use failure::err;
use node::Node;
use scratch::tmp;

fn loopback() -> &'static str {
    "127.0.0.1:0"
}

#[test]
fn serve_runs_a_node_until_a_client_stops_it() {
    let d = tmp("serve-run");
    let mut node = Node::start(&format!(
        "serve --id 1 --dir {} --raft {l} --client {l} --voters 1 --peer 2=127.0.0.1:9 \
         --snapshot-every 5 --snapshot-chunk 64 --timeout-ms 3000",
        d.join("n").display(),
        l = loopback(),
    ));
    assert_eq!(node.id, 1, "the startup line names the node");
    assert_ne!(node.raft, node.client, "the two ports are different");
    let addr: SocketAddr = node.client.parse().expect("the client port is an address");
    let mut client = Client::connect(addr, Duration::from_secs(10)).expect("connect to the node");
    let status = client.call(&Request::Status).expect("ask for the status");
    assert_eq!(status.to_string().matches(" role=").count(), 1, "{status}");
    assert_eq!(
        client.call(&Request::Shutdown).expect("ask the node to stop"),
        Reply::Ok("stopping".to_string())
    );
    let (exit, rest) = node.finish();
    assert!(exit.success(), "the node should exit cleanly: {exit}");
    assert_eq!(rest, "node 1 stopped\n");
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn serve_reports_bad_arguments_and_startup_problems() {
    let d = tmp("serve");
    let dir = d.join("n");
    let base = format!(
        "serve --id 1 --dir {} --raft {l} --client {l}",
        dir.display(),
        l = loopback(),
    );
    for (args, want) in [
        ("serve", "missing --id"),
        ("serve --id z", "--id: invalid node id \"z\""),
        ("serve --id 1", "missing --dir"),
        ("serve --id 1 --dir x", "missing --raft"),
        ("serve --id 1 --dir x --raft nope", "--raft: bad address \"nope\""),
        ("serve --id 1 --dir x --raft 127.0.0.1:0", "missing --client"),
        (
            "serve --id 1 --dir x --raft 127.0.0.1:0 --client nope",
            "--client: bad address \"nope\"",
        ),
    ] {
        assert_eq!(err(args), want, "{args}");
    }
    for (extra, want) in [
        ("--x 1", "unknown flag --x"),
        ("--voters 1,z", "--voters: invalid node id \"z\""),
        ("--peer 2", "--peer expects ID=ADDR, got \"2\""),
        ("--peer z=127.0.0.1:1", "--peer: invalid node id \"z\""),
        ("--peer 2=nope", "--peer: bad address \"nope\""),
        ("--snapshot-every z", "--snapshot-every: invalid number \"z\""),
        ("--snapshot-chunk z", "--snapshot-chunk: invalid number \"z\""),
        ("--timeout-ms z", "--timeout-ms: invalid number \"z\""),
        ("--voters 2,3", "raft: node not in peer set"),
    ] {
        assert_eq!(err(&format!("{base} {extra}")), want, "{extra}");
    }
    let taken = TcpListener::bind("127.0.0.1:0").expect("bind a port to occupy");
    let taken_error = err(&format!(
        "serve --id 1 --dir {} --raft {l} --client {}",
        dir.display(),
        taken.local_addr().expect("the occupied port's address"),
        l = loopback(),
    ));
    assert!(taken_error.contains("in use"), "{taken_error}");
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn a_secret_file_is_read_and_checked() {
    let d = tmp("secret-file");
    let short = d.join("short");
    std::fs::write(&short, "tiny\n").expect("write the short secret");
    let base = format!(
        "serve --id 1 --dir {} --raft {l} --client {l}",
        d.join("n").display(),
        l = loopback(),
    );
    for command in [base.as_str(), "client --nodes 127.0.0.1:1 status"] {
        let too_short = err(&format!("{command} --secret-file {}", short.display()));
        assert!(too_short.starts_with(&short.display().to_string()), "{too_short}");
        assert!(too_short.contains("at least 16 bytes, this one has 4"), "{too_short}");
        let missing = err(&format!("{command} --secret-file {}", d.join("missing").display()));
        assert!(missing.contains("No such file"), "{missing}");
    }
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn serve_and_client_share_a_secret() {
    let d = tmp("secret-run");
    let (good, other) = (d.join("good"), d.join("other"));
    std::fs::write(&good, "a-secret-for-the-bench-tests\n").expect("write the secret");
    std::fs::write(&other, "not-the-secret-of-this-cluster").expect("write the other secret");
    let mut node = Node::start(&format!(
        "serve --id 1 --dir {} --raft {l} --client {l} --voters 1 --secret-file {}",
        d.join("n").display(),
        good.display(),
        l = loopback(),
    ));
    let addr = node.client.clone();
    let flags = |secret: &Path| {
        format!(
            "client --nodes {addr} --timeout-ms 20000 --patience-ms 100 --secret-file {}",
            secret.display()
        )
    };
    assert_eq!(ok(&format!("{} ping", flags(&good))), format!("{addr}: PONG\n"));
    let ping_error = cmd(&format!("{} ping", flags(&other)))
        .expect_err("a node must not answer a client with another secret")
        .to_string();
    assert!(ping_error.starts_with("1 of 1 nodes failed:"), "{ping_error}");
    assert!(ping_error.contains("same secret"), "{ping_error}");
    let other_status = cmd(&format!("{} status", flags(&other))).expect("status reports per node");
    assert!(
        other_status.starts_with(&format!("{addr}: unreachable: ")),
        "{other_status}"
    );
    assert!(cmd(&format!("{} shutdown", flags(&other))).is_err());
    // The node may not have elected itself yet, so the status is not strict.
    let good_status = ok(&format!("{} status", flags(&good)));
    assert!(good_status.contains(": id=1 role="), "{good_status}");
    assert_eq!(ok(&format!("{} shutdown", flags(&good))), format!("{addr}: stopping\n"));
    let (exit, rest) = node.finish();
    assert!(exit.success(), "the node should exit cleanly: {exit}");
    assert_eq!(rest, "node 1 stopped\n");
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}
