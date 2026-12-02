//! Runs the real `bench` binary end to end: its commands, a cluster of
//! processes that fails over and grows, and a cluster that needs a secret.

#[path = "support/node.rs"]
mod node;
#[path = "support/scratch.rs"]
mod scratch;

use std::path::Path;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use node::Node;
use scratch::tmp;

fn bench(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_bench"))
        .args(args)
        .output()
        .expect("run the bench binary")
}

#[test]
fn prints_usage_and_succeeds() {
    let out = bench(&[]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).starts_with("usage: bench"));
}

#[test]
fn reports_errors_with_exit_code_2() {
    let out = bench(&["frobnicate"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).starts_with("error: unknown command"));
}

#[test]
fn generates_and_ingests_a_capture() {
    let dir = tmp("cli-capture");
    let cap_file = dir.join("c.pcapng");
    let db_dir = dir.join("db");
    let cap = cap_file.to_str().expect("the scratch path is UTF-8");
    let db = db_dir.to_str().expect("the scratch path is UTF-8");
    assert!(bench(&["gen-pcap", cap, "--packets", "1000", "--format", "pcapng"])
        .status
        .success());
    let ingested = bench(&["ingest", cap, "--db", db, "--sync", "0"]);
    assert!(ingested.status.success());
    assert!(String::from_utf8_lossy(&ingested.stdout).contains("parsed 1000 packets"));
    let counted = bench(&["query", "--db", db, "--agg", "count"]);
    assert!(String::from_utf8_lossy(&counted.stdout).contains(" rows"));
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}

/// `bench client --nodes NODES REST...`: whether it succeeded, and what it
/// printed on stdout and then on stderr.
fn client(nodes: &str, rest: &[&str]) -> (bool, String) {
    let mut args = vec!["client", "--nodes", nodes];
    args.extend(rest);
    let out = bench(&args);
    let text = String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    (out.status.success(), text)
}

fn client_ok(nodes: &str, rest: &[&str]) -> String {
    let (succeeded, text) = client(nodes, rest);
    assert!(succeeded, "bench client {rest:?} failed: {text}");
    text
}

fn addrs(nodes: &[Node]) -> String {
    nodes.iter().map(|n| n.client.as_str()).collect::<Vec<_>>().join(",")
}

fn leader_id(status: &str) -> u64 {
    let line = status
        .lines()
        .find(|l| l.contains(" role=leader "))
        .expect("the status names a leader");
    let id = line
        .split_whitespace()
        .find_map(|w| w.strip_prefix("id="))
        .expect("the leader line has an id");
    id.parse().expect("the leader id is a number")
}

/// The `query` for the sum of `cpu` usage, answered by all nodes or by one.
fn sum_query(local: bool) -> Vec<&'static str> {
    let mut args = vec!["query", "--measurement", "cpu", "--field", "usage", "--agg", "sum"];
    if local {
        args.extend(["--local", "1"]);
    }
    args
}

fn sum_is(n: u32) -> String {
    format!("cpu,host=a\t{}\t{n}\n1 rows\n", i64::MIN)
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Starts node `id` in `dir` with the ports picked by the system.
fn spawn(dir: &Path, id: u64, extra: &str) -> Node {
    Node::start(&format!(
        "serve --id {id} --dir {} --raft 127.0.0.1:0 --client 127.0.0.1:0 --timeout-ms 5000 {extra}",
        dir.join(id.to_string()).display()
    ))
}

#[test]
fn processes_form_a_cluster_that_replicates_fails_over_and_grows() {
    let dir = tmp("cli-processes");
    let file = |name: &str, text: &str| {
        let path = dir.join(name);
        std::fs::write(&path, text).expect("write the input");
        path.to_str().expect("the scratch path is UTF-8").to_string()
    };
    let first = file("first.lp", "cpu,host=a usage=1 10\ncpu,host=a usage=3 20\n");
    let second = file("second.lp", "cpu,host=a usage=5 30\n");

    // The nodes learn each other's Raft addresses afterwards, so that no port
    // has to be picked before they start.
    let mut nodes: Vec<Node> = (1..=3).map(|id| spawn(&dir, id, "--voters 1,2,3")).collect();
    let mut all = addrs(&nodes);
    for n in &nodes {
        client_ok(&all, &["peer", &n.id.to_string(), &n.raft]);
    }
    assert_eq!(client_ok(&all, &["write", &first]), "wrote 2 points\n");
    assert_eq!(client_ok(&all, &sum_query(false)), sum_is(4));
    for n in &nodes {
        eventually("a node to have the write", || {
            client(&n.client, &sum_query(true)) == (true, sum_is(4))
        });
    }
    let status = client_ok(&all, &["status"]);
    assert_eq!(status.lines().count(), 3, "{status}");
    assert_eq!(status.matches(" role=leader ").count(), 1, "{status}");
    let pong = client_ok(&all, &["ping"]);
    assert_eq!(pong.matches(": PONG\n").count(), 3, "{pong}");

    let heir = (1..=3)
        .find(|&id| id != leader_id(&status))
        .expect("a node that is not the leader");
    assert_eq!(client_ok(&all, &["transfer", &heir.to_string()]), "transferred\n");
    eventually("the heir to lead alone", || {
        let current = client_ok(&all, &["status"]);
        current.matches(" role=leader ").count() == 1 && leader_id(&current) == heir
    });

    let at = nodes
        .iter()
        .position(|n| n.id == heir)
        .expect("the heir is one of the nodes");
    nodes[at].kill().expect("kill the leader");
    // An election can outlast the client's default patience, so wait for it here.
    eventually("the survivors to elect a leader", || {
        client(&all, &["status"]).1.matches(" role=leader ").count() == 1
    });
    assert_eq!(client_ok(&all, &["write", &second]), "wrote 1 points\n");
    assert_eq!(client_ok(&all, &sum_query(false)), sum_is(9));
    let failover_status = client_ok(&all, &["status"]);
    assert_eq!(failover_status.matches("unreachable").count(), 1, "{failover_status}");
    assert_eq!(failover_status.matches(" role=leader ").count(), 1, "{failover_status}");
    let (succeeded, text) = client(&all, &["ping"]);
    assert!(!succeeded && text.contains("1 of 3 nodes failed:"), "{text}");
    assert_eq!(
        (text.matches("unreachable").count(), text.matches(": PONG").count()),
        (1, 2)
    );

    // It comes back from its files, on another port. It is not told where
    // the others are (it saved that); the others are told where it is.
    nodes[at] = spawn(&dir, heir, "--voters 1,2,3");
    all = addrs(&nodes);
    client_ok(&all, &["peer", &heir.to_string(), &nodes[at].raft]);
    eventually("the restarted node to catch up", || {
        client(&nodes[at].client, &sum_query(true)) == (true, sum_is(9))
    });

    // A fourth node joins: first as a learner, a voter once it has caught up.
    let peers: String = nodes.iter().map(|n| format!(" --peer {}={}", n.id, n.raft)).collect();
    nodes.push(spawn(&dir, 4, &peers));
    all = addrs(&nodes);
    client_ok(&all, &["peer", "4", &nodes[3].raft]);
    assert_eq!(client_ok(&all, &["add-learner", "4"]), "added\n");
    eventually("the learner to be made a voter", || client(&all, &["add-voter", "4"]).0);
    eventually("every node to list four voters", || {
        let current = client_ok(&all, &["status"]);
        current.matches(" voters=1,2,3,4 ").count() == 4
    });
    eventually("the new voter to have the data", || {
        client(&nodes[3].client, &sum_query(true)) == (true, sum_is(9))
    });

    let stopped = client_ok(&all, &["shutdown"]);
    assert_eq!(stopped.matches(": stopping").count(), 4, "{stopped}");
    for n in &mut nodes {
        let (exit, rest) = n.finish();
        assert!(exit.success(), "node {} should exit cleanly: {exit}", n.id);
        assert_eq!(rest, format!("node {} stopped\n", n.id));
    }
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}

/// A client that is quick to give up, with this secret file (or none).
fn quick(nodes: &str, secret: Option<&str>, rest: &[&str]) -> (bool, String) {
    let mut args = vec!["--timeout-ms", "300", "--patience-ms", "100"];
    if let Some(file) = secret {
        args.extend(["--secret-file", file]);
    }
    args.extend(rest);
    client(nodes, &args)
}

#[test]
fn processes_with_a_secret_answer_only_those_who_have_it() {
    let dir = tmp("cli-secure");
    let file = |name: &str, text: &str| {
        let path = dir.join(name);
        std::fs::write(&path, text).expect("write the input");
        path.to_str().expect("the scratch path is UTF-8").to_string()
    };
    let (secret, other) = (
        file("secret", "the-secret-of-this-cluster\n"),
        file("other", "not-this-cluster-s-secret"),
    );
    let lp = file("in.lp", "cpu,host=a usage=1 10\ncpu,host=a usage=3 20\n");

    let mut nodes: Vec<Node> = (1..=3)
        .map(|id| spawn(&dir, id, &format!("--voters 1,2,3 --secret-file {secret}")))
        .collect();
    let all = addrs(&nodes);
    let with = |rest: &[&str]| {
        let mut args = vec!["--secret-file", secret.as_str()];
        args.extend(rest);
        client_ok(&all, &args)
    };
    for n in &nodes {
        with(&["peer", &n.id.to_string(), &n.raft]);
    }
    // The nodes elect a leader and replicate to each other over connections
    // that are authenticated, too.
    assert_eq!(with(&["write", &lp]), "wrote 2 points\n");
    assert_eq!(with(&sum_query(false)), sum_is(4));
    for n in &nodes {
        eventually("a node to have the write", || {
            let mut args = vec!["--secret-file", secret.as_str()];
            args.extend(sum_query(true));
            client(&n.client, &args) == (true, sum_is(4))
        });
    }
    assert_eq!(with(&["ping"]).matches(": PONG\n").count(), 3);

    // Without the secret, or with another, nothing is answered, and nothing
    // is changed: not even a stop.
    for given in [None, Some(other.as_str())] {
        for rest in [&["ping"][..], &["write", &lp], &["shutdown"]] {
            let (succeeded, text) = quick(&all, given, rest);
            assert!(!succeeded, "{rest:?} with {given:?} worked: {text}");
            if given.is_some() {
                assert!(text.contains("same secret"), "{rest:?}: {text}");
            }
        }
        // (`status` says what each node answered, and is not strict)
        let (succeeded, status_text) = quick(&all, given, &["status"]);
        assert!(
            succeeded && status_text.matches("unreachable: ").count() == 3,
            "{status_text}"
        );
    }
    assert_eq!(with(&["ping"]).matches(": PONG\n").count(), 3);
    assert_eq!(with(&sum_query(false)), sum_is(4));

    assert_eq!(with(&["shutdown"]).matches(": stopping").count(), 3);
    for n in &mut nodes {
        let (exit, _) = n.finish();
        assert!(exit.success(), "node {} should exit cleanly: {exit}", n.id);
    }
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}
