//! The client commands, against a one-node cluster that runs in this process.

#[path = "support/command.rs"]
mod command;
#[path = "support/failure.rs"]
mod failure;
#[path = "support/scratch.rs"]
mod scratch;

use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cluster::{ClientServer, ClusterOptions, ReplicatedDb};
use command::{cmd, ok};
use failure::err;
use scratch::tmp;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().expect("a loopback address")
}

fn wait_until_leader(db: &ReplicatedDb) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !db.is_leader() {
        assert!(Instant::now() < deadline, "the single node should elect itself");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn client_commands_talk_to_a_node() {
    let d = tmp("client");
    let db = Arc::new(
        ReplicatedDb::open(&d.join("node"), 1, loopback(), &[1], &[], ClusterOptions::default())
            .expect("open the node"),
    );
    let gate =
        ClientServer::start(Arc::clone(&db), loopback(), Duration::from_secs(10)).expect("start the client port");
    wait_until_leader(&db);
    let node = gate.local_addr();
    let call = |rest: &str| ok(&format!("client --nodes {node} {rest}"));
    let refused = |rest: &str| {
        cmd(&format!("client --nodes {node} {rest}"))
            .expect_err("the client command should fail")
            .to_string()
    };

    let lp = d.join("in.lp");
    std::fs::write(
        &lp,
        "cpu,host=a usage=1 10\ncpu,host=a usage=3 20\ncpu,host=b usage=8 10\n",
    )
    .expect("write the input");
    assert_eq!(call(&format!("write {}", lp.display())), "wrote 3 points\n");
    let status = call("status");
    assert!(status.starts_with(&format!("{node}: id=1 role=leader ")), "{status}");
    assert_eq!(call("ping"), format!("{node}: PONG\n"));

    let min = i64::MIN;
    let sums = "--measurement cpu --field usage --agg sum";
    let both = format!("cpu,host=a\t{min}\t4\ncpu,host=b\t{min}\t8\n2 rows\n");
    assert_eq!(call(&format!("query {sums}")), both);
    assert_eq!(call(&format!("query {sums} --local 1")), both);
    assert_eq!(
        call(&format!("query {sums} --top 1")),
        format!("cpu,host=b\t{min}\t8\n1 rows\n")
    );
    assert_eq!(
        call("query --measurement cpu --field usage --where host=a --start 15"),
        "cpu,host=a\t20\t3\n1 rows\n"
    );
    assert!(refused("query --start 5 --end 5").starts_with("bad database: invalid query"));

    assert_eq!(
        call("retain --keep 1h"),
        "dropped what ends before -3599999999980 ns since 1970, on every node\n"
    );
    assert_eq!(
        call("retain --keep 1h --measurement nothing"),
        "no data: nothing to drop\n"
    );

    assert_eq!(call("add-learner 2"), "added\n");
    assert_eq!(call("remove-learner 2"), "removed\n");
    let membership = "refused raft: membership change refused: ";
    assert_eq!(refused("remove-learner 2"), format!("{membership}not a learner"));
    assert_eq!(
        refused("add-voter 2"),
        format!("{membership}not a learner, add it as one first")
    );
    assert_eq!(call("peer 9 127.0.0.1:9"), format!("{node}: ok\n"));
    assert_eq!(
        refused("transfer 1"),
        "refused raft: leadership transfer failed: the target is this node"
    );
    assert_eq!(
        refused("transfer 7"),
        "refused raft: leadership transfer failed: the target is not a voter"
    );

    for (args, want) in [
        ("--x 1 status", "unknown flag --x"),
        ("frobnicate", "unknown client command \"frobnicate\""),
        ("", "missing client command"),
        ("peer", "missing node id"),
        ("peer x 127.0.0.1:1", "peer: invalid node id \"x\""),
        ("peer 1", "missing address"),
        ("peer 1 nope", "peer: bad address \"nope\""),
        ("write", "missing line protocol file"),
        ("retain", "missing --keep"),
        ("retain --keep soon", "--keep: invalid duration \"soon\""),
        ("retain --keep 0", "--keep must be more than 0"),
        ("add-voter", "missing node id"),
        ("transfer", "missing node id"),
        ("transfer x", "transfer: invalid node id \"x\""),
        ("add-voter x", "add-voter: invalid node id \"x\""),
        ("query --top z", "--top: invalid number \"z\""),
        ("query --local z", "--local: invalid number \"z\""),
        ("status --timeout-ms z", "--timeout-ms: invalid number \"z\""),
        ("status --patience-ms z", "--patience-ms: invalid number \"z\""),
    ] {
        assert_eq!(refused(args), want, "{args}");
    }
    assert_eq!(err("client status"), "missing --nodes");
    assert_eq!(err("client --nodes nope status"), "--nodes: bad address \"nope\"");
    assert!(refused("write /nonexistent/in.lp").contains("No such file"));

    // A node that is down is reported, and the live one still answers.
    let dead = TcpListener::bind(loopback())
        .expect("bind a port to free")
        .local_addr()
        .expect("the port's address");
    let mixed = format!("client --nodes {dead},{node} --patience-ms 50");
    let mixed_status = ok(&format!("{mixed} status"));
    assert!(
        mixed_status.starts_with(&format!("{dead}: unreachable: ")),
        "{mixed_status}"
    );
    assert!(
        mixed_status.contains(&format!("{node}: id=1 role=leader ")),
        "{mixed_status}"
    );
    let peer_error = err(&format!("{mixed} peer 9 127.0.0.1:9"));
    assert!(peer_error.starts_with("1 of 2 nodes failed:\n"), "{peer_error}");
    assert!(peer_error.contains(&format!("{dead}: unreachable: ")), "{peer_error}");
    assert!(peer_error.contains(&format!("{node}: ok")), "{peer_error}");
    let ping_error = err(&format!("{mixed} ping"));
    assert!(ping_error.starts_with("1 of 2 nodes failed:\n"), "{ping_error}");
    assert!(ping_error.contains(&format!("{dead}: unreachable: ")), "{ping_error}");
    assert!(ping_error.contains(&format!("{node}: PONG")), "{ping_error}");
    let query_error = err(&format!("client --nodes {dead} --patience-ms 50 query"));
    assert!(query_error.contains("refused"), "{query_error}");

    assert_eq!(call("shutdown"), format!("{node}: stopping\n"));
    gate.wait_shutdown();
    drop(db);
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}
