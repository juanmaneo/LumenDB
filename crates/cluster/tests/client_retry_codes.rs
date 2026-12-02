//! The retryable codes of the client protocol: a write that cannot commit
//! times out, and a write during a leadership transfer is not ready.

use lumen_cluster::client::{execute, Request};
use lumen_cluster::{ClusterOptions, Code, ReplicatedDb, Reply};
use raft::{NetOptions, NodeId, ServerOptions, Transport};
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};
use tsvdb::DbOptions;

const LONG: Duration = Duration::from_secs(20);

fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("cluster-retry-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn fast() -> ClusterOptions {
    let mut db = DbOptions::default();
    db.kv.background = false;
    ClusterOptions {
        raft: ServerOptions {
            tick: Duration::from_millis(4),
            snapshot_every: 0,
            net: NetOptions {
                retry_after: Duration::from_millis(10),
                ..NetOptions::default()
            },
        },
        election_timeout: (50, 100),
        heartbeat: 3,
        snapshot_chunk: raft::node::SNAPSHOT_CHUNK,
        db,
    }
}

/// Three voters, all up, with a leader elected. Every transport is bound
/// before any node opens, so every address is known to every node.
fn three_voters(name: &str) -> Vec<ReplicatedDb> {
    let opts = fast();
    let dir = tmpdir(name);
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let transports: Vec<(NodeId, Transport)> = (1..=3)
        .map(|id| {
            (
                id,
                Transport::bind(loopback, opts.raft.net.clone()).expect("a loopback transport binds"),
            )
        })
        .collect();
    let peers: Vec<(NodeId, SocketAddr)> = transports.iter().map(|(id, t)| (*id, t.local_addr())).collect();
    let voters = [1, 2, 3];
    let nodes: Vec<ReplicatedDb> = transports
        .into_iter()
        .map(|(id, transport)| {
            let node_dir = dir.join(id.to_string());
            ReplicatedDb::open_on(&node_dir, id, transport, &voters, &peers, opts.clone()).expect("the node opens")
        })
        .collect();
    let start = Instant::now();
    while !nodes.iter().any(ReplicatedDb::is_leader) {
        assert!(start.elapsed() < LONG, "a leader must be elected");
        thread::sleep(Duration::from_millis(2));
    }
    nodes
}

#[test]
fn a_write_that_cannot_commit_times_out() -> Result<(), Box<dyn std::error::Error>> {
    let mut nodes = three_voters("timeout");
    let leader = nodes.iter().position(ReplicatedDb::is_leader).expect("a leader");
    let leader = nodes.swap_remove(leader);
    for follower in nodes {
        follower.shutdown()?;
    }
    let reply = execute(
        &leader,
        &Request::Write("cpu usage=1".to_string()),
        Duration::from_millis(100),
    );
    assert!(
        matches!(
            reply,
            Reply::Err {
                code: Code::Timeout,
                ..
            }
        ),
        "without a majority the write must time out, got {reply:?}"
    );
    leader.shutdown()?;
    Ok(())
}

#[test]
fn a_write_during_a_leadership_transfer_is_not_ready() -> Result<(), Box<dyn std::error::Error>> {
    let mut nodes = three_voters("not-ready");
    let leader = nodes.iter().position(ReplicatedDb::is_leader).expect("a leader");
    let leader = nodes.swap_remove(leader);
    let target = nodes.first().expect("a follower").id();
    for follower in nodes {
        follower.shutdown()?;
    }
    leader.server().node().transfer_leadership(target)?;
    let reply = execute(&leader, &Request::Write("cpu usage=1".to_string()), LONG);
    assert!(
        matches!(
            reply,
            Reply::Err {
                code: Code::NotReady,
                ..
            }
        ),
        "a transfer under way must refuse writes as not ready, got {reply:?}"
    );
    leader.shutdown()?;
    Ok(())
}
