//! The replicated database: writes, reads and failover, through the public API.

use flashkv::env::{FaultEnv, OsEnv};
use lumen_cluster::*;
use raft::{Message, NetOptions, NodeId, NodeState, ServerOptions, Snapshot, Transport};
use std::fs;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tsvdb::{lineproto, DbOptions, FieldValue, Point, Query, Row};

const LONG: Duration = Duration::from_secs(20);

fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("cluster-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

fn any_local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

/// A transport on `addr`, retried while something else is on it for a
/// moment (a connection of another test may hold the port).
fn bind_again(addr: SocketAddr, opts: &ClusterOptions) -> Transport {
    wait_until("the address", || Transport::bind(addr, opts.raft.net.clone()).ok())
}

fn fast(snapshot_every: u64) -> ClusterOptions {
    let mut db = DbOptions::default();
    db.kv.background = false;
    ClusterOptions {
        raft: ServerOptions {
            tick: Duration::from_millis(4),
            snapshot_every,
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

fn wait_until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(start.elapsed() < LONG, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Nodes `1..=voters` that start a cluster, and `spare` more that wait
/// to be added; every node knows every address.
struct Cluster {
    dir: PathBuf,
    addrs: Vec<(NodeId, SocketAddr)>,
    voters: Vec<NodeId>,
    opts: ClusterOptions,
    nodes: Vec<Option<ReplicatedDb>>,
}

impl Cluster {
    fn start(name: &str, voters: u64, spare: u64, opts: ClusterOptions) -> Cluster {
        let ids: Vec<NodeId> = (1..=voters + spare).collect();
        // Bound now and kept, so that no other test can take the ports.
        let transports: Vec<Transport> = (ids.iter())
            .map(|_| Transport::bind(any_local(), opts.raft.net.clone()).unwrap())
            .collect();
        let mut c = Cluster {
            dir: tmpdir(name),
            addrs: ids
                .iter()
                .zip(&transports)
                .map(|(&id, t)| (id, t.local_addr()))
                .collect(),
            voters: (1..=voters).collect(),
            opts,
            nodes: Vec::new(),
        };
        c.nodes = ids.iter().zip(transports).map(|(&id, t)| Some(c.open(id, t))).collect();
        c
    }

    fn open(&self, id: NodeId, transport: Transport) -> ReplicatedDb {
        let voters = if self.voters.contains(&id) {
            &self.voters[..]
        } else {
            &[]
        };
        let dir = self.dir.join(id.to_string());
        ReplicatedDb::open_on(&dir, id, transport, voters, &self.addrs, self.opts.clone()).unwrap()
    }

    fn node(&self, id: NodeId) -> &ReplicatedDb {
        self.nodes[(id - 1) as usize].as_ref().unwrap()
    }

    fn up(&self) -> impl Iterator<Item = &ReplicatedDb> {
        self.nodes.iter().flatten()
    }

    fn stop(&mut self, id: NodeId) {
        self.nodes[(id - 1) as usize].take().unwrap().shutdown().unwrap();
    }

    fn restart(&mut self, id: NodeId) {
        let transport = bind_again(self.addrs[(id - 1) as usize].1, &self.opts);
        self.nodes[(id - 1) as usize] = Some(self.open(id, transport));
    }

    fn leader(&self) -> &ReplicatedDb {
        wait_until("one leader", || {
            let mut leaders = self.up().filter(|n| n.is_leader());
            let first = leaders.next()?;
            leaders.next().is_none().then_some(first)
        })
    }

    /// Writes through the leader, retrying while the cluster settles.
    fn write(&self, text: &str) -> usize {
        wait_until("a write", || self.leader().write_lines(text, LONG).ok())
    }

    /// Keeps `keep` ns through the leader, retrying while the cluster settles.
    fn retain(&self, measurement: Option<&str>, keep: i64) -> Option<i64> {
        wait_until("a retention", || self.leader().retain(measurement, keep, LONG).ok())
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.nodes.clear();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn usage(host: &str) -> Query {
    Query::new("cpu", "usage").filter("host", host)
}

/// The rows of `q` on every node that is up, once all have `want` rows.
fn same_everywhere(c: &Cluster, q: &Query, want: usize) -> Vec<Row> {
    let rows = wait_until("the copies to converge", || {
        let all: Vec<Vec<Row>> = c.up().map(|n| n.query(q).unwrap()).collect();
        all.iter().all(|r| r.len() == want).then_some(all)
    });
    assert!(rows.windows(2).all(|w| w[0] == w[1]), "the copies differ: {rows:?}");
    rows.into_iter().next().unwrap()
}

#[test]
fn writes_go_through_the_leader_and_reach_every_copy() {
    let c = Cluster::start("replicate", 3, 0, fast(0));
    let leader = c.leader();
    assert_eq!(c.write("cpu,host=a usage=1 10\ncpu,host=a usage=2 20\n"), 2);
    let first = same_everywhere(&c, &usage("a"), 2);
    assert_eq!(first[0].value, FieldValue::Float(1.0));
    // A follower does not take writes, and says who does.
    let follower = c.up().find(|n| n.id() != leader.id()).unwrap();
    let refused = follower.write_lines("cpu,host=a usage=3 30", LONG).unwrap_err();
    let hint = format!("raft: not leader (leader hint: Some({}))", leader.id());
    assert_eq!(refused.to_string(), hint);
    // Points without a timestamp get the leader's time, the same everywhere.
    assert_eq!(c.write("cpu,host=b usage=5\ncpu,host=b usage=6\n"), 2);
    let second = same_everywhere(&c, &usage("b"), 1);
    assert!(second[0].ts > 1_000_000_000_000_000_000, "{second:?}");
    // Text that is no line protocol never reaches the log; none is a no-op.
    let before = leader.server().node().commit_index();
    let bad_line = leader.write_lines("not a point", LONG).unwrap_err();
    assert!(bad_line.to_string().starts_with("database: line 1"), "{bad_line}");
    assert_eq!(leader.write_lines("\n\n", LONG).unwrap(), 0);
    assert_eq!(leader.server().node().commit_index(), before);
    // The consistent read is the leader's, and sees the last write at once.
    let q = usage("b");
    assert_eq!(leader.query_consistent(&q, LONG).unwrap().len(), 1);
    let stale = follower.query_consistent(&q, LONG).unwrap_err();
    assert_eq!(stale.to_string(), hint);

    let point = Point::new("cpu")
        .tag("host", "p")
        .field("usage", FieldValue::Float(7.0));
    assert_eq!(leader.write_points(&[point.clone(), point.at(5)], LONG).unwrap(), 2);
    assert_eq!(leader.write_points(&[], LONG).unwrap(), 0);
    same_everywhere(&c, &usage("p"), 2);

    let invalid = leader.query(&q.clone().range(5, 5)).unwrap_err();
    assert!(invalid.to_string().starts_with("database: invalid query"), "{invalid}");
    assert_eq!(leader.stats().refused_entries, 0);
    assert_eq!(leader.id(), leader.server().node().id());
    assert!(leader.local_addr().port() > 0);
    assert!(leader.db().measurements().contains(&"cpu".to_string()));
}

#[test]
fn a_write_the_database_refuses_is_refused_on_every_node() {
    let c = Cluster::start("refuse", 3, 0, fast(0));
    c.write("cpu,host=a usage=1 10");
    // The field is a float; an integer is parsed fine and refused when
    // applied, on every node alike.
    let leader = c.leader();
    let err = leader.write_lines("cpu,host=a usage=2i 20", LONG).unwrap_err();
    assert!(err.to_string().starts_with("write refused: schema conflict"), "{err}");
    wait_until("every node to refuse it", || {
        c.up().all(|n| n.stats().refused_entries == 1).then_some(())
    });
    assert_eq!(same_everywhere(&c, &usage("a"), 1).len(), 1);

    assert_eq!(c.write("cpu,host=a usage=3 30"), 1);
    same_everywhere(&c, &usage("a"), 2);
    assert!(leader.server().failure().is_none());
}

#[test]
fn retention_is_decided_by_the_leader_and_done_by_every_node() {
    let c = Cluster::start("retain", 3, 0, fast(0));
    let leader = c.leader();
    let hour = 3_600_000_000_000;

    assert_eq!(c.retain(None, hour), None);
    let before = leader.server().node().commit_index();
    assert_eq!(c.retain(None, hour), None);
    assert_eq!(leader.server().node().commit_index(), before);
    // The first points are 25 hours older than the second, and long ago:
    // the cutoff goes by the newest point, not by the clock.
    c.write("cpu,host=a usage=1 1000000000000\ncpu,host=a usage=2 90000000000000\n");
    c.write("mem,host=a free=3u 1000000000000\n");
    assert_eq!(c.retain(Some("cpu"), hour), Some(24 * hour));
    let rows = same_everywhere(&c, &usage("a"), 1);
    assert_eq!(rows[0].ts, 90_000_000_000_000);
    same_everywhere(&c, &Query::new("mem", "free"), 1);

    assert_eq!(c.retain(None, hour), Some(24 * hour));
    same_everywhere(&c, &Query::new("mem", "free"), 0);
    same_everywhere(&c, &usage("a"), 1);
    // Only the leader decides, and the time to keep is a positive time.
    let follower = c.up().find(|n| n.id() != leader.id()).unwrap();
    let not_leader = follower.retain(None, hour, LONG).unwrap_err();
    assert!(not_leader.to_string().starts_with("raft: not leader"), "{not_leader}");
    let invalid = leader.retain(None, 0, LONG).unwrap_err();
    assert!(invalid.to_string().starts_with("database: invalid query"), "{invalid}");
    assert_eq!(leader.stats().refused_entries, 0);
}

#[test]
fn a_node_that_is_restarted_catches_up_and_does_not_apply_twice() {
    let mut c = Cluster::start("restart", 3, 0, fast(0));
    c.write("cpu,host=a usage=1 10\ncpu,host=a usage=2 20\n");
    same_everywhere(&c, &usage("a"), 2);
    let victim = c.up().find(|n| !n.is_leader()).unwrap().id();
    let first = wait_until("the first entry applied", || {
        let s = c.node(victim).stats();
        (s.applied_entries == 1).then_some(s)
    });
    assert_eq!(first.applied_entries, 1);
    c.stop(victim);
    c.write("cpu,host=a usage=3 30");
    c.restart(victim);
    same_everywhere(&c, &usage("a"), 3);
    // The note said it had the first entry: only the new one was applied.
    let after = wait_until("the restarted node caught up", || {
        let now = c.node(victim).stats();
        (now.applied_entries == 1 && now.applied_index > first.applied_index).then_some(now)
    });
    assert_eq!(after.applied_entries, 1, "{after:?}");
    assert!(after.applied_index > first.applied_index);
    // A node that lost its note replays the log, with the same result.
    c.stop(victim);
    fs::remove_file(c.dir.join(victim.to_string()).join("applied")).unwrap();
    c.restart(victim);
    same_everywhere(&c, &usage("a"), 3);
    wait_until("the replay", || {
        (c.node(victim).stats().applied_entries == 2).then_some(())
    });
}

#[test]
fn a_new_node_is_brought_up_from_a_snapshot() {
    for (name, chunk) in [("snapshot-chunks", 16), ("snapshot-whole", 0)] {
        brought_up_from_a_snapshot(name, chunk);
    }
}

fn brought_up_from_a_snapshot(name: &str, snapshot_chunk: usize) {
    let opts = ClusterOptions {
        snapshot_chunk,
        ..fast(3)
    };
    let c = Cluster::start(name, 3, 1, opts);
    for t in 1..=12 {
        c.write(&format!("cpu,host=a usage={t} {t}\n"));
    }
    let leader = c.leader();
    wait_until("a snapshot", || {
        (leader.server().node().snapshot_index() > 0).then_some(())
    });
    leader.server().node().add_learner(4).unwrap();
    let newcomer = c.node(4);
    wait_until("the newcomer to restore", || {
        (newcomer.stats().restores >= 1).then_some(())
    });
    same_everywhere(&c, &usage("a"), 12);
    wait_until("promotion", || leader.server().node().add_voter(4).ok());
    wait_until("the new configuration", || {
        c.up()
            .all(|n| n.server().node().voters() == vec![1, 2, 3, 4])
            .then_some(())
    });

    c.write("cpu,host=a usage=99 99");
    same_everywhere(&c, &usage("a"), 13);
    assert_eq!(newcomer.stats().refused_entries, 0);
}

#[test]
fn leadership_is_handed_over_on_request_and_writes_follow_it() {
    let c = Cluster::start("handover", 3, 0, fast(0));
    c.write("cpu,host=a usage=1 10\n");
    let old = c.leader();
    let target = c.up().find(|n| n.id() != old.id()).unwrap().id();
    let asked = client::execute(old, &Request::Transfer(target), LONG);
    assert_eq!(asked, Reply::Ok("transferred".to_string()));
    assert_eq!(c.leader().id(), target);

    c.write("cpu,host=a usage=2 20\n");
    same_everywhere(&c, &usage("a"), 2);
    let err = old.write_lines("cpu,host=a usage=3 30", LONG).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("raft: not leader (leader hint: Some({target}))")
    );
}

#[test]
fn the_cluster_survives_losing_its_leader() {
    let mut c = Cluster::start("failover", 3, 0, fast(0));
    c.write("cpu,host=a usage=1 10");
    let old = c.leader().id();
    c.stop(old);

    assert_eq!(c.write("cpu,host=a usage=2 20"), 1);
    same_everywhere(&c, &usage("a"), 2);
    c.restart(old);
    same_everywhere(&c, &usage("a"), 2);
    assert_ne!(c.leader().server().node().role(), NodeState::Follower);
}

#[test]
fn a_database_that_fails_stops_the_node() {
    let dir = tmpdir("failing");
    let fault = Arc::new(FaultEnv::new(Arc::new(OsEnv)));
    let mut opts = fast(0);
    opts.db.kv.env = fault.clone();
    let node = ReplicatedDb::open(&dir, 1, free_addr(), &[1], &[], opts).unwrap();
    wait_until("leadership", || node.is_leader().then_some(()));
    assert_eq!(node.write_lines("cpu,host=a usage=1 10", LONG).unwrap(), 1);
    fault.fail_after(0);
    // The entry commits, but this node cannot write it: it stops.
    let err = node.write_lines("cpu,host=a usage=2 20", LONG).unwrap_err();
    assert!(matches!(err, Error::Server(raft::server::Error::Failed(_))), "{err}");
    let why = node.server().failure().unwrap();
    assert!(
        matches!(why.as_ref(), raft::server::Error::App(tsvdb::Error::Kv(_))),
        "{why}"
    );
    drop(node);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_snapshot_reports_a_deferred_database_flush_failure() {
    let first = "cpu,host=a usage=1 10";
    let second = "cpu,host=a usage=2 20";
    let calibration_dir = tmpdir("snapshot-dump-calibration");
    let calibration_env = Arc::new(FaultEnv::new(Arc::new(OsEnv)));
    let mut calibration_opts = fast(1).db;
    calibration_opts.flush_points = 2;
    calibration_opts.chunk_points = 0;
    calibration_opts.kv.env = calibration_env.clone();
    let calibration = tsvdb::Db::open(&calibration_dir, calibration_opts.clone()).unwrap();
    calibration.write_lines(first).unwrap();
    calibration.dump().unwrap();
    let before_second_write = calibration_env.ops();
    calibration.write_lines(second).unwrap();
    let write_operations = calibration_env.ops() - before_second_write;
    drop(calibration);
    fs::remove_dir_all(&calibration_dir).unwrap();
    assert!(write_operations > 0);
    let fail_after = (0..write_operations)
        .find(|&offset| {
            let candidate_dir = tmpdir(&format!("snapshot-dump-candidate-{offset}"));
            let candidate_env = Arc::new(FaultEnv::new(Arc::new(OsEnv)));
            calibration_opts.kv.env = candidate_env.clone();
            let candidate = tsvdb::Db::open(&candidate_dir, calibration_opts.clone()).unwrap();
            candidate.write_lines(first).unwrap();
            candidate.dump().unwrap();
            candidate_env.fail_after(offset);
            let write_result = candidate.write_lines(second);
            let dump_result = candidate.dump();

            let deferred = write_result.is_ok() && dump_result.is_err();
            drop(candidate);
            fs::remove_dir_all(&candidate_dir).unwrap();
            deferred
        })
        .expect("a flush operation must fail after the durable WAL append");

    let dir = tmpdir("snapshot-dump-fault");
    let fault = Arc::new(FaultEnv::new(Arc::new(OsEnv)));
    let mut opts = fast(1);
    opts.db.flush_points = 2;
    opts.db.chunk_points = 0;
    opts.db.kv.env = fault.clone();
    let node = ReplicatedDb::open(&dir, 1, free_addr(), &[1], &[], opts).unwrap();
    wait_until("leadership", || node.is_leader().then_some(()));
    assert_eq!(node.write_lines(first, LONG).unwrap(), 1);
    wait_until("the first snapshot", || {
        (node.server().node().snapshot_index() > 0).then_some(())
    });
    fault.fail_after(fail_after);
    // Under load the background fault can surface while the write itself is
    // still being applied: the write then reports the node failure instead of
    // succeeding. Either outcome is legitimate; the sticky failure checked
    // below must be the background flush fault in both.
    let write = node.write_lines(second, LONG);
    assert!(
        matches!(write, Ok(1) | Err(Error::Server(raft::server::Error::Failed(_)))),
        "the second write must commit or report the node failure: {write:?}"
    );

    let failure = wait_until("the deferred snapshot failure", || node.server().failure());
    assert!(
        matches!(
            failure.as_ref(),
            raft::server::Error::App(tsvdb::Error::Kv(flashkv::Error::Background(_)))
        ),
        "{failure}"
    );
    drop(node);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn opening_reports_what_is_wrong() {
    let dir = tmpdir("open-errors");
    fs::create_dir_all(&dir).unwrap();
    let open = |d: &Path, id, listen: SocketAddr, voters: &[NodeId]| {
        let opened = ReplicatedDb::open(d, id, listen, voters, &[], fast(0));
        opened.err().unwrap().to_string()
    };

    fs::write(dir.join("file"), b"x").unwrap();
    let under_file = open(&dir.join("file").join("n"), 1, free_addr(), &[1]);
    assert!(under_file.starts_with("io: "), "{under_file}");

    let raft_clash = dir.join("a");
    fs::create_dir_all(&raft_clash).unwrap();
    fs::write(raft_clash.join("raft"), b"x").unwrap();
    assert!(open(&raft_clash, 1, free_addr(), &[1]).starts_with("raft: "));
    let db_clash = dir.join("b");
    fs::create_dir_all(&db_clash).unwrap();
    fs::write(db_clash.join("db"), b"x").unwrap();
    assert!(open(&db_clash, 1, free_addr(), &[1]).starts_with("database: "));

    let not_a_peer = open(&dir.join("c"), 9, free_addr(), &[1, 2]);
    assert_eq!(not_a_peer, "raft: node not in peer set");
    // The address is not this machine's.
    let elsewhere: SocketAddr = "192.0.2.1:0".parse().unwrap();
    assert!(open(&dir.join("d"), 1, elsewhere, &[1]).starts_with("io: "));

    for (e, want) in [
        (Error::from(raft::Error::Timeout), "raft: timed out"),
        (
            Error::from(io::Error::new(io::ErrorKind::StorageFull, "full")),
            "io: full",
        ),
        (
            Error::Rejected(tsvdb::Error::Schema("no".into())),
            "write refused: schema conflict: no",
        ),
        (
            Error::from(tsvdb::Error::Query("q".into())),
            "database: invalid query: q",
        ),
    ] {
        assert_eq!(e.to_string(), want);
    }
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn shutdown_reports_a_note_it_cannot_write() {
    let dir = tmpdir("note-error");
    let node = ReplicatedDb::open(&dir, 1, free_addr(), &[1], &[], fast(0)).unwrap();
    // The note cannot be written where a directory is in the way...
    fs::create_dir_all(dir.join("applied.tmp")).unwrap();
    let blocked = node.shutdown().unwrap_err();
    assert!(blocked.to_string().starts_with("io: "), "{blocked}");
    // ... nor put in place where a directory that is not empty is.
    fs::remove_dir(dir.join("applied.tmp")).unwrap();
    fs::create_dir_all(dir.join("applied")).unwrap();
    fs::write(dir.join("applied").join("x"), b"x").unwrap();
    let occupied = node.shutdown().unwrap_err();
    assert!(occupied.to_string().starts_with("io: "), "{occupied}");
    drop(node);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn peers_survive_a_restart() {
    let dir = tmpdir("peers");
    let (two, three, four) = (addr("127.0.0.1:7002"), addr("127.0.0.1:7003"), addr("127.0.0.1:7004"));
    let peers = |node: &ReplicatedDb| node.server().transport().peers();
    let open = |known: &[(NodeId, SocketAddr)]| ReplicatedDb::open(&dir, 1, any_local(), &[1], known, fast(0));
    let first = open(&[(2, two)]).unwrap();
    assert_eq!(peers(&first), [(2, two)].into());

    first.set_peer(3, three).unwrap();
    assert_eq!(peers(&first), [(2, two), (3, three)].into());
    drop(first);

    let saved = open(&[]).unwrap();
    assert_eq!(peers(&saved), [(2, two), (3, three)].into());
    drop(saved);
    // What the node is told wins over what it saved, and is saved too.
    let told = open(&[(3, four)]).unwrap();
    assert_eq!(peers(&told), [(2, two), (3, four)].into());
    drop(told);

    // A damaged file is the same as none.
    fs::write(dir.join("peers"), b"junk").unwrap();
    let damaged = open(&[(5, two)]).unwrap();
    assert_eq!(peers(&damaged), [(5, two)].into());
    // Saving can fail: the address is in use anyway, and the error says so.
    fs::create_dir_all(dir.join("peers.tmp")).unwrap();
    let unsaved = damaged.set_peer(6, three).unwrap_err();
    assert!(unsaved.to_string().starts_with("io: "), "{unsaved}");
    assert_eq!(peers(&damaged), [(5, two), (6, three)].into());
    drop(damaged);

    let refused = open(&[(7, four)]).err().unwrap().to_string();
    assert!(refused.starts_with("io: "), "{refused}");
    let _ = fs::remove_dir_all(dir);
}

/// Sends a snapshot to `node` as a leader would, from node 9 (which the
/// node does not know) in a term above its own. The transport is returned:
/// dropping it can cut the message short.
fn send_snapshot(node: &ReplicatedDb, index: u64, data: Vec<u8>) -> Transport {
    let sender = Transport::bind(any_local(), NetOptions::default()).unwrap();
    sender.set_peer(node.id(), node.local_addr()).unwrap();
    let snapshot = Snapshot {
        index,
        term: 1,
        voters: vec![1],
        data,
    };
    let msg = Message::install_snapshot(9, node.id(), 1_000, Arc::new(snapshot), 0);
    sender.send(&msg).unwrap();
    sender
}

#[test]
fn refusals_nobody_asks_for_are_kept_up_to_a_bound() {
    let c = Cluster::start("evict", 1, 0, fast(0));
    c.write("cpu,host=a usage=1 10");
    let leader = c.leader();
    // Proposed through the server, so that no writer waits for the refusals.
    let mut last = 0;
    for ts in 0..1025 {
        last = leader
            .server()
            .propose(format!("cpu,host=a usage=2i {ts}\n").into_bytes())
            .unwrap();
    }
    leader.server().wait_applied(last, LONG).unwrap();
    assert_eq!(leader.stats().refused_entries, 1025);
    assert_eq!(c.write("cpu,host=a usage=3 30"), 1);
    assert_eq!(same_everywhere(&c, &usage("a"), 2).len(), 2);
}

#[test]
fn a_snapshot_that_cannot_be_read_stops_the_node() {
    for (name, data) in [
        ("snapshot-bad-compression", b"\xff garbage".to_vec()),
        ("snapshot-bad-text", flashkv::lz::compress(b"not line protocol")),
    ] {
        let c = Cluster::start(name, 1, 0, fast(0));
        let node = c.node(1);
        let _sender = send_snapshot(node, 50, data);
        wait_until("the node to stop", || node.server().failure());
        assert_eq!(node.stats().restores, 0, "{name}");
    }
}

#[test]
fn a_snapshot_from_a_leader_replaces_the_database() {
    let c = Cluster::start("snapshot-restore", 1, 0, fast(0));
    let node = c.node(1);
    let _sender = send_snapshot(node, 50, flashkv::lz::compress(b"cpu,host=z usage=9 90\n"));
    node.server().wait_applied(50, LONG).unwrap();
    assert_eq!(node.stats().restores, 1);
    assert_eq!(node.stats().applied_index, 50);
    assert_eq!(node.query(&usage("z")).unwrap().len(), 1);
    assert!(node.server().failure().is_none());
}

#[test]
fn a_snapshot_whose_note_cannot_be_written_stops_the_node() {
    let c = Cluster::start("snapshot-note", 1, 0, fast(0));
    let node = c.node(1);
    fs::create_dir(c.dir.join("1").join("applied")).unwrap();
    let _sender = send_snapshot(node, 50, flashkv::lz::compress(b"cpu,host=z usage=9 90\n"));
    wait_until("the node to stop", || node.server().failure());
    assert_eq!(node.stats().restores, 1);
}

#[test]
fn a_snapshot_behind_the_applied_note_is_not_restored_again() {
    let mut c = Cluster::start("snapshot-behind", 3, 0, fast(0));
    c.write("cpu,host=a usage=1 10\ncpu,host=a usage=2 20\n");
    same_everywhere(&c, &usage("a"), 2);
    // Alone, the restarted node cannot elect itself, so its Raft commit index
    // starts again at the snapshot base while its note says what it applied.
    c.stop(3);
    c.stop(2);
    c.stop(1);
    c.restart(1);
    let node = c.node(1);
    let applied = node.stats().applied_index;
    assert!(applied >= 2, "the note says {applied}");
    let _sender = send_snapshot(node, 1, flashkv::lz::compress(b"cpu,host=z usage=9 90\n"));
    node.server().wait_applied(1, LONG).unwrap();
    assert_eq!(node.stats().restores, 0);
    assert_eq!(node.stats().applied_index, applied);
    assert!(node.server().failure().is_none());
}

#[test]
fn a_snapshot_taken_without_a_note_stops_the_leader() {
    let c = Cluster::start("snapshot-taken", 1, 0, fast(2));
    let node = c.node(1);
    fs::create_dir(c.dir.join("1").join("applied")).unwrap();
    assert_eq!(c.write("cpu,host=a usage=1 10"), 1);
    wait_until("the snapshot to fail", || node.server().failure());
}

#[test]
fn a_stopped_node_takes_no_peers() {
    let dir = tmpdir("stopped-peers");
    let node = ReplicatedDb::open(&dir, 1, any_local(), &[1], &[], fast(0)).unwrap();
    node.shutdown().unwrap();
    let refused = node.set_peer(2, free_addr()).unwrap_err();
    assert!(refused.to_string().starts_with("raft: "), "{refused}");
    drop(node);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn options_and_conversions() {
    let o = ClusterOptions::default();
    assert!(o.raft.snapshot_every >= 10_000 && o.election_timeout.0 < o.election_timeout.1);
    assert!(o.heartbeat > 0);
    assert_eq!(ClusterStats::default().applied_index, 0);
    let p = Point::new("m").field("f", FieldValue::Int(1)).at(5);
    assert_eq!(lineproto::to_line(&p), "m f=1i 5");
}
