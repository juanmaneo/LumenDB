use lumen_cluster::client::{Change, Client, ClientServer, ClusterClient, Code, Reply, Request, ResultRow};
use lumen_cluster::{ClusterOptions, ReplicatedDb};
use raft::{NetOptions, NodeId, Secret, ServerOptions, Transport};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tsvdb::{Agg, DbOptions, Query};

const LONG: Duration = Duration::from_secs(20);

fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("cluster-client-{}-{name}", std::process::id()));
    // Best-effort cleanup from a previous interrupted test run.
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn any_local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// An address nothing listens on.
fn dead_addr() -> SocketAddr {
    TcpListener::bind(any_local()).unwrap().local_addr().unwrap()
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

fn wait_until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(start.elapsed() < LONG, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

fn row(series: &str, ts: i64, value: &str) -> ResultRow {
    ResultRow {
        series: series.to_string(),
        ts,
        value: value.to_string(),
    }
}

/// Removes a node's database after its database handle has dropped.
struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        // An interrupted test may leave files that no later run will reuse.
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A node and its client port. Field order keeps the database alive until its
/// final shutdown note is written, then removes its files.
struct Node {
    db: Arc<ReplicatedDb>,
    gate: ClientServer,
    _dir: TestDir,
    stopped: AtomicBool,
}

impl Node {
    fn addr(&self) -> SocketAddr {
        self.gate.local_addr()
    }

    fn call(&self, request: &Request) -> Reply {
        Client::connect(self.addr(), LONG)
            .expect("client should connect to the test node")
            .call(request)
            .expect("test request should receive a reply")
    }

    /// Stops the node, as far as its clients can tell.
    fn kill(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.gate.stop().unwrap();
        self.db.shutdown().unwrap();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

fn node(db: ReplicatedDb, dir: PathBuf) -> Node {
    node_with(db, dir, None)
}

fn node_with(db: ReplicatedDb, dir: PathBuf, secret: Option<&Secret>) -> Node {
    let db = Arc::new(db);
    let gate = ClientServer::start_with(db.clone(), any_local(), LONG, secret.cloned()).unwrap();
    Node {
        db,
        gate,
        _dir: TestDir(dir),
        stopped: AtomicBool::new(false),
    }
}

fn secret() -> Secret {
    Secret::new(b"client-test-secret-0123456789").unwrap()
}

fn other_secret() -> Secret {
    Secret::new(b"another-client-secret-012345").unwrap()
}

/// Nodes `1..=n`, all voters, that know each other.
fn start(name: &str, n: u64) -> Vec<Node> {
    start_secure(name, n, None)
}

/// [`start`], with the nodes and their clients sharing a secret.
fn start_secure(name: &str, n: u64, secret: Option<&Secret>) -> Vec<Node> {
    let mut opts = fast();
    opts.raft.net.secret = secret.cloned();
    let ids: Vec<NodeId> = (1..=n).collect();
    // Bound now and kept, so that no other test can take the ports.
    let transports: Vec<Transport> = (ids.iter())
        .map(|_| Transport::bind(any_local(), opts.raft.net.clone()).unwrap())
        .collect();
    let addrs: Vec<(NodeId, SocketAddr)> = ids
        .iter()
        .zip(&transports)
        .map(|(&id, t)| (id, t.local_addr()))
        .collect();
    (ids.iter().zip(transports))
        .map(|(&id, t)| {
            let dir = tmpdir(&format!("{name}-{id}"));
            let db = ReplicatedDb::open_on(&dir, id, t, &ids, &addrs, opts.clone()).unwrap();
            node_with(db, dir, secret)
        })
        .collect()
}

/// A node that knows only `peers`.
fn open_node(name: &str, id: NodeId, voters: &[NodeId], peers: &[(NodeId, SocketAddr)]) -> Node {
    let dir = tmpdir(name);
    let db = ReplicatedDb::open(&dir, id, any_local(), voters, peers, fast()).unwrap();
    node(db, dir)
}

fn leader(nodes: &[Node]) -> &Node {
    wait_until("a leader", || nodes.iter().find(|n| n.db.is_leader()))
}

#[test]
fn a_node_executes_every_request() {
    let nodes = start("execute", 1);
    let n = leader(&nodes);
    let run = |req: Request| n.call(&req);
    assert_eq!(run(Request::Ping), Reply::Ok("PONG".to_string()));
    assert_eq!(run(Request::Shutdown), Reply::Ok("stopping".to_string()));
    assert_eq!(run(Request::Write(String::new())), Reply::Ok("0".to_string()));
    let lines = "cpu,host=a usage=1 10\ncpu,host=a usage=3 20\ncpu,host=b usage=9 10\n";
    assert_eq!(run(Request::Write(lines.to_string())), Reply::Ok("3".to_string()));
    let status = run(Request::Status).to_string();
    assert!(status.starts_with("id=1 role=leader term="), "{status}");
    assert!(status.contains(" leader=1 voters=1 learners= commit="), "{status}");
    assert!(status.contains(" snapshot=0 raft=127.0.0.1:"), "{status}");

    let query = |consistent, q: Query, top| {
        run(Request::Query {
            consistent,
            query: q,
            top,
        })
    };
    let raw = Query::new("cpu", "usage").filter("host", "a");
    for consistent in [false, true] {
        assert_eq!(
            query(consistent, raw.clone(), None),
            Reply::Rows(vec![row("cpu,host=a", 10, "1"), row("cpu,host=a", 20, "3")])
        );
        let sums = Query::new("cpu", "usage").agg(Agg::Sum);
        assert_eq!(
            query(consistent, sums.clone(), None),
            Reply::Rows(vec![row("cpu,host=a", i64::MIN, "4"), row("cpu,host=b", i64::MIN, "9")])
        );
        assert_eq!(
            query(consistent, sums, Some(1)),
            Reply::Rows(vec![row("cpu,host=b", i64::MIN, "9")])
        );
    }

    // Refused: a bad query, text that is not line protocol, and a field
    // that has another type (that one only when the write is applied).
    let bad = query(false, Query::new("cpu", "usage").range(5, 5), None);
    assert!(bad.to_string().starts_with("bad database: invalid query"), "{bad}");
    let bad = run(Request::Write("garbage".to_string()));
    assert!(bad.to_string().starts_with("bad database: line 1"), "{bad}");
    let rejected = run(Request::Write("cpu,host=a usage=1i 30\n".to_string()));
    assert!(
        rejected
            .to_string()
            .starts_with("rejected write refused: schema conflict"),
        "{rejected}"
    );

    let elsewhere: SocketAddr = "127.0.0.1:9".parse().unwrap();
    assert_eq!(run(Request::Peer(9, elsewhere)), Reply::Ok("ok".to_string()));
    assert_eq!(n.db.server().transport().peers().get(&9), Some(&elsewhere));

    // Retention: points a day apart, then an hour kept of them.
    let day = 86_400_000_000_000_i64;
    let kept = "cpu,host=c usage=1 0\ncpu,host=c usage=2 86400000000000\n";
    assert_eq!(run(Request::Write(kept.to_string())), Reply::Ok("2".to_string()));
    let retain = |measurement: Option<&str>, keep| {
        run(Request::Retain {
            measurement: measurement.map(str::to_string),
            keep,
        })
    };
    assert_eq!(retain(Some("nothing"), 1), Reply::Ok("nothing".to_string()));
    let cutoff = (day - 3_600_000_000_000).to_string();
    assert_eq!(retain(Some("cpu"), 3_600_000_000_000), Reply::Ok(cutoff));
    let left = query(false, Query::new("cpu", "usage"), None);
    assert_eq!(left, Reply::Rows(vec![row("cpu,host=c", day, "2")]));
    let bad = retain(None, 0);
    assert!(bad.to_string().starts_with("bad database: invalid query"), "{bad}");

    assert_eq!(
        run(Request::Transfer(1)).to_string(),
        "refused raft: leadership transfer failed: the target is this node"
    );
    assert_eq!(
        run(Request::Transfer(2)).to_string(),
        "refused raft: leadership transfer failed: the target is not a voter"
    );
}

#[test]
fn a_node_changes_its_membership_when_asked() {
    let nodes = start("members", 1);
    let n = leader(&nodes);
    let spare = open_node("members-2", 2, &[], &[(1, n.db.local_addr())]);
    let run = |req: Request| n.call(&req);
    assert_eq!(
        run(Request::Peer(2, spare.db.local_addr())),
        Reply::Ok("ok".to_string())
    );
    let leader_itself = run(Request::Member(Change::AddLearner, 1)).to_string();
    assert_eq!(
        leader_itself,
        "refused raft: membership change refused: this node is the leader"
    );
    assert_eq!(
        run(Request::Member(Change::AddLearner, 2)),
        Reply::Ok("added".to_string())
    );
    assert!(run(Request::Status).to_string().contains(" learners=2 "));
    // (refused until the learner has caught up, and while a change is pending)
    let change = |change: Change| {
        wait_until("the change to be accepted", || {
            run(Request::Member(change, 2)).to_string().parse::<u64>().ok()
        })
    };
    let added = change(Change::AddVoter);
    wait_until("the new voter to learn its role", || {
        (spare.db.server().node().voters() == [1, 2]).then_some(())
    });
    assert!(run(Request::Status).to_string().contains(" voters=1,2 "));
    let removed = change(Change::RemoveVoter);
    assert!(removed > added);
    assert_eq!(
        run(Request::Member(Change::AddLearner, 2)),
        Reply::Ok("added".to_string())
    );
    assert_eq!(
        run(Request::Member(Change::RemoveLearner, 2)),
        Reply::Ok("removed".to_string())
    );
    let again = run(Request::Member(Change::RemoveLearner, 2)).to_string();
    assert_eq!(again, "refused raft: membership change refused: not a learner");
}

#[test]
fn followers_point_to_the_leader() {
    let nodes = start("redirect", 3);
    let lead = leader(&nodes);
    let lead_id = lead.db.id();
    wait_until("every node to know the leader", || {
        (nodes.iter())
            .all(|n| n.db.server().node().leader() == Some(lead_id))
            .then_some(())
    });
    let follower = nodes.iter().find(|n| n.db.id() != lead_id).unwrap();
    let on = |n: &Node, req: Request| n.call(&req);
    let moved = Reply::Err {
        code: Code::NotLeader,
        text: lead_id.to_string(),
    };
    assert_eq!(on(follower, Request::Write("m v=1 5\n".to_string())), moved);
    let q = Query::new("m", "v");
    let consistent = Request::Query {
        consistent: true,
        query: q.clone(),
        top: None,
    };
    assert_eq!(on(follower, consistent.clone()), moved);
    assert_eq!(on(follower, Request::Member(Change::AddLearner, 9)), moved);
    // Reading its own copy works anywhere, once it has the write.
    assert_eq!(
        on(lead, Request::Write("m v=1 5\n".to_string())),
        Reply::Ok("1".to_string())
    );
    assert_eq!(on(lead, consistent), Reply::Rows(vec![row("m", 5, "1")]));
    let local = Request::Query {
        consistent: false,
        query: q,
        top: None,
    };
    wait_until("the follower to apply the write", || {
        (on(follower, local.clone()) == Reply::Rows(vec![row("m", 5, "1")])).then_some(())
    });
}

#[test]
fn the_server_answers_connections() {
    let nodes = start("sockets", 1);
    let n = leader(&nodes);
    let mut client = Client::connect(n.addr(), LONG).unwrap();
    let mut other = Client::connect(n.addr(), LONG).unwrap();
    assert_eq!(client.call(&Request::Ping).unwrap(), Reply::Ok("PONG".to_string()));
    assert_eq!(
        client.call(&Request::Write("m v=1 5\n".to_string())).unwrap(),
        Reply::Ok("1".to_string())
    );
    let q = Request::Query {
        consistent: true,
        query: Query::new("m", "v"),
        top: None,
    };
    assert_eq!(other.call(&q).unwrap(), Reply::Rows(vec![row("m", 5, "1")]));

    // A request that cannot be parsed ends the connection, with a reason.
    for (sent, want) in [
        (&b"FROB\n"[..], "ERR bad unknown or malformed request\n"),
        (&b"WRITE 10\nabc"[..], "ERR bad write cut short\n"),
    ] {
        let mut raw = TcpStream::connect(n.addr()).unwrap();
        raw.write_all(sent).unwrap();
        raw.shutdown(Shutdown::Write).unwrap();
        let mut reply = String::new();
        raw.read_to_string(&mut reply).unwrap();
        assert_eq!(reply, want);
    }

    let mut idle = TcpStream::connect(n.addr()).unwrap();
    n.gate.stop().unwrap();
    n.gate.stop().unwrap();
    assert_eq!(idle.read(&mut [0u8; 1]).unwrap_or(0), 0);
    assert!(client.call(&Request::Ping).is_err());
    assert!(other.call(&Request::Ping).is_err());
}

#[test]
fn a_client_that_resets_its_connection_does_not_stop_the_server() {
    let nodes = start("reset", 1);
    let n = leader(&nodes);
    let mut raw = TcpStream::connect(n.addr()).unwrap();
    raw.write_all(b"PING\n").unwrap();
    // Closing with the reply unread makes the kernel reset the connection.
    assert_eq!(raw.peek(&mut [0u8; 1]).unwrap(), 1);
    drop(raw);
    assert_eq!(n.call(&Request::Ping), Reply::Ok("PONG".to_string()));
    n.gate.stop().unwrap();
}

#[test]
fn shutdown_wakes_the_owner() {
    let nodes = start("shutdown", 1);
    let n = leader(&nodes);
    thread::scope(|s| {
        let waiter = s.spawn(|| n.gate.wait_shutdown());
        let mut client = Client::connect(n.addr(), LONG).unwrap();
        assert_eq!(
            client.call(&Request::Shutdown).unwrap(),
            Reply::Ok("stopping".to_string())
        );
        waiter.join().unwrap();

        assert!(client.call(&Request::Ping).is_err());
    });

    n.gate.wait_shutdown();
}

#[test]
fn start_and_connect_failures_are_errors() {
    let nodes = start("failures", 1);
    let n = leader(&nodes);
    let taken = ClientServer::start(n.db.clone(), n.addr(), LONG).err().unwrap();
    assert_eq!(taken.kind(), io::ErrorKind::AddrInUse);
    let refused = Client::connect(dead_addr(), LONG).err().unwrap();
    assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);
    let no_time = Client::connect(n.addr(), Duration::ZERO).err().unwrap();
    assert_eq!(no_time.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn a_cluster_client_finds_the_leader_and_survives_losing_it() {
    let nodes = start("cluster-client", 3);
    let addrs: Vec<SocketAddr> = nodes.iter().map(Node::addr).collect();
    let mut c = ClusterClient::new(addrs, LONG, LONG);
    // (this waits for the election)
    let write = |n: u32| Request::Write(format!("m v={n} {n}\n"));
    assert_eq!(c.call(&write(5)).unwrap(), Reply::Ok("1".to_string()));
    let all = Request::Query {
        consistent: true,
        query: Query::new("m", "v"),
        top: None,
    };
    assert_eq!(c.call(&all).unwrap(), Reply::Rows(vec![row("m", 5, "5")]));

    let statuses: Vec<String> = c
        .each(&Request::Status)
        .into_iter()
        .map(|(_, reply)| reply.unwrap().to_string())
        .collect();
    assert_eq!(statuses.len(), 3);
    assert_eq!(statuses.iter().filter(|s| s.contains(" role=leader ")).count(), 1);

    // Lose the leader: it stays in the list, and refuses connections.
    leader(&nodes).kill();
    assert_eq!(c.call(&write(6)).unwrap(), Reply::Ok("1".to_string()));
    assert_eq!(
        c.call(&all).unwrap(),
        Reply::Rows(vec![row("m", 5, "5"), row("m", 6, "6")])
    );
    let pings = c.each(&Request::Ping);
    assert_eq!(pings.iter().filter(|(_, reply)| reply.is_err()).count(), 1);
    assert_eq!(pings.iter().filter(|(_, reply)| reply.is_ok()).count(), 2);
}

#[test]
fn an_authenticated_cluster_serves_only_those_who_know_the_secret() {
    let s = secret();
    let nodes = start_secure("secure", 3, Some(&s));
    let addrs: Vec<SocketAddr> = nodes.iter().map(Node::addr).collect();
    let mut c = ClusterClient::new(addrs.clone(), LONG, LONG);
    c.set_secret(Some(s.clone()));
    // The nodes elect a leader, and replicate to each other, with the
    // secret on the Raft port too.
    assert_eq!(
        c.call(&Request::Write("m v=5 5\n".to_string())).unwrap(),
        Reply::Ok("1".to_string())
    );
    let local = Request::Query {
        consistent: false,
        query: Query::new("m", "v"),
        top: None,
    };
    let copy = Reply::Rows(vec![row("m", 5, "5")]);
    wait_until("every node to have the write", || {
        let copies = c.each(&local);
        (copies.iter().all(|(_, reply)| reply.as_ref().ok() == Some(&copy))).then_some(())
    });

    let short = Duration::from_millis(300);
    let wrong = Client::connect_with(addrs[0], short, Some(&other_secret()))
        .err()
        .unwrap();
    assert!(wrong.to_string().contains("same secret"), "{wrong}");
    let mut none = Client::connect(addrs[0], short).unwrap();
    assert!(none.call(&Request::Ping).is_err());
    let mut none = ClusterClient::new(addrs.clone(), short, short);
    assert!(none.call(&Request::Ping).is_err());
    assert!(none.each(&Request::Ping).iter().all(|(_, reply)| reply.is_err()));
    let mut wrong = ClusterClient::new(addrs.clone(), short, short);
    wrong.set_secret(Some(other_secret()));
    let refused = wrong.call(&Request::Write("m v=6 6\n".to_string())).unwrap_err();
    assert!(refused.to_string().contains("same secret"), "{refused}");
    // Bytes that are no handshake end the connection.
    let mut raw = TcpStream::connect(addrs[0]).unwrap();
    raw.set_read_timeout(Some(LONG)).unwrap();
    raw.read_exact(&mut [0u8; 32]).unwrap();
    raw.write_all(&[0xAA; 100]).unwrap();
    assert_eq!(raw.read(&mut [0u8; 1]).unwrap_or(0), 0);

    assert_eq!(c.call(&local).unwrap(), copy);
    assert_eq!(
        c.each(&Request::Ping).iter().filter(|(_, reply)| reply.is_ok()).count(),
        3
    );
}

#[test]
fn a_client_with_a_secret_gives_up_on_a_server_that_has_none() {
    let nodes = start("plain-server", 1);
    let short = Duration::from_millis(300);
    let e = Client::connect_with(nodes[0].addr(), short, Some(&secret()))
        .err()
        .unwrap();
    assert!(e.to_string().contains("same secret"), "{e}");

    let mut client = Client::connect(nodes[0].addr(), LONG).unwrap();
    assert_eq!(client.call(&Request::Ping).unwrap(), Reply::Ok("PONG".to_string()));
}

#[test]
fn a_cluster_client_gives_up_when_there_is_no_leader_or_no_node() {
    // One voter of three, alone: there is nobody to elect it.
    let alone = open_node("alone", 1, &[1, 2, 3], &[]);
    let mut c = ClusterClient::new(vec![alone.addr()], LONG, Duration::from_millis(100));
    assert_eq!(
        c.call(&Request::Write("m v=1 5\n".to_string())).unwrap(),
        Reply::Err {
            code: Code::NotLeader,
            text: "unknown".to_string()
        }
    );

    assert_eq!(c.call(&Request::Ping).unwrap(), Reply::Ok("PONG".to_string()));

    let patience = Duration::from_millis(50);
    let mut c = ClusterClient::new(vec![dead_addr()], LONG, patience);
    assert_eq!(
        c.call(&Request::Ping).unwrap_err().kind(),
        io::ErrorKind::ConnectionRefused
    );
    let mut c = ClusterClient::new(Vec::new(), LONG, patience);
    assert_eq!(c.call(&Request::Ping).unwrap_err().kind(), io::ErrorKind::NotConnected);
}
