use flashkv::env::{FaultEnv, OsEnv};
use lumen_cluster::client::execute;
use lumen_cluster::{ClusterOptions, Code, Error, ReplicatedDb, Reply, Request};
use std::error::Error as StdError;
use std::fs;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);

type TestResult = Result<(), Box<dyn StdError>>;

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("cluster-sources-{}-{name}-{id}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("test directory cleanup failed: {error}");
        }
    }
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

fn options() -> ClusterOptions {
    let mut opts = ClusterOptions::default();
    opts.db.kv.background = false;
    opts.raft.snapshot_every = 0;
    opts.raft.tick = Duration::from_millis(5);
    opts.election_timeout = (5, 10);
    opts.heartbeat = 1;
    opts
}

fn wait_ready(node: &ReplicatedDb) -> TestResult {
    let started = Instant::now();
    loop {
        match node.server().read_barrier(TIMEOUT) {
            Ok(()) => return Ok(()),
            Err(raft::server::Error::Raft(raft::Error::NotLeader(_) | raft::Error::NotReady)) => {}
            Err(error) => return Err(error.into()),
        }
        assert!(started.elapsed() < TIMEOUT, "single-node leader did not become ready");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn find_source<'a, T: StdError + 'static>(mut error: &'a (dyn StdError + 'static)) -> Option<&'a T> {
    loop {
        if let Some(found) = error.downcast_ref::<T>() {
            return Some(found);
        }
        error = error.source()?;
    }
}

#[test]
fn cluster_wrappers_preserve_original_io_sources() {
    let io = Error::from(io::Error::from_raw_os_error(13));
    assert!(io.source().unwrap().is::<io::Error>());
    assert_eq!(find_source::<io::Error>(&io).unwrap().raw_os_error(), Some(13));

    let db = Error::from(tsvdb::Error::from(io::Error::from_raw_os_error(5)));
    assert!(db.source().unwrap().is::<tsvdb::Error>());
    assert!(find_source::<flashkv::Error>(&db).is_some());
    assert_eq!(find_source::<io::Error>(&db).unwrap().raw_os_error(), Some(5));

    let raft = Error::from(raft::Error::from(io::Error::from_raw_os_error(28)));
    assert!(raft.source().unwrap().is::<raft::Error>());
    assert_eq!(find_source::<io::Error>(&raft).unwrap().raw_os_error(), Some(28));

    let state: raft::server::Error<tsvdb::Error> =
        raft::server::Error::App(tsvdb::Error::from(io::Error::from_raw_os_error(5)));
    let server = Error::from(state);
    assert!(server.source().unwrap().is::<raft::server::Error<tsvdb::Error>>());
    assert!(find_source::<tsvdb::Error>(&server).is_some());
    assert_eq!(find_source::<io::Error>(&server).unwrap().raw_os_error(), Some(5));
}

#[test]
fn a_committed_schema_refusal_remains_typed_and_does_not_stop_raft() -> TestResult {
    let dir = TestDir::new("rejected")?;
    let node = ReplicatedDb::open(&dir.0, 1, loopback(), &[1], &[], options())?;
    wait_ready(&node)?;
    node.write_lines("cpu usage=1 10", TIMEOUT)?;
    let refused = node
        .write_lines("cpu usage=2i 20", TIMEOUT)
        .expect_err("field type conflicts");
    assert!(matches!(&refused, Error::Rejected(tsvdb::Error::Schema(_))));
    assert!(matches!(
        refused.source().unwrap().downcast_ref::<tsvdb::Error>(),
        Some(tsvdb::Error::Schema(_))
    ));
    assert!(node.server().failure().is_none());
    assert_eq!(node.stats().refused_entries, 1);
    assert!(matches!(
        execute(&node, &Request::Write("cpu usage=3i 30".into()), TIMEOUT),
        Reply::Err {
            code: Code::Rejected,
            ..
        }
    ));
    node.write_lines("cpu usage=4 40", TIMEOUT)?;
    node.shutdown()?;
    Ok(())
}

#[test]
fn malformed_retention_entries_remain_deterministic_refusals() -> TestResult {
    let dir = TestDir::new("retention-refused")?;
    let node = ReplicatedDb::open(&dir.0, 1, loopback(), &[1], &[], options())?;
    wait_ready(&node)?;
    for order in [
        "#retain garbage\n",
        "#retain x *\n",
        "#retain 5 %GG\n",
        "#retain 5 %FF\n",
    ] {
        let index = node.server().propose(order.as_bytes().to_vec())?;
        node.server().wait_applied(index, TIMEOUT)?;
        assert_eq!(node.stats().applied_index, index);
        assert!(node.server().failure().is_none());
    }
    assert_eq!(node.stats().refused_entries, 4);
    node.write_lines("cpu usage=1 10", TIMEOUT)?;
    node.shutdown()?;
    Ok(())
}

#[test]
fn malformed_or_missing_metadata_still_recovers() -> TestResult {
    for case in ["missing", "bad-frame", "bad-payload"] {
        let dir = TestDir::new(case)?;
        match case {
            "bad-frame" => {
                fs::write(dir.0.join("applied"), b"not a record")?;
                fs::write(dir.0.join("peers"), b"not a record")?;
            }
            "bad-payload" => {
                let mut note = Vec::new();
                flashkv::log::frame(&mut note, &[1, 2, 3]);
                fs::write(dir.0.join("applied"), note)?;
                let mut peers = Vec::new();
                flashkv::log::frame(&mut peers, b"not-an-id nowhere\n");
                fs::write(dir.0.join("peers"), peers)?;
            }
            _ => {}
        }
        let node = ReplicatedDb::open(&dir.0, 1, loopback(), &[], &[], options())?;
        assert_eq!(node.stats().applied_index, 0);
        assert!(node.server().transport().peers().is_empty());
        node.shutdown()?;
    }
    Ok(())
}

#[test]
fn unreadable_metadata_is_not_treated_as_missing_or_overwritten() -> TestResult {
    for name in ["applied", "peers"] {
        let dir = TestDir::new(name)?;
        let metadata = dir.0.join(name);
        fs::create_dir(&metadata)?;
        let expected = fs::read(&metadata).expect_err("metadata is a directory");
        let error = ReplicatedDb::open(&dir.0, 1, loopback(), &[], &[], options())
            .err()
            .expect("unexpected metadata I/O must abort open");
        assert!(matches!(&error, Error::Io(_)), "{error}");
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.kind(), expected.kind());
        assert_eq!(source.raw_os_error(), expected.raw_os_error());
        assert!(metadata.is_dir());
    }
    Ok(())
}

#[test]
fn state_machine_io_failure_reaches_the_writer_failure_and_shutdown() -> TestResult {
    let dir = TestDir::new("state-failure")?;
    let fault = Arc::new(FaultEnv::new(Arc::new(OsEnv)));
    let mut opts = options();
    opts.db.kv.env = fault.clone();
    let node = ReplicatedDb::open(&dir.0, 1, loopback(), &[1], &[], opts)?;
    wait_ready(&node)?;
    node.write_lines("cpu usage=1 10", TIMEOUT)?;
    fault.fail_after(0);
    let write = node
        .write_lines("cpu usage=2 20", TIMEOUT)
        .expect_err("database storage failed");
    assert!(matches!(&write, Error::Server(raft::server::Error::Failed(_))));
    assert!(find_source::<tsvdb::Error>(&write).is_some());
    assert!(find_source::<flashkv::Error>(&write).is_some());
    assert_eq!(find_source::<io::Error>(&write).unwrap().kind(), io::ErrorKind::Other);

    let failure = node.server().failure().expect("Raft records the state-machine failure");
    assert!(find_source::<tsvdb::Error>(failure.as_ref()).is_some());
    assert!(find_source::<io::Error>(failure.as_ref()).is_some());
    assert!(matches!(
        execute(&node, &Request::Write("cpu usage=3 30".into()), TIMEOUT),
        Reply::Err {
            code: Code::Stopped,
            ..
        }
    ));

    let stopped = node.shutdown().expect_err("shutdown reports the recorded failure");
    assert!(find_source::<tsvdb::Error>(&stopped).is_some());
    assert!(
        dir.0.join("applied").is_file(),
        "shutdown still writes the applied note"
    );

    fs::create_dir(dir.0.join("applied.tmp"))?;
    let both = node.shutdown().expect_err("both shutdown steps fail");
    match &both {
        Error::Shutdown { server, note } => {
            assert!(find_source::<tsvdb::Error>(server).is_some());
            assert!(note.raw_os_error().is_some());
        }
        other => panic!("both causes must be retained: {other}"),
    }
    assert!(both.source().unwrap().is::<raft::server::Error<tsvdb::Error>>());
    fault.heal();
    Ok(())
}

#[test]
fn server_wrapped_raft_errors_keep_their_wire_codes() -> TestResult {
    let dir = TestDir::new("wire-codes")?;
    let node = ReplicatedDb::open(&dir.0, 1, loopback(), &[], &[], options())?;
    assert_eq!(
        execute(&node, &Request::Write("cpu usage=1 10".into()), TIMEOUT),
        Reply::Err {
            code: Code::NotLeader,
            text: "unknown".into()
        }
    );
    node.shutdown()?;
    assert!(matches!(
        execute(&node, &Request::Write("cpu usage=1 10".into()), TIMEOUT),
        Reply::Err {
            code: Code::Stopped,
            ..
        }
    ));
    Ok(())
}
