use flashkv::memenv::MemEnv;
use lumen_raft::server;
use lumen_raft::{
    AuthStream, Config, DurableState, Error, FileStorage, Log, LogEntry, MemoryStorage, Message, NetOptions, Node,
    NodeState, Secret, Server, ServerOptions, Snapshot, StateMachine, Storage, StorageError, Transport,
};
use std::error::Error as StdError;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const LONG: Duration = Duration::from_secs(10);
const OS_ERROR: i32 = 13;

fn cause<'a, E: StdError + 'static>(mut error: &'a (dyn StdError + 'static)) -> Option<&'a E> {
    loop {
        if let Some(source) = error.downcast_ref::<E>() {
            return Some(source);
        }
        error = error.source()?;
    }
}

fn assert_os_error(error: &io::Error) {
    assert_eq!(error.raw_os_error(), Some(OS_ERROR));
    assert_eq!(error.kind(), io::Error::from_raw_os_error(OS_ERROR).kind());
}

#[test]
fn storage_conversions_preserve_the_concrete_source_and_os_code() {
    let direct: Error = io::Error::from_raw_os_error(OS_ERROR).into();
    assert!(matches!(&direct, Error::Storage(StorageError::Io(_))));
    assert!(direct.source().unwrap().is::<StorageError>());
    assert_os_error(cause::<io::Error>(&direct).unwrap());
    assert_os_error(direct.io_error().unwrap());

    let nested: Error = flashkv::Error::Io(io::Error::from_raw_os_error(OS_ERROR)).into();
    assert!(matches!(&nested, Error::Storage(StorageError::Flashkv(_))));
    assert!(cause::<flashkv::Error>(&nested).is_some());
    assert_os_error(cause::<io::Error>(&nested).unwrap());
    assert_os_error(nested.io_error().unwrap());

    let corruption: Error = flashkv::Error::Corruption("damaged record".into()).into();
    assert!(
        matches!(cause::<flashkv::Error>(&corruption), Some(flashkv::Error::Corruption(why)) if why == "damaged record")
    );
    assert!(corruption.io_error().is_none());
}

#[test]
fn file_storage_keeps_injected_io_sources_and_its_previous_state() {
    let env = MemEnv::new();
    let storage = FileStorage::open_with_env(Arc::new(env.clone()), Path::new("/typed-storage")).unwrap();
    let before = storage.load().unwrap();
    env.fail_after(0);
    let error = storage.save_vote(1, Some(1)).unwrap_err();
    assert!(matches!(&error, Error::Storage(_)));
    assert_eq!(cause::<io::Error>(&error).unwrap().kind(), io::ErrorKind::Other);
    assert_eq!(error.io_error().unwrap().kind(), io::ErrorKind::Other);
    assert_eq!(storage.load().unwrap(), before);
    env.heal();
    storage.save_vote(1, Some(1)).unwrap();
    assert_eq!(storage.load().unwrap().voted_for, Some(1));
}

#[derive(Debug, thiserror::Error)]
#[error("application {operation}: {source}")]
struct AppError {
    operation: &'static str,
    #[source]
    source: io::Error,
}

impl AppError {
    fn new(operation: &'static str) -> Self {
        Self {
            operation,
            source: io::Error::from_raw_os_error(OS_ERROR),
        }
    }
}

enum App {
    Healthy,
    FailApply,
    FailRestore,
    FailSnapshot,
    PanicApply,
    PanicOwnedString,
    PanicNonString,
}

impl StateMachine for App {
    type Error = AppError;

    fn apply(&mut self, _: &LogEntry) -> Result<(), Self::Error> {
        match self {
            Self::FailApply => Err(AppError::new("apply")),
            Self::PanicApply => panic!("application worker panic"),
            Self::PanicOwnedString => std::panic::panic_any(String::from("owned panic payload")),
            Self::PanicNonString => std::panic::panic_any(42_u32),
            _ => Ok(()),
        }
    }

    fn restore(&mut self, _: &Snapshot) -> Result<(), Self::Error> {
        match self {
            Self::FailRestore => Err(AppError::new("restore")),
            _ => Ok(()),
        }
    }

    fn snapshot(&mut self) -> Result<Vec<u8>, Self::Error> {
        match self {
            Self::FailSnapshot => Err(AppError::new("snapshot")),
            _ => Ok(Vec::new()),
        }
    }
}

fn local() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

fn config() -> Config {
    Config {
        election_timeout_min: 1,
        election_timeout_max: 1,
        ..Config::single(1)
    }
}

fn leader(storage: Arc<dyn Storage>) -> Node {
    let node = Node::new(config(), storage).unwrap();
    node.tick().unwrap();
    assert_eq!(node.role(), NodeState::Leader);
    node
}

fn start(node: Node, app: App, snapshot_every: u64) -> Server<AppError> {
    let opts = ServerOptions {
        tick: Duration::from_millis(1),
        snapshot_every,
        ..ServerOptions::default()
    };
    let transport = Transport::bind(local(), opts.net.clone()).unwrap();
    Server::start(node, transport, app, opts).unwrap()
}

fn failed(server: &Server<AppError>) -> Arc<server::Error<AppError>> {
    // The impossible index waits for failure, including a snapshot failure
    // that can happen after the last real applied index was published.
    let error = server.wait_applied(u64::MAX, LONG).unwrap_err();
    let failure = server.failure().expect("the waiter must observe the published failure");
    assert!(matches!(error, server::Error::Failed(ref same) if Arc::ptr_eq(&failure, same)));
    assert!(Arc::ptr_eq(&failure, &server.failure().unwrap()));
    failure
}

fn assert_sticky(server: &Server<AppError>, failure: &Arc<server::Error<AppError>>) {
    for result in [
        server.propose(b"later".to_vec()).map(|_| ()),
        server.wait_applied(0, LONG),
        server.read_barrier(LONG),
        server.transfer_leadership(2, LONG),
        server.set_peer(2, local()),
    ] {
        assert!(matches!(result, Err(server::Error::Failed(ref same)) if Arc::ptr_eq(failure, same)));
    }
    std::thread::scope(|scope| {
        let first = scope.spawn(|| server.shutdown());
        let second = scope.spawn(|| server.shutdown());
        for result in [first.join().unwrap(), second.join().unwrap(), server.shutdown()] {
            assert!(matches!(result, Err(server::Error::Failed(ref same)) if Arc::ptr_eq(failure, same)));
        }
    });
}

#[test]
fn application_errors_survive_workers_waiters_and_repeated_shutdown() {
    for (app, operation, snapshots) in [(App::FailApply, "apply", 0), (App::FailSnapshot, "snapshot", 2)] {
        let node = leader(MemoryStorage::new());
        node.propose(b"command".to_vec()).unwrap();
        let server = start(node, app, snapshots);
        let failure = failed(&server);
        assert!(matches!(&*failure, server::Error::App(source) if source.operation == operation));
        assert_eq!(cause::<AppError>(&*failure).unwrap().operation, operation);
        assert_os_error(failure.io_error().unwrap());
        let returned = server.read_barrier(LONG).unwrap_err();
        assert_eq!(cause::<AppError>(&returned).unwrap().operation, operation);
        assert_os_error(cause::<io::Error>(&returned).unwrap());
        assert_os_error(returned.io_error().unwrap());
        assert_sticky(&server, &failure);
    }
}

#[test]
fn snapshot_restore_failure_retains_the_application_source() {
    let snapshot = Arc::new(Snapshot {
        index: 5,
        term: 1,
        voters: vec![1],
        data: vec![],
    });
    let storage = MemoryStorage::with_state(DurableState {
        term: 1,
        log: Log::with_base(5, 1, vec![1]),
        snapshot: Some(snapshot),
        ..DurableState::default()
    });
    let server = start(Node::new(config(), storage).unwrap(), App::FailRestore, 0);
    let failure = failed(&server);
    assert_eq!(cause::<AppError>(&*failure).unwrap().operation, "restore");
    assert_os_error(failure.io_error().unwrap());
    assert_sticky(&server, &failure);
}

#[test]
fn an_application_panic_stops_the_worker_and_wakes_waiters() {
    for (app, expected) in [
        (App::PanicApply, "application worker panic"),
        (App::PanicOwnedString, "owned panic payload"),
        (App::PanicNonString, "non-string panic payload"),
    ] {
        let node = leader(MemoryStorage::new());
        node.propose(b"command".to_vec())
            .expect("the leader must accept the proposal");
        let server = start(node, app, 0);
        let failure = failed(&server);
        assert!(
            matches!(&*failure, server::Error::WorkerPanic(panic) if panic.message == expected),
            "worker failure must retain its panic payload"
        );
        assert!(cause::<lumen_raft::error::WorkerPanic>(&*failure).is_some());
        assert_sticky(&server, &failure);
    }
}

#[test]
fn a_proposal_to_a_follower_is_refused_without_stopping_the_server() {
    let follower = Config {
        election_timeout_min: 1_000_000,
        election_timeout_max: 1_000_000,
        ..Config::cluster(1, vec![1, 2])
    };
    let server = start(Node::new(follower, MemoryStorage::new()).unwrap(), App::Healthy, 0);
    assert!(matches!(
        server.propose(b"command".to_vec()),
        Err(server::Error::Raft(Error::NotLeader(None)))
    ));
    assert!(server.failure().is_none(), "a refused proposal is not a failure");
    server.shutdown().unwrap();
}

#[test]
fn synchronous_storage_failure_is_sticky_without_publishing_the_proposal() {
    let env = MemEnv::new();
    let storage = FileStorage::open_with_env(Arc::new(env.clone()), Path::new("/typed-server")).unwrap();
    let node = leader(storage.clone());
    let before = storage.load().unwrap();
    let log = node.log_snapshot();
    let server = start(node, App::Healthy, 0);
    env.fail_after(0);
    let returned = server.propose(b"command".to_vec()).unwrap_err();
    let failure = failed(&server);
    assert!(matches!(&*failure, server::Error::Raft(Error::Storage(_))));
    assert!(matches!(&returned, server::Error::Failed(same) if Arc::ptr_eq(&failure, same)));
    assert_eq!(returned.io_error().unwrap().kind(), io::ErrorKind::Other);
    assert!(cause::<io::Error>(&returned).is_some());
    assert_eq!(server.node().log_snapshot(), log);
    assert_eq!(storage.load().unwrap(), before);
    assert_sticky(&server, &failure);
}

#[test]
fn transport_shutdown_joins_a_blocked_reader_and_rejects_new_peers() {
    let transport = Transport::bind(local(), NetOptions::default()).unwrap();
    let mut peer = TcpStream::connect(transport.local_addr()).unwrap();
    peer.set_read_timeout(Some(LONG)).unwrap();
    let message = Message::request_vote(2, 1, 1, 0, 0);
    peer.write_all(&lumen_raft::wire::encode(&message)).unwrap();
    assert_eq!(transport.recv_timeout(LONG).expect("the transport runs"), Some(message));
    transport.shutdown().unwrap();
    transport.shutdown().unwrap();
    assert!(transport.failure().is_none());
    assert_eq!(
        transport.set_peer(2, local()).unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    match peer.read(&mut [0]) {
        Ok(0) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        result => panic!("reader connection was not closed: {result:?}"),
    }
}

#[test]
fn authentication_context_keeps_original_io_causes() {
    let path = std::env::temp_dir()
        .join(format!("lumen-raft-missing-secret-{}", std::process::id()))
        .join("secret");
    let error = Secret::from_file(&path).unwrap_err();
    let original = cause::<io::Error>(error.source().unwrap()).unwrap();
    assert_eq!(original.kind(), io::ErrorKind::NotFound);
    assert!(original.raw_os_error().is_some());
    let core: Error = error.into();
    assert_eq!(core.io_error().unwrap().kind(), io::ErrorKind::NotFound);
    assert!(core.io_error().unwrap().raw_os_error().is_some());

    let listener = TcpListener::bind(local()).unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    stream.set_read_timeout(Some(LONG)).unwrap();
    drop(listener.accept().unwrap());
    let secret = Secret::new(b"typed-error-secret").unwrap();
    let error = AuthStream::connect(stream, &secret, "raft").err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    assert_eq!(
        cause::<io::Error>(error.source().unwrap()).unwrap().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn simulation_reports_structured_replay_context_and_preserves_nested_sources() {
    use lumen_raft::sim::{self, Failure, SimConfig};
    let error = sim::run(
        42,
        &SimConfig {
            ticks: 0,
            heal_ticks: 0,
            ..SimConfig::default()
        },
    )
    .unwrap_err();
    assert_eq!((error.seed, error.tick), (42, 0));
    assert!(matches!(
        &error.failure,
        Failure::NoConvergence { up: 0, leaders: 0, .. }
    ));
    assert!(error.source().unwrap().is::<Failure>());

    let replay_error = sim::Error {
        seed: 42,
        tick: 7,
        failure: Failure::Replica {
            replica: 1,
            operation: "cannot restart",
            source: io::Error::from_raw_os_error(OS_ERROR).into(),
        },
    };
    assert!(cause::<Error>(&replay_error).is_some());
    assert_os_error(cause::<io::Error>(&replay_error).unwrap());
    assert_os_error(replay_error.io_error().unwrap());
}
