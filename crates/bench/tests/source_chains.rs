//! Typed causes and combined failures exposed by the public bench API.

use cluster::client::Code;
use cluster::Reply;
use lumen_bench::{Error, NumberParseError};
use std::error::Error as StdError;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{AddrParseError, Ipv4Addr, SocketAddr, TcpListener};
use std::num::{ParseFloatError, ParseIntError};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn run(args: &[&str]) -> lumen_bench::Res<String> {
    lumen_bench::run(&args.iter().map(|arg| (*arg).to_string()).collect::<Vec<_>>())
}

fn cause<'a, T: StdError + 'static>(error: &'a (dyn StdError + 'static)) -> Option<&'a T> {
    let mut next = error.source();
    while let Some(source) = next {
        if let Some(found) = source.downcast_ref::<T>() {
            return Some(found);
        }
        next = source.source();
    }
    None
}

fn directory(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    let path = std::env::temp_dir().join(format!("bench-sources-{}-{nonce}-{name}", std::process::id()));
    std::fs::create_dir(&path).expect("create test directory");
    path
}

#[test]
fn numeric_options_preserve_integer_and_float_parse_errors() {
    for (args, flag, value) in [
        (vec!["gen-pcap", "unused", "--packets", "-1"], "packets", "-1"),
        (
            vec!["gen-pcap", "unused", "--flows", "99999999999"],
            "flows",
            "99999999999",
        ),
        (vec!["crc-bench", "--size", "64", "--size", "bad"], "size", "bad"),
    ] {
        let error = run(&args).expect_err("invalid integer option");
        assert_eq!(error.to_string(), format!("--{flag}: invalid number {value:?}"));
        assert!(matches!(
            &error,
            Error::InvalidNumber { flag: actual_flag, value: actual_value, source: NumberParseError::Integer(_) }
                if actual_flag == flag && actual_value == value
        ));
        let original = cause::<ParseIntError>(&error).expect("original integer parse error");
        let expected = if flag == "flows" {
            value.parse::<u32>().expect_err("overflow")
        } else {
            value.parse::<u64>().expect_err("invalid unsigned integer")
        };
        assert_eq!(original.kind(), expected.kind());
    }

    let error = run(&["parse-bench", "unused", "--min-mpps", "fast"]).expect_err("invalid float option");
    assert_eq!(error.to_string(), "--min-mpps: invalid number \"fast\"");
    assert!(matches!(
        &error,
        Error::InvalidNumber {
            source: NumberParseError::Float(_),
            ..
        }
    ));
    assert!(cause::<ParseFloatError>(&error).is_some(), "{error}");
}

#[test]
fn addresses_and_node_ids_preserve_their_parsers() {
    let address = run(&["client", "--nodes", "not-an-address", "ping"]).expect_err("invalid address");
    assert!(matches!(&address, Error::InvalidAddress { flag, value, .. }
        if flag == "--nodes" && value == "not-an-address"));
    assert!(address.source().expect("address cause").is::<AddrParseError>());
    assert_eq!(address.to_string(), "--nodes: bad address \"not-an-address\"");

    let node = run(&["serve", "--id", "not-an-id"]).expect_err("invalid node id");
    assert!(matches!(&node, Error::InvalidNodeId { flag, value, .. }
        if flag == "--id" && value == "not-an-id"));
    assert!(node.source().expect("node id cause").is::<ParseIntError>());
    assert_eq!(node.to_string(), "--id: invalid node id \"not-an-id\"");
}

#[test]
fn filesystem_and_capture_failures_keep_every_wrapper() {
    let dir = directory("files");
    let missing = dir.join("missing.lp");
    let db = dir.join("db");
    let io_error = run(&[
        "write",
        missing.to_str().expect("input path"),
        "--db",
        db.to_str().expect("database path"),
    ])
    .expect_err("missing input");
    assert!(matches!(&io_error, Error::Io(_)));
    assert_eq!(
        cause::<io::Error>(&io_error).expect("I/O source").kind(),
        io::ErrorKind::NotFound
    );

    let file = dir.join("not-a-database");
    std::fs::write(&file, b"not a directory").expect("block database path");
    let kv_error = run(&["kv-bench", "--db", file.to_str().expect("file path")]).expect_err("KV open failure");
    assert!(kv_error.source().expect("KV source").is::<flashkv::Error>());
    assert!(cause::<io::Error>(&kv_error).is_some(), "{kv_error}");

    let tsdb_error = run(&["query", "--db", file.to_str().expect("file path")]).expect_err("TSDB open failure");
    assert!(tsdb_error.source().expect("TSDB source").is::<tsvdb::Error>());
    assert!(cause::<flashkv::Error>(&tsdb_error).is_some(), "{tsdb_error}");
    assert!(cause::<io::Error>(&tsdb_error).is_some(), "{tsdb_error}");

    let capture_error =
        run(&["parse-bench", file.to_str().expect("capture path"), "--runs", "1"]).expect_err("invalid capture magic");
    assert!(capture_error.source().expect("capture source").is::<pcapfast::Error>());
    assert!(matches!(
        cause::<pcapfast::Error>(&capture_error),
        Some(pcapfast::Error::BadMagic(_))
    ));
    std::fs::remove_dir_all(dir).expect("remove test directory");
}

#[test]
fn raft_and_cluster_conversions_expose_original_errors() {
    let raft_error = Error::from(raft::Error::NotConfigured);
    assert!(raft_error.source().expect("Raft source").is::<raft::Error>());

    let cluster_error = Error::from(cluster::Error::from(raft::Error::NotConfigured));
    assert!(cluster_error.source().expect("cluster source").is::<cluster::Error>());
    assert!(matches!(
        cause::<raft::Error>(&cluster_error),
        Some(raft::Error::NotConfigured)
    ));
}

#[test]
fn simulator_reports_retain_every_seed_and_their_typed_failures() {
    let error = run(&[
        "vopr",
        "--seeds",
        "2",
        "--start",
        "4",
        "--replicas",
        "3",
        "--ticks",
        "5",
        "--heal-ticks",
        "0",
    ])
    .expect_err("no time to converge");
    assert!(
        error
            .to_string()
            .contains("FAILED seed 4, tick 5: no convergence after healing"),
        "{error}"
    );
    assert!(error.to_string().contains("FAILED seed 5, tick 5:"), "{error}");
    assert!(error.source().expect("simulator source").is::<raft::sim::Error>());
    assert!(matches!(
        cause::<raft::sim::Failure>(&error),
        Some(raft::sim::Failure::NoConvergence { .. })
    ));
    let Error::SimulationFailures {
        primary, additional, ..
    } = &error
    else {
        panic!("expected simulator failures: {error}");
    };
    assert_eq!((primary.seed, primary.tick), (4, 5));
    assert_eq!(additional.len(), 1);
    assert_eq!((additional[0].seed, additional[0].tick), (5, 5));
    assert!(matches!(
        &additional[0].failure,
        raft::sim::Failure::NoConvergence { .. }
    ));
}

#[test]
fn combined_context_retains_primary_and_secondary_sources() {
    let error = Error::Combined {
        primary: Box::new(Error::AnnounceNode {
            source: Box::new(io::Error::new(io::ErrorKind::BrokenPipe, "stdout closed").into()),
        }),
        secondary: Box::new(io::Error::new(io::ErrorKind::PermissionDenied, "shutdown denied").into()),
    };
    assert_eq!(
        error.to_string(),
        "announcing node: stdout closed; additionally: shutdown denied"
    );
    assert_eq!(
        cause::<io::Error>(&error).expect("primary I/O source").kind(),
        io::ErrorKind::BrokenPipe
    );
    let Error::Combined { secondary, .. } = &error else {
        panic!("expected combined errors");
    };
    assert_eq!(
        cause::<io::Error>(secondary.as_ref())
            .expect("secondary I/O source")
            .kind(),
        io::ErrorKind::PermissionDenied
    );
}

/// Answers one request, or closes the connection without replying for `None`.
fn reply_server(request: &'static str, reply: Option<Reply>) -> (SocketAddr, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind reply server");
    listener.set_nonblocking(true).expect("nonblocking listener");
    let address = listener.local_addr().expect("reply server address");
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut stream = loop {
            match listener.accept() {
                Ok((connection, _)) => break connection,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("accept reply client: {error}"),
            }
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("write timeout");
        let mut incoming = String::new();
        BufReader::new(&mut stream)
            .read_line(&mut incoming)
            .expect("read request");
        assert_eq!(incoming, request);
        if let Some(answer) = reply {
            stream.write_all(&answer.encode()).expect("send reply");
        }
    });
    (address, server)
}

#[test]
fn ping_rejects_an_unexpected_rows_reply() {
    let (address, server) = reply_server("PING\n", Some(Reply::Rows(Vec::new())));
    let result = run(&["client", "--nodes", &address.to_string(), "ping"]);
    server.join().expect("reply server completed");

    let error = result.expect_err("ping must reject a rows reply");
    assert!(
        error.to_string().contains(&format!("{address}: 0 rows")),
        "ping must report the rejected rows reply: {error}"
    );
}

#[test]
fn strict_node_reports_retain_remote_and_transport_failures() {
    let (remote, remote_server) = reply_server(
        "PING\n",
        Some(Reply::Err {
            code: Code::Bad,
            text: "refused by test".to_string(),
        }),
    );
    let (disconnected, disconnect_server) = reply_server("PING\n", None);
    let nodes = format!("{remote},{disconnected}");
    let result = run(&["client", "--nodes", &nodes, "--timeout-ms", "5000", "ping"]);
    remote_server.join().expect("remote server completed");
    disconnect_server.join().expect("disconnect server completed");
    let error = result.expect_err("strict requests fail for both nodes");
    assert!(error.to_string().starts_with("2 of 2 nodes failed:\n"), "{error}");
    assert!(
        error.to_string().contains(&format!("{remote}: bad refused by test")),
        "{error}"
    );
    assert!(
        error.to_string().contains(&format!("{disconnected}: unreachable:")),
        "{error}"
    );
    let Error::NodesFailed {
        failed,
        total,
        source: failures,
        ..
    } = &error
    else {
        panic!("expected per-node errors: {error}");
    };
    assert_eq!((*failed, *total), (2, 2));
    let Error::Combined { primary, secondary } = failures.as_ref() else {
        panic!("expected both failures: {failures}");
    };
    let Error::NodeRequest {
        address: first,
        source: remote_cause,
    } = primary.as_ref()
    else {
        panic!("expected remote node context: {primary}");
    };
    assert_eq!(*first, remote);
    assert!(matches!(remote_cause.as_ref(), Error::RemoteReply { code: Code::Bad, text } if text == "refused by test"));
    let Error::NodeRequest {
        address: second,
        source: io_cause,
    } = secondary.as_ref()
    else {
        panic!("expected transport node context: {secondary}");
    };
    assert_eq!(*second, disconnected);
    assert_eq!(
        cause::<io::Error>(io_cause.as_ref())
            .expect("original transport error")
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn status_still_reports_failed_nodes_as_successful_output() {
    let (address, server) = reply_server("STATUS\n", None);
    let result = run(&[
        "client",
        "--nodes",
        &address.to_string(),
        "--timeout-ms",
        "5000",
        "status",
    ]);
    server.join().expect("status server completed");
    assert!(result
        .expect("non-strict status report")
        .starts_with(&format!("{address}: unreachable:")));
}
