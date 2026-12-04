use lumen_cluster::client::{decode_token, encode_token, read_reply, read_request, ParseError, RuntimeError};
use lumen_cluster::{Client, ClientServer, ClusterClient, ClusterOptions, Code, ReplicatedDb, Reply, Request};
use raft::{AuthStream, Secret};
use std::error::Error;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;
use tsvdb::Query;

const TIMEOUT: Duration = Duration::from_secs(5);

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

#[test]
fn percent_decoding_covers_every_byte_in_both_hex_cases() {
    for byte in 0..=u8::MAX {
        let expected = String::from_utf8(vec![byte]).map_err(ParseError::Utf8);
        for token in [format!("%{byte:02X}"), format!("%{byte:02x}")] {
            assert_eq!(decode_token(&token), expected, "{token}");
        }
    }
}

#[test]
fn percent_decoding_preserves_utf8_and_rejects_malformed_input() {
    for text in ["", "a b=c%", "\0\u{7f}", "é ✓ 🦀", "\u{10ffff}", "._-:/,"] {
        assert_eq!(decode_token(&encode_token(text)), Ok(text.to_string()));
    }
    assert_eq!(decode_token("%c3%A9%20%e2%9C%93"), Ok("é ✓".to_string()));
    assert_eq!(decode_token("%2541"), Ok("%41".to_string()));
    for token in [
        "%", "%0", "%GG", "%g0", "%0g", "%/0", "%:0", "%@0", "%[0", "%`0", "%{0", "%é0", "ok%",
    ] {
        assert_eq!(decode_token(token), Err(ParseError::PercentEscape), "{token}");
    }
    for token in ["%80", "%FF", "%C0%80", "%ED%A0%80", "%F4%90%80%80", "%E2%82"] {
        let error = decode_token(token).expect_err(token);
        assert!(matches!(error, ParseError::Utf8(_)), "{token}");
        assert!(error
            .source()
            .is_some_and(|source| source.is::<std::string::FromUtf8Error>()));
    }
}

#[test]
fn request_parsing_propagates_token_errors() -> io::Result<()> {
    for (request, message) in [
        ("QUERY local %GG value\n", "bad %-escape"),
        ("QUERY local name %\n", "bad %-escape"),
        ("QUERY local name value where=tag=%FF\n", "not UTF-8"),
        ("RETAIN %E2%82 10\n", "not UTF-8"),
    ] {
        let mut input = request.as_bytes();
        let error = read_request(&mut input).expect_err(request);
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), message);
    }
    let mut input = &b"QUERY local %c3%A9 value where=tag=%E2%9c%93\n"[..];
    assert_eq!(
        read_request(&mut input)?,
        Some(Request::Query {
            consistent: false,
            query: Query::new("é", "value").filter("tag", "✓"),
            top: None,
        })
    );
    Ok(())
}

#[test]
fn client_rejects_an_unrepresentable_deadline() {
    let mut client = ClusterClient::new(Vec::new(), TIMEOUT, Duration::MAX);
    let error = client
        .call(&Request::Ping)
        .expect_err("an overflowing deadline must fail");
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("patience"));
    assert!(matches!(
        error.get_ref().and_then(|cause| cause.downcast_ref::<RuntimeError>()),
        Some(RuntimeError::DeadlineOverflow)
    ));
}

#[test]
fn an_empty_cluster_with_no_patience_is_not_connected() {
    let mut client = ClusterClient::new(Vec::new(), TIMEOUT, Duration::ZERO);
    let error = client.call(&Request::Ping).expect_err("there are no nodes");
    assert_eq!(error.kind(), io::ErrorKind::NotConnected);
}

#[test]
fn server_setup_errors_and_shutdown_are_public_results() -> Result<(), Box<dyn Error>> {
    let dir = std::env::temp_dir().join(format!("cluster-public-client-errors-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let mut options = ClusterOptions::default();
    options.db.kv.background = false;
    let db = Arc::new(ReplicatedDb::open(&dir, 1, loopback(), &[1], &[], options)?);
    let occupied = TcpListener::bind(loopback())?;
    let occupied_addr = occupied.local_addr()?;
    let secret = Secret::new(b"public-client-errors-secret")?;
    for result in [
        ClientServer::start(db.clone(), occupied_addr, TIMEOUT),
        ClientServer::start_with(db.clone(), occupied_addr, TIMEOUT, Some(secret.clone())),
    ] {
        let error = result.err().expect("an occupied address must fail to bind");
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    }

    let server = ClientServer::start(db.clone(), loopback(), TIMEOUT)?;
    assert_ne!(server.local_addr().port(), 0);
    let no_time = Client::connect(server.local_addr(), Duration::ZERO)
        .err()
        .expect("a zero connection timeout must fail");
    assert_eq!(no_time.kind(), io::ErrorKind::InvalidInput);
    let mut client = Client::connect(server.local_addr(), TIMEOUT)?;
    assert_eq!(client.call(&Request::Ping)?, Reply::Ok("PONG".to_string()));

    let idle = TcpStream::connect_timeout(&server.local_addr(), TIMEOUT)?;
    idle.set_read_timeout(Some(TIMEOUT))?;
    idle.set_write_timeout(Some(TIMEOUT))?;
    let mut connection = BufReader::new(idle);
    connection.get_mut().write_all(b"PING\n")?;
    let mut reply = String::new();
    connection.read_line(&mut reply)?;
    assert_eq!(reply, "OK PONG\n");

    let mut malformed = BufReader::new(TcpStream::connect(server.local_addr())?);
    malformed.get_ref().set_read_timeout(Some(TIMEOUT))?;
    malformed.get_mut().write_all(b"TRANSFER not-an-integer\n")?;
    assert!(matches!(
        read_reply(&mut malformed)?,
        Reply::Err { code: Code::Bad, .. }
    ));
    assert_eq!(malformed.read(&mut [0; 1])?, 0);
    assert_eq!(client.call(&Request::Ping)?, Reply::Ok("PONG".to_string()));
    drop(malformed);

    server.stop()?;
    server.stop()?;
    server.wait_shutdown();
    assert_eq!(connection.read(&mut [0; 1])?, 0);
    assert!(client.call(&Request::Ping).is_err());
    drop(connection);
    drop(client);
    drop(server);

    let authenticated = ClientServer::start_with(db.clone(), loopback(), TIMEOUT, Some(secret.clone()))?;
    let wrong = Secret::new(b"a-different-public-test-secret")?;
    assert!(Client::connect_with(authenticated.local_addr(), TIMEOUT, Some(&wrong)).is_err());
    let mut secure_client = Client::connect_with(authenticated.local_addr(), TIMEOUT, Some(&secret))?;
    assert_eq!(secure_client.call(&Request::Ping)?, Reply::Ok("PONG".to_string()));

    let mut malformed_record = TcpStream::connect(authenticated.local_addr())?;
    malformed_record.set_read_timeout(Some(TIMEOUT))?;
    malformed_record.set_write_timeout(Some(TIMEOUT))?;
    let authenticated_stream = AuthStream::connect(malformed_record.try_clone()?, &secret, "client")?;
    assert!(authenticated_stream.is_authenticated());
    drop(authenticated_stream);
    malformed_record.write_all(&u32::MAX.to_le_bytes())?;
    assert_eq!(malformed_record.read(&mut [0; 1])?, 0);

    authenticated.stop()?;
    authenticated.wait_shutdown();
    drop(secure_client);
    drop(authenticated);
    db.shutdown()?;
    drop(db);
    fs::remove_dir_all(dir)?;
    Ok(())
}

#[cfg(coverage)]
#[test]
fn coverage_client_accept_faults_are_reached_through_the_public_api() {
    let configured = std::env::var_os("LUMEN_CLUSTER_COVERAGE_FAULT");
    if configured.is_none() {
        for fault in [
            "listener.bind",
            "listener.set_nonblocking",
            "listener.local_addr",
            "listener.accept",
            "accepted.set_nonblocking",
            "accepted.set_nodelay",
            "client.set_nodelay",
            "client.set_read_timeout",
            "client.set_write_timeout",
            "client.reap-handler-error",
        ] {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable path"))
                .args([
                    "--exact",
                    "coverage_client_accept_faults_are_reached_through_the_public_api",
                ])
                .env("LUMEN_CLUSTER_COVERAGE_FAULT", fault)
                .output()
                .expect("coverage child starts");
            assert!(output.status.success(), "coverage child failed for {fault}");
            if matches!(
                fault,
                "accepted.set_nonblocking" | "accepted.set_nodelay" | "client.reap-handler-error"
            ) {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(
                    stderr.contains("client server shutdown failed: ") && stderr.contains("coverage-injected failure"),
                    "{fault} is logged by drop: {stderr}"
                );
            }
        }
        return;
    }

    let fault = configured
        .expect("child receives a fault name")
        .to_string_lossy()
        .into_owned();
    let dir = std::env::temp_dir().join(format!("cluster-coverage-client-{}", std::process::id()));
    let mut options = ClusterOptions::default();
    options.db.kv.background = false;
    let db = Arc::new(
        ReplicatedDb::open(&dir, 1, loopback(), &[1], &[], options).expect("database opens for coverage fault"),
    );
    let started = ClientServer::start(db.clone(), loopback(), TIMEOUT);
    match fault.as_str() {
        "listener.bind" | "listener.set_nonblocking" | "listener.local_addr" => {
            let error = started.err().expect("listener setup fault fails the start");
            assert!(error.to_string().contains("coverage-injected failure"), "{error}");
        }
        "client.set_nodelay" | "client.set_read_timeout" | "client.set_write_timeout" => {
            let server = started.expect("client server starts");
            let error = Client::connect(server.local_addr(), TIMEOUT)
                .err()
                .expect("client socket setup fault fails connect");
            assert!(error.to_string().contains("coverage-injected failure"), "{error}");
            server.stop().expect("server stops after a failed client setup");
        }
        "accepted.set_nonblocking" | "accepted.set_nodelay" => {
            let server = started.expect("client server starts");
            let client = TcpStream::connect(server.local_addr()).expect("client connects");
            server.wait_shutdown();
            drop(client);
            // Drop cannot return the error; it logs it to stderr, which the parent checks.
            drop(server);
        }
        "listener.accept" => {
            let server = started.expect("client server starts");
            let mut client = Client::connect(server.local_addr(), TIMEOUT).expect("client connects after interruption");
            assert_eq!(
                client.call(&Request::Ping).expect("accept loop retries"),
                Reply::Ok("PONG".to_string())
            );
            drop(client);
            server.stop().expect("interrupted accept is retried");
        }
        _ => {
            let server = started.expect("client server starts");
            let client = Client::connect(server.local_addr(), TIMEOUT).expect("client connects before reaper fault");
            server.wait_shutdown();
            drop(client);
            drop(server);
        }
    }

    db.shutdown().expect("database shuts down after coverage fault");
    drop(db);
    std::fs::remove_dir_all(dir).expect("coverage database directory is removed");
}
