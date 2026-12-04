use lumen_raft::auth::{AuthStream, Secret};
use lumen_raft::error::WorkerPanic;
use lumen_raft::net::{Error as TransportError, NetOptions, NetStats, SendError, Transport};
use lumen_raft::wire::{encode, MAX_FRAME};
use lumen_raft::{LogEntry, Message, NodeId};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

const LONG: Duration = Duration::from_secs(10);

fn local() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

fn transport(opts: NetOptions) -> Transport {
    Transport::bind(local(), opts).expect("bind test transport")
}

fn fast() -> NetOptions {
    NetOptions {
        retry_after: Duration::from_millis(20),
        ..NetOptions::default()
    }
}

fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < LONG, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

fn accept(listener: &TcpListener) -> TcpStream {
    listener.set_nonblocking(true).expect("bound accept wait");
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((stream, _)) => return stream,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(start.elapsed() < LONG, "writer must connect");
                thread::sleep(Duration::from_millis(2));
            }
            Err(error) => panic!("accept writer: {error}"),
        }
    }
}

fn vote(from: NodeId, to: NodeId, term: u64) -> Message {
    Message::request_vote(from, to, term, 7, 3)
}

fn assert_closed(mut stream: TcpStream) {
    stream.set_read_timeout(Some(LONG)).expect("bound closure wait");
    match stream.read(&mut [0; 1]) {
        Ok(0) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        outcome => panic!("peer must close or reset, not time out: {outcome:?}"),
    }
}

fn secret() -> Secret {
    Secret::new(b"net-test-secret-0123456789").expect("valid test secret")
}

fn secured(key: &Secret, handshake_timeout: Duration) -> NetOptions {
    NetOptions {
        secret: Some(key.clone()),
        handshake_timeout,
        ..fast()
    }
}

#[test]
fn plain_and_authenticated_transports_exchange_messages_in_order() {
    for options in [fast(), secured(&secret(), LONG)] {
        let (sender, receiver) = (transport(options.clone()), transport(options));
        sender.set_peer(2, receiver.local_addr()).expect("register receiver");
        receiver.set_peer(1, sender.local_addr()).expect("register sender");
        assert_eq!(sender.peers(), BTreeMap::from([(2, receiver.local_addr())]));
        for term in 1..=50 {
            sender.send(&vote(1, 2, term)).expect("queue vote");
        }
        for term in 1..=50 {
            assert_eq!(
                receiver.recv_timeout(LONG).expect("the transport runs"),
                Some(vote(1, 2, term))
            );
        }
        let big = Message::append_entries(2, 1, 1, 0, 0, vec![LogEntry::new(1, 1, vec![7; 3 << 20])], 0);
        receiver.send(&big).expect("queue multi-record append");
        assert_eq!(sender.recv_timeout(LONG).expect("the transport runs"), Some(big));
        assert_eq!(
            sender
                .recv_timeout(Duration::from_millis(30))
                .expect("the transport runs"),
            None
        );
        wait_until("delivery counters", || {
            sender.stats().sent == 50
                && receiver.stats().received == 50
                && sender.stats().received == 1
                && receiver.stats().sent == 1
        });
        for endpoint in [&sender, &receiver] {
            let stats = endpoint.stats();
            assert_eq!(
                stats.auth_failed + stats.bad_frames + stats.write_errors,
                0,
                "{stats:?}"
            );
            endpoint.shutdown().expect("join transport workers");
        }
    }
}

#[test]
fn unknown_peers_and_full_queues_return_distinct_errors_and_count_drops() {
    let listener = TcpListener::bind(local()).expect("bind stalled peer");
    let sender = transport(NetOptions {
        outbox: 1,
        ..secured(&secret(), LONG)
    });
    assert!(matches!(
        sender.send(&vote(1, 9, 1)),
        Err(SendError::UnknownPeer { peer: 9 })
    ));
    sender
        .set_peer(5, listener.local_addr().expect("listener address"))
        .expect("register peer");
    sender.send(&vote(1, 5, 1)).expect("queue first message");
    // Acceptance proves the writer took the first message. With no challenge
    // from this peer, authentication holds it outside the bounded queue.
    let stalled = accept(&listener);
    sender.send(&vote(1, 5, 2)).expect("fill the queue");
    assert!(matches!(
        sender.send(&vote(1, 5, 3)),
        Err(SendError::QueueFull { peer: 5 })
    ));
    assert_eq!(sender.stats().dropped_unqueued, 2);
    sender.remove_peer(5);
    assert!(matches!(
        sender.send(&vote(1, 5, 4)),
        Err(SendError::UnknownPeer { peer: 5 })
    ));
    assert!(sender.peers().is_empty());
    drop(stalled);
    sender.shutdown().expect("join stalled writer");
}

#[test]
fn an_unreachable_peer_is_retried() {
    let original = transport(fast());
    let address = original.local_addr();
    drop(original);
    let sender = transport(fast());
    sender.set_peer(2, address).expect("register offline peer");
    sender.send(&vote(1, 2, 1)).expect("queue first attempt");
    wait_until("first unreachable drop", || sender.stats().dropped_unreachable == 1);
    assert_eq!(sender.stats().connect_errors, 1, "the refused connect is counted");
    sender.send(&vote(1, 2, 2)).expect("queue second attempt");
    wait_until("second unreachable drop", || sender.stats().dropped_unreachable == 2);
    let restarted = Transport::bind(address, fast()).expect("restart peer");
    let start = Instant::now();
    while restarted
        .recv_timeout(Duration::from_millis(20))
        .expect("the transport runs")
        .is_none()
    {
        assert!(start.elapsed() < LONG, "sender must reconnect");
        sender.send(&vote(1, 2, 3)).expect("queue retry");
    }
    wait_until("sent counter", || sender.stats().sent >= 1);
    sender.shutdown().expect("stop sender");
    restarted.shutdown().expect("stop restarted peer");
}

#[test]
fn a_peer_that_hangs_up_is_counted_as_a_write_error() {
    let listener = TcpListener::bind(local()).expect("bind peer");
    let sender = transport(NetOptions { outbox: 1, ..fast() });
    sender
        .set_peer(2, listener.local_addr().expect("peer address"))
        .expect("register peer");
    let large = Message::append_entries(1, 2, 1, 0, 0, vec![LogEntry::new(1, 1, vec![1; 3 << 20])], 0);
    sender.send(&large).expect("queue large message");
    let mut peer = accept(&listener);
    peer.set_read_timeout(Some(LONG)).expect("bound initial byte wait");
    peer.read_exact(&mut [0; 1]).expect("writer must start sending");
    drop(peer);
    let start = Instant::now();
    while sender.stats().write_errors == 0 {
        assert!(start.elapsed() < LONG, "closed peer must cause a failed write");
        match sender.send(&large) {
            Ok(()) | Err(SendError::QueueFull { .. }) => {}
            outcome => panic!("writer must remain available: {outcome:?}"),
        }
        thread::sleep(Duration::from_millis(2));
    }
    sender.shutdown().expect("join writer after failed write");
}

#[test]
fn bad_frames_close_the_connection_and_good_frames_still_arrive() {
    let receiver = transport(NetOptions {
        max_frame: 1 << 16,
        ..fast()
    });
    let good = encode(&vote(3, 1, 4));
    let mut flipped = good.clone();
    flipped[12] ^= 1;
    let mut junk = Vec::new();
    flashkv::log::frame(&mut junk, b"not a message");
    for malformed in [flipped, vec![0, 0, 0, 0, 1, 0, 1, 0], junk] {
        let mut connection = TcpStream::connect(receiver.local_addr()).expect("connect malformed sender");
        connection.write_all(&malformed).expect("send malformed frame");
        assert_closed(connection);
    }
    wait_until("three bad frames", || receiver.stats().bad_frames == 3);
    let mut truncated = TcpStream::connect(receiver.local_addr()).expect("connect truncated sender");
    truncated
        .write_all(&good[..good.len() - 1])
        .expect("send partial frame");
    drop(truncated);
    let mut valid = TcpStream::connect(receiver.local_addr()).expect("connect valid sender");
    for _ in 0..3 {
        valid.write_all(&good).expect("send intact frame");
        assert_eq!(
            receiver.recv_timeout(LONG).expect("the transport runs"),
            Some(vote(3, 1, 4))
        );
    }
    receiver.shutdown().expect("join readers");
    assert_eq!(receiver.stats().bad_frames, 3, "a torn frame is not corruption");
}

#[test]
fn peers_with_different_secrets_refuse_each_other() {
    let other = Secret::new(b"another-net-secret-0123456789").expect("second secret");
    let (sender, receiver) = (transport(secured(&secret(), LONG)), transport(secured(&other, LONG)));
    sender.set_peer(2, receiver.local_addr()).expect("register peer");
    sender.send(&vote(1, 2, 1)).expect("queue vote");
    wait_until("both handshake failures", || {
        sender.stats().auth_failed == 1 && receiver.stats().auth_failed == 1 && sender.stats().dropped_unreachable == 1
    });
    assert_eq!(
        receiver
            .recv_timeout(Duration::from_millis(30))
            .expect("the transport runs"),
        None
    );
    assert_eq!((sender.stats().sent, receiver.stats().received), (0, 0));
}

#[test]
fn authenticated_and_plain_peers_do_not_hear_each_other() {
    let key = secret();
    let secure_sender = transport(secured(&key, Duration::from_millis(150)));
    let plain_receiver = transport(fast());
    secure_sender
        .set_peer(2, plain_receiver.local_addr())
        .expect("register plain peer");
    secure_sender.send(&vote(1, 2, 1)).expect("queue vote");
    wait_until("handshake timeout", || secure_sender.stats().auth_failed == 1);
    assert_eq!(
        plain_receiver
            .recv_timeout(Duration::from_millis(30))
            .expect("the transport runs"),
        None
    );
    assert_eq!(plain_receiver.stats().bad_frames, 0);
    let plain_sender = transport(fast());
    let secure_receiver = transport(secured(&key, LONG));
    plain_sender
        .set_peer(2, secure_receiver.local_addr())
        .expect("register secure peer");
    let frame = Message::append_entries(1, 2, 1, 0, 0, vec![LogEntry::new(1, 1, vec![7; 1000])], 0);
    plain_sender.send(&frame).expect("queue unauthenticated append");
    wait_until("proof rejection", || secure_receiver.stats().auth_failed == 1);
    assert_eq!(
        secure_receiver
            .recv_timeout(Duration::from_millis(30))
            .expect("the transport runs"),
        None
    );
    assert_eq!(secure_receiver.stats().received, 0);
}

#[test]
fn records_with_bad_authentication_close_the_connection() {
    let key = secret();
    let receiver = transport(secured(&key, LONG));
    let handshake = || {
        let raw = TcpStream::connect(receiver.local_addr()).expect("connect secure peer");
        raw.set_read_timeout(Some(LONG)).expect("bound handshake wait");
        let authenticated =
            AuthStream::connect(raw.try_clone().expect("clone socket"), &key, "raft").expect("authenticate connection");
        assert!(authenticated.is_authenticated());
        (raw, authenticated)
    };
    let mut forged = 5u32.to_le_bytes().to_vec();
    forged.extend_from_slice(&[0; 5 + 32]);
    for invalid in [vec![0xAA; 100], forged] {
        let (mut raw, _authenticated) = handshake();
        raw.write_all(&invalid).expect("send forged record");
        assert_closed(raw);
    }
    wait_until("two bad records", || receiver.stats().bad_frames == 2);
    let (_raw, mut stream) = handshake();
    stream
        .write_all(&encode(&vote(3, 1, 4)))
        .expect("send valid authenticated record");
    assert_eq!(
        receiver.recv_timeout(LONG).expect("the transport runs"),
        Some(vote(3, 1, 4))
    );
    assert_eq!(receiver.stats().auth_failed, 0);
}

#[test]
fn reconnects_keep_working_and_shutdown_joins_readers() {
    let receiver = transport(fast());
    for term in 1..=50 {
        let mut connection = TcpStream::connect(receiver.local_addr()).expect("reconnect");
        connection.write_all(&encode(&vote(3, 1, term))).expect("send frame");
        assert_eq!(
            receiver.recv_timeout(LONG).expect("the transport runs"),
            Some(vote(3, 1, term))
        );
    }
    receiver.shutdown().expect("join completed connection workers");
    assert!(
        receiver.recv_timeout(LONG).is_err(),
        "shutdown disconnects the inbox: recv must fail"
    );
}

#[test]
fn peers_can_move_and_shutdown_is_final() {
    let (sender, original, replacement) = (transport(fast()), transport(fast()), transport(fast()));
    sender
        .set_peer(2, original.local_addr())
        .expect("register original peer");
    sender.send(&vote(1, 2, 1)).expect("queue original vote");
    assert_eq!(
        original.recv_timeout(LONG).expect("the transport runs"),
        Some(vote(1, 2, 1))
    );
    sender.set_peer(2, replacement.local_addr()).expect("move peer");
    assert_eq!(sender.peers()[&2], replacement.local_addr());
    sender.send(&vote(1, 2, 2)).expect("queue replacement vote");
    assert_eq!(
        replacement.recv_timeout(LONG).expect("the transport runs"),
        Some(vote(1, 2, 2))
    );
    assert_eq!(
        original
            .recv_timeout(Duration::from_millis(30))
            .expect("the transport runs"),
        None
    );
    sender.shutdown().expect("stop sender");
    sender.shutdown().expect("stop sender again");
    assert!(matches!(
        sender.send(&vote(1, 2, 3)),
        Err(SendError::Stopped { source: None })
    ));
    assert_eq!(sender.stats().dropped_unqueued, 1);
    assert_eq!(
        sender.set_peer(2, local()).expect_err("cannot restart writer").kind(),
        io::ErrorKind::NotConnected
    );
    assert_eq!(
        TcpStream::connect(sender.local_addr())
            .expect_err("listener must close")
            .kind(),
        io::ErrorKind::ConnectionRefused
    );
    let mut incoming = TcpStream::connect(original.local_addr()).expect("connect pending reader");
    incoming
        .write_all(&encode(&vote(3, 1, 4)))
        .expect("synchronize reader registration");
    assert_eq!(
        original.recv_timeout(LONG).expect("the transport runs"),
        Some(vote(3, 1, 4))
    );
    drop(original);
    assert_closed(incoming);
}

#[test]
fn options_have_sane_defaults_and_an_occupied_address_is_an_error() {
    let defaults = NetOptions::default();
    assert_eq!(defaults.max_frame, MAX_FRAME);
    assert!(defaults.outbox > 0 && defaults.retry_after < defaults.write_timeout);
    assert!(defaults.secret.is_none() && !defaults.handshake_timeout.is_zero());
    let occupied = TcpListener::bind(local()).expect("reserve address");
    let rejected = Transport::bind(occupied.local_addr().expect("reserved address"), defaults);
    assert!(matches!(rejected, Err(error) if error.kind() == io::ErrorKind::AddrInUse));
    assert_eq!(NetStats::default().sent, 0);
}

#[test]
fn transport_errors_expose_only_an_io_cause() {
    let io = TransportError::Io {
        operation: "accept connection",
        source: io::Error::from(io::ErrorKind::ConnectionAborted),
    };
    assert_eq!(
        io.io_error().expect("the I/O cause must be visible").kind(),
        io::ErrorKind::ConnectionAborted
    );
    let panic = TransportError::WorkerPanic(WorkerPanic {
        message: "worker stopped".to_owned(),
    });
    assert!(panic.io_error().is_none(), "a panic is not an I/O error");
}

#[test]
fn a_zero_timeout_fails_the_connect_and_is_counted_not_fatal() {
    let peer = TcpListener::bind(local()).expect("bind peer");
    let broken = [
        NetOptions {
            write_timeout: Duration::ZERO,
            ..fast()
        },
        secured(&secret(), Duration::ZERO),
    ];
    for options in broken {
        let sender = transport(options);
        sender
            .set_peer(2, peer.local_addr().expect("peer address"))
            .expect("register peer");
        sender.send(&vote(1, 2, 1)).expect("queue the message");
        wait_until("the failed connect is counted", || sender.stats().connect_errors > 0);
        assert!(
            sender.failure().is_none(),
            "a failed connect must not stop the transport"
        );
    }
}

#[cfg(coverage)]
#[test]
fn coverage_socket_faults_reach_public_transport_paths() {
    let configured = std::env::var_os("LUMEN_RAFT_NET_COVERAGE_FAULT");
    if configured.is_none() {
        for fault in [
            "inbound.accept",
            "inbound.shutdown",
            "inbound.shutdown:not-connected",
            "outbound.connect",
            "outbound.set_nodelay",
            "listener.set_nonblocking",
            "listener.local_addr",
            "inbound.set_nonblocking",
            "inbound.set_nodelay",
        ] {
            let status = std::process::Command::new(std::env::current_exe().expect("test executable path"))
                .args(["--exact", "coverage_socket_faults_reach_public_transport_paths"])
                .env("LUMEN_RAFT_NET_COVERAGE_FAULT", fault)
                .status()
                .expect("coverage child starts");
            assert!(status.success(), "coverage child failed for {fault}");
        }
        return;
    }

    let fault = configured
        .expect("child receives a fault name")
        .to_string_lossy()
        .into_owned();
    if matches!(fault.as_str(), "listener.set_nonblocking" | "listener.local_addr") {
        let error = Transport::bind(local(), fast())
            .err()
            .expect("listener setup fault fails the bind");
        assert!(
            error.to_string().contains("coverage-injected socket failure"),
            "{error}"
        );
    } else if matches!(fault.as_str(), "inbound.set_nonblocking" | "inbound.set_nodelay") {
        let receiver = transport(fast());
        let sender = transport(fast());
        sender.set_peer(2, receiver.local_addr()).expect("register receiver");
        sender.send(&vote(1, 2, 1)).expect("queue message");
        wait_until("injected inbound setup failure is recorded", || {
            receiver.failure().is_some()
        });
        assert!(matches!(
            receiver.shutdown(),
            Err(error) if matches!(error.as_ref(), TransportError::Io {
                operation: "accept connection",
                source,
            } if source.kind() == io::ErrorKind::Other)
        ));
        sender.shutdown().expect("sender shuts down");
    } else if fault.starts_with("inbound.shutdown") {
        let receiver = transport(fast());
        let sender = transport(fast());
        sender.set_peer(2, receiver.local_addr()).expect("register receiver");
        sender.send(&vote(1, 2, 1)).expect("queue message");
        assert_eq!(
            receiver
                .recv_timeout(LONG)
                .expect("receiver remains available")
                .expect("message arrives before shutdown"),
            vote(1, 2, 1)
        );
        let result = receiver.shutdown();
        if fault.ends_with(":not-connected") {
            result.expect("a disconnected inbound socket needs no further closing");
        } else {
            assert!(matches!(
                result,
                Err(error) if matches!(error.as_ref(), TransportError::Io {
                    operation: "close inbound connection",
                    source,
                } if source.kind() == io::ErrorKind::Other)
            ));
        }
        sender.shutdown().expect("sender shuts down");
    } else if fault == "inbound.accept" {
        let receiver = transport(fast());
        let sender = transport(fast());
        sender.set_peer(2, receiver.local_addr()).expect("register receiver");
        sender.send(&vote(1, 2, 1)).expect("queue message");
        assert_eq!(
            receiver
                .recv_timeout(LONG)
                .expect("receiver stays available")
                .expect("message arrives after interrupted accept"),
            vote(1, 2, 1)
        );
        sender.shutdown().expect("sender shuts down");
        receiver.shutdown().expect("receiver shuts down");
    } else {
        let peer = TcpListener::bind(local()).expect("bind peer");
        let sender = transport(fast());
        sender
            .set_peer(2, peer.local_addr().expect("peer address"))
            .expect("register peer");
        sender.send(&vote(1, 2, 1)).expect("queue message");
        wait_until("injected connect error is counted", || {
            sender.stats().connect_errors > 0
        });
        assert!(sender.failure().is_none(), "delivery failures are not fatal");
        sender.shutdown().expect("sender shuts down");
    }
}
