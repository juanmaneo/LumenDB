use lumen_raft::auth::{hmac_sha256, sha256, MAX_RECORD, MIN_SECRET, TAG};
use lumen_raft::{AuthStream, Secret};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const LONG: Duration = Duration::from_secs(20);

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i * 31 + 7) as u8).collect()
}

fn secret() -> Secret {
    Secret::new(b"0123456789abcdef-test-secret").expect("a 28-byte secret is long enough")
}

fn other_secret() -> Secret {
    Secret::new(b"another-secret-0123456789").expect("a 24-byte secret is long enough")
}

fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let client = TcpStream::connect(listener.local_addr().expect("listener address")).expect("connect");
    let (server, _) = listener.accept().expect("accept");
    (client, server)
}

/// Both ends of a handshake over TCP: (client's result, server's result).
fn handshake(client: &Secret, server: &Secret) -> (io::Result<AuthStream>, io::Result<AuthStream>) {
    let (c, s) = tcp_pair();
    thread::scope(|scope| {
        let accepted = scope.spawn(|| AuthStream::accept(s, server, "test", LONG));
        let connected = AuthStream::connect(c, client, "test");
        (connected, accepted.join().expect("the accepting thread"))
    })
}

fn is_timeout(kind: io::ErrorKind) -> bool {
    [io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut].contains(&kind)
}

#[test]
fn sha256_matches_the_fips_180_vectors() {
    for (input, digest) in [
        (&b""[..], "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
        (b"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
        (
            b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
        ),
        (
            b"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu",
            "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1",
        ),
        (
            &vec![b'a'; 1_000_000],
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
        ),
    ] {
        let len = input.len();
        assert_eq!(hex(&sha256(input)), digest, "{len} bytes");
    }
}

#[test]
fn sha256_pads_correctly_around_block_boundaries() {
    // Digests of `pattern(n)` from Python's hashlib.
    for (n, digest) in [
        (1, "ca358758f6d27e6cf45272937977a748fd88391db679ceda7dc7bf1f005ee879"),
        (55, "8aa994584139d128848eeebc4e815639ba5ab6e6e39574195a63ac4f14f7c43b"),
        (56, "ad574708f75c044c9b85de64cb568ee7711ff4f36448c6242f053ba8f6cc2b63"),
        (63, "280ed3e8ff1df845b2e7dfe6ac6cee817bef20e783cc65abc41b818b4d2fe076"),
        (64, "c6ab9724ade5b6a7a1edfffb12f3aa9181351355af8fd08c919952ad211339dd"),
        (65, "788367c73c7ddf4c53f65e68cc0d943e6227ab55b0e78ba63ace822b1c6301c0"),
        (119, "3d610547d68216dedf7435a4fb6260353911f6b3fd3f18805ddb8be285d726fe"),
        (120, "1f80156a804cb7862ad113e8200e9d74499723e7c7854d5f48776d3148e09656"),
        (127, "192409cd280e14b743642ad1343fbd3e82d9305de72c078117745a679210cc3d"),
        (128, "cc548ca2dec1f6fe4f58b2e27aa9c7521607df1130d140b55a4dad0665302356"),
        (129, "81e89a7b2911aaa7795f9e3d4910cb47d6cd2b00d83b8399481527261a1a7519"),
        (300, "4ebe2a8bd5ece93fb899b68e8a5fe64464b2058a5ddca6c079bc907930aa3003"),
    ] {
        assert_eq!(hex(&sha256(&pattern(n))), digest, "{n} bytes");
    }
}

#[test]
fn hmac_matches_the_rfc_4231_vectors() {
    for (key, data, mac) in [
        (
            vec![0x0b; 20],
            b"Hi There".to_vec(),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
        ),
        (
            b"Jefe".to_vec(),
            b"what do ya want for nothing?".to_vec(),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
        ),
        (
            vec![0xaa; 20],
            vec![0xdd; 50],
            "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe",
        ),
        (
            (1..=25).collect(),
            vec![0xcd; 50],
            "82558a389a443c0ea4cc819899f2083a85f0faa3e578f8077a2e3ff46729665b",
        ),
        // Keys longer than a block are hashed first.
        (
            vec![0xaa; 131],
            b"Test Using Larger Than Block-Size Key - Hash Key First".to_vec(),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
        ),
        (
            vec![0xaa; 131],
            b"This is a test using a larger than block-size key and a larger than block-size data. The key needs to be hashed before being used by the HMAC algorithm."
                .to_vec(),
            "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2",
        ),
    ] {
        assert_eq!(hex(&hmac_sha256(&key, &[&data])), mac);

        let (a, b) = data.split_at(data.len() / 3);
        assert_eq!(hex(&hmac_sha256(&key, &[a, &[], b])), mac);
    }
}

#[test]
fn secrets_are_long_enough_and_never_shown() {
    let short = Secret::new(b"too short").expect_err("a 9-byte secret is refused");
    assert_eq!(short.kind(), io::ErrorKind::InvalidInput);
    assert!(
        short.to_string().contains("at least 16 bytes, this one has 9"),
        "{short}"
    );
    assert!(Secret::new(&[0; MIN_SECRET - 1]).is_err(), "one byte short is refused");
    assert!(Secret::new(&[0; MIN_SECRET]).is_ok(), "the minimum is accepted");
    assert_eq!(format!("{:?}", secret()), "Secret(..)");
}

#[test]
fn a_secret_file_loses_its_trailing_newline() {
    let path = std::env::temp_dir().join(format!("raft-auth-secret-{}", std::process::id()));
    let want = Secret::new(b"a-secret-of-some-length").expect("long enough");
    for text in [
        &b"a-secret-of-some-length"[..],
        b"a-secret-of-some-length\n",
        b"a-secret-of-some-length\r\n",
        b"a-secret-of-some-length\n\n",
    ] {
        std::fs::write(&path, text).expect("write the secret file");
        assert!(Secret::from_file(&path).expect("read") == want, "{text:?}");
    }

    std::fs::write(&path, b"short\n").expect("write the secret file");
    let e = Secret::from_file(&path).expect_err("a short secret is refused");
    assert!(e.to_string().starts_with(&path.display().to_string()), "{e}");
    assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
    std::fs::remove_file(&path).expect("remove our own temporary file");
    let e = Secret::from_file(&path).expect_err("a missing file is an error");
    assert_eq!(e.kind(), io::ErrorKind::NotFound);
    assert!(e.to_string().starts_with(&path.display().to_string()), "{e}");
}

#[test]
fn two_ends_with_the_same_secret_talk_both_ways() {
    let (client, server) = handshake(&secret(), &secret());
    let (mut client, mut server) = (client.expect("client"), server.expect("server"));
    assert!(client.is_authenticated() && server.is_authenticated());
    let data = pattern(3 * MAX_RECORD + 11);
    thread::scope(|scope| {
        let echo = scope.spawn(|| {
            let mut got = vec![0u8; data.len()];
            server.read_exact(&mut got).expect("read the request");
            server.write_all(&got).expect("echo it");
            server.write_all(b"done").expect("say done");
        });
        client.write_all(&data).expect("send the request");
        let mut back = vec![0u8; data.len() + 4];
        client.read_exact(&mut back).expect("read the echo");
        assert_eq!(&back[..data.len()], &data[..]);
        assert_eq!(&back[data.len()..], b"done");
        echo.join().expect("the echo thread");
    });
}

#[test]
fn a_stranger_does_not_get_in_either_way() {
    let (client, server) = handshake(&secret(), &other_secret());
    let (client, server) = (
        client.err().expect("client refused"),
        server.err().expect("server refused"),
    );
    assert_eq!(server.kind(), io::ErrorKind::PermissionDenied);
    assert!(
        server.to_string().contains("do both sides use the same secret?"),
        "{server}"
    );
    assert!(client.to_string().contains("authentication failed"), "{client}");
}

#[test]
fn a_client_that_sends_no_proof_is_refused() {
    let (mut c, s) = tcp_pair();
    c.write_all(&[7; 100]).expect("send junk");
    let e = AuthStream::accept(s, &secret(), "test", LONG)
        .err()
        .expect("junk is refused");
    assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
}

#[test]
fn a_client_that_hangs_up_mid_handshake_is_an_error_not_a_stream() {
    let (mut c, s) = tcp_pair();
    let e = thread::scope(|scope| {
        let accepted = scope.spawn(|| AuthStream::accept(s, &secret(), "test", LONG));
        // Read the challenge first: closing with it unread would reset the connection.
        c.read_exact(&mut [0u8; 32]).expect("read the challenge");
        c.write_all(&[7; 10]).expect("send a short answer");
        drop(c);
        accepted
            .join()
            .expect("the accepting thread")
            .err()
            .expect("a cut answer is refused")
    });
    assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
}

#[test]
fn a_client_that_never_answers_times_out_when_accepted() {
    let (_c, s) = tcp_pair();
    let e = AuthStream::accept(s, &secret(), "test", Duration::from_millis(50))
        .err()
        .expect("silence is refused");
    assert!(is_timeout(e.kind()), "{e}");
}

#[test]
fn accepting_needs_a_timeout() {
    let (_c, s) = tcp_pair();
    let e = AuthStream::accept(s, &secret(), "test", Duration::ZERO)
        .err()
        .expect("zero is refused");
    assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn connecting_reports_a_closed_local_write_half() {
    let (client, mut server) = tcp_pair();
    client.shutdown(Shutdown::Write).expect("close the client's write half");
    server.write_all(&[1; 32]).expect("send the server challenge");

    let error = AuthStream::connect(client, &secret(), "test")
        .err()
        .expect("the client cannot send its proof on a closed write half");
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe, "retain the socket write error");
}

#[test]
fn accepting_reports_a_closed_local_write_half() {
    let (_client, server) = tcp_pair();
    server.shutdown(Shutdown::Write).expect("close the server's write half");

    let error = AuthStream::accept(server, &secret(), "test", LONG)
        .err()
        .expect("the server cannot send its challenge on a closed write half");
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe, "retain the socket write error");
}

#[test]
fn a_server_that_never_challenges_times_out_when_connected() {
    let (c, _s) = tcp_pair();
    c.set_read_timeout(Some(Duration::from_millis(50)))
        .expect("set the timeout");
    let e = AuthStream::connect(c, &secret(), "test")
        .err()
        .expect("silence is refused");
    assert!(is_timeout(e.kind()), "{e}");
}

#[test]
fn a_server_that_hangs_up_mid_challenge_is_an_error() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let server = thread::spawn(move || {
        let (mut s, _) = listener.accept().expect("accept");
        s.write_all(&[1; 10]).expect("send a short challenge");
    });
    let c = TcpStream::connect(addr).expect("connect");
    let e = AuthStream::connect(c, &secret(), "test")
        .err()
        .expect("a cut challenge is refused");
    assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
    server.join().expect("the fake server");
}

#[test]
fn a_server_with_a_wrong_proof_is_refused_by_the_client() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let server = thread::spawn(move || {
        let (mut s, _) = listener.accept().expect("accept");
        s.write_all(&[1; 32]).expect("send the challenge");
        s.read_exact(&mut [0u8; 64]).expect("read the client's hello");
        s.write_all(&[9; 32]).expect("send a wrong proof");
    });
    let c = TcpStream::connect(addr).expect("connect");
    let e = AuthStream::connect(c, &secret(), "test")
        .err()
        .expect("a wrong proof is refused");
    assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    server.join().expect("the fake server");
}

#[test]
fn a_connection_that_is_idle_after_the_handshake_does_not_time_out() {
    let (c, s) = tcp_pair();
    let (mut client, mut server) = thread::scope(|scope| {
        let accepted = scope.spawn(|| AuthStream::accept(s, &secret(), "test", Duration::from_millis(1000)));
        let client = AuthStream::connect(c, &secret(), "test").expect("connect");
        (client, accepted.join().expect("the accepting thread").expect("accept"))
    });
    // Idle for longer than the handshake timeout. The timeout is generous
    // so a loaded machine still finishes the handshake inside it.
    thread::sleep(Duration::from_millis(1300));
    client.write_all(b"late").expect("send");
    let mut got = [0u8; 4];
    server.read_exact(&mut got).expect("read");
    assert_eq!(&got, b"late");
}

#[test]
fn a_read_that_times_out_after_the_handshake_is_an_error() {
    let (c, s) = tcp_pair();
    c.set_read_timeout(Some(Duration::from_millis(100)))
        .expect("set the timeout");
    let (mut client, _server) = thread::scope(|scope| {
        let accepted = scope.spawn(|| AuthStream::accept(s, &secret(), "test", LONG));
        let client = AuthStream::connect(c, &secret(), "test").expect("connect");
        (client, accepted.join().expect("the accepting thread").expect("accept"))
    });
    let e = client.read(&mut [0u8; 4]).expect_err("silence is an error");
    assert!(is_timeout(e.kind()), "{e}");
}

#[test]
fn writes_to_a_closed_peer_are_errors() {
    let (client_result, server_result) = handshake(&secret(), &secret());
    let mut client = client_result.expect("client");
    drop(server_result.expect("server"));
    let mut failed = false;
    for _ in 0..100 {
        if client.write_all(&[0u8; 4096]).is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed, "writes to a closed peer must fail");
}

#[test]
fn writes_become_records_of_a_bounded_size() {
    let (client_result, server_result) = handshake(&secret(), &secret());
    let (mut client, mut server) = (client_result.expect("client"), server_result.expect("server"));
    let data = pattern(2 * MAX_RECORD + 1);
    assert_eq!(client.write(b"").expect("an empty write"), 0);
    assert_eq!(
        client.write(&data).expect("one record"),
        MAX_RECORD,
        "one record at most"
    );
    client.write_all(&data[MAX_RECORD..]).expect("the rest");
    client.flush().expect("flush");
    let mut got = vec![0u8; data.len()];
    server.read_exact(&mut got).expect("read everything back");
    assert_eq!(&got[..], &data[..]);
}

#[test]
fn a_record_of_the_largest_size_is_read_whole() {
    let big = pattern(MAX_RECORD);
    let (client_result, server_result) = handshake(&secret(), &secret());
    let (mut client, mut server) = (client_result.expect("client"), server_result.expect("server"));
    client.write_all(&big).expect("send");
    let mut got = vec![0u8; big.len()];
    server.read_exact(&mut got).expect("read");
    assert_eq!(got, big);
}

#[test]
fn an_empty_read_is_empty_and_the_end_of_the_stream_is_zero() {
    let (client_result, server_result) = handshake(&secret(), &secret());
    let (mut client, mut server) = (client_result.expect("client"), server_result.expect("server"));
    assert_eq!(client.read(&mut []).expect("an empty read"), 0);
    drop(client);
    let mut rest = Vec::new();
    assert_eq!(server.read_to_end(&mut rest).expect("the end of the stream"), 0);
}

/// Rewrites the records a server sends. Gets each record's number and its
/// bytes (`len | payload | tag`) and returns the frames to forward in its place.
type Mangle = Box<dyn FnMut(usize, Vec<u8>) -> Vec<Vec<u8>> + Send>;

/// Forwards client to server unchanged, and server to client through `mangle`.
/// Returns the address the client dials. A side that closes ends the relay;
/// the assertions are on the two endpoints, so relay errors are not reported.
fn relay(server: SocketAddr, mangle: Mangle) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the relay");
    let addr = listener.local_addr().expect("relay address");
    let thread = thread::spawn(move || {
        let Ok((client, _)) = listener.accept() else { return };
        let Ok(upstream) = TcpStream::connect(server) else {
            return;
        };
        let (Ok(mut to_server), Ok(mut from_client)) = (upstream.try_clone(), client.try_clone()) else {
            return;
        };
        let forward = thread::spawn(move || {
            // The relay is best-effort; endpoint assertions report the meaningful failure.
            let _ = io::copy(&mut from_client, &mut to_server);
        });
        pump(upstream, client, mangle);
        forward.join().expect("the forwarding thread");
    });
    (addr, thread)
}

/// Copies the server's 64-byte handshake, then its records through `mangle`.
fn pump(mut from: TcpStream, mut to: TcpStream, mut mangle: Mangle) {
    let mut challenge = [0u8; 32];
    let mut proof = [0u8; 32];
    if from.read_exact(&mut challenge).is_ok()
        && to.write_all(&challenge).is_ok()
        && from.read_exact(&mut proof).is_ok()
        && to.write_all(&proof).is_ok()
    {
        let mut index = 0;
        while let Some(frame) = read_frame(&mut from) {
            for out in mangle(index, frame) {
                if to.write_all(&out).is_err() {
                    return;
                }
            }
            index += 1;
        }
    }
    let _ = to.shutdown(Shutdown::Write);
}

fn read_frame(from: &mut TcpStream) -> Option<Vec<u8>> {
    let mut len = [0u8; 4];
    from.read_exact(&mut len).ok()?;
    let mut frame = len.to_vec();
    let mut rest = vec![0u8; u32::from_le_bytes(len) as usize + TAG];
    from.read_exact(&mut rest).ok()?;
    frame.extend(rest);
    Some(frame)
}

fn keep() -> Mangle {
    Box::new(|_, frame| vec![frame])
}

fn flip(record: usize, byte: usize, bit: u8) -> Mangle {
    Box::new(move |index, mut frame| {
        if index == record {
            frame[byte] ^= bit;
        }
        vec![frame]
    })
}

/// Serves one client: the handshake, then each payload as one record.
fn serve(listener: TcpListener, payloads: Vec<Vec<u8>>) -> JoinHandle<()> {
    thread::spawn(move || {
        let (stream, _) = listener.accept().expect("accept the client");
        let mut server = AuthStream::accept(stream, &secret(), "test", LONG).expect("handshake");
        for payload in payloads {
            server.write_all(&payload).expect("send a record");
        }
    })
}

/// Connects through the relay and reads to the end. Its outcome is the client's.
fn read_through(mangle: Mangle, payloads: Vec<Vec<u8>>) -> io::Result<Vec<u8>> {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let server_addr = listener.local_addr().expect("address");
    let server = serve(listener, payloads);
    let (relay_addr, relayed) = relay(server_addr, mangle);
    let mut client = AuthStream::connect(TcpStream::connect(relay_addr).expect("dial"), &secret(), "test")
        .expect("handshake through the relay");
    let mut out = Vec::new();
    let outcome = client.read_to_end(&mut out).map(|_| out);
    drop(client);
    relayed.join().expect("the relay thread");
    server.join().expect("the server thread");
    outcome
}

#[test]
fn records_relayed_as_they_were_sent_are_read() {
    let got = read_through(keep(), [b"hello ".to_vec(), b"".to_vec(), b"world".to_vec()].into())
        .expect("every record checks out");
    assert_eq!(got, b"hello world");
}

#[test]
fn a_record_changed_on_the_wire_is_refused_wherever_it_is() {
    let payload = b"hello world".to_vec();
    let record_len = 4 + payload.len() + TAG;
    for byte in 0..record_len {
        for bit in [0x01, 0x80] {
            let e = read_through(flip(0, byte, bit), vec![payload.clone()]).expect_err("a changed record is refused");
            assert!(
                [io::ErrorKind::InvalidData, io::ErrorKind::UnexpectedEof].contains(&e.kind()),
                "byte {byte}, bit {bit:#x}: {e}"
            );
        }
    }
}

#[test]
fn a_record_cut_short_anywhere_is_an_unexpected_eof() {
    let payload = b"hello world".to_vec();
    let record_len = 4 + payload.len() + TAG;
    for keep_bytes in 1..record_len {
        let cut: Mangle = Box::new(move |_, mut frame| {
            frame.truncate(keep_bytes);
            vec![frame]
        });
        let e = read_through(cut, vec![payload.clone()]).expect_err("a truncated record is an error");
        assert_eq!(
            e.kind(),
            io::ErrorKind::UnexpectedEof,
            "cut after {keep_bytes} bytes: {e}"
        );
    }
}

#[test]
fn a_record_too_large_for_the_limit_is_refused() {
    let big = vec![1u8; 8];
    let e = read_through(
        Box::new(|_, mut frame| {
            frame[3] = 0x80;
            vec![frame]
        }),
        vec![big],
    )
    .expect_err("an oversized length is refused");
    assert_eq!(e.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn a_replayed_dropped_or_reordered_record_is_refused() {
    let payloads = vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()];
    let replay: Mangle = Box::new(|index, frame| {
        if index == 0 {
            vec![frame.clone(), frame]
        } else {
            vec![frame]
        }
    });
    let drop_second: Mangle = Box::new(|index, frame| if index == 1 { vec![] } else { vec![frame] });
    let mut held = None;
    let reorder: Mangle = Box::new(move |index, frame| match index {
        0 => {
            held = Some(frame);
            vec![]
        }
        1 => vec![frame, held.take().expect("the first record was held")],
        _ => vec![frame],
    });
    assert_eq!(
        read_through(keep(), payloads.clone()).expect("in order"),
        b"onetwothree"
    );
    for (name, mangle) in [("replayed", replay), ("dropped", drop_second), ("reordered", reorder)] {
        let e = read_through(mangle, payloads.clone()).expect_err(name);
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{name}");
    }
}

#[test]
fn a_connection_that_has_not_authenticated_passes_bytes_as_they_are() {
    let (c, s) = tcp_pair();
    let (mut c, mut s) = (AuthStream::plain(c), AuthStream::plain(s));
    assert!(!c.is_authenticated());
    c.write_all(b"ping").expect("send");
    let mut got = [0u8; 4];
    s.read_exact(&mut got).expect("read");
    assert_eq!(&got, b"ping");
    s.flush().expect("flush");
}

#[cfg(coverage)]
#[test]
fn coverage_final_proof_write_failure_reaches_public_accept() {
    if std::env::var_os("LUMEN_RAFT_AUTH_COVERAGE_FAULT").is_none() {
        let status = std::process::Command::new(std::env::current_exe().expect("test executable path"))
            .args(["--exact", "coverage_final_proof_write_failure_reaches_public_accept"])
            .env("LUMEN_RAFT_AUTH_COVERAGE_FAULT", "auth.server-final-proof-write")
            .status()
            .expect("coverage child starts");
        assert!(status.success(), "coverage child failed");
        return;
    }

    let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
    let address = listener.local_addr().expect("listener address");
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("client connects");
        AuthStream::accept(stream, &secret(), "test", LONG).map(drop)
    });
    let stream = TcpStream::connect(address).expect("connect to accepting side");
    assert!(AuthStream::connect(stream, &secret(), "test").is_err());
    let error = server
        .join()
        .expect("accepting thread does not panic")
        .expect_err("coverage fault fails the final proof write");
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}
