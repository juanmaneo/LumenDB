use lumen_cluster::{client::execute, ClusterOptions, Code, ReplicatedDb, Reply, Request, NOTE_EVERY};
use std::error::Error;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(20);

fn directory(name: &str) -> std::io::Result<PathBuf> {
    let path = std::env::temp_dir().join(format!("cluster-boundary-{name}-{}", std::process::id()));
    fs::create_dir(&path)?;
    Ok(path)
}

fn options() -> ClusterOptions {
    let mut settings = ClusterOptions::default();
    settings.db.kv.background = false;
    settings.raft.tick = Duration::from_millis(2);
    settings.raft.snapshot_every = 0;
    settings.election_timeout = (5, 10);
    settings.heartbeat = 1;
    settings
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

fn wait_for_leader(db: &ReplicatedDb) {
    let deadline = Instant::now() + TIMEOUT;
    while !db.is_leader() {
        assert!(Instant::now() < deadline, "the single voter should elect itself");
        thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn malformed_saved_peers_do_not_prevent_opening() -> Result<(), Box<dyn Error>> {
    for (name, payload) in [
        ("utf8", &b"\xff"[..]),
        ("separator", &b"missing-separator\n"[..]),
        ("id", &b"bad 127.0.0.1:9000\n"[..]),
        ("address", &b"2 bad-address\n"[..]),
        ("partial", &b"2 127.0.0.1:9000\nbad-line\n"[..]),
    ] {
        let dir = directory(name)?;
        let mut framed = Vec::new();
        flashkv::log::frame(&mut framed, payload);
        fs::write(dir.join("peers"), framed)?;

        let db = ReplicatedDb::open(&dir, 1, loopback(), &[1], &[], options())?;
        assert!(
            db.server().transport().peers().is_empty(),
            "a malformed peer list must be discarded in its entirety: {name}"
        );
        db.shutdown()?;
    }
    Ok(())
}

#[test]
fn applied_progress_is_saved_before_shutdown() -> Result<(), Box<dyn Error>> {
    let dir = directory("periodic-note")?;
    let db = ReplicatedDb::open(&dir, 1, loopback(), &[1], &[], options())?;
    wait_for_leader(&db);
    for index in 0..NOTE_EVERY {
        db.write_lines(&format!("cpu usage=1i {index}"), TIMEOUT)?;
    }

    let framed = fs::read(dir.join("applied"))?;
    let (records, end) = flashkv::log::parse(&framed);
    assert_eq!(end, framed.len(), "the periodic note must be completely framed");
    assert_eq!(records.len(), 1, "the note must contain exactly one index");
    let saved = u64::from_le_bytes(records[0].try_into()?);
    assert!(saved >= NOTE_EVERY, "the periodic note must advance without shutdown");
    assert!(
        saved <= db.stats().applied_index,
        "the note must never precede application"
    );
    db.shutdown()?;
    Ok(())
}

#[test]
fn a_peer_save_failure_is_an_internal_protocol_error() -> Result<(), Box<dyn Error>> {
    let dir = directory("peer-save")?;
    let db = ReplicatedDb::open(&dir, 1, loopback(), &[1], &[], options())?;
    fs::create_dir(dir.join("peers.tmp"))?;

    let reply = execute(&db, &Request::Peer(2, loopback()), TIMEOUT);
    assert!(
        matches!(
            reply,
            Reply::Err {
                code: Code::Internal,
                ..
            }
        ),
        "the protocol must report the failed peer-file write: {reply:?}"
    );
    db.shutdown()?;
    Ok(())
}

#[test]
fn a_periodic_note_failure_stops_application() -> Result<(), Box<dyn Error>> {
    let dir = directory("periodic-note-failure")?;
    let db = ReplicatedDb::open(&dir, 1, loopback(), &[1], &[], options())?;
    wait_for_leader(&db);
    fs::create_dir(dir.join("applied.tmp"))?;

    let mut failed = false;
    for index in 0..NOTE_EVERY {
        match db.write_lines(&format!("cpu usage=1i {index}"), TIMEOUT) {
            Ok(_) => {}
            Err(error) => {
                assert!(
                    matches!(error, lumen_cluster::Error::Server(_)),
                    "a failed durability note must surface as a server failure: {error}"
                );
                failed = true;
                break;
            }
        }
    }
    assert!(
        failed,
        "application must fail when its periodic note cannot be persisted"
    );
    assert!(db.shutdown().is_err(), "shutdown must retain the note failure");
    Ok(())
}
