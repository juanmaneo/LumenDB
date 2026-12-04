use flashkv::memenv::MemEnv;
use lumen_tsvdb::chunk::ChunkStats;
use lumen_tsvdb::compact::Compactor;
use lumen_tsvdb::{Db, DbOptions, Query};
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn options() -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(MemEnv::new()),
            background: false,
            ..Default::default()
        },
        compact_min_chunks: 2,
        threads: 1,
        ..Default::default()
    }
}

fn seed(path: &Path, settings: &DbOptions) {
    let db = Db::open(path, settings.clone()).expect("create compaction fixture");
    db.write_lines("cpu,host=a usage=1 1\ncpu,host=b usage=1 1")
        .expect("write two columns");
    db.flush().expect("flush initial chunks");
    db.close().expect("close before modifying stored data");
}

#[test]
fn corrupt_chunks_fail_compaction_in_first_and_last_groups() {
    for column in [0u64, 1] {
        let path = Path::new("corrupt-compaction-group");
        let settings = options();
        seed(path, &settings);
        let storage = flashkv::Db::open(path, settings.kv.clone()).expect("open backing store");
        let key = [
            b"D".as_slice(),
            &column.to_be_bytes(),
            &lumen_tsvdb::partition::encode_bucket(0),
            &999u64.to_be_bytes(),
        ]
        .concat();
        let mut stats_key = key.clone();
        stats_key[0] = b'E';
        let stats = ChunkStats {
            count: 1,
            min_ts: 0,
            max_ts: 0,
            numbers: None,
        };
        storage.put(&key, b"\x09").expect("insert corrupt chunk");
        storage
            .put(&stats_key, &stats.encode())
            .expect("insert chunk catalog entry");
        storage.close().expect("close modified store");
        let db = Db::open(path, settings).expect("open database with damaged chunk");
        assert!(db.compact().is_err(), "corrupt column {column} must fail compaction");
        db.close().expect("close after failed compaction");
    }
}

#[test]
fn malformed_chunk_keys_fail_compaction_without_panicking() {
    for keys in [vec![b"Eab".as_slice()], vec![b"Eab".as_slice(), b"Eac".as_slice()]] {
        let path = Path::new("invalid-compaction-key");
        let settings = options();
        seed(path, &settings);
        let storage = flashkv::Db::open(path, settings.kv.clone()).expect("open backing store");
        for key in &keys {
            storage.put(key, b"").expect("insert malformed catalog key");
        }
        storage.close().expect("close modified store");
        let db = Db::open(path, settings).expect("open database with malformed catalog");
        if keys.len() == 1 {
            assert_eq!(
                db.compact().expect("skip singleton group"),
                0,
                "singleton must not merge"
            );
        } else {
            let failure = db.compact().expect_err("malformed key must stop merge");
            assert!(
                failure.to_string().contains("bad chunk statistics key entry"),
                "{failure}"
            );
        }
        db.close().expect("close malformed-key fixture");
    }
}

#[test]
fn periodic_compactor_merges_new_chunks_after_its_first_pass() {
    let settings = options();
    let db = Arc::new(Db::open(Path::new("periodic-compaction"), settings).expect("create database"));
    for timestamp in 0..2 {
        db.write_lines(&format!("cpu usage=1 {timestamp}"))
            .expect("write initial point");
        db.flush().expect("flush initial point");
    }
    let worker = Compactor::start(Arc::clone(&db), Duration::from_millis(1)).expect("start compactor");
    let wait_for = |count| {
        let started = Instant::now();
        while db.stats().compactions < count {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "compactor must finish pass {count}"
            );
            thread::sleep(Duration::from_millis(1));
        }
    };
    wait_for(1);
    db.write_lines("cpu usage=1 2").expect("write another point");
    db.flush().expect("flush another chunk");
    wait_for(2);
    assert!(
        worker.stop().expect("join compactor") >= 2,
        "worker must make multiple passes"
    );
    assert_eq!(db.stats().compactions, 2, "both groups must merge");
    assert_eq!(
        db.query(&Query::new("cpu", "usage"))
            .expect("query merged chunks")
            .len(),
        3,
        "compaction must retain all timestamps"
    );
}
