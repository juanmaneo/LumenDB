mod support;

use flashkv::memenv::MemEnv;
use lumen_tsvdb::chunk::{Chunk, ChunkStats};
use lumen_tsvdb::compact::Compactor;
use lumen_tsvdb::partition::encode_bucket;
use lumen_tsvdb::{Db, DbOptions, FieldType, FieldValue};
use std::sync::Arc;
use std::time::Duration;
use support::{db_path, options, PanicOnAppend};

/// A chunk of column 0 in partition `bucket`, as the store keeps it.
fn data_key(bucket: i64, seq: u64) -> Vec<u8> {
    [
        &b"D"[..],
        &0u64.to_be_bytes(),
        &encode_bucket(bucket),
        &seq.to_be_bytes(),
    ]
    .concat()
}

fn stats_key(bucket: i64, seq: u64) -> Vec<u8> {
    let mut key = data_key(bucket, seq);
    key[0] = b'E';
    key
}

fn seed(settings: &DbOptions) {
    let db = Db::open(&db_path(), settings.clone()).expect("create fixture database");
    db.write_lines("cpu usage=1 1").expect("write one point");
    db.flush().expect("flush the first chunk");
    db.close().expect("close before modifying the store");
}

fn put_chunk(store: &flashkv::Db, bucket: i64, seq: u64, chunk: &Chunk, stats: &ChunkStats) {
    store
        .put(&data_key(bucket, seq), &chunk.encode())
        .expect("insert chunk");
    store
        .put(&stats_key(bucket, seq), &stats.encode())
        .expect("insert chunk statistics");
}

#[test]
fn a_group_of_chunks_without_points_fails_compaction() {
    let settings = options(Arc::new(MemEnv::new()));
    seed(&settings);
    let store = flashkv::Db::open(&db_path(), settings.kv.clone()).expect("open backing store");
    let empty = Chunk::from_points(FieldType::Float, Vec::new()).expect("empty chunk");
    let no_points = ChunkStats {
        count: 0,
        min_ts: 0,
        max_ts: 0,
        numbers: None,
    };
    put_chunk(&store, 1, 1, &empty, &no_points);
    put_chunk(&store, 1, 2, &empty, &no_points);
    store.close().expect("close modified store");
    let db = Db::open(&db_path(), settings).expect("reopen with empty chunks");
    let err = db.compact().expect_err("a group without points must not compact");
    assert!(err.to_string().contains("empty chunk"), "unexpected error: {err}");
    db.close().expect("close after failed compaction");
}

#[test]
fn a_group_mixing_column_types_fails_compaction() {
    let settings = options(Arc::new(MemEnv::new()));
    seed(&settings);
    let store = flashkv::Db::open(&db_path(), settings.kv.clone()).expect("open backing store");
    let float = Chunk::from_points(FieldType::Float, vec![(1, FieldValue::Float(1.0))]).expect("float chunk");
    let int = Chunk::from_points(FieldType::Int, vec![(2, FieldValue::Int(2))]).expect("int chunk");
    put_chunk(
        &store,
        1,
        1,
        &float,
        &float.stats().expect("non-empty chunk has statistics"),
    );
    put_chunk(
        &store,
        1,
        2,
        &int,
        &int.stats().expect("non-empty chunk has statistics"),
    );
    store.close().expect("close modified store");
    let db = Db::open(&db_path(), settings).expect("reopen with mixed chunks");
    assert!(
        db.compact().is_err(),
        "a float and an int chunk of one column must not merge"
    );
    db.close().expect("close after failed compaction");
}

/// Two flushed chunks in the same partition, so that a pass has work to do.
fn two_flushed_chunks(db: &Db) {
    db.write_lines("cpu usage=1 1").expect("write first point");
    db.flush().expect("flush first chunk");
    db.write_lines("cpu usage=2 2").expect("write second point");
    db.flush().expect("flush second chunk");
}

#[test]
fn a_compactor_whose_pass_panics_reports_it_on_stop() {
    let env = Arc::new(PanicOnAppend::new());
    let db = Arc::new(Db::open(&db_path(), options(env.clone())).expect("open database"));
    two_flushed_chunks(&db);
    env.arm();
    let worker = Compactor::start(db.clone(), Duration::from_secs(3600)).expect("start compactor");
    let err = worker.stop().expect_err("a pass that panics must be reported by stop");
    env.disarm();
    assert!(
        err.to_string().contains("compactor worker panicked"),
        "unexpected error: {err}"
    );
    assert_eq!(db.stats().compactions, 0, "a panicked pass must not count");
}

#[test]
fn a_panicking_compactor_dropped_without_stop_does_not_panic_the_caller() {
    let env = Arc::new(PanicOnAppend::new());
    let db = Arc::new(Db::open(&db_path(), options(env.clone())).expect("open database"));
    two_flushed_chunks(&db);
    env.arm();
    let worker = Compactor::start(db.clone(), Duration::from_secs(3600)).expect("start compactor");
    drop(worker);
    env.disarm();
    assert_eq!(db.stats().compactions, 0, "a panicked pass must not count");
}
