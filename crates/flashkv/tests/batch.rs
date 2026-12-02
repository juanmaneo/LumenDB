#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

mod io_support;

use lumen_flashkv::batch::WriteBatch;
use lumen_flashkv::db::{Db, DbOptions};
use lumen_flashkv::env::OsEnv;
use lumen_flashkv::error::Error;
use lumen_flashkv::log;
use lumen_flashkv::manifest::{FileKind, Manifest, file_name};
use lumen_flashkv::varint::{put_len_prefixed, put_uvarint64};
use lumen_flashkv::version::VersionEdit;
use std::path::{Path, PathBuf};

fn options() -> DbOptions {
    DbOptions {
        background: false,
        ..DbOptions::default()
    }
}

/// A WAL payload in the layout documented in `batch.rs`: `seq: u64le | count: varint | ops`.
fn wal_payload(seq: u64, count: u64, ops: &[u8]) -> Vec<u8> {
    let mut payload = seq.to_le_bytes().to_vec();
    put_uvarint64(&mut payload, count);
    payload.extend_from_slice(ops);
    payload
}

fn put_op(out: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    out.push(1);
    put_len_prefixed(out, key);
    put_len_prefixed(out, value);
}

fn delete_op(out: &mut Vec<u8>, key: &[u8]) {
    out.push(0);
    put_len_prefixed(out, key);
}

/// A database directory whose recovery replays exactly one WAL, `000002.log`,
/// containing one framed `payload`.
fn dir_with_wal(label: &str, payload: &[u8]) -> PathBuf {
    let dir = io_support::temp_dir(label).unwrap();
    let snapshot = VersionEdit {
        log_number: Some(2),
        next_file: Some(3),
        last_seq: Some(0),
        ..VersionEdit::default()
    };
    Manifest::create(&OsEnv, &dir, 1, &snapshot).expect("fixture manifest should be durable");
    let mut framed = Vec::new();
    log::frame(&mut framed, payload);
    std::fs::write(dir.join(file_name(FileKind::Log, 2)), framed).unwrap();
    dir
}

fn open_error(dir: &Path) -> Error {
    Db::open(dir, options())
        .err()
        .expect("a corrupt WAL should fail the open")
}

#[test]
fn new_batch_is_empty() {
    let batch = WriteBatch::new();

    assert!(batch.is_empty(), "a new batch should have no operations");
    assert_eq!(batch.len(), 0, "a new batch should count zero operations");
    assert!(
        batch.ops().next().is_none(),
        "a new batch should decode to no operations"
    );
}

#[test]
fn operations_are_reported_in_insertion_order() {
    let mut batch = WriteBatch::new();
    batch.put(b"k1", b"v1").delete(b"k2").put(b"", b"");

    let ops: Vec<_> = batch.ops().collect();

    assert_eq!(
        ops,
        vec![
            (&b"k1"[..], Some(&b"v1"[..])),
            (&b"k2"[..], None),
            (&b""[..], Some(&b""[..])),
        ],
        "operations should keep insertion order, with deletes reported as None"
    );
}

#[test]
fn len_counts_puts_and_deletes() {
    let mut batch = WriteBatch::new();
    batch.put(b"k1", b"v1").delete(b"k2").put(b"", b"");

    assert_eq!(batch.len(), 3, "every put and delete should be counted");
    assert!(!batch.is_empty(), "a batch with operations should not be empty");
}

#[test]
fn approximate_size_grows_with_each_operation() {
    let mut batch = WriteBatch::new();
    let empty_size = batch.approximate_size();

    batch.put(b"key", b"value");

    assert!(
        batch.approximate_size() > empty_size,
        "adding an operation should grow the approximate encoded size"
    );
}

#[test]
fn clear_removes_every_operation() {
    let mut batch = WriteBatch::new();
    batch.put(b"k", b"v");

    batch.clear();

    assert!(batch.is_empty(), "a cleared batch should be empty");
    assert_eq!(batch.len(), 0, "a cleared batch should count zero operations");
    assert!(
        batch.ops().next().is_none(),
        "a cleared batch should decode to no operations"
    );
}

#[test]
fn committed_batch_is_replayed_from_the_wal() {
    let dir = io_support::temp_dir("batch-replay").unwrap();
    let db = Db::open(&dir, options()).unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"k1", b"v1").put(b"k2", b"v2").delete(b"k2").put(b"", b"");
    db.write(&batch).unwrap();
    db.close().unwrap();

    let reopened = Db::open(&dir, options()).unwrap();

    assert_eq!(
        reopened.get(b"k1").unwrap(),
        Some(b"v1".to_vec()),
        "a put in a committed batch should survive reopen"
    );
    assert_eq!(
        reopened.get(b"k2").unwrap(),
        None,
        "a delete later in the same batch should win after reopen"
    );
    assert_eq!(
        reopened.get(b"").unwrap(),
        Some(Vec::new()),
        "an empty key and value should survive reopen"
    );
    reopened.close().unwrap();
}

#[test]
fn recovered_batch_keeps_its_recorded_sequence() {
    let mut ops = Vec::new();
    put_op(&mut ops, b"k1", b"v1");
    delete_op(&mut ops, b"k2");
    put_op(&mut ops, b"", b"");
    let dir = dir_with_wal("batch-recorded-sequence", &wal_payload(77, 3, &ops));

    let db = Db::open(&dir, options()).unwrap();

    assert_eq!(
        db.stats().last_sequence,
        79,
        "a batch recorded at sequence 77 with 3 operations should end at sequence 79"
    );
    db.close().unwrap();
}

#[test]
fn final_sequence_survives_flush_and_reopen() {
    let mut ops = Vec::new();
    put_op(&mut ops, b"earlier", b"retained");
    let dir = dir_with_wal("batch-final-sequence", &wal_payload(u64::MAX - 1, 1, &ops));
    let db = Db::open(&dir, options()).expect("the penultimate sequence should recover");
    db.put(b"last", b"durable")
        .expect("the final sequence should be writable");
    db.flush().expect("flushing at the final sequence should succeed");
    db.close().expect("closing the flushed database should succeed");

    let reopened = Db::open(&dir, options()).expect("the flushed database should reopen");
    assert_eq!(
        reopened.get(b"earlier").expect("the earlier key should be readable"),
        Some(b"retained".to_vec()),
        "flush at u64::MAX must retain the first version of every key"
    );
    assert_eq!(
        reopened.get(b"last").expect("the final key should be readable"),
        Some(b"durable".to_vec()),
        "the acknowledged final write must survive flush and reopen"
    );
    assert!(
        matches!(reopened.put(b"overflow", b"rejected"), Err(Error::InvalidInput(_))),
        "writes after sequence exhaustion must fail without wrapping"
    );
    reopened.close().expect("closing the reopened database should succeed");
}

#[test]
fn wal_record_shorter_than_batch_header_is_corruption() {
    let dir = dir_with_wal("batch-short-header", &[1, 2, 3]);

    let error = open_error(&dir);

    assert!(
        matches!(error, Error::Corruption(_)),
        "a WAL record shorter than the batch header should be corruption, got: {error}"
    );
}

#[test]
fn wal_batch_count_mismatch_is_corruption() {
    let mut ops = Vec::new();
    put_op(&mut ops, b"a", b"b");
    let dir = dir_with_wal("batch-count-mismatch", &wal_payload(1, 2, &ops));

    let error = open_error(&dir);

    assert!(
        matches!(error, Error::Corruption(_)),
        "a batch whose count disagrees with its operations should be corruption, got: {error}"
    );
    assert!(
        error.to_string().contains("count"),
        "the message should name the count mismatch, got: {error}"
    );
}

#[test]
fn wal_batch_unknown_operation_kind_is_corruption() {
    // kind 7, key length 1, key "a"
    let dir = dir_with_wal("batch-unknown-kind", &wal_payload(1, 1, &[7, 1, b'a']));

    let error = open_error(&dir);

    assert!(
        matches!(error, Error::Corruption(_)),
        "an unknown operation kind should be corruption, got: {error}"
    );
    assert!(
        error.to_string().contains("unknown"),
        "the message should name the unknown operation, got: {error}"
    );
}

#[test]
fn wal_batch_truncated_operation_is_corruption() {
    // a put whose value length promises one byte that is missing
    let dir = dir_with_wal("batch-truncated-op", &wal_payload(1, 1, &[1, 1, b'a', 1]));

    let error = open_error(&dir);

    assert!(
        matches!(error, Error::Corruption(_)),
        "a truncated operation should be corruption, got: {error}"
    );
}
