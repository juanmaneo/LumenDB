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
use std::path::Path;

fn create_manifest(dir: &Path, snapshot: &VersionEdit) {
    Manifest::create(&OsEnv, dir, 1, snapshot).expect("fixture manifest should be durable");
}

#[test]
fn write_rejects_exhausted_sequence_from_recovered_manifest() {
    let dir = io_support::temp_dir("sequence-exhausted").unwrap();
    create_manifest(
        &dir,
        &VersionEdit {
            log_number: Some(2),
            next_file: Some(2),
            last_seq: Some(u64::MAX),
            ..VersionEdit::default()
        },
    );
    let db = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .unwrap();

    let error = db.put(b"key", b"value").unwrap_err();

    assert!(
        matches!(error, Error::InvalidInput(_)),
        "sequence exhaustion should be an input error"
    );
    db.close().unwrap();
}

#[test]
fn recovery_rejects_wal_sequence_range_overflow_as_corruption() {
    let dir = io_support::temp_dir("wal-sequence-overflow").unwrap();
    create_manifest(
        &dir,
        &VersionEdit {
            log_number: Some(2),
            next_file: Some(3),
            last_seq: Some(0),
            ..VersionEdit::default()
        },
    );
    let mut payload = u64::MAX.to_le_bytes().to_vec();
    put_uvarint64(&mut payload, 2);
    payload.push(1);
    put_len_prefixed(&mut payload, b"first");
    put_len_prefixed(&mut payload, b"value");
    payload.push(1);
    put_len_prefixed(&mut payload, b"second");
    put_len_prefixed(&mut payload, b"value");
    let mut framed = Vec::new();
    log::frame(&mut framed, &payload);
    std::fs::write(dir.join(file_name(FileKind::Log, 2)), framed).unwrap();

    let error = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .err()
    .expect("overflowing WAL should be rejected");

    assert!(
        matches!(error, Error::Corruption(_)),
        "overflow in a recovered WAL should be corruption"
    );
}

#[test]
fn empty_recovered_batch_does_not_advance_sequence() {
    let dir = io_support::temp_dir("empty-recovered-batch").unwrap();
    create_manifest(
        &dir,
        &VersionEdit {
            log_number: Some(2),
            next_file: Some(3),
            last_seq: Some(0),
            ..VersionEdit::default()
        },
    );
    let mut payload = 7u64.to_le_bytes().to_vec();
    put_uvarint64(&mut payload, 0);
    let mut framed = Vec::new();
    log::frame(&mut framed, &payload);
    std::fs::write(dir.join(file_name(FileKind::Log, 2)), framed).unwrap();

    let db = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .unwrap();

    assert_eq!(
        db.stats().last_sequence,
        0,
        "an empty recovered batch should not consume a sequence"
    );
    db.close().unwrap();
}

#[test]
fn recovery_rejects_exhausted_file_number_before_creating_files() {
    let dir = io_support::temp_dir("file-number-exhausted").unwrap();
    create_manifest(
        &dir,
        &VersionEdit {
            next_file: Some(u64::MAX),
            ..VersionEdit::default()
        },
    );

    let error = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .err()
    .expect("exhausted file numbers should be rejected");

    assert!(
        matches!(error, Error::Corruption(_)),
        "file-number exhaustion should be corruption"
    );
    assert!(
        !dir.join(file_name(FileKind::Log, u64::MAX)).exists(),
        "recovery should detect exhausted file numbers before creating a WAL"
    );
}

#[test]
fn recovery_rejects_file_number_overflow_after_manifest_number() {
    let dir = io_support::temp_dir("next-file-number-overflow").unwrap();
    create_manifest(
        &dir,
        &VersionEdit {
            next_file: Some(u64::MAX - 1),
            ..VersionEdit::default()
        },
    );

    let error = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .err()
    .expect("next file number overflow should be rejected");

    assert!(
        matches!(error, Error::Corruption(_)),
        "file-number exhaustion should be corruption"
    );
}

#[test]
fn recovery_rejects_maximum_owned_file_number() {
    let dir = io_support::temp_dir("owned-file-number-exhausted").unwrap();
    create_manifest(&dir, &VersionEdit::default());
    std::fs::write(dir.join(file_name(FileKind::Log, u64::MAX)), b"").unwrap();

    let error = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .err()
    .expect("maximum owned file number should be rejected");

    assert!(
        matches!(error, Error::Corruption(_)),
        "an owned maximum file number should exhaust the file-number space"
    );
}

#[test]
fn overflow_batch_is_rejected_before_it_is_written() {
    let dir = io_support::temp_dir("batch-sequence-overflow").unwrap();
    create_manifest(
        &dir,
        &VersionEdit {
            log_number: Some(2),
            next_file: Some(2),
            last_seq: Some(u64::MAX - 1),
            ..VersionEdit::default()
        },
    );
    let db = Db::open(
        &dir,
        DbOptions {
            background: false,
            ..DbOptions::default()
        },
    )
    .unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"first", b"value").put(b"second", b"value");

    let error = db.write(&batch).unwrap_err();

    assert!(
        matches!(error, Error::InvalidInput(_)),
        "batch sequence overflow should be an input error"
    );
    db.close().unwrap();
}
