//! The write-ahead log as files: one per generation, replaced by a flush,
//! read back on open, and cut or refused according to where it is damaged.

#[path = "support/points.rs"]
mod points;
#[path = "support/scratch.rs"]
mod scratch;

use flashkv::log;
use lumen_tsvdb::{Db, FieldValue, Point, Query};
use points::cpu;
use scratch::{opts, Scratch};
use std::fs;
use std::path::{Path, PathBuf};

fn gen_name(gen: u64) -> String {
    format!("{gen:016x}.tswal")
}

fn logs(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("list the database directory")
        .map(|e| {
            e.expect("read a directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|n| n.ends_with(".tswal"))
        .collect();
    names.sort();
    names
}

fn only_log(dir: &Path) -> PathBuf {
    let names = logs(dir);
    assert_eq!(names.len(), 1, "one live log, found {names:?}");
    dir.join(&names[0])
}

/// A closed database with one point, so its only log holds one record.
fn db_with_a_point(scratch: &Scratch) {
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.close().expect("close");
}

/// Replaces the only record of the log with `edit` applied to its payload.
fn edit_the_record(dir: &Path, edit: impl FnOnce(&mut Vec<u8>)) {
    let log_path = only_log(dir);
    let bytes = fs::read(&log_path).expect("read the log");
    let records = log::parse_checked(&bytes, "wal").expect("a clean log");
    let mut payload = records.first().expect("one record").to_vec();
    edit(&mut payload);
    let mut framed = Vec::new();
    log::frame(&mut framed, &payload);
    fs::write(&log_path, framed).expect("write the log");
}

#[test]
fn a_new_database_starts_its_first_log_and_a_reopen_starts_another() {
    let scratch = Scratch::new("log-generations");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    assert_eq!(logs(scratch.path()), [gen_name(0)]);
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.write_points(&[cpu("a", 2, 2.0)]).expect("write a point");
    assert_eq!(db.stats().wal_records, 2);
    db.close().expect("close");
    let db = Db::open(scratch.path(), opts()).expect("reopen");
    assert_eq!(db.stats().wal_records, 2, "the records are replayed");
    assert_eq!(db.stats().buffered_points, 2);
    assert_eq!(logs(scratch.path()), [gen_name(0), gen_name(1)]);
}

#[test]
fn a_flush_replaces_every_log_with_the_next_generation() {
    let scratch = Scratch::new("log-flush");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.flush().expect("flush");
    assert_eq!(logs(scratch.path()), [gen_name(1)]);
    assert_eq!(db.stats().wal_records, 0);
    db.write_points(&[cpu("a", 2, 2.0)]).expect("write a point");
    db.close().expect("close");
    assert_eq!(logs(scratch.path()), [gen_name(1)]);
}

#[test]
fn a_stale_log_is_removed_without_being_read() {
    let scratch = Scratch::new("log-stale");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.flush().expect("flush: the points of log 0 are in chunks");
    db.write_points(&[cpu("a", 2, 2.0)]).expect("write a point");
    db.close().expect("close");
    // A log that a crash left behind after its points were in chunks.
    let other = Scratch::new("log-stale-source");
    let source = Db::open(other.path(), opts()).expect("open the source");
    source.write_points(&[cpu("a", 99, 99.0)]).expect("write a point");
    source.close().expect("close the source");
    fs::copy(only_log(other.path()), scratch.path().join(gen_name(0))).expect("plant the log");
    let db = Db::open(scratch.path(), opts()).expect("open");
    assert_eq!(
        logs(scratch.path()),
        [gen_name(1), gen_name(2)],
        "the stale log is gone, the open starts generation 2"
    );
    let times: Vec<i64> = db
        .query(&Query::new("cpu", "usage"))
        .expect("query")
        .iter()
        .map(|r| r.ts)
        .collect();
    assert_eq!(times, [1, 2], "the point of the stale log is not read");
}

#[test]
fn a_torn_tail_is_dropped_and_the_points_before_it_are_kept() {
    let scratch = Scratch::new("log-torn");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.write_points(&[cpu("a", 2, 2.0)]).expect("write a point");
    db.close().expect("close");
    let log_path = only_log(scratch.path());
    let mut bytes = fs::read(&log_path).expect("read the log");
    bytes.extend_from_slice(&[9, 9, 9, 9, 200, 0, 0, 0, 1, 2, 3]);
    fs::write(&log_path, &bytes).expect("append a torn write");
    let db = Db::open(scratch.path(), opts()).expect("a torn tail is not an error");
    assert_eq!(db.query(&Query::new("cpu", "usage")).expect("query").len(), 2);
}

#[test]
fn damage_in_the_middle_of_a_log_stops_the_open() {
    let scratch = Scratch::new("log-middle");
    db_with_a_point(&scratch);
    let log_path = only_log(scratch.path());
    let mut bytes = fs::read(&log_path).expect("read the log");
    // A second copy of the record makes the first one damaged in the middle.
    let first = bytes.len();
    bytes.extend_from_within(..first);
    bytes[first / 4] ^= 0xff;
    fs::write(&log_path, &bytes).expect("damage the log");
    assert!(Db::open(scratch.path(), opts()).is_err());
}

#[test]
fn a_framed_record_that_is_not_a_record_fails_the_open() {
    let scratch = Scratch::new("log-not-record");
    db_with_a_point(&scratch);
    edit_the_record(scratch.path(), |payload| *payload = vec![7, 7, 7]);
    let err = Db::open(scratch.path(), opts())
        .err()
        .expect("a framed record that is not a record must fail the open")
        .to_string();
    assert!(err.contains("record of the log"), "{err}");
}

// Layout of a record: version, column count, then the id and the type of the column.
const COLUMN_ID: usize = 2;
const COLUMN_TYPE: usize = 3;
const SCHEMA_ERROR: &str = "a column that is not there or not of that type";

#[test]
fn a_record_of_a_column_that_is_not_there_fails_the_open() {
    let scratch = Scratch::new("log-no-column");
    db_with_a_point(&scratch);
    edit_the_record(scratch.path(), |p| p[COLUMN_ID] = 127);
    let err = Db::open(scratch.path(), opts())
        .err()
        .expect("a record of an unknown column must fail the open")
        .to_string();
    assert!(err.contains(SCHEMA_ERROR), "{err}");
}

#[test]
fn a_record_of_a_column_of_another_type_fails_the_open() {
    let scratch = Scratch::new("log-other-type");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    // An Int and a UInt are both one byte for a small value, so the record
    // still decodes and only the type of the column is wrong.
    let int_point = Point::new("cpu")
        .tag("host", "a")
        .field("usage", FieldValue::Int(5))
        .at(1);
    db.write_points(&[int_point]).expect("write a point");
    db.close().expect("close");
    edit_the_record(scratch.path(), |p| p[COLUMN_TYPE] = 2);
    let err = Db::open(scratch.path(), opts())
        .err()
        .expect("a record of another type must fail the open")
        .to_string();
    assert!(err.contains(SCHEMA_ERROR), "{err}");
}
