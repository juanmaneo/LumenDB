//! Damaged or foreign entries in the store: a database must refuse to open
//! when its catalog is damaged, and a query must fail, not guess, when a chunk
//! it needs cannot be read. The entries are written with the key-value store
//! underneath, which is the only way to damage them.

#[path = "support/points.rs"]
mod points;
#[path = "support/scratch.rs"]
mod scratch;

use lumen_tsvdb::chunk::{ChunkStats, Num, Numbers};
use lumen_tsvdb::partition::encode_bucket;
use lumen_tsvdb::tags::Series;
use lumen_tsvdb::{Agg, Db, Error, FieldValue, Query};
use points::cpu;
use scratch::{opts, Scratch};

/// The key of a chunk: `D`, the column, the partition and the sequence number.
fn data_key(column: u64, bucket: i64, seq: u64) -> Vec<u8> {
    [
        b"D".as_slice(),
        &column.to_be_bytes(),
        &encode_bucket(bucket),
        &seq.to_be_bytes(),
    ]
    .concat()
}

/// The key of the statistics of the chunk at `key`: the same, with `E`.
fn stats_key(key: &[u8]) -> Vec<u8> {
    [b"E".as_slice(), &key[1..]].concat()
}

fn raw_put(scratch: &Scratch, key: &[u8], value: &[u8]) {
    let kv = flashkv::Db::open(scratch.path(), opts().kv).expect("open the store");
    kv.put(key, value).expect("put a raw entry");
    kv.close().expect("close the store");
}

fn raw_get(scratch: &Scratch, key: &[u8]) -> Option<Vec<u8>> {
    let kv = flashkv::Db::open(scratch.path(), opts().kv).expect("open the store");
    let value = kv.get(key).expect("read a raw entry");
    kv.close().expect("close the store");
    value
}

/// A database with one point, closed, so raw entries can be added to it.
fn db_with_a_point(scratch: &Scratch) {
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.close().expect("close");
}

fn text_stats() -> ChunkStats {
    ChunkStats {
        count: 1,
        min_ts: 5,
        max_ts: 5,
        numbers: None,
    }
}

fn open_error(scratch: &Scratch) -> String {
    Db::open(scratch.path(), opts())
        .err()
        .expect("a damaged store must not open")
        .to_string()
}

#[test]
fn a_stray_key_is_ignored() {
    let scratch = Scratch::new("corrupt-stray");
    db_with_a_point(&scratch);
    raw_put(&scratch, b"Gstray", b"ignored");
    let db = Db::open(scratch.path(), opts()).expect("a stray key is not part of the catalog");
    assert_eq!(db.query(&Query::new("cpu", "usage")).expect("query").len(), 1);
}

#[test]
fn a_damaged_catalog_entry_fails_the_open() {
    let cases: [(&[u8], &[u8]); 7] = [
        (b"F\x05cpu", &[0]),
        (b"F\x03cpuusage", &[9]),
        (b"C\x01", &[0; 9]),
        (b"C\x00\x00\x00\x00\x00\x00\x00\x00f", &[0; 3]),
        (b"Mseq", &[1]),
        (b"S\x00", &[1]),
        (b"Z", &[1]),
    ];
    for (i, (key, value)) in cases.into_iter().enumerate() {
        let scratch = Scratch::new(&format!("corrupt-entry-{i}"));
        raw_put(&scratch, key, value);
        assert!(
            Db::open(scratch.path(), opts()).is_err(),
            "the entry {key:?} = {value:?} must fail the open"
        );
    }
}

#[test]
fn an_exhausted_persisted_column_id_prevents_opening() {
    let scratch = Scratch::new("column-id-overflow");
    let key = [b"C".as_slice(), &0u64.to_le_bytes(), b"usage"].concat();
    let value = [&u64::MAX.to_le_bytes()[..], &[0]].concat();
    raw_put(&scratch, &key, &value);
    let failure = open_error(&scratch);
    assert!(failure.contains("exhausted column ids"), "{failure}");
}

#[test]
fn exhausting_column_ids_refuses_the_entire_write() {
    let scratch = Scratch::new("column-id-exhaustion");
    db_with_a_point(&scratch);
    let key = [b"C".as_slice(), &0u64.to_le_bytes(), b"reserved"].concat();
    let value = [&(u64::MAX - 1).to_le_bytes()[..], &[0]].concat();
    raw_put(&scratch, &key, &value);
    let db = Db::open(scratch.path(), opts()).expect("the last reservable column id can be loaded");
    let failure = db
        .write_lines("cpu,host=a extra=2 2")
        .expect_err("a new column must not wrap its id");
    assert!(
        matches!(&failure, Error::Corrupt(message) if message.contains("exhausted column ids")),
        "column exhaustion must remain a corruption error: {failure}"
    );
    assert!(
        db.query(&Query::new("cpu", "extra"))
            .expect("query refused field")
            .is_empty(),
        "a refused write must not publish a field"
    );
    db.close().expect("close after the refused write");
    let recovered = Db::open(scratch.path(), opts()).expect("a refused allocation must not corrupt metadata");
    assert!(
        recovered
            .query(&Query::new("cpu", "extra"))
            .expect("query recovered field")
            .is_empty(),
        "the refused field must not appear after recovery"
    );
    recovered.close().expect("close recovered database");
}

#[test]
fn exhausting_series_ids_refuses_the_entire_write() {
    let scratch = Scratch::new("series-id-exhaustion");
    let series = Series::new(u64::MAX - 1, "existing".into(), Default::default());
    raw_put(
        &scratch,
        &[b"S".as_slice(), series.key().as_bytes()].concat(),
        &series.encode(),
    );
    let db = Db::open(scratch.path(), opts()).expect("the last reservable series id can be loaded");
    let failure = db
        .write_lines("new v=1 1")
        .expect_err("a new series must not wrap its id");
    assert!(
        matches!(&failure, Error::Corrupt(message) if message.contains("exhausted series ids")),
        "series exhaustion must remain a corruption error: {failure}"
    );
    assert!(
        db.query(&Query::new("new", "v"))
            .expect("query refused series")
            .is_empty(),
        "a refused write must not publish a series"
    );
    db.close().expect("close after the refused write");
}

#[test]
fn querying_a_persisted_series_without_columns_reports_corruption() {
    let scratch = Scratch::new("series-without-columns");
    let series = Series::new(0, "cpu".into(), Default::default());
    raw_put(
        &scratch,
        &[b"S".as_slice(), series.key().as_bytes()].concat(),
        &series.encode(),
    );
    let db = Db::open(scratch.path(), opts()).expect("load series metadata");
    let failure = db
        .query(&Query::new("cpu", "usage"))
        .expect_err("missing columns must not be guessed");
    assert!(
        matches!(&failure, Error::Corrupt(message) if message.contains("indexed series has no columns")),
        "the query must identify incomplete metadata: {failure}"
    );
    db.close().expect("close damaged database");
}

#[test]
fn a_chunk_that_cannot_be_decoded_fails_the_query_that_reads_it() {
    let scratch = Scratch::new("corrupt-chunk");
    db_with_a_point(&scratch);
    let key = data_key(0, 0, 999);
    raw_put(&scratch, &key, b"\x09");
    raw_put(&scratch, &stats_key(&key), &text_stats().encode());
    let db = Db::open(scratch.path(), opts()).expect("open");
    assert!(db.query(&Query::new("cpu", "usage")).is_err());
    assert!(db.query(&Query::new("cpu", "usage").latest()).is_err());
}

#[test]
fn a_statistics_key_that_is_not_a_chunk_key_fails_the_query() {
    let scratch = Scratch::new("corrupt-stats-key");
    db_with_a_point(&scratch);
    raw_put(&scratch, &[&b"E"[..], &0u64.to_be_bytes(), b"x"].concat(), b"");
    let db = Db::open(scratch.path(), opts()).expect("open");
    let err = db
        .query(&Query::new("cpu", "usage"))
        .expect_err("a bad statistics key must fail the query")
        .to_string();
    assert!(err.contains("bad chunk statistics key entry"), "{err}");
}

#[test]
fn damaged_statistics_fail_the_query() {
    let scratch = Scratch::new("corrupt-stats");
    db_with_a_point(&scratch);
    let key = data_key(0, 0, 999);
    raw_put(&scratch, &key, b"\x09");
    raw_put(&scratch, &stats_key(&key), b"\x01");
    let db = Db::open(scratch.path(), opts()).expect("open");
    assert!(db.query(&Query::new("cpu", "usage")).is_err());
}

#[test]
fn statistics_without_their_chunk_fail_the_query() {
    let scratch = Scratch::new("corrupt-stats-orphan");
    db_with_a_point(&scratch);
    let key = data_key(0, 0, 999);
    raw_put(&scratch, &stats_key(&key), &text_stats().encode());
    let db = Db::open(scratch.path(), opts()).expect("open");
    let err = db
        .query(&Query::new("cpu", "usage"))
        .expect_err("statistics of a missing chunk must fail the query")
        .to_string();
    assert!(err.contains("chunk (it has statistics)"), "{err}");
}

#[test]
fn an_aggregate_that_needs_a_chunk_that_cannot_be_read_fails() {
    let scratch = Scratch::new("corrupt-agg");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 3, 1.0)]).expect("write a point");
    db.flush().expect("flush");
    db.close().expect("close");
    // By its statistics, a chunk of numbers from 10 to 20; but its bytes are none.
    let key = data_key(0, 0, 999);
    let stats = ChunkStats {
        count: 2,
        min_ts: 10,
        max_ts: 20,
        numbers: Some(Numbers {
            sum: 3.0,
            min: 1.0,
            max: 2.0,
            first: Num::Float(1.0),
            last: Num::Float(2.0),
        }),
    };
    raw_put(&scratch, &key, b"\x09");
    raw_put(&scratch, &stats_key(&key), &stats.encode());
    let db = Db::open(scratch.path(), opts()).expect("open");
    // Every point is in range, so the statistics alone answer the sum.
    let sum = Query::new("cpu", "usage").agg(Agg::Sum);
    assert_eq!(
        db.query(&sum).expect("the sum from statistics")[0].value,
        FieldValue::Float(4.0)
    );
    // A range that cuts the chunk needs its points.
    assert!(db.query(&sum.range(0, 15)).is_err());
}

#[test]
fn a_flush_writes_the_format_mark() {
    let scratch = Scratch::new("format-mark");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a point");
    db.flush().expect("flush");
    db.close().expect("close");
    assert_eq!(raw_get(&scratch, b"V"), Some(vec![3]));
    assert!(Db::open(scratch.path(), opts()).is_ok(), "the current format opens");
}

#[test]
fn a_format_mark_of_another_version_fails_the_open() {
    let scratch = Scratch::new("format-future");
    db_with_a_point(&scratch);
    raw_put(&scratch, b"V", &[4]);
    let err = open_error(&scratch);
    assert!(err.contains("bad format entry"), "{err}");
}

#[test]
fn a_format_mark_of_an_older_version_fails_the_open() {
    let scratch = Scratch::new("format-old");
    db_with_a_point(&scratch);
    raw_put(&scratch, b"V", &[2]);
    let err = open_error(&scratch);
    assert!(err.contains("made by an older version"), "{err}");
}

#[test]
fn chunks_without_statistics_are_of_an_older_version() {
    let scratch = Scratch::new("format-chunks");
    raw_put(&scratch, &data_key(0, 0, 1), b"\x00");
    let err = open_error(&scratch);
    assert!(err.contains("made by an older version"), "{err}");
}
