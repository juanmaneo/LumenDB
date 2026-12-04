//! The write path: points in, the buffer, flushes, queries and reopening.

#[path = "support/points.rs"]
mod points;
#[path = "support/scratch.rs"]
mod scratch;

use lumen_tsvdb::db::capture_points;
use lumen_tsvdb::partition::Partitioner;
use lumen_tsvdb::query::top_flows;
use lumen_tsvdb::{lineproto, Agg, Db, Error, FieldValue, Fill, Point, Query, Row};
use pcapfast::{FlowKey, FlowTable};
use points::cpu;
use scratch::{opts, Scratch};

fn values(db: &Db, q: &Query) -> Vec<(i64, FieldValue)> {
    db.query(q)
        .expect("query the points")
        .into_iter()
        .map(|r| (r.ts, r.value))
        .collect()
}

#[test]
fn points_are_queryable_from_the_buffer_and_from_chunks_and_survive_a_reopen() {
    let scratch = Scratch::new("write-basic");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 10, 1.0), cpu("b", 10, 5.0), cpu("a", 20, 2.0)])
        .expect("write points");
    assert_eq!(
        db.write_lines("cpu,host=a usage=3 30\nmem,host=a free=7i 30\n")
            .expect("write lines"),
        2
    );
    let q = Query::new("cpu", "usage").filter("host", "a");
    let want = vec![
        (10, FieldValue::Float(1.0)),
        (20, FieldValue::Float(2.0)),
        (30, FieldValue::Float(3.0)),
    ];
    assert_eq!(values(&db, &q), want, "the points of the buffer");
    let stats = db.stats();
    assert_eq!(
        (stats.series, stats.columns, stats.buffered_points, stats.wal_records),
        (3, 3, 5, 2)
    );
    db.flush().expect("flush the buffer into chunks");
    assert_eq!(values(&db, &q), want, "the same answer from chunks");
    // The buffer and the chunks mix, and a rewrite of ts 20 wins.
    db.write_points(&[cpu("a", 20, 9.0), cpu("a", 40, 4.0)])
        .expect("rewrite a point");
    let rows: Vec<Row> = db.query(&q.clone().range(15, 41)).expect("query a range");
    assert_eq!(&*rows[0].series, "cpu,host=a");
    assert_eq!(rows[0].tags["host"], "a");
    assert_eq!(
        rows.iter().map(|r| r.value.clone()).collect::<Vec<_>>(),
        [9.0, 3.0, 4.0].map(FieldValue::Float)
    );
    db.close().expect("close");

    let reopened = Db::open(scratch.path(), opts()).expect("reopen");
    assert_eq!(reopened.stats().wal_records, 1, "the log written since the flush");
    assert_eq!(values(&reopened, &q).len(), 4);
    assert_eq!(reopened.measurements(), vec!["cpu", "mem"]);
    assert_eq!(reopened.tag_values("cpu", "host").len(), 2);
    let mean = reopened
        .query(&Query::new("cpu", "usage").agg(Agg::Mean))
        .expect("mean per series");
    assert_eq!(mean.len(), 2);
    let top = reopened
        .top(&Query::new("cpu", "usage").agg(Agg::Max), 1)
        .expect("top series");
    assert_eq!(
        (&*top[0].series, top[0].value.clone()),
        ("cpu,host=a", FieldValue::Float(9.0))
    );
    assert!(reopened
        .query(&Query::new("cpu", "nope"))
        .expect("a field that is not there")
        .is_empty());
    assert!(
        reopened.query(&Query::new("cpu", "usage").range(1, 1)).is_err(),
        "an empty range is an error"
    );
    assert!(reopened
        .query(&Query::new("mem", "free").filter("host", "a").agg(Agg::Sum))
        .is_ok());
    assert!(reopened.query(&Query::new("cpu", "usage").agg(Agg::Sum)).is_ok());
}

#[test]
fn a_schema_conflict_rejects_the_whole_batch() {
    let scratch = Scratch::new("write-schema");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_points(&[cpu("a", 1, 1.0)]).expect("write a float");
    let bad_type = Point::new("cpu").tag("host", "a").field("usage", FieldValue::Int(1));
    let err = db
        .write_points(&[cpu("a", 2, 2.0), bad_type])
        .expect_err("an integer in a float column");
    assert!(err.to_string().starts_with("schema conflict"), "{err}");
    let mixed = [
        Point::new("new").field("x", FieldValue::Int(1)),
        Point::new("new").field("x", FieldValue::Bool(true)),
    ];
    assert!(db.write_points(&mixed).is_err(), "two types in one column");
    assert!(matches!(
        db.write_points(&[Point::new("empty")]),
        Err(Error::Validation(lineproto::ValidationError::MissingFields))
    ));
    assert_eq!(db.stats().buffered_points, 1, "nothing from the failed batches");
    assert!(matches!(
        db.write_lines("bad line"),
        Err(Error::Parse {
            line: 1,
            source: lineproto::ParseError::ExpectedPair { .. },
        })
    ));
    assert!(db.write_lines("cpu,host=a usage=1i 5").is_err());
    db.write_lines("log msg=\"hi\" 1").expect("a string field");
    assert!(db.query(&Query::new("log", "msg").agg(Agg::Sum)).is_err());
    assert!(db.top(&Query::new("log", "msg").agg(Agg::Sum), 1).is_err());
    db.write_points(&[Point::new("now").field("v", FieldValue::Bool(true))])
        .expect("a point without a timestamp gets the time");
    let r = db.query(&Query::new("now", "v")).expect("query the boolean");
    assert!(r[0].ts > 1_600_000_000_000_000_000, "{}", r[0].ts);
}

#[test]
fn a_full_buffer_is_flushed_by_the_write_that_fills_it() {
    let scratch = Scratch::new("write-autoflush");
    let mut o = opts();
    o.flush_points = 4;
    o.partition = Partitioner::new(100);
    let db = Db::open(scratch.path(), o).expect("open a new database");
    let pts: Vec<Point> = (0..10).map(|i| cpu("a", i * 50, i as f64)).collect();
    db.write_points(&pts[..3]).expect("three points");
    assert_eq!(db.stats().flushes, 0);
    db.write_points(&pts[3..]).expect("seven more points");
    let stats = db.stats();
    assert_eq!((stats.flushes, stats.buffered_points, stats.wal_records), (1, 0, 0));
    let q = Query::new("cpu", "usage").range(100, 300);
    assert_eq!(
        values(&db, &q).iter().map(|v| v.0).collect::<Vec<_>>(),
        vec![100, 150, 200, 250]
    );
}

#[test]
fn a_capture_is_ingested_as_flows_and_a_timeline() {
    let scratch = Scratch::new("write-ingest");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    let mut pcap = Vec::new();
    let synth = pcapfast::synth::SynthOptions {
        packets: 500,
        flows: 7,
        ..Default::default()
    };
    pcapfast::synth::generate(&synth, &mut pcap).expect("generate a capture");
    let stats = pcapfast::parse_bytes(&pcap, &pcapfast::ParseOptions::default()).expect("parse the capture");
    let n = db.ingest_capture(&stats).expect("ingest the capture");
    assert_eq!(n, stats.flows.len() + stats.timeline.len());
    let points = capture_points(&stats);
    assert_eq!(points.len(), n);
    assert_eq!(
        points.iter().filter(|p| p.measurement == "flows").count(),
        stats.flows.len()
    );
    assert_eq!(
        db.ingest_timeline(&stats.timeline).expect("ingest the timeline"),
        stats.timeline.len()
    );
    let top = top_flows(&db, i64::MIN, i64::MAX, 3).expect("top flows");
    assert_eq!(top.len(), 3.min(stats.flows.len()));
    let heaviest = stats.flows.top_n(1)[0].1.bytes as f64;
    assert_eq!(top[0].value, FieldValue::Float(heaviest));
    let total = db
        .query(&Query::new("traffic", "packets").agg(Agg::Sum))
        .expect("total packets");
    assert_eq!(
        total[0].value,
        FieldValue::Float(stats.packets as f64),
        "a second ingest overwrites the first"
    );
    // An IP protocol that has no name is tagged with its number.
    let mut flows = FlowTable::new();
    let key = FlowKey {
        src: "10.0.0.1".parse().expect("an address"),
        dst: "10.0.0.2".parse().expect("an address"),
        src_port: 0,
        dst_port: 0,
        proto: 99,
    };
    flows.record(key, 5, 60);
    db.ingest_flows(&flows).expect("ingest a flow");
    assert!(db.tag_values("flows", "proto").contains("99"));
}

#[test]
fn many_series_read_on_many_threads_give_the_same_answer_as_one() {
    let scratch = Scratch::new("write-threads");
    let mut o = opts();
    o.partition = Partitioner::new(100);
    o.threads = 4;
    let db = Db::open(scratch.path(), o.clone()).expect("open with four threads");
    for round in 0..6 {
        let points: Vec<Point> = (0..40)
            .flat_map(|h| (0..5).map(move |i| (h, round * 50 + i * 10)))
            .map(|(h, ts)| cpu(&format!("h{h:02}"), ts, (h * 7 + ts) as f64))
            .collect();
        db.write_points(&points).expect("write a round");
        if round < 4 {
            db.flush().expect("flush a round");
        }
    }
    let queries = [
        Query::new("cpu", "usage"),
        Query::new("cpu", "usage").agg(Agg::Sum),
        Query::new("cpu", "usage").agg(Agg::Max).every(60),
        Query::new("cpu", "usage").range(30, 120).latest(),
    ];
    let threaded: Vec<_> = queries
        .iter()
        .map(|q| db.query(q).expect("query on four threads"))
        .collect();
    assert_eq!(threaded[1].len(), 40);
    assert_eq!(threaded[1][39].tags["host"], "h39");
    db.close().expect("close");
    o.threads = 1;
    let serial_db = Db::open(scratch.path(), o).expect("reopen with one thread");
    let serial: Vec<_> = queries
        .iter()
        .map(|q| serial_db.query(q).expect("query on one thread"))
        .collect();
    assert_eq!(threaded, serial);
    let filled = Query::new("cpu", "usage").agg(Agg::Sum).every(1).fill(Fill::Prev);
    assert!(serial_db.query(&filled).is_ok(), "a fill over one-unit windows");
}

#[test]
fn a_flush_waits_for_chunks_of_a_useful_size() {
    let scratch = Scratch::new("write-chunk-points");
    let mut o = opts();
    o.flush_points = 1;
    o.chunk_points = 5;
    let db = Db::open(scratch.path(), o).expect("open a new database");
    // Two columns: the flush comes with the fifth point of each.
    for ts in 0..4 {
        db.write_points(&[cpu("a", ts, 1.0), cpu("b", ts, 1.0)])
            .expect("write a point of each column");
        assert_eq!(db.stats().flushes, 0, "after point {ts}");
    }
    db.write_points(&[cpu("a", 4, 1.0), cpu("b", 4, 1.0)])
        .expect("write the fifth point of each column");
    assert_eq!(db.stats().flushes, 1);
    assert_eq!(db.stats().buffered_points, 0);
}

#[test]
fn a_field_type_declared_by_one_series_binds_the_others_of_the_write() {
    let scratch = Scratch::new("write-two-series");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    let error = db
        .write_lines("m,h=a x=1i 10\nm,h=b x=2.5 20")
        .expect_err("the field is an integer for every series");
    assert!(matches!(error, Error::Schema(_)), "a schema conflict, got: {error}");
    assert!(
        db.query(&Query::new("m", "x")).expect("query the field").is_empty(),
        "a refused write must store no point"
    );
}

#[test]
fn a_value_of_another_type_than_the_schema_is_refused_and_stores_nothing() {
    let scratch = Scratch::new("write-schema-conflict");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    db.write_lines("m,h=a x=1i 10")
        .expect("write the first type of the field");
    let error = db
        .write_lines("m,h=b x=2.5 20")
        .expect_err("the schema keeps the first type of the field");
    assert!(matches!(error, Error::Schema(_)), "a schema conflict, got: {error}");
    assert_eq!(
        values(&db, &Query::new("m", "x")),
        vec![(10, FieldValue::Int(1))],
        "only the first write must be stored"
    );
}

#[test]
fn a_field_of_two_types_in_one_write_refuses_the_whole_write() {
    let scratch = Scratch::new("write-two-types");
    let db = Db::open(scratch.path(), opts()).expect("open a new database");
    let error = db
        .write_lines("m x=1i 10\nm x=2.5 20")
        .expect_err("a field keeps the type it was first written with");
    assert!(matches!(error, Error::Schema(_)), "a schema conflict, got: {error}");
    assert!(
        db.query(&Query::new("m", "x")).expect("query the field").is_empty(),
        "a refused write must store no point"
    );
}
