//! Queries must agree with the same queries run over the points the database
//! was written with: across flushes, overlapping chunks, compaction, drops and
//! reopening.

#[path = "support/points.rs"]
mod points;
#[path = "support/scratch.rs"]
mod scratch;

use lumen_tsvdb::partition::Partitioner;
use lumen_tsvdb::{query, Agg, Align, Db, FieldValue, Fill, Point, Query};
use points::cpu;
use scratch::{opts, Scratch};
use std::collections::BTreeMap;

/// The values that the points of a column were last written with.
type Truth = BTreeMap<(String, &'static str), BTreeMap<i64, FieldValue>>;

fn close(a: &FieldValue, b: &FieldValue) -> bool {
    match (a, b) {
        (FieldValue::Float(x), FieldValue::Float(y)) => (x - y).abs() <= 1e-9 * (1.0 + x.abs()),
        _ => a == b,
    }
}

/// Every aggregate, window, alignment, fill and range, from the database
/// and from the points it was written with.
fn check_aggregates(db: &Db, truth: &Truth, what: &str) {
    let aggs = [
        Agg::Sum,
        Agg::Count,
        Agg::Min,
        Agg::Max,
        Agg::Mean,
        Agg::First,
        Agg::Last,
    ];
    let ranges = [(i64::MIN, i64::MAX), (13, 777), (100, 200), (5, 1000), (5000, 6000)];
    let windows = [None, Some(10), Some(30), Some(100), Some(250)];
    for field in ["f", "i", "u"] {
        for agg in aggs {
            for every in windows {
                for align in [Align::Calendar, Align::Start] {
                    for fill in [None, Some(Fill::Prev)] {
                        // Without a window there is nothing to align or fill.
                        if every.is_none() && (align == Align::Start || fill.is_some()) {
                            continue;
                        }
                        for &(start, end) in &ranges {
                            let mut q = Query::new("cpu", field).range(start, end).agg(agg).align(align);
                            if let Some(w) = every {
                                q = q.every(w);
                            }
                            if let Some(f) = fill {
                                q = q.fill(f);
                            }
                            let answer = db.query(&q);
                            let mut want = Vec::new();
                            for ((host, _), history) in truth.iter().filter(|((_, f), _)| *f == field) {
                                let in_range: Vec<_> =
                                    history.range(start..end).map(|(&t, v)| (t, v.clone())).collect();
                                let rows = query::evaluate(&in_range, &q).expect("evaluate the points");
                                want.extend(rows.into_iter().map(|(t, v)| (host.clone(), t, v)));
                            }
                            let label =
                                format!("{what}: {field} {agg:?} every {every:?} {align:?} {fill:?} [{start}, {end})");
                            let mut got: Vec<_> = answer
                                .expect("query the database")
                                .into_iter()
                                .map(|r| (r.tags["host"].clone(), r.ts, r.value))
                                .collect();
                            got.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
                            want.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
                            assert_eq!(got.len(), want.len(), "{label}");
                            for (g, w) in got.iter().zip(&want) {
                                assert!(
                                    (&g.0, g.1) == (&w.0, w.1) && close(&g.2, &w.2),
                                    "{label}: {g:?} != {w:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
        for &(start, end) in &ranges {
            let q = Query::new("cpu", field).range(start, end).latest();
            let mut want: Vec<(String, i64, FieldValue)> = truth
                .iter()
                .filter(|((_, f), _)| *f == field)
                .filter_map(|((host, _), history)| {
                    let (t, v) = history.range(start..end).next_back()?;
                    Some((host.clone(), *t, v.clone()))
                })
                .collect();
            let mut got: Vec<_> = db
                .query(&q)
                .expect("query the latest values")
                .into_iter()
                .map(|r| (r.tags["host"].clone(), r.ts, r.value))
                .collect();
            got.sort_by(|a, b| a.0.cmp(&b.0));
            want.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(got, want, "{what}: latest {field} [{start}, {end})");
        }
    }
}

/// Writes a point of `host` with a value of each type that `k` makes.
fn put(db: &Db, truth: &mut Truth, host: &str, ts: i64, k: u64) {
    let values = [
        ("f", FieldValue::Float(k as f64 * 0.5 - 20.0)),
        ("i", FieldValue::Int(k as i64 - 30)),
        ("u", FieldValue::UInt(k * 3)),
    ];
    let mut p = Point::new("cpu").tag("host", host).at(ts);
    for (f, v) in values {
        p = p.field(f, v.clone());
        truth.entry((host.to_string(), f)).or_default().insert(ts, v);
    }
    db.write_points(&[p]).expect("write a point");
}

#[test]
fn aggregates_agree_with_the_points_they_are_made_of() {
    let dir = Scratch::new("agg-agree");
    let mut o = opts();
    o.partition = Partitioner::new(100);
    o.compact_min_chunks = 2;
    let db = Db::open(dir.path(), o.clone()).expect("open");
    let mut truth = Truth::new();
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % n
    };
    // Points as ingestion makes them: in time order, chunk after chunk,
    // the last ones still in the buffer.
    for round in 0..14 {
        for host in ["a", "b"] {
            for i in 0..5 {
                put(&db, &mut truth, host, round * 70 + i * 12 + next(5) as i64, next(100));
            }
        }
        if round < 12 {
            db.flush().expect("flush");
        }
    }
    check_aggregates(&db, &truth, "in order");
    // Points that are rewritten, and new ones between old ones, in a chunk
    // of their own: its range overlaps those of other chunks.
    for ts in [15, 20, 25, 310, 311] {
        put(&db, &mut truth, "a", ts, next(100));
    }
    db.flush().expect("flush");
    check_aggregates(&db, &truth, "overlapping");
    // Compaction merges the chunks of a partition, with no overlap left.
    db.compact().expect("compact");
    check_aggregates(&db, &truth, "compacted");
    db.close().expect("close");
    let reopened = Db::open(dir.path(), o).expect("reopen");
    check_aggregates(&reopened, &truth, "reopened");
}

#[test]
fn queries_agree_across_compaction_drops_and_reopen() {
    let dir = Scratch::new("agg-lifecycle");
    let mut o = opts();
    o.partition = Partitioner::new(10);
    o.compact_min_chunks = 2;
    let db = Db::open(dir.path(), o.clone()).expect("open");
    let batch = |target: &Db, from: i64| {
        let points: Vec<Point> = (from..from + 30)
            .flat_map(|t| [cpu("a", t, t as f64), cpu("b", t, -(t as f64))])
            .collect();
        target.write_points(&points).expect("write the points");
        target.flush().expect("flush");
    };
    batch(&db, 0);
    let only_a = Query::new("cpu", "usage").filter("host", "a").agg(Agg::Sum).every(10);
    let before = db.query(&only_a).expect("query");
    batch(&db, 20);
    let all = Query::new("cpu", "usage").agg(Agg::Sum).every(10);
    let rows = db.query(&all).expect("query");
    assert!(db.compact().expect("compact") > 0, "there are chunks to merge");
    assert_eq!(db.query(&all).expect("query").len(), rows.len());
    assert_eq!(db.query(&only_a).expect("query").len(), before.len() + 2);
    assert!(db.drop_before(None, 25).expect("drop") > 0, "points are dropped");
    let dropped = db.query(&all).expect("query");
    assert_eq!(dropped.iter().map(|r| r.ts).min(), Some(20));
    db.close().expect("close");
    let reopened = Db::open(dir.path(), o).expect("reopen");
    assert_eq!(reopened.query(&all).expect("query"), dropped);
}
