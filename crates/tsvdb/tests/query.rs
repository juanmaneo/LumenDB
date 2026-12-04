use lumen_tsvdb::query::{evaluate, top_n};
use lumen_tsvdb::{Agg, Align, Db, DbOptions, FieldValue, Fill, Point, Query, Row};
use std::path::Path;
use std::sync::Arc;

fn pts(v: &[(i64, f64)]) -> Vec<(i64, FieldValue)> {
    v.iter().map(|&(t, x)| (t, FieldValue::Float(x))).collect()
}

#[test]
fn constant_fill_preserves_the_neighbor_type_at_each_gap_position() {
    let query = Query::new("m", "f")
        .range(-10, 40)
        .agg(Agg::First)
        .every(10)
        .fill(Fill::Value(7.0));
    let points = [(0, FieldValue::Int(1)), (20, FieldValue::Int(2))];
    assert_eq!(
        evaluate(&points, &query).expect("integer neighbors support constant fills"),
        vec![
            (-10, FieldValue::Int(7)),
            (0, FieldValue::Int(1)),
            (10, FieldValue::Int(7)),
            (20, FieldValue::Int(2)),
            (30, FieldValue::Int(7)),
        ],
        "leading, internal and trailing fills must retain the result type"
    );
    for range in [(-10, 1), (0, 21), (20, 40)] {
        let text = [(0, FieldValue::Str("a".into())), (20, FieldValue::Str("b".into()))];
        let selected: Vec<_> = text
            .iter()
            .filter(|(timestamp, _)| (range.0..range.1).contains(timestamp))
            .cloned()
            .collect();
        let error = evaluate(&selected, &query.clone().range(range.0, range.1))
            .expect_err("a constant numeric fill must reject a string neighbor at every gap position");
        assert!(
            matches!(error, lumen_tsvdb::Error::Query(_)),
            "retain the query error: {error}"
        );
    }
}

#[test]
fn agg_names_roundtrip() {
    for a in [
        Agg::Sum,
        Agg::Count,
        Agg::Min,
        Agg::Max,
        Agg::Mean,
        Agg::First,
        Agg::Last,
    ] {
        assert_eq!(Agg::parse(a.name()), Some(a));
    }
    assert_eq!(Agg::parse("median"), None);
}

#[test]
fn fill_names_roundtrip() {
    for f in [
        Fill::Prev,
        Fill::Linear,
        Fill::Value(0.0),
        Fill::Value(-3.5),
        Fill::Value(0.1 + 0.2),
        Fill::Value(1e300),
    ] {
        assert_eq!(Fill::parse(&f.name()), Some(f));
    }
    assert_eq!(Fill::parse("1e3"), Some(Fill::Value(1000.0)));
    assert_eq!(Fill::name(Fill::Value(2.0)), "2");
    for bad in ["", "none", "next", "nan", "inf", "-inf", "1x"] {
        assert_eq!(Fill::parse(bad), None, "{bad}");
    }
    assert_eq!(Query::new("m", "f").fill, None);
    assert_eq!(Query::new("m", "f").fill(Fill::Prev).fill, Some(Fill::Prev));
}

#[test]
fn validation() {
    let q = Query::new("m", "f");
    assert!(q.validate().is_ok());
    assert!(q.clone().range(5, 5).validate().is_err());
    assert!(q.clone().every(0).validate().is_err());
    assert!(q.clone().filter("k", "v").every(1).validate().is_ok());
    let filled = q.fill(Fill::Prev);
    assert!(filled.validate().is_err());
    assert!(filled.clone().agg(Agg::Sum).validate().is_err());
    assert!(filled.clone().every(5).validate().is_err());
    assert!(filled.agg(Agg::Sum).every(5).validate().is_ok());
    let latest = Query::new("m", "f").latest();
    assert!(latest.validate().is_ok());
    assert!(latest.clone().agg(Agg::Sum).validate().is_err());
    assert!(latest.every(5).validate().is_err());
}

#[test]
fn raw_and_whole_range_aggregates() {
    let p = pts(&[(1, 2.0), (2, 4.0), (3, 9.0)]);
    let q = Query::new("m", "f").range(0, 10);
    assert_eq!(evaluate(&p, &q).unwrap(), p);
    let expect = [
        (Agg::Sum, FieldValue::Float(15.0)),
        (Agg::Count, FieldValue::UInt(3)),
        (Agg::Min, FieldValue::Float(2.0)),
        (Agg::Max, FieldValue::Float(9.0)),
        (Agg::Mean, FieldValue::Float(5.0)),
        (Agg::First, FieldValue::Float(2.0)),
        (Agg::Last, FieldValue::Float(9.0)),
    ];
    for (agg, want) in expect {
        assert_eq!(evaluate(&p, &q.clone().agg(agg)).unwrap(), vec![(0, want)]);
    }
    let all = Query::new("m", "f").agg(Agg::Count);
    assert_eq!(evaluate(&p, &all).unwrap(), vec![(i64::MIN, FieldValue::UInt(3))]);
    assert!(evaluate(&[], &all).unwrap().is_empty());
}

#[test]
fn align_names_roundtrip() {
    for a in [Align::Calendar, Align::Start] {
        assert_eq!(Align::parse(a.name()), Some(a));
    }
    assert_eq!(Align::parse("first"), None);
    assert_eq!(Query::new("m", "f").align, Align::Calendar);
    assert_eq!(Query::new("m", "f").align(Align::Start).align, Align::Start);
}

#[test]
fn calendar_windows_ignore_where_the_range_starts() {
    let p = pts(&[(-1, 32.0), (3, 1.0), (4, 2.0), (5, 4.0), (9, 8.0), (10, 16.0)]);
    let q = Query::new("m", "f").range(-3, 20).agg(Agg::Sum).every(5);
    let sums = |q: &Query| -> Vec<(i64, f64)> {
        let in_range: Vec<_> = p
            .iter()
            .filter(|(t, _)| (q.start..q.end).contains(t))
            .cloned()
            .collect();
        let rows = evaluate(&in_range, q).unwrap();
        rows.into_iter().map(|(t, v)| (t, v.as_f64().unwrap())).collect()
    };
    // Windows are [-5, 0), [0, 5), [5, 10), [10, 15) wherever the range starts.
    let calendar = [(-5, 32.0), (0, 3.0), (5, 12.0), (10, 16.0)];
    assert_eq!(sums(&q), calendar);
    assert_eq!(sums(&q.clone().range(3, 20))[..], calendar[1..]);
    assert_eq!(sums(&q.clone().range(i64::MIN, i64::MAX))[..], calendar);
    // Anchored at the start instead: [-3, 2), [2, 7), [7, 12).
    let anchored = [(-3, 32.0), (2, 7.0), (7, 24.0)];
    assert_eq!(sums(&q.clone().align(Align::Start)), anchored);
}

#[test]
fn windows_at_the_ends_of_time() {
    let p = pts(&[(i64::MIN, 1.0), (i64::MAX, 2.0)]);
    let q = Query::new("m", "f").agg(Agg::Count).every(i64::MAX);
    // The first window would start below i64::MIN: its stamp saturates.
    let stamps: Vec<i64> = evaluate(&p, &q).unwrap().into_iter().map(|r| r.0).collect();
    assert_eq!(stamps, vec![i64::MIN, i64::MAX]);
    let stamps: Vec<i64> = evaluate(&p, &q.align(Align::Start))
        .unwrap()
        .into_iter()
        .map(|r| r.0)
        .collect();
    assert_eq!(stamps, vec![i64::MIN, i64::MAX - 1]);
}

/// Rows of `evaluate`, with the values as numbers.
fn filled(points: &[(i64, f64)], q: &Query) -> Vec<(i64, f64)> {
    let rows = evaluate(&pts(points), q).unwrap();
    rows.into_iter().map(|(t, v)| (t, v.as_f64().unwrap())).collect()
}

fn close(got: Vec<(i64, f64)>, want: &[(i64, f64)]) {
    assert_eq!(got.len(), want.len(), "{got:?}");
    for (g, w) in got.iter().zip(want) {
        assert!(g.0 == w.0 && (g.1 - w.1).abs() < 1e-9, "{got:?} != {want:?}");
    }
}

#[test]
fn fill_makes_a_row_for_every_window_that_has_something() {
    // Windows 0, 3, 4 and 7 of ten have points, with sums 1, 4, 6 and 10.
    let p = [(5, 1.0), (35, 4.0), (45, 6.0), (70, 10.0)];
    let q = Query::new("m", "f").range(0, 100).agg(Agg::Sum).every(10);
    close(filled(&p, &q), &[(0, 1.0), (30, 4.0), (40, 6.0), (70, 10.0)]);
    let prev = [
        (0, 1.0),
        (10, 1.0),
        (20, 1.0),
        (30, 4.0),
        (40, 6.0),
        (50, 6.0),
        (60, 6.0),
        (70, 10.0),
    ];
    let prev_to_the_end = [prev.as_slice(), &[(80, 10.0), (90, 10.0)]].concat();
    close(filled(&p, &q.clone().fill(Fill::Prev)), &prev_to_the_end);
    // A line between windows 0 and 3, and between 4 and 7; nothing after window 7.
    let line = [
        (0, 1.0),
        (10, 2.0),
        (20, 3.0),
        (30, 4.0),
        (40, 6.0),
        (50, 22.0 / 3.0),
        (60, 26.0 / 3.0),
        (70, 10.0),
    ];
    close(filled(&p, &q.clone().fill(Fill::Linear)), &line);
    let zeros: Vec<(i64, f64)> = (0..10)
        .map(|w| (w * 10, [1.0, 0.0, 0.0, 4.0, 6.0, 0.0, 0.0, 10.0, 0.0, 0.0][w as usize]))
        .collect();
    close(filled(&p, &q.clone().fill(Fill::Value(0.0))), &zeros);
    // With no start and no end, the data's range: window 0 to window 7.
    let open = Query::new("m", "f").agg(Agg::Sum).every(10);
    close(filled(&p, &open.clone().fill(Fill::Prev)), &prev);
    close(
        filled(&p, &open.clone().fill(Fill::Value(-1.0)))[..3].to_vec(),
        &[(0, 1.0), (10, -1.0), (20, -1.0)],
    );
    assert_eq!(filled(&p, &open.clone().fill(Fill::Value(-1.0))).len(), 8);
    // Only an end: the windows up to the one that holds its last instant (99).
    assert_eq!(
        filled(&p, &open.clone().range(i64::MIN, 100).fill(Fill::Value(0.0))).len(),
        10
    );
    assert_eq!(
        filled(&p, &open.clone().range(i64::MIN, 101).fill(Fill::Value(0.0))).len(),
        11
    );
    // Only a start: from its window to the data's last one. Windows -2 and -1 come first.
    let from = open.clone().range(-20, i64::MAX).fill(Fill::Value(0.0));
    assert_eq!(filled(&p, &from)[..3], [(-20, 0.0), (-10, 0.0), (0, 1.0)]);
    assert_eq!(filled(&p, &from).len(), 10);
    // Leading windows have no previous one and no line to be on.
    let lead = Query::new("m", "f").range(-20, 100).agg(Agg::Sum).every(10);
    close(filled(&p, &lead.clone().fill(Fill::Prev)), &prev_to_the_end);
    assert_eq!(filled(&p, &lead.clone().fill(Fill::Linear)).len(), 8);
    assert_eq!(filled(&p, &lead.clone().fill(Fill::Value(0.0))).len(), 12);
    let anchored = Query::new("m", "f")
        .range(5, 100)
        .align(Align::Start)
        .agg(Agg::Sum)
        .every(10);
    let rows = filled(&p, &anchored.fill(Fill::Value(0.0)));
    assert_eq!((rows[0], rows[1], rows[2].0, rows.len()), ((5, 1.0), (15, 0.0), 25, 10));
    assert!(filled(&[], &q.fill(Fill::Value(1.0))).is_empty());
}

#[test]
fn a_fill_has_the_type_of_the_result() {
    let at = |t: i64, v: FieldValue| (t, v);
    let q = Query::new("m", "f").range(0, 40).agg(Agg::First).every(10);
    let ints = [at(5, FieldValue::Int(10)), at(35, FieldValue::Int(20))];
    let values = |q: &Query, p: &[(i64, FieldValue)]| -> Vec<FieldValue> {
        evaluate(p, q).unwrap().into_iter().map(|r| r.1).collect()
    };
    let want = [
        FieldValue::Int(10),
        FieldValue::Int(13),
        FieldValue::Int(17),
        FieldValue::Int(20),
    ];
    assert_eq!(values(&q.clone().fill(Fill::Linear), &ints), want);
    assert_eq!(values(&q.clone().fill(Fill::Value(7.4)), &ints)[1], FieldValue::Int(7));
    assert_eq!(values(&q.clone().fill(Fill::Prev), &ints)[2], FieldValue::Int(10));
    // A count is unsigned; the number is rounded, and not below zero.
    let count = Query::new("m", "f").range(0, 30).agg(Agg::Count).every(10);
    let p = pts(&[(5, 1.0), (25, 1.0)]);
    assert_eq!(
        values(&count.clone().fill(Fill::Value(0.0)), &p)[1],
        FieldValue::UInt(0)
    );
    assert_eq!(
        values(&count.clone().fill(Fill::Value(2.5)), &p)[1],
        FieldValue::UInt(3)
    );
    assert_eq!(values(&count.fill(Fill::Value(-4.0)), &p)[1], FieldValue::UInt(0));
    // Text can be carried forward, but is no number.
    let text = [at(5, FieldValue::Str("a".into())), at(25, FieldValue::Bool(true))];
    let strings = [at(5, FieldValue::Str("a".into())), at(25, FieldValue::Str("b".into()))];
    let q = Query::new("m", "f").range(0, 30).agg(Agg::First).every(10);
    let carried = values(&q.clone().fill(Fill::Prev), &strings);
    assert_eq!(carried[1], FieldValue::Str("a".into()));
    // The error can come from the end of the range, too.
    let lone = [at(5, FieldValue::Str("a".into()))];
    assert!(evaluate(&lone, &q.clone().fill(Fill::Value(1.0))).is_err());
    for fill in [Fill::Linear, Fill::Value(1.0)] {
        for p in [&strings, &text] {
            let e = evaluate(p, &q.clone().fill(fill)).unwrap_err();
            assert!(e.to_string().contains("needs a numeric result"), "{e}");
        }
    }
}

#[test]
fn filling_too_many_windows_is_refused() {
    let q = Query::new("m", "f")
        .range(0, 100)
        .agg(Agg::Sum)
        .every(10)
        .fill(Fill::Prev);
    let options = DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(flashkv::memenv::MemEnv::new()),
            background: false,
            ..Default::default()
        },
        max_fill_rows: 9,
        ..Default::default()
    };
    let db = Db::open(Path::new("query-fill-limit"), options).expect("database should open");
    db.write_points(&[
        Point::new("m").field("f", FieldValue::Float(1.0)).at(5),
        Point::new("m").field("f", FieldValue::Float(2.0)).at(95),
    ])
    .expect("fill test points should write");
    let error = db
        .query(&q)
        .expect_err("the configured fill row limit should be enforced")
        .to_string();
    assert!(
        error.contains("filling would make 10 rows, more than the 9 allowed"),
        "{error}"
    );
    // A nanosecond window over decades is the case it is for.
    let huge = Query::new("m", "f").agg(Agg::Sum).every(1).fill(Fill::Prev);
    assert!(evaluate(&pts(&[(0, 1.0), (i64::MAX, 2.0)]), &huge).is_err());
    assert_eq!(
        evaluate(&pts(&[(0, 1.0), (i64::MAX, 2.0)]), &Query { fill: None, ..huge })
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn windows() {
    let p = pts(&[(-3, 1.0), (0, 1.0), (4, 2.0), (5, 3.0), (12, 4.0)]);
    let q = Query::new("m", "f").range(-5, 20).agg(Agg::Sum).every(5);
    assert_eq!(
        evaluate(&p, &q).unwrap(),
        vec![
            (-5, FieldValue::Float(1.0)),
            (0, FieldValue::Float(3.0)),
            (5, FieldValue::Float(3.0)),
            (10, FieldValue::Float(4.0)),
        ]
    );
}

#[test]
fn non_numeric_aggregates_fail_except_count_first_and_last() {
    let p = vec![(1, FieldValue::Str("x".into())), (2, FieldValue::Bool(true))];
    let q = Query::new("m", "f");
    for agg in [Agg::Sum, Agg::Min, Agg::Max, Agg::Mean] {
        assert!(evaluate(&p, &q.clone().agg(agg)).is_err());
    }
    assert_eq!(
        evaluate(&p, &q.clone().agg(Agg::Count)).unwrap()[0].1,
        FieldValue::UInt(2)
    );
    assert_eq!(
        evaluate(&p, &q.clone().agg(Agg::First)).unwrap()[0].1,
        FieldValue::Str("x".into())
    );
    assert_eq!(evaluate(&p, &q.agg(Agg::Last)).unwrap()[0].1, FieldValue::Bool(true));
}

#[test]
fn open_high_low_close_per_window() {
    let p = pts(&[(0, 5.0), (1, 9.0), (2, 1.0), (3, 6.0), (10, 7.0), (11, 7.5)]);
    let bars = |agg| -> Vec<f64> {
        let q = Query::new("m", "f").agg(agg).every(10);
        evaluate(&p, &q)
            .unwrap()
            .iter()
            .map(|r| r.1.as_f64().unwrap())
            .collect()
    };
    assert_eq!(bars(Agg::First), [5.0, 7.0]);
    assert_eq!(bars(Agg::Max), [9.0, 7.5]);
    assert_eq!(bars(Agg::Min), [1.0, 7.0]);
    assert_eq!(bars(Agg::Last), [6.0, 7.5]);
}

#[test]
fn sums_are_compensated() {
    // The naive sum of these is 0 (or 1, by order); the exact one is 2.
    let hard = [1e100, 1.0, -1e100, 1.0];
    assert_eq!(hard.iter().sum::<f64>(), 1.0);
    let sum_result = |values: &[f64]| {
        let points = values
            .iter()
            .enumerate()
            .map(|(timestamp, value)| {
                (
                    i64::try_from(timestamp).expect("small test index fits"),
                    FieldValue::Float(*value),
                )
            })
            .collect::<Vec<_>>();
        evaluate(&points, &Query::new("m", "f").agg(Agg::Sum))
            .expect("sum aggregation should succeed")
            .first()
            .expect("nonempty input should have an aggregate")
            .1
            .as_f64()
            .expect("sum should be numeric")
    };
    assert_eq!(sum_result(&hard), 2.0);
    assert_eq!(sum_result(&[1.0, 1e100, 1.0, -1e100]), 2.0);

    assert_eq!(sum_result(&[0.1; 10]), 1.0);
    assert_eq!([0.1; 10].iter().sum::<f64>(), 0.9999999999999999);
    assert_eq!(sum_result(&[1.0, f64::INFINITY]), f64::INFINITY);
    assert_eq!(sum_result(&[f64::INFINITY, 1.0]), f64::INFINITY);
    assert_eq!(sum_result(&[f64::NEG_INFINITY, 1.0]), f64::NEG_INFINITY);
    assert_eq!(sum_result(&[f64::MAX, f64::MAX]), f64::INFINITY);
    assert!(sum_result(&[f64::INFINITY, f64::NEG_INFINITY]).is_nan());
    assert!(sum_result(&[1.0, f64::NAN]).is_nan());
    let mean = pts(&[(1, 1e100), (2, 1.0), (3, -1e100), (4, 1.0)]);
    let query = Query::new("m", "f").agg(Agg::Mean);
    assert_eq!(evaluate(&mean, &query).unwrap()[0].1, FieldValue::Float(0.5));
}

#[test]
fn top_n_orders_by_value() {
    let row = |s: &str, v: FieldValue| Row {
        series: s.into(),
        tags: Arc::default(),
        ts: 0,
        value: v,
    };
    let rows = vec![
        row("a", FieldValue::Float(1.0)),
        row("b", FieldValue::UInt(10)),
        row("c", FieldValue::Str("x".into())),
        row("d", FieldValue::Int(5)),
    ];
    let top: Vec<String> = top_n(rows, 3).into_iter().map(|r| r.series.to_string()).collect();
    assert_eq!(top, vec!["b", "d", "a"]);
}
