use lumen_tsvdb::partition::Partitioner;
use lumen_tsvdb::{Agg, Db, DbOptions, FieldValue, Fill, Point, Query, Row};
use std::path::Path;
use std::sync::Arc;

fn options() -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(flashkv::memenv::MemEnv::new()),
            background: false,
            ..Default::default()
        },
        flush_points: 1_000_000,
        chunk_points: 0,
        max_fill_rows: 15,
        ..Default::default()
    }
}

fn cpu(host: &str, timestamp: i64, value: f64) -> Point {
    Point::new("cpu")
        .tag("host", host)
        .field("usage", FieldValue::Float(value))
        .at(timestamp)
}

fn last_of_each_series(db: &Db, query: &Query) -> lumen_tsvdb::Result<Vec<Row>> {
    let mut last: Vec<Row> = Vec::new();
    for row in db.query(query)? {
        match last.last_mut() {
            Some(previous) if previous.series == row.series => *previous = row,
            _ => last.push(row),
        }
    }
    Ok(last)
}

#[test]
fn latest_matches_raw_queries_after_flush_compaction_and_reopen() -> lumen_tsvdb::Result<()> {
    let mut opts = options();
    opts.partition = Partitioner::new(10);
    let path = Path::new("latest");
    let db = Db::open(path, opts.clone())?;
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = |limit: u32| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        u32::try_from((state >> 33) % u64::from(limit)).expect("the bounded generator result fits in u32")
    };
    let hosts = ["a", "b", "c"];
    let mut ranges = vec![(i64::MIN, i64::MAX)];
    for round in 0..60 {
        let points: Vec<_> = (0..next(6))
            .map(|_| {
                let host_index = usize::try_from(next(3)).expect("three hosts fit in usize");
                cpu(hosts[host_index], i64::from(next(100)), f64::from(next(1000)))
            })
            .collect();
        db.write_points(&points)?;
        match next(4) {
            0 => db.flush()?,
            1 if round % 7 == 0 => {
                db.flush()?;
                db.compact()?;
            }
            _ => {}
        }
        let range_start = i64::from(next(110)) - 5;
        ranges.push((range_start, range_start + 1 + i64::from(next(60))));
        for &(start, end) in &ranges[ranges.len().saturating_sub(3)..] {
            let ranged = Query::new("cpu", "usage").range(start, end);
            assert_eq!(
                db.query(&ranged.clone().latest())?,
                last_of_each_series(&db, &ranged)?,
                "latest matches raw rows in round {round}, [{start}, {end})"
            );
        }
    }
    let all = Query::new("cpu", "usage");
    let latest = db.query(&all.clone().latest())?;
    assert_eq!(latest.len(), 3, "each host has a latest point");
    assert_eq!(latest, last_of_each_series(&db, &all)?, "latest matches all raw rows");
    db.close()?;
    let reopened = Db::open(path, opts)?;
    assert_eq!(
        reopened.query(&all.clone().latest())?,
        latest,
        "latest survives recovery"
    );
    for (start, end) in ranges {
        let ranged = all.clone().range(start, end);
        assert_eq!(
            reopened.query(&ranged.clone().latest())?,
            last_of_each_series(&reopened, &ranged)?,
            "recovered latest matches raw rows in [{start}, {end})"
        );
    }
    assert!(
        reopened.query(&all.range(1000, 2000).latest())?.is_empty(),
        "a range without points has no latest row"
    );
    assert!(
        reopened.query(&Query::new("cpu", "absent").latest())?.is_empty(),
        "an unknown field has no latest row"
    );
    reopened.close()?;
    Ok(())
}

#[test]
fn latest_respects_range_boundaries_and_buffer_overwrites() -> lumen_tsvdb::Result<()> {
    let mut opts = options();
    opts.partition = Partitioner::new(10);
    let db = Db::open(Path::new("latest-tie"), opts)?;
    db.write_points(&[
        cpu("a", 5, 1.0),
        cpu("a", 15, 2.0),
        cpu("a", 25, 3.0),
        cpu("a", 35, 4.0),
    ])?;
    db.flush()?;
    let query = Query::new("cpu", "usage").latest();
    assert_eq!(
        db.query(&query)?[0].value,
        FieldValue::Float(4.0),
        "latest stored value"
    );
    let previous_partition = db.query(&query.clone().range(0, 30))?;
    assert_eq!(
        (previous_partition[0].ts, &previous_partition[0].value),
        (25, &FieldValue::Float(3.0)),
        "latest searches older partitions when the newest is out of range"
    );
    assert!(
        db.query(&query.clone().range(36, 39))?.is_empty(),
        "latest does not return points before the range"
    );
    db.write_points(&[cpu("a", 35, 9.0), cpu("a", 1, 7.0)])?;
    assert_eq!(
        db.query(&query)?[0].value,
        FieldValue::Float(9.0),
        "buffered overwrite wins a tie but an older write does not"
    );
    db.write_points(&[cpu("a", 36, 5.5)])?;
    let newest = db.query(&query)?;
    assert_eq!(
        (newest[0].ts, &newest[0].value),
        (36, &FieldValue::Float(5.5)),
        "a newer buffered timestamp wins"
    );
    db.close()?;
    Ok(())
}

#[test]
fn a_dump_rebuilds_the_same_database() -> lumen_tsvdb::Result<()> {
    let opts = options();
    let db = Db::open(Path::new("dump-source"), opts.clone())?;
    db.write_lines(
        "cpu,host=a usage=1.5,cores=4i 10\ncpu,host=a usage=2.5 20\ncpu,host=b\\ x=y usage=9 10\n\
         mem,host=a free=7u,up=true,note=\"hi, \\\"you\\\"\" 10\n",
    )?;
    db.flush()?;
    db.write_lines("cpu,host=a usage=3.5 20\nmem,host=a free=8u 30\n")?;
    let text = db.dump()?;
    assert_eq!(text.lines().count(), 5, "dump merges stored and buffered points");
    let fresh = Db::open(Path::new("dump-rebuilt"), opts.clone())?;
    assert_eq!(fresh.write_lines(&text)?, 5, "every dumped point is accepted");
    assert_eq!(fresh.measurements(), db.measurements(), "dump preserves measurements");
    for measurement in db.measurements() {
        let fields = db.fields(&measurement);
        assert_eq!(fresh.fields(&measurement), fields, "dump preserves field types");
        for field in fields.keys() {
            let query = Query::new(&measurement, field);
            assert_eq!(fresh.query(&query)?, db.query(&query)?, "{measurement}.{field}");
        }
    }
    assert_eq!(fresh.dump()?, text, "dump ordering is stable");
    assert_eq!(db.fields("cpu").len(), 2, "both CPU fields survive");
    assert!(db.fields("nothing").is_empty(), "unknown measurements have no fields");
    let empty = Db::open(Path::new("dump-empty"), opts)?;
    assert_eq!(empty.dump()?, "", "an empty database has an empty dump");
    empty.close()?;
    fresh.close()?;
    db.close()?;
    Ok(())
}

#[test]
fn fill_applies_to_stored_and_buffered_points() -> lumen_tsvdb::Result<()> {
    let db = Db::open(Path::new("fill"), options())?;
    let second = 1_000_000_000;
    db.write_points(&[
        cpu("a", second, 1.0),
        cpu("a", 4 * second, 4.0),
        cpu("b", 2 * second, 7.0),
    ])?;
    db.flush()?;
    db.write_points(&[cpu("a", 6 * second, 6.0)])?;
    let query = Query::new("cpu", "usage")
        .filter("host", "a")
        .range(0, 8 * second)
        .agg(Agg::Max)
        .every(second)
        .fill(Fill::Prev);
    let actual: Vec<_> = db
        .query(&query)?
        .into_iter()
        .map(|row| (row.ts / second, row.value))
        .collect();
    let expected = [(1, 1.0), (2, 1.0), (3, 1.0), (4, 4.0), (5, 4.0), (6, 6.0), (7, 6.0)]
        .map(|(timestamp, value)| (timestamp, FieldValue::Float(value)));
    assert_eq!(
        actual, expected,
        "previous fill starts at the first point and carries the last"
    );
    let both = Query::new("cpu", "usage")
        .range(0, 8 * second)
        .agg(Agg::Max)
        .every(second)
        .fill(Fill::Value(0.0));
    let rows = db.query(&both.clone().range(0, 7 * second))?;
    assert_eq!(rows.len(), 14, "constant fill covers both series");
    assert_eq!(
        rows.iter().filter(|row| &*row.series == "cpu,host=b").count(),
        7,
        "each series is filled separately"
    );
    let error = db.query(&both).expect_err("the fill budget applies to the whole query");
    assert!(
        error
            .to_string()
            .contains("filling would make 8 rows, more than the 7 allowed"),
        "{error}"
    );
    assert!(
        db.query(&Query::new("cpu", "usage").fill(Fill::Prev)).is_err(),
        "fill requires an aggregation window"
    );
    db.close()?;
    Ok(())
}
