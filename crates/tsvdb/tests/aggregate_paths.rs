use flashkv::memenv::MemEnv;
use lumen_tsvdb::chunk::Chunk;
use lumen_tsvdb::partition::Partitioner;
use lumen_tsvdb::query::evaluate;
use lumen_tsvdb::{Agg, Db, DbOptions, Error, FieldType, FieldValue, Fill, Point, Query};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn options(threads: usize) -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(MemEnv::new()),
            background: false,
            ..Default::default()
        },
        threads,
        flush_points: usize::MAX,
        chunk_points: 0,
        compact_min_chunks: 2,
        ..Default::default()
    }
}

#[test]
fn public_evaluator_rejects_invalid_geometry_before_dividing() {
    let points = [(1, FieldValue::Int(7))];
    for query in [
        Query::new("m", "f").agg(Agg::Sum).every(0),
        Query::new("m", "f").agg(Agg::Sum).every(-1),
        Query::new("m", "f").agg(Agg::Sum).range(3, 2),
        Query::new("m", "f").range(1, 1),
        Query::new("m", "f").fill(Fill::Value(1.0)),
    ] {
        assert!(matches!(evaluate(&points, &query), Err(Error::Query(_))));
        assert!(matches!(evaluate(&[], &query), Err(Error::Query(_))));
    }
}

#[test]
fn empty_and_singleton_windows_have_defined_endpoints_and_fill() -> TestResult {
    let db = Db::open(Path::new("singleton-aggregate"), options(4))?;
    db.write_points(&[Point::new("m").field("f", FieldValue::UInt(u64::MAX)).at(12)])?;
    for stored in [false, true] {
        if stored {
            db.flush()?;
        }
        for aggregate in [Agg::First, Agg::Last] {
            let query = Query::new("m", "f").range(0, 30).every(10).agg(aggregate);
            assert!(evaluate(&[], &query.clone().fill(Fill::Value(0.0)))?.is_empty());
            let rows = db.query(&query.clone().fill(Fill::Prev))?;
            assert_eq!(rows.iter().map(|row| row.ts).collect::<Vec<_>>(), vec![10, 20]);
            assert!(rows.iter().all(|row| row.value == FieldValue::UInt(u64::MAX)));
            let filled = db.query(&query.clone().fill(Fill::Value(0.0)))?;
            assert_eq!(
                filled.iter().map(|row| row.value.clone()).collect::<Vec<_>>(),
                vec![FieldValue::UInt(0), FieldValue::UInt(u64::MAX), FieldValue::UInt(0),]
            );
            assert!(db.query(&query.range(20, 30))?.is_empty());
        }
    }
    db.close()?;
    Ok(())
}

#[test]
fn numeric_statistics_partial_chunks_and_compaction_agree_with_point_reduction() -> TestResult {
    let db = Db::open(Path::new("aggregate-paths"), options(4))?;
    let mut expected: BTreeMap<&str, Vec<(i64, FieldValue)>> = BTreeMap::new();
    for base in [0, 20, 40] {
        let mut points = Vec::new();
        for (offset, float, signed, unsigned) in [
            (1, 1e100, i64::MIN, u64::MAX),
            (2, 1.0, -1, u64::MAX - 1),
            (3, -1e100, i64::MAX, 1),
        ] {
            let timestamp = base + offset;
            let fields = [
                ("float", FieldValue::Float(float)),
                ("signed", FieldValue::Int(signed)),
                ("unsigned", FieldValue::UInt(unsigned)),
            ];
            let mut point = Point::new("numbers").at(timestamp);
            for (field, value) in fields {
                expected.entry(field).or_default().push((timestamp, value.clone()));
                point = point.field(field, value);
            }
            points.push(point);
        }
        db.write_points(&points)?;
        if base < 40 {
            db.flush()?;
        }
    }
    for compacted in [false, true] {
        if compacted {
            assert_eq!(db.compact()?, 3);
        }
        for aggregate in [
            Agg::Count,
            Agg::Sum,
            Agg::Mean,
            Agg::Min,
            Agg::Max,
            Agg::First,
            Agg::Last,
        ] {
            for (field, values) in &expected {
                for (start, end, width) in [(0, 60, 20), (2, 43, 7)] {
                    let query = Query::new("numbers", *field)
                        .range(start, end)
                        .every(width)
                        .agg(aggregate);
                    let selected: Vec<_> = values
                        .iter()
                        .filter(|(ts, _)| *ts >= start && *ts < end)
                        .cloned()
                        .collect();
                    let actual: Vec<_> = db.query(&query)?.into_iter().map(|row| (row.ts, row.value)).collect();
                    assert_eq!(
                        actual,
                        evaluate(&selected, &query)?,
                        "{aggregate:?}, {field}, compacted={compacted}, {start}..{end}"
                    );
                }
            }
        }
    }
    db.close()?;
    Ok(())
}

#[test]
fn parallel_queries_flushes_and_segmented_writes_keep_order_and_values() -> TestResult {
    let path = Path::new("parallel-paths");
    let mut opts = options(4);
    opts.partition = Partitioner::new(512);
    let db = Db::open(path, opts.clone())?;
    let mut seed = String::new();
    for host in 0..16 {
        seed.push_str(&format!("cpu,host={host} value=0i 0\n"));
    }
    db.write_lines(&seed)?;
    let mut text = String::new();
    for timestamp in 1..1024 {
        for host in 0..16 {
            text.push_str(&format!("cpu,host={host} value={timestamp}i {timestamp}\n"));
        }
    }
    assert_eq!(db.write_lines(&text)?, 16 * 1023);
    assert_eq!(db.stats().fast_writes, 1);
    let queries = [
        Query::new("cpu", "value"),
        Query::new("cpu", "value").range(3, 1000).agg(Agg::Sum).every(47),
        Query::new("cpu", "value").agg(Agg::First).every(512),
        Query::new("cpu", "value").agg(Agg::Last).every(512),
    ];
    let buffered = queries
        .iter()
        .map(|query| db.query(query))
        .collect::<lumen_tsvdb::Result<Vec<_>>>()?;
    db.flush()?;
    let parallel = queries
        .iter()
        .map(|query| db.query(query))
        .collect::<lumen_tsvdb::Result<Vec<_>>>()?;
    assert_eq!(parallel, buffered);
    db.close()?;

    opts.threads = 1;
    let serial = Db::open(path, opts)?;
    for (query, expected) in queries.iter().zip(&parallel) {
        assert_eq!(&serial.query(query)?, expected);
    }
    serial.close()?;
    Ok(())
}

#[test]
fn float_bit_words_roundtrip_across_full_and_padded_boundaries() -> TestResult {
    let mut points = Vec::new();
    for timestamp in 0i64..129 {
        let bits = u64::try_from(timestamp)?.wrapping_mul(0x9e37_79b9_7f4a_7c15) & 0x7fef_ffff_ffff_ffff;
        points.push((timestamp, FieldValue::Float(f64::from_bits(bits))));
        let chunk = Chunk::from_points(FieldType::Float, points.clone())?;
        let encoded = chunk.encode();
        assert_eq!(Chunk::decode(&encoded)?, chunk);
        for cut in 0..encoded.len() {
            assert!(Chunk::decode(&encoded[..cut]).is_err(), "{timestamp} points, cut {cut}");
        }
    }
    Ok(())
}
