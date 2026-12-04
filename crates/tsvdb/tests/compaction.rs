use lumen_tsvdb::{Agg, Db, DbOptions, FieldValue, Point, Query};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn options() -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(flashkv::memenv::MemEnv::new()),
            background: false,
            ..Default::default()
        },
        flush_points: usize::MAX,
        chunk_points: 0,
        compact_min_chunks: 3,
        ..Default::default()
    }
}

#[test]
fn compaction_preserves_query_results_and_skips_small_partitions() -> lumen_tsvdb::Result<()> {
    let db = Db::open(Path::new("compaction-public-api"), options())?;
    for (timestamp, value) in [(1, 1.0), (2, 2.0), (1, 7.0)] {
        for host in ["a", "b"] {
            db.write_points(&[Point::new("cpu")
                .tag("host", host)
                .field("usage", FieldValue::Float(value))
                .at(timestamp)])?;
        }
        db.flush()?;
    }
    db.write_points(&[Point::new("cpu")
        .tag("host", "a")
        .field("usage", FieldValue::Float(3.0))
        .at(10 * lumen_tsvdb::partition::HOUR_NS)])?;
    db.flush()?;

    let query = Query::new("cpu", "usage").filter("host", "a");
    let before = db.query(&query)?;
    assert_eq!(before[0].value, FieldValue::Float(7.0));
    assert_eq!(db.compact()?, 2, "each host's active partition is merged");
    assert_eq!(db.stats().compactions, 2);
    assert_eq!(db.query(&query)?, before);
    assert_eq!(db.compact()?, 0, "compaction leaves no mergeable group");
    db.close()?;
    Ok(())
}

#[test]
fn rollup_writes_windowed_aggregates_as_a_new_measurement() -> lumen_tsvdb::Result<()> {
    let db = Db::open(Path::new("rollup-public-api"), options())?;
    let points: Vec<Point> = (0i32..6)
        .map(|index| {
            Point::new("cpu")
                .tag("host", "a")
                .field("usage", FieldValue::Float(f64::from(index)))
                .at(i64::from(index) * 10)
        })
        .collect();
    db.write_points(&points)?;
    let query = Query::new("cpu", "usage").range(0, 60).agg(Agg::Mean).every(30);
    assert_eq!(db.rollup(&query, "cpu_30")?, 2);
    let rows = db.query(&Query::new("cpu_30", "usage"))?;
    assert_eq!(
        rows.iter().map(|row| (row.ts, row.value.clone())).collect::<Vec<_>>(),
        vec![(0, FieldValue::Float(1.0)), (30, FieldValue::Float(4.0))]
    );
    assert_eq!(rows[0].tags["host"], "a");
    assert!(db.rollup(&Query::new("cpu", "usage"), "x").is_err());
    assert!(db.rollup(&Query::new("cpu", "usage").agg(Agg::Sum), "x").is_err());
    let empty_range = Query::new("cpu", "usage").agg(Agg::Sum).every(5).range(9, 9);
    assert!(db.rollup(&empty_range, "x").is_err());
    db.close()?;
    Ok(())
}

#[test]
fn background_compactor_can_be_stopped_through_its_public_handle() -> lumen_tsvdb::Result<()> {
    let db = Arc::new(Db::open(Path::new("background-compactor-public-api"), options())?);
    let compactor = lumen_tsvdb::compact::Compactor::start(Arc::clone(&db), Duration::from_secs(3600))?;
    let completed_passes = compactor.stop()?;
    assert!(completed_passes >= 1, "the worker completes an initial pass");
    drop(db);
    Ok(())
}
