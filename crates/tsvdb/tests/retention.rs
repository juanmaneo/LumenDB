use flashkv::memenv::MemEnv;
use lumen_tsvdb::partition::Partitioner;
use lumen_tsvdb::{Db, DbOptions, FieldValue, Point, Query};
use std::path::Path;
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn options(env: &MemEnv, partition: i64) -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(env.clone()),
            background: false,
            sync: true,
            ..Default::default()
        },
        partition: Partitioner::new(partition),
        flush_points: usize::MAX,
        chunk_points: 0,
        threads: 1,
        ..Default::default()
    }
}

fn cpu(host: &str, ts: i64, value: f64) -> Point {
    Point::new("cpu")
        .tag("host", host)
        .field("usage", FieldValue::Float(value))
        .at(ts)
}

fn mem(ts: i64) -> Point {
    Point::new("mem")
        .tag("host", "a")
        .field("free", FieldValue::UInt(1))
        .at(ts)
}

fn times(db: &Db, measurement: &str, field: &str) -> Result<Vec<i64>, lumen_tsvdb::Error> {
    Ok(db
        .query(&Query::new(measurement, field))?
        .into_iter()
        .map(|row| row.ts)
        .collect())
}

#[test]
fn cutoff_uses_minimum_of_now_and_latest_point_and_rejects_nonpositive_ttl() -> TestResult {
    let env = MemEnv::new();
    let db = Db::open(Path::new("retention-cutoff"), options(&env, 10))?;
    assert_eq!(db.retention_cutoff(None, 5, 1000)?, None);
    db.write_points(&[cpu("a", 100, 1.0), cpu("b", 120, 1.0), mem(500)])?;
    assert_eq!(db.retention_cutoff(None, 30, 10_000)?, Some(470));
    db.flush()?;
    assert_eq!(db.retention_cutoff(None, 30, 10_000)?, Some(470));
    assert_eq!(db.retention_cutoff(Some("cpu"), 30, 10_000)?, Some(90));
    assert_eq!(db.retention_cutoff(Some("nothing"), 30, 10_000)?, None);
    assert_eq!(db.retention_cutoff(None, 30, 300)?, Some(270));
    assert_eq!(db.retention_cutoff(Some("cpu"), i64::MAX, 1000)?, Some(120 - i64::MAX));
    for ttl in [0, -1] {
        assert!(db.retention_cutoff(None, ttl, 1000).is_err());
    }
    Ok(())
}

#[test]
fn retain_applies_cutoff_and_drops_old_partitions() -> TestResult {
    let env = MemEnv::new();
    let db = Db::open(Path::new("retain-both"), options(&env, 10))?;
    assert_eq!(db.retain(None, 5, 1000)?, None);
    db.write_points(&[cpu("a", 5, 1.0), cpu("a", 15, 2.0), cpu("a", 25, 3.0)])?;
    assert_eq!(db.retain(None, 5, 1000)?, Some((20, 2)));
    assert_eq!(times(&db, "cpu", "usage")?, [25]);
    assert!(db.retain(None, 0, 1000).is_err());
    Ok(())
}

#[test]
fn drops_only_selected_measurement_and_recovers_dropped_partitions() -> TestResult {
    let env = MemEnv::new();
    let path = Path::new("retain-drop");
    let db = Db::open(path, options(&env, 10))?;
    db.write_points(&[cpu("a", 5, 1.0), cpu("a", 15, 2.0), cpu("b", 19, 3.0), mem(7)])?;
    db.flush()?;
    db.write_points(&[cpu("a", 25, 4.0), cpu("a", 3, 5.0), cpu("a", 31, 6.0)])?;
    assert_eq!(db.drop_before(Some("cpu"), 20)?, 4);
    assert_eq!(times(&db, "cpu", "usage")?, [25, 31]);
    assert_eq!(times(&db, "mem", "free")?, [7]);
    assert_eq!(db.drop_before(None, 29)?, 1);
    assert_eq!(db.drop_before(None, 29)?, 0);
    assert_eq!(times(&db, "cpu", "usage")?, [25, 31]);
    assert!(times(&db, "mem", "free")?.is_empty());
    assert_eq!(db.drop_before(Some("nothing"), 1000)?, 0);
    db.close()?;

    let reopened = Db::open(path, options(&env, 10))?;
    assert_eq!(times(&reopened, "cpu", "usage")?, [25, 31]);
    assert!(times(&reopened, "mem", "free")?.is_empty());
    assert_eq!(reopened.measurements(), ["cpu", "mem"]);
    assert_eq!(reopened.drop_before(None, i64::MAX)?, 2);
    assert!(times(&reopened, "cpu", "usage")?.is_empty());
    Ok(())
}

#[test]
fn deletion_continues_across_write_batches() -> TestResult {
    let env = MemEnv::new();
    let db = Db::open(Path::new("retain-batches"), options(&env, 1))?;
    let points: Vec<Point> = (0..5_000).map(|ts| cpu("a", ts, 1.0)).collect();
    db.write_points(&points)?;
    db.flush()?;
    assert_eq!(db.drop_before(None, 4_500)?, 4_500);
    assert_eq!(times(&db, "cpu", "usage")?, (4_500..5_000).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn compaction_continues_after_a_partition_drop() -> TestResult {
    let env = MemEnv::new();
    let mut db_options = options(&env, 10);
    db_options.compact_min_chunks = 2;
    let db = Db::open(Path::new("retain-compact"), db_options)?;
    for ts in [1, 2, 3] {
        db.write_points(&[cpu("a", ts, 1.0), cpu("a", 20 + ts, 2.0)])?;
        db.flush()?;
    }
    assert_eq!(db.drop_before(None, 10)?, 3);
    assert_eq!(db.compact()?, 1);
    assert_eq!(times(&db, "cpu", "usage")?, [21, 22, 23]);
    Ok(())
}

#[test]
fn a_failed_drop_can_be_retried_after_a_simulated_crash() -> TestResult {
    for fail_after in 0.. {
        let env = MemEnv::new();
        let path = Path::new("retain-faults");
        let db = Db::open(path, options(&env, 10))?;
        db.write_points(&[cpu("a", 1, 1.0), cpu("a", 15, 1.0), cpu("a", 25, 1.0)])?;
        db.flush()?;
        db.write_points(&[cpu("a", 5, 9.0)])?;

        env.fail_after(fail_after);
        let completed = db.retain(None, 5, i64::MAX).is_ok();
        env.heal();
        drop(db);
        env.crash(&mut |_| 0);

        let recovered = Db::open(path, options(&env, 10))?;
        let recovered_times = times(&recovered, "cpu", "usage")?;
        assert!(
            recovered_times.contains(&25),
            "acknowledged point lost at fault {fail_after}"
        );
        if completed {
            assert_eq!(
                recovered_times,
                [25],
                "completed drop not durable at fault {fail_after}"
            );
        }
        recovered.drop_before(None, 20)?;
        assert!(times(&recovered, "cpu", "usage")?.iter().all(|&ts| ts >= 20));
        drop(recovered);
        if completed {
            break;
        }
    }
    Ok(())
}
