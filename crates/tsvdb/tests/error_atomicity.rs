use flashkv::env::Env;
use flashkv::memenv::MemEnv;
use lumen_tsvdb::chunk::{Chunk, ChunkStats};
use lumen_tsvdb::compact::Compactor;
use lumen_tsvdb::{Agg, Db, DbOptions, Error, FieldType, FieldValue, Point, Query};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn options() -> (MemEnv, DbOptions) {
    let env = MemEnv::new();
    let opts = DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(env.clone()),
            background: false,
            ..Default::default()
        },
        flush_points: usize::MAX,
        chunk_points: 0,
        compact_min_chunks: 2,
        threads: 4,
        ..Default::default()
    };
    (env, opts)
}

fn point(measurement: &str, timestamp: i64) -> Point {
    Point::new(measurement)
        .field("value", FieldValue::Int(timestamp))
        .at(timestamp)
}

fn two_groups(path: &Path, opts: &DbOptions) -> TestResult {
    let db = Db::open(path, opts.clone())?;
    for timestamp in [1, 2] {
        db.write_points(&[point("first", timestamp), point("second", timestamp)])?;
        db.flush()?;
    }
    db.close()?;
    Ok(())
}

#[test]
fn compaction_rejects_mixed_types_and_empty_chunks_without_publishing_other_groups() -> TestResult {
    for empty in [false, true] {
        let (_, opts) = options();
        let path = Path::new("compaction-invalid-group");
        two_groups(path, &opts)?;
        let kv = flashkv::Db::open(path, opts.kv.clone())?;
        let chunks = kv.scan(b"D", Some(b"E"))?;
        let key = &chunks.last().ok_or("missing fixture chunk")?.0;
        let replacement = if empty {
            Chunk::from_points(FieldType::Int, Vec::new())?
        } else {
            Chunk::from_points(FieldType::Str, vec![(2, FieldValue::Str("wrong type".into()))])?
        };
        kv.put(key, &replacement.encode())?;
        let before = kv.scan(b"D", Some(b"F"))?;
        kv.close()?;

        let db = Db::open(path, opts.clone())?;
        assert!(matches!(db.compact(), Err(Error::Corrupt(_))));
        assert_eq!(db.stats().compactions, 0);
        assert_eq!(db.query(&Query::new("first", "value"))?.len(), 2);
        db.close()?;

        let reopened = flashkv::Db::open(path, opts.kv.clone())?;
        assert_eq!(reopened.scan(b"D", Some(b"F"))?, before);
        reopened.close()?;
    }
    Ok(())
}

#[test]
fn compactor_reports_its_failed_pass() -> TestResult {
    let (_, opts) = options();
    let path = Path::new("compactor-failed-pass");
    two_groups(path, &opts)?;
    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    let chunks = kv.scan(b"D", Some(b"E"))?;
    kv.put(&chunks.last().ok_or("missing fixture chunk")?.0, b"invalid chunk")?;
    kv.close()?;

    let db = Arc::new(Db::open(path, opts)?);
    let compactor = Compactor::start(Arc::clone(&db), Duration::from_secs(60))?;
    assert!(matches!(compactor.stop(), Err(Error::Corrupt(_))));
    assert_eq!(db.stats().compactions, 0);
    Ok(())
}

#[test]
fn numeric_statistics_cannot_make_a_text_chunk_panic() -> TestResult {
    let (_, opts) = options();
    let path = Path::new("numeric-statistics-text-chunk");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1), point("cpu", 10)])?;
    db.flush()?;
    db.close()?;

    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    let chunks = kv.scan(b"D", Some(b"E"))?;
    let replacement = Chunk::from_points(
        FieldType::Str,
        vec![(1, FieldValue::Str("one".into())), (10, FieldValue::Str("ten".into()))],
    )?;
    kv.put(&chunks.first().ok_or("missing fixture chunk")?.0, &replacement.encode())?;
    kv.close()?;

    let reopened = Db::open(path, opts)?;
    // A partial range forces a read instead of answering from statistics.
    let query = Query::new("cpu", "value").range(0, 5).agg(Agg::Sum);
    assert!(matches!(reopened.query(&query), Err(Error::Corrupt(_))));
    reopened.close()?;
    Ok(())
}

#[test]
fn aggregate_count_overflow_is_an_error() -> TestResult {
    let (_, opts) = options();
    let path = Path::new("aggregate-count-overflow");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1)])?;
    db.flush()?;
    db.write_points(&[point("cpu", 2), point("cpu", 3)])?;
    db.flush()?;
    db.close()?;

    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    let entries = kv.scan(b"E", Some(b"F"))?;
    let (key, bytes) = entries.first().ok_or("missing fixture statistics")?;
    let mut stats = ChunkStats::decode(bytes)?;
    stats.count = u64::MAX;
    kv.put(key, &stats.encode())?;
    kv.close()?;

    let reopened = Db::open(path, opts)?;
    assert!(matches!(
        reopened.query(&Query::new("cpu", "value").agg(Agg::Count)),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        reopened.query(&Query::new("cpu", "value").range(1, 3).agg(Agg::Count)),
        Err(Error::Corrupt(_))
    ));
    assert_eq!(reopened.query(&Query::new("cpu", "value"))?.len(), 3);
    reopened.close()?;
    Ok(())
}

#[test]
fn aggregate_rejects_empty_statistics() -> TestResult {
    let (_, opts) = options();
    let path = Path::new("aggregate-empty-statistics");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1)])?;
    db.flush()?;
    db.close()?;

    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    let entries = kv.scan(b"E", Some(b"F"))?;
    let (key, bytes) = entries.first().ok_or("missing fixture statistics")?;
    let mut stats = ChunkStats::decode(bytes)?;
    stats.count = 0;
    kv.put(key, &stats.encode())?;
    kv.close()?;

    let reopened = Db::open(path, opts)?;
    assert!(matches!(
        reopened.query(&Query::new("cpu", "value").agg(Agg::Count)),
        Err(Error::Corrupt(_))
    ));
    reopened.close()?;
    Ok(())
}

#[test]
fn failed_staging_does_not_register_earlier_series_fields_or_columns() -> TestResult {
    let (_, opts) = options();
    let path = Path::new("staging-rollback");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1)])?;
    db.flush()?;
    db.close()?;

    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    let columns = kv.scan(b"C", Some(b"D"))?;
    let (key, bytes) = columns.first().ok_or("missing fixture column")?;
    let mut invalid_type = bytes.clone();
    *invalid_type.last_mut().ok_or("missing fixture column type")? = FieldType::Float as u8;
    kv.put(key, &invalid_type)?;
    kv.close()?;

    let reopened = Db::open(path, opts.clone())?;
    let before = reopened.stats();
    let staged = [point("must_not_exist", 2), point("cpu", 3)];
    assert!(matches!(reopened.write_points(&staged), Err(Error::Corrupt(_))));
    assert_eq!(reopened.stats(), before);
    assert_eq!(reopened.measurements(), vec!["cpu".to_string()]);
    assert!(reopened.fields("must_not_exist").is_empty());
    reopened.write_points(&[point("accepted", 4)])?;
    assert_eq!(reopened.query(&Query::new("accepted", "value"))?.len(), 1);
    reopened.close()?;

    let again = Db::open(path, opts)?;
    assert!(again.fields("must_not_exist").is_empty());
    assert_eq!(again.query(&Query::new("accepted", "value"))?.len(), 1);
    again.close()?;
    Ok(())
}

#[test]
fn failed_metadata_or_wal_writes_restore_the_live_buffer_and_registration() -> TestResult {
    let mut failures = 0;
    let mut successes = 0;
    for delay in 0..12 {
        let (env, opts) = options();
        let path = Path::new("publication-rollback");
        let db = Db::open(path, opts)?;
        db.write_points(&[point("cpu", 1)])?;
        let before = db.stats();
        env.fail_after(delay);
        let outcome = db.write_points(&[point("cpu", 2), point("new_series", 3)]);
        env.heal();
        match outcome {
            Ok(()) => successes += 1,
            Err(_) => {
                failures += 1;
                assert_eq!(db.stats(), before, "fault after {delay} operations");
                assert!(db.fields("new_series").is_empty());
                assert!(
                    db.query(&Query::new("cpu", "value")).is_err(),
                    "storage errors stay sticky"
                );
            }
        }
    }
    assert!(failures > 0);
    assert!(successes > 0);
    Ok(())
}

#[test]
fn failed_fast_wal_append_restores_existing_columns() -> TestResult {
    let (env, opts) = options();
    let path = Path::new("fast-buffer-rollback");
    let db = Db::open(path, opts.clone())?;
    db.write_lines("cpu value=1i 1")?;
    let before = db.stats();
    env.fail_after(0);
    assert!(db.write_lines("cpu value=2i 2").is_err());
    env.heal();
    assert_eq!(db.stats(), before);
    drop(db);
    let reopened = Db::open(path, opts)?;
    let rows = reopened.query(&Query::new("cpu", "value"))?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, FieldValue::Int(1));
    reopened.close()?;
    Ok(())
}

#[test]
fn failed_wal_append_rolls_back_every_field_type_and_preserves_untouched_columns() -> TestResult {
    let (env, opts) = options();
    let path = Path::new("all-types-buffer-rollback");
    let db = Db::open(path, opts.clone())?;
    let original = Point::new("mixed")
        .field("float", FieldValue::Float(1.5))
        .field("int", FieldValue::Int(-2))
        .field("uint", FieldValue::UInt(3))
        .field("bool", FieldValue::Bool(true))
        .field("str", FieldValue::Str("accepted".into()))
        .at(1);
    db.write_points(&[original.clone(), point("untouched", 10)])?;
    let before = db.stats();
    let rejected = Point::new("mixed")
        .field("float", FieldValue::Float(2.5))
        .field("int", FieldValue::Int(-4))
        .field("uint", FieldValue::UInt(6))
        .field("bool", FieldValue::Bool(false))
        .field("str", FieldValue::Str("rejected".into()))
        .at(2);
    env.fail_after(0);
    assert!(
        db.write_points(&[rejected]).is_err(),
        "the WAL failure rejects the batch"
    );
    env.heal();
    assert_eq!(
        db.stats(),
        before,
        "rollback restores point counts for all five field types"
    );
    drop(db);

    let reopened = Db::open(path, opts)?;
    for (field, expected) in original.fields {
        let rows = reopened.query(&Query::new("mixed", &field))?;
        assert_eq!(rows.len(), 1, "{field}: the rejected point must not replay");
        assert_eq!(rows[0].ts, 1, "{field}: the acknowledged timestamp survives");
        assert_eq!(rows[0].value, expected, "{field}: the acknowledged value survives");
    }
    let untouched = reopened.query(&Query::new("untouched", "value"))?;
    assert_eq!(
        untouched.len(),
        1,
        "rollback preserves columns absent from the failed batch"
    );
    assert_eq!(untouched[0].value, FieldValue::Int(10), "the untouched value survives");
    reopened.close()?;
    Ok(())
}

#[test]
fn failed_automatic_flush_defers_non_storage_errors_without_losing_the_write() -> TestResult {
    let (env, mut opts) = options();
    let path = Path::new("deferred-flush-error");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1)])?;
    db.flush()?;
    db.close()?;

    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    kv.put(b"Mseq", &u64::MAX.to_le_bytes())?;
    kv.close()?;

    opts.flush_points = 1;
    let full = Db::open(path, opts.clone())?;
    full.write_points(&[point("cpu", 2)])?;
    assert_eq!(full.stats().buffered_points, 1);
    assert_eq!(full.stats().wal_records, 1);
    assert_eq!(full.stats().flushes, 0);
    let failure = full
        .query(&Query::new("cpu", "value"))
        .err()
        .ok_or("automatic flush failure was not deferred")?;
    let Error::Background(first_cause) = &failure else {
        return Err("automatic flush did not retain a typed background error".into());
    };
    assert!(matches!(&first_cause.0, Error::Corrupt(_)));
    let source = std::error::Error::source(&failure)
        .and_then(|cause| cause.downcast_ref::<Error>())
        .ok_or("the deferred source must retain its tsvdb type")?;
    assert!(std::ptr::eq(source, &first_cause.0));
    let operations = env.ops();
    for measurement in [None, Some("cpu"), Some("unknown")] {
        let later_errors = [
            full.retention_cutoff(measurement, 5, 10)
                .err()
                .ok_or("retention cutoff bypassed the deferred failure")?,
            full.retain(measurement, 5, 10)
                .err()
                .ok_or("retention bypassed the deferred failure")?,
            full.drop_before(measurement, 10)
                .err()
                .ok_or("dropping bypassed the deferred failure")?,
            full.dump().err().ok_or("dump bypassed the deferred failure")?,
        ];
        for later_error in &later_errors {
            let Error::Background(later_cause) = later_error else {
                return Err("the deferred error changed category".into());
            };
            assert!(Arc::ptr_eq(first_cause, later_cause));
            let later_source = std::error::Error::source(later_error)
                .and_then(|cause| cause.downcast_ref::<Error>())
                .ok_or("the later source must retain its tsvdb type")?;
            assert!(std::ptr::eq(source, later_source));
        }
    }
    assert_eq!(env.ops(), operations, "deferred failures must not attempt more I/O");
    assert!(matches!(full.close(), Err(Error::Background(_))));

    let reopened = Db::open(path, opts)?;
    let rows = reopened.query(&Query::new("cpu", "value"))?;
    assert_eq!(rows.iter().map(|row| row.ts).collect::<Vec<_>>(), vec![1, 2]);
    let before = reopened.stats();
    assert!(matches!(reopened.flush(), Err(Error::Corrupt(_))));
    assert_eq!(reopened.stats(), before);
    assert_eq!(reopened.query(&Query::new("cpu", "value"))?, rows);
    reopened.close()?;
    Ok(())
}

#[test]
fn recovery_rejects_exhausted_wal_generations_without_wrapping() -> TestResult {
    let (env, opts) = options();
    let path = Path::new("exhausted-wal-recovery");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1)])?;
    db.close()?;
    let initial_log = path.join("0000000000000000.tswal");
    let original_bytes = env.read_all(&initial_log)?;
    let last_log = path.join("ffffffffffffffff.tswal");
    env.create(&last_log)?.sync()?;
    let result = Db::open(path, opts);
    assert!(
        matches!(result, Err(Error::Corrupt(_))),
        "an exhausted log generation must be a recovery error"
    );
    assert_eq!(
        env.read_all(&initial_log)?,
        original_bytes,
        "recovery must not truncate generation zero"
    );
    assert!(
        env.read_all(&last_log)?.is_empty(),
        "recovery must not modify the last generation"
    );
    Ok(())
}

#[test]
fn exhausted_wal_generation_does_not_publish_a_flush() -> TestResult {
    let (env, opts) = options();
    let path = Path::new("exhausted-wal-flush");
    let db = Db::open(path, opts.clone())?;
    db.write_points(&[point("cpu", 1)])?;
    db.close()?;
    env.rename(
        &path.join("0000000000000000.tswal"),
        &path.join("fffffffffffffffe.tswal"),
    )?;

    let reopened = Db::open(path, opts.clone())?;
    reopened.write_points(&[point("cpu", 2)])?;
    let before = reopened.stats();
    let expected = reopened.query(&Query::new("cpu", "value"))?;
    assert!(
        matches!(reopened.flush(), Err(Error::Corrupt(_))),
        "flush must reject an exhausted log generation"
    );
    assert_eq!(
        reopened.stats(),
        before,
        "a rejected flush preserves the buffered counts"
    );
    assert_eq!(
        reopened.query(&Query::new("cpu", "value"))?,
        expected,
        "a rejected flush preserves acknowledged points"
    );
    reopened.close()?;

    let kv = flashkv::Db::open(path, opts.kv)?;
    assert!(
        kv.scan(b"D", Some(b"F"))?.is_empty(),
        "no chunks or statistics are published by the rejected flush"
    );
    kv.close()?;
    Ok(())
}

#[test]
fn failed_flush_retains_buffer_and_replays_acknowledged_points() -> TestResult {
    for delay in 0..4 {
        let (env, opts) = options();
        let path = Path::new("flush-rollback");
        let db = Db::open(path, opts.clone())?;
        // Exercise both unsorted normalization and the sorted no-copy path.
        db.write_points(&[
            point("unsorted", 3),
            point("unsorted", 1),
            point("sorted", 1),
            point("sorted", 2),
        ])?;
        let expected_unsorted = db.query(&Query::new("unsorted", "value"))?;
        let expected_sorted = db.query(&Query::new("sorted", "value"))?;
        let before = db.stats();
        env.fail_after(delay);
        assert!(db.flush().is_err(), "fault after {delay} operations");
        env.heal();
        assert_eq!(db.stats(), before);
        drop(db);
        let reopened = Db::open(path, opts)?;
        assert_eq!(reopened.query(&Query::new("unsorted", "value"))?, expected_unsorted);
        assert_eq!(reopened.query(&Query::new("sorted", "value"))?, expected_sorted);
        reopened.close()?;
    }
    Ok(())
}

#[test]
fn damaged_statistics_key_fails_the_pass_without_publishing() -> TestResult {
    for truncated in [false, true] {
        let (_, opts) = options();
        let path = Path::new("compaction-damaged-key");
        two_groups(path, &opts)?;
        let kv = flashkv::Db::open(path, opts.kv.clone())?;
        let entries = kv.scan(b"E", Some(b"F"))?;
        let (first, first_value) = entries.first().ok_or("missing fixture statistics")?;
        let (last, last_value) = entries.last().ok_or("missing fixture statistics")?;
        if truncated {
            // Sorts before the first key of its partition, so it is merged as an older chunk.
            kv.put(&first[..24], first_value)?;
        } else {
            // Sorts after the last key of its partition, so it is the newest chunk.
            let mut too_long = last.clone();
            too_long.push(0);
            kv.put(&too_long, last_value)?;
        }
        let before = kv.scan(b"D", Some(b"F"))?;
        kv.close()?;

        let db = Db::open(path, opts.clone())?;
        assert!(
            matches!(db.compact(), Err(Error::Corrupt(_))),
            "a damaged statistics key must fail the pass (truncated: {truncated})"
        );
        assert_eq!(db.stats().compactions, 0, "no partition may be published");
        db.close()?;

        let reopened = flashkv::Db::open(path, opts.kv.clone())?;
        assert_eq!(reopened.scan(b"D", Some(b"F"))?, before, "the chunks must be unchanged");
        reopened.close()?;
    }
    Ok(())
}

#[test]
fn damaged_chunk_key_fails_the_drop_without_deleting_chunks() -> TestResult {
    let (_, opts) = options();
    let path = Path::new("drop-damaged-key");
    two_groups(path, &opts)?;
    let kv = flashkv::Db::open(path, opts.kv.clone())?;
    let chunks = kv.scan(b"D", Some(b"E"))?;
    let (oldest, value) = chunks.first().ok_or("missing fixture chunk")?;
    let mut too_long = oldest.clone();
    too_long.push(0);
    kv.put(&too_long, value)?;
    let before = kv.scan(b"D", Some(b"F"))?;
    kv.close()?;

    let db = Db::open(path, opts.clone())?;
    assert!(
        matches!(db.drop_before(None, i64::MAX), Err(Error::Corrupt(_))),
        "a damaged chunk key must fail the drop"
    );
    db.close()?;

    let reopened = flashkv::Db::open(path, opts.kv.clone())?;
    assert_eq!(reopened.scan(b"D", Some(b"F"))?, before, "no chunk may be deleted");
    reopened.close()?;
    Ok(())
}
