use flashkv::memenv::MemEnv;
use lumen_tsvdb::{Db, DbOptions, Error};
use std::error::Error as StdError;
use std::io;
use std::path::Path;
use std::sync::Arc;

type TestResult = Result<(), Box<dyn StdError>>;

fn options(env: &MemEnv) -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(env.clone()),
            background: false,
            ..Default::default()
        },
        flush_points: usize::MAX,
        threads: 1,
        ..Default::default()
    }
}

fn storage_cause(error: &Error) -> Result<&Arc<flashkv::error::BackgroundError>, Box<dyn StdError>> {
    let storage = error
        .source()
        .and_then(|source| source.downcast_ref::<flashkv::Error>())
        .ok_or("the storage error must retain its type")?;
    let flashkv::Error::Background(cause) = storage else {
        return Err("the storage error must remain sticky".into());
    };
    let original = storage
        .source()
        .and_then(|source| source.downcast_ref::<flashkv::Error>())
        .ok_or("the sticky error must expose its original typed cause")?;
    assert!(std::ptr::eq(original, &cause.0));
    Ok(cause)
}

#[test]
fn retention_and_dump_cannot_bypass_poison_after_healing() -> TestResult {
    for populated in [false, true] {
        let env = MemEnv::new();
        let db = Db::open(Path::new("sticky-retention"), options(&env))?;
        if populated {
            db.write_lines("cpu usage=1i 1")?;
        }
        let before = db.stats();
        let failed_op = env.ops();
        env.fail_after(0);
        let first_error = db.write_lines("cpu usage=2i 2").err().ok_or("the write must fail")?;
        let first_cause = storage_cause(&first_error)?;
        let mut leaf: &(dyn StdError + 'static) = &first_error;
        while let Some(source) = leaf.source() {
            leaf = source;
        }
        let io_error = leaf
            .downcast_ref::<io::Error>()
            .ok_or("the original I/O failure must remain downcastable")?;
        assert_eq!(io_error.kind(), io::ErrorKind::Other);
        assert_eq!(io_error.to_string(), format!("injected fault at op {failed_op}"));
        assert_eq!(env.injected(), 1);
        let operations = env.ops();
        env.heal();
        assert_eq!(db.stats(), before, "failed writes must not publish metadata or points");
        if !populated {
            assert!(db.measurements().is_empty());
            assert!(db.fields("cpu").is_empty());
        }

        for measurement in [None, Some("cpu"), Some("unknown")] {
            let later_errors = [
                db.retention_cutoff(measurement, 5, 10)
                    .err()
                    .ok_or("retention cutoff bypassed poison")?,
                db.retain(measurement, 5, 10).err().ok_or("retention bypassed poison")?,
                db.drop_before(measurement, 10)
                    .err()
                    .ok_or("dropping bypassed poison")?,
                db.dump().err().ok_or("dump bypassed poison")?,
            ];
            for later_error in &later_errors {
                assert!(Arc::ptr_eq(first_cause, storage_cause(later_error)?));
            }
        }
        assert_eq!(env.ops(), operations, "poisoned operations must not attempt more I/O");
        assert_eq!(env.injected(), 0, "healing must not clear database poison");
        assert_eq!(db.stats(), before);
    }
    Ok(())
}

#[test]
fn healthy_empty_retention_and_dump_still_succeed() -> TestResult {
    let env = MemEnv::new();
    let db = Db::open(Path::new("healthy-empty-retention"), options(&env))?;
    for measurement in [None, Some("unknown")] {
        assert_eq!(db.retention_cutoff(measurement, 5, 10)?, None);
        assert_eq!(db.retain(measurement, 5, 10)?, None);
        assert_eq!(db.drop_before(measurement, 10)?, 0);
        assert!(matches!(db.retention_cutoff(measurement, 0, 10), Err(Error::Query(_))));
    }
    assert_eq!(db.dump()?, "");
    db.close()?;
    Ok(())
}
