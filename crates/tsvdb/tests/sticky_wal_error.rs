#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

use flashkv::memenv::MemEnv;
use lumen_tsvdb::{Db, DbOptions, Query};
use std::error::Error as _;
use std::io;
use std::path::Path;
use std::sync::Arc;

fn original_wal_error(error: &lumen_tsvdb::Error, failed_op: u64) -> &Arc<flashkv::error::BackgroundError> {
    let storage_error = error
        .source()
        .expect("tsvdb must expose the storage error")
        .downcast_ref::<flashkv::Error>()
        .expect("the storage error must retain its type");
    let flashkv::Error::Background(cause) = storage_error else {
        panic!("expected a sticky background error, got {storage_error:?}");
    };
    let original_error = storage_error
        .source()
        .expect("the background error must expose its original cause")
        .downcast_ref::<flashkv::Error>()
        .expect("the original cause must retain its flashkv type");
    assert!(std::ptr::eq(original_error, &cause.0));
    assert!(matches!(original_error, flashkv::Error::Io(_)));
    let io_error = original_error
        .source()
        .expect("the original error must expose its I/O cause")
        .downcast_ref::<io::Error>()
        .expect("the I/O cause must remain downcastable");
    assert_eq!(io_error.kind(), io::ErrorKind::Other);
    assert_eq!(io_error.to_string(), format!("injected fault at op {failed_op}"));
    cause
}

#[test]
fn wal_failure_preserves_original_cause_after_healing() {
    let env = MemEnv::new();
    let options = DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(env.clone()),
            background: false,
            ..Default::default()
        },
        threads: 1,
        ..Default::default()
    };
    let db = Db::open(Path::new("sticky-wal-error"), options).expect("open the in-memory database");

    // Cache the schema so the next write goes straight to the tsvdb WAL,
    // rather than first writing metadata through flashkv.
    assert_eq!(db.write_lines("cpu usage=1i 1").expect("establish the schema"), 1);
    let failed_op = env.ops();
    env.fail_after(0);
    let first_error = db.write_lines("cpu usage=2i 2").expect_err("the WAL append must fail");
    assert_eq!(env.injected(), 1);
    assert_eq!(env.ops(), failed_op + 1);
    let first_cause = original_wal_error(&first_error, failed_op);

    env.heal();
    let later_errors = [
        db.write_lines("cpu usage=3i 3")
            .expect_err("writes must remain poisoned"),
        db.flush().expect_err("flush must remain poisoned"),
        db.query(&Query::new("cpu", "usage"))
            .expect_err("queries must remain poisoned"),
    ];
    for later_error in &later_errors {
        assert!(Arc::ptr_eq(first_cause, original_wal_error(later_error, failed_op)));
    }
    assert_eq!(env.ops(), failed_op + 1, "poisoned calls must not attempt more I/O");
    assert_eq!(
        env.injected(),
        0,
        "later errors must not come from another injected fault"
    );
}
