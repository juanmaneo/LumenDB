use flashkv::env::Env;
use flashkv::memenv::MemEnv;
use lumen_tsvdb::{Db, DbOptions, Error, FieldValue, Point, Query};
use std::error::Error as _;
use std::path::Path;
use std::sync::Arc;

fn options(env: &MemEnv) -> DbOptions {
    DbOptions {
        kv: flashkv::DbOptions {
            env: Arc::new(env.clone()),
            background: false,
            ..Default::default()
        },
        threads: 1,
        ..Default::default()
    }
}

fn replace_record(env: &MemEnv, directory: &Path, record: &[u8]) {
    let logs: Vec<_> = env
        .list(directory)
        .expect("list database files")
        .into_iter()
        .filter(|name| name.ends_with(".tswal"))
        .collect();
    assert_eq!(logs.len(), 1, "fixture must replace the only WAL");
    let mut framed = Vec::new();
    flashkv::log::frame(&mut framed, record);
    let mut file = env.create(&directory.join(&logs[0])).expect("replace WAL fixture");
    file.append(&framed).expect("write framed WAL fixture");
    file.sync().expect("persist WAL fixture");
}

fn open_with_record(record: &[u8]) -> lumen_tsvdb::Result<Db> {
    let env = MemEnv::new();
    let directory = Path::new("wal-record");
    let settings = options(&env);
    let original = Db::open(directory, settings.clone()).expect("create database");
    original.write_lines("m v=true 1").expect("establish column zero");
    original.close().expect("close before replacing WAL");
    replace_record(&env, directory, record);
    Db::open(directory, settings)
}

#[test]
fn malformed_wal_names_preserve_the_parse_error() {
    for name in ["not-hex.tswal", ".tswal", "10000000000000000.tswal"] {
        let env = MemEnv::new();
        let directory = Path::new("invalid-wal-name");
        let settings = options(&env);
        Db::open(directory, settings.clone())
            .expect("create database")
            .close()
            .expect("close before adding invalid filename");
        env.create(&directory.join(name))
            .expect("create malformed WAL filename")
            .sync()
            .expect("persist malformed filename");
        let failure = match Db::open(directory, settings) {
            Ok(_) => panic!("malformed WAL filename {name:?} must prevent recovery"),
            Err(error) => error,
        };
        assert!(
            matches!(&failure, Error::WalName { name: actual, .. } if actual == name),
            "recovery must identify the malformed filename: {failure:?}"
        );
        assert!(
            failure
                .source()
                .expect("retain generation parsing cause")
                .is::<std::num::ParseIntError>(),
            "the generation error must remain typed"
        );
        assert!(failure.to_string().contains(name), "diagnostic must name the file");
    }
}

#[test]
fn unrelated_files_do_not_prevent_wal_recovery() {
    let env = MemEnv::new();
    let directory = Path::new("unrelated-wal-file");
    let settings = options(&env);
    let original = Db::open(directory, settings.clone()).expect("create database");
    original.write_lines("m v=1i 1").expect("write durable point");
    original.close().expect("close before adding unrelated file");
    env.create(&directory.join("notes.txt"))
        .expect("create unrelated file")
        .sync()
        .expect("sync unrelated file");
    let recovered = Db::open(directory, settings).expect("ignore non-WAL files");
    let rows = recovered.query(&Query::new("m", "v")).expect("query recovered point");
    assert_eq!(
        rows[0].value,
        FieldValue::Int(1),
        "unrelated file must not affect recovery"
    );
    recovered.close().expect("close recovered database");
}

#[test]
fn incompatible_wal_bodies_preserve_the_typed_schema_cause() {
    // Version 1, followed by two bodies describing column zero with different types.
    let record = [1, 1, 0, 3, 0, 1, 0, 1, 0];
    let failure = match open_with_record(&record) {
        Ok(_) => panic!("incompatible column bodies must prevent recovery"),
        Err(error) => error,
    };
    let Error::WalRecord(context) = &failure else {
        panic!("expected WAL context, got {failure:?}");
    };
    let cause = failure
        .source()
        .and_then(|original| original.downcast_ref::<Error>())
        .expect("recovery must retain the original typed error");
    assert!(std::ptr::eq(cause, &context.0), "source must be the original error");
    assert!(
        matches!(cause, Error::Schema(_)),
        "the cause must remain a schema error"
    );
    assert_eq!(
        failure.to_string(),
        "corrupt data: record of the log: schema conflict: Int values in a Bool column",
        "WAL corruption must retain its diagnostic context"
    );
}

#[test]
fn replay_rejects_a_wal_column_type_that_conflicts_with_the_catalog() {
    // The catalog says Bool; this valid record says Int for the same column.
    let failure = match open_with_record(&[1, 1, 0, 1, 1, 2, 2]) {
        Ok(_) => panic!("a WAL type that conflicts with the catalog must fail recovery"),
        Err(error) => error,
    };
    assert!(
        matches!(
            &failure,
            Error::Corrupt(message)
                if message == "record of the log: a column that is not there or not of that type"
        ),
        "recovery must report the conflicting column type: {failure}"
    );
}

#[test]
fn malformed_wal_records_fail_at_the_database_boundary() {
    for record in [
        vec![],
        vec![2, 0],
        vec![1, 1, 0, 9, 0],
        vec![1, 2, 0, 3, 0, 0, 3, 0],
        vec![1, 0xff, 0xff, 0xff, 0xff, 0x0f],
        vec![1, 1, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x0f],
        vec![1, 1, 99, 3, 0],
        vec![1, 1, 0, 0, 0],
        vec![1, 1, 0, 4, 1, 2, 9, b'a'],
        vec![1, 1, 0, 3, 2, 2, 0, 1, 0, 1],
    ] {
        assert!(open_with_record(&record).is_err(), "malformed WAL accepted: {record:?}");
    }
    let valid = [1, 1, 0, 3, 2, 2, 0, 1, 0];
    for cut in (0..valid.len()).filter(|length| *length != 1) {
        assert!(
            open_with_record(&valid[..cut]).is_err(),
            "truncated WAL accepted at byte {cut}"
        );
    }
    let recovered = open_with_record(&valid).expect("valid boolean WAL should recover");
    let rows = recovered.query(&Query::new("m", "v")).expect("query recovered column");
    assert_eq!(rows.len(), 2, "both recovered points should be visible");
    assert_eq!(rows[0].value, FieldValue::Bool(true), "first recovered value");
    assert_eq!(rows[1].value, FieldValue::Bool(false), "second recovered value");
    recovered.close().expect("close recovered database");
}

#[test]
fn empty_wal_bodies_recover_without_points() {
    for record in [vec![1], vec![1, 0], vec![1, 0, 0]] {
        let recovered = open_with_record(&record).expect("empty WAL bodies should recover");
        assert_eq!(recovered.stats().buffered_points, 0, "empty bodies contain no points");
        assert!(
            recovered
                .query(&Query::new("m", "v"))
                .expect("query empty recovery")
                .is_empty(),
            "replaced WAL must not restore the previous point"
        );
        recovered.close().expect("close empty recovery");
    }
}

#[test]
fn repeated_wal_bodies_recover_in_write_order() {
    // Two bodies of column zero, each containing a boolean at timestamp one.
    let recovered =
        open_with_record(&[1, 1, 0, 3, 1, 2, 1, 1, 0, 3, 1, 2, 0]).expect("recover concatenated WAL bodies");
    assert_eq!(recovered.stats().buffered_points, 2, "both bodies must be replayed");
    let rows = recovered
        .query(&Query::new("m", "v"))
        .expect("query duplicate timestamp");
    assert_eq!(rows.len(), 1, "duplicate timestamps must collapse to one point");
    assert_eq!(rows[0].value, FieldValue::Bool(false), "the later body must win");
    recovered.close().expect("close multi-body recovery");
}

#[test]
fn all_column_types_survive_recovery_with_extreme_and_duplicate_timestamps() {
    let env = MemEnv::new();
    let settings = options(&env);
    let directory = Path::new("wal-types");
    let original = Db::open(directory, settings.clone()).expect("create typed database");
    let fixtures = [
        (
            "f",
            vec![
                (10, FieldValue::Float(1.5)),
                (5, FieldValue::Float(-0.0)),
                (i64::MIN, FieldValue::Float(f64::MAX)),
                (5, FieldValue::Float(2.0)),
            ],
        ),
        (
            "i",
            vec![(1, FieldValue::Int(i64::MIN)), (2, FieldValue::Int(i64::MAX))],
        ),
        ("u", vec![(0, FieldValue::UInt(u64::MAX)), (9, FieldValue::UInt(0))]),
        ("b", vec![(1, FieldValue::Bool(true)), (2, FieldValue::Bool(false))]),
        (
            "s",
            vec![
                (1, FieldValue::Str("héllo".into())),
                (1, FieldValue::Str(String::new())),
            ],
        ),
    ];
    for (field, values) in &fixtures {
        let points: Vec<_> = values
            .iter()
            .map(|(timestamp, value)| Point::new("m").field(*field, value.clone()).at(*timestamp))
            .collect();
        original.write_points(&points).expect("write typed points");
    }
    assert_eq!(
        original.stats().buffered_points,
        12,
        "WAL contains all writes before deduplication"
    );
    let expected: Vec<_> = fixtures
        .iter()
        .map(|(field, _)| original.query(&Query::new("m", *field)).expect("query original column"))
        .collect();
    original.close().expect("close without flushing");
    let recovered = Db::open(directory, settings).expect("replay every typed WAL body");
    assert_eq!(
        recovered.stats().buffered_points,
        12,
        "recovery preserves the write buffer"
    );
    for ((field, _), rows) in fixtures.iter().zip(expected) {
        assert_eq!(
            recovered.query(&Query::new("m", *field)).expect("query recovered type"),
            rows,
            "recovery changed field {field}"
        );
    }
    recovered.close().expect("close typed recovery");
}
