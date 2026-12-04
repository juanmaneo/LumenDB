//! Queries whose columns are read on several threads, through the public API.

#[path = "support/scratch.rs"]
mod scratch;
#[path = "support/slow_reads.rs"]
mod slow_reads;

use flashkv::env::Env;
use lumen_tsvdb::{Db, DbOptions, Query, Row};
use scratch::{opts, Scratch};
use slow_reads::{Panic, SlowReads};
use std::fmt::Write;
use std::sync::Arc;
use std::time::Duration;

const HOSTS: usize = 40;
const POINTS: usize = 3;
const T0: i64 = 1_700_000_000_000_000_000;

/// A database with one series per host, flushed to tables and closed.
fn fixture(name: &str) -> Scratch {
    let dir = Scratch::new(name);
    let db = Db::open(dir.path(), opts()).expect("open the database");
    let mut text = String::new();
    for host in 0..HOSTS {
        for point in 0..POINTS {
            let ts = T0 + i64::try_from(point).expect("a small index") * 1_000_000_000;
            writeln!(text, "cpu,host=h{host} usage={host}.{point} {ts}").expect("write to a string");
        }
    }
    db.write_lines(&text).expect("write the points");
    db.flush().expect("flush the points");
    db.close().expect("close the database");
    // Queries read the tables only: the memtable must reach an SSTable, or the
    // reads below never touch the environment.
    let kv = flashkv::Db::open(dir.path(), opts().kv).expect("open the storage");
    kv.flush().expect("flush the memtable");
    kv.close().expect("close the storage");
    dir
}

/// Reopens `dir` with reads through `reads`, and `threads` for the queries.
fn reopen(dir: &Scratch, reads: &Arc<SlowReads>, threads: usize) -> Db {
    let env: Arc<dyn Env> = reads.clone();
    let options = DbOptions {
        kv: flashkv::DbOptions {
            env,
            background: false,
            sync: false,
            ..Default::default()
        },
        threads,
        ..Default::default()
    };
    Db::open(dir.path(), options).expect("reopen the database")
}

/// A raw query: every chunk is read, which is the work that is shared out.
fn raw_query() -> Query {
    Query::new("cpu", "usage")
}

#[test]
fn one_thread_and_shared_work_give_the_same_rows() {
    let dir = fixture("parallel-same-rows");
    let serial_reads = Arc::new(SlowReads::new(Duration::ZERO, Panic::Never));
    let serial: Vec<Row> = reopen(&dir, &serial_reads, 1)
        .query(&raw_query())
        .expect("the query runs on one thread");
    let slow_reads = Arc::new(SlowReads::new(Duration::from_millis(1), Panic::Never));
    let shared: Vec<Row> = reopen(&dir, &slow_reads, 4)
        .query(&raw_query())
        .expect("the query runs on four threads");
    assert_eq!(serial.len(), HOSTS * POINTS, "one row per point");
    assert_eq!(serial, shared, "sharing the work must not change the rows");
}

#[test]
fn a_worker_that_panics_fails_the_query() {
    let dir = fixture("parallel-worker-panic");
    let reads = Arc::new(SlowReads::new(Duration::from_millis(1), Panic::Never));
    let db = reopen(&dir, &reads, 4);
    reads.arm(Panic::OffOwner);
    let err = db.query(&raw_query()).expect_err("a worker panics while reading");
    assert!(
        err.to_string().contains("parallel worker panicked"),
        "a panicking worker must be an error: {err}"
    );
}
