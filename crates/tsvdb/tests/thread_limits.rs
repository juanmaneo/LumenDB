//! Work that needs a thread the operating system refuses to start: the
//! failure is reported to the caller, not lost.

#[path = "support/child.rs"]
mod child;
#[path = "support/scratch.rs"]
mod scratch;

use scratch::{opts, Scratch};
use std::sync::Arc;
use std::time::Duration;
use tsvdb::compact::Compactor;
use tsvdb::Db;

/// The text of the refusal of the operating system (EAGAIN).
const REFUSED: &str = "os error 11";

#[test]
fn a_compactor_that_cannot_get_a_thread_fails_to_start() {
    let case = "compactor";
    if child::case().as_deref() != Some(case) {
        let out = child::without_new_threads("a_compactor_that_cannot_get_a_thread_fails_to_start", case);
        assert!(
            out.status.success(),
            "the child must see the refusal: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let scratch = Scratch::new("thread-limits-compactor");
    let db = Arc::new(Db::open(scratch.path(), opts()).expect("the database opens without threads"));
    let error = Compactor::start(db, Duration::from_secs(1))
        .err()
        .expect("a compactor needs a thread, and none can be started");
    assert!(
        error.to_string().contains(REFUSED),
        "the refusal of the thread must be reported, got {error}"
    );
}

#[test]
fn a_parallel_parse_that_cannot_get_a_thread_fails_the_write() {
    let case = "parallel-parse";
    if child::case().as_deref() != Some(case) {
        let out = child::without_new_threads("a_parallel_parse_that_cannot_get_a_thread_fails_the_write", case);
        assert!(
            out.status.success(),
            "the child must see the refusal: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let scratch = Scratch::new("thread-limits-parse");
    let db = Db::open(scratch.path(), opts()).expect("the database opens without threads");
    // The first write teaches the series, so the big write goes the fast way,
    // in pieces that are parsed on threads.
    db.write_lines("s,host=a v=1.5 0")
        .expect("the first write needs no thread");
    let text: String = (1..=300_000).map(|i| format!("s,host=a v=1.5 {i}\n")).collect();
    let error = db
        .write_lines(&text)
        .err()
        .expect("the pieces are parsed on threads, and none can be started");
    assert!(
        error.to_string().contains(REFUSED),
        "the refusal of the thread must be reported, got {error}"
    );
}

#[test]
fn a_parallel_flush_that_cannot_get_a_thread_fails_the_flush() {
    let case = "parallel-flush";
    if child::case().as_deref() != Some(case) {
        let out = child::without_new_threads("a_parallel_flush_that_cannot_get_a_thread_fails_the_flush", case);
        assert!(
            out.status.success(),
            "the child must see the refusal: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let scratch = Scratch::new("thread-limits-flush");
    let mut options = opts();
    options.threads = 4;
    let db = Db::open(scratch.path(), options).expect("the database opens without threads");
    // Every write is one piece under the segment size, so it is parsed on this
    // thread. The points stay buffered: the flush is the first work that
    // needs threads, one column of 50 000 points for each of the twelve below.
    for block in 0..50 {
        let mut text = String::new();
        for t in block * 1000..(block + 1) * 1000 {
            for host in 0..4 {
                text.push_str(&format!("s,host=h{host} a={t}.5,b={t}i,c={} {t}\n", t % 2 == 0));
            }
        }
        db.write_lines(&text).expect("a write of one piece needs no thread");
    }
    let error = db
        .flush()
        .err()
        .expect("the columns are encoded on threads, and none can be started");
    assert!(
        error.to_string().contains(REFUSED),
        "the refusal of the thread must be reported, got {error}"
    );
}
