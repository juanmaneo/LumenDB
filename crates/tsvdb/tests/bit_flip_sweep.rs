//! A damaged database must fail with a typed error, never a panic. Every file
//! of a healthy database is damaged in turn, by a flipped bit or a truncation,
//! and each damaged copy is opened and driven through the public API.

#[path = "support/scratch.rs"]
mod scratch;

use scratch::{opts, Scratch};
use std::fs;
use std::path::{Path, PathBuf};
use tsvdb::{Agg, Db, Fill, Query};

const HOUR: i64 = 3_600_000_000_000;
const START: i64 = 1_700_000_000_000_000_000;

fn lines(from: i64, count: i64) -> String {
    (0..count)
        .map(|i| {
            let ts = from + i * HOUR / 4;
            format!(
                "cpu,host=h{} usage={}.5,count={}i,up={},msg=\"m{i}\" {ts}\nnet,proto=udp bytes={i}u {ts}\n",
                i % 3,
                i,
                i,
                i % 2 == 0,
            )
        })
        .collect()
}

/// Two flushed partitions, a compaction, a rollup, and a tail left in the log.
fn template(dir: &Path) {
    let db = Db::open(dir, opts()).expect("open a new database");
    db.write_lines(&lines(START, 40)).expect("write the first batch");
    db.flush().expect("flush the first batch");
    db.write_lines(&lines(START + 3 * HOUR, 40))
        .expect("write the second batch");
    db.flush().expect("flush the second batch");
    db.compact().expect("compact the chunks");
    db.rollup(&Query::new("cpu", "usage").every(HOUR).agg(Agg::Mean), "cpu_hourly")
        .expect("roll up the usage");
    db.write_lines(&lines(START + 5 * HOUR, 10)).expect("write the tail");
    db.close().expect("close the template");
}

/// What a damaged database may be asked for. Every outcome is a typed result.
fn exercise(db: &Db) -> Vec<tsvdb::Result<()>> {
    let usage = || Query::new("cpu", "usage");
    let bytes = || Query::new("net", "bytes");
    let results = vec![
        db.query(&usage().range(i64::MIN, i64::MAX)).map(|_| ()),
        db.query(&usage().every(HOUR).agg(Agg::Mean)).map(|_| ()),
        db.query(&usage().filter("host", "h1").agg(Agg::Count)).map(|_| ()),
        db.query(&usage().agg(Agg::Max)).map(|_| ()),
        db.query(&usage().latest()).map(|_| ()),
        db.query(&usage().every(HOUR).fill(Fill::Linear)).map(|_| ()),
        db.query(&Query::new("cpu_hourly", "usage").agg(Agg::Sum)).map(|_| ()),
        db.query(&bytes().agg(Agg::Sum)).map(|_| ()),
        db.top(&bytes().agg(Agg::Sum), 3).map(|_| ()),
        db.write_lines(&lines(START + 9 * HOUR, 5)).map(|_| ()),
        db.flush(),
        db.compact().map(|_| ()),
        db.rollup(&usage().every(HOUR).agg(Agg::Max), "cpu_max").map(|_| ()),
        db.retain(None, HOUR, START + 20 * HOUR).map(|_| ()),
        db.dump().map(|_| ()),
    ];
    db.measurements();
    db.stats();
    results
}

enum Damage {
    Flip(usize),
    Truncate(usize),
}

/// Every 16th byte: a block's checksum fails on a flip at any of its bytes, so
/// each block is still hit, at a fraction of the cost of every byte.
fn damages(len: usize) -> Vec<Damage> {
    (0..len)
        .step_by(16)
        .flat_map(|at| [Damage::Flip(at), Damage::Truncate(at)])
        .collect()
}

fn files_in(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .expect("list the template")
        .map(|entry| entry.expect("read a directory entry").path())
        .filter(|path| path.is_file())
        .collect();
    files.sort();
    files
}

fn copy_into(from: &Path, to: &Path) {
    for file in files_in(from) {
        let name = file.file_name().expect("a file name");
        fs::copy(&file, to.join(name)).expect("copy a template file");
    }
}

fn apply(path: &Path, damage: &Damage) {
    let mut bytes = fs::read(path).expect("read a template file");
    match *damage {
        Damage::Flip(at) => bytes[at] ^= 1 << (at % 8),
        Damage::Truncate(at) => bytes.truncate(at),
    }
    fs::write(path, bytes).expect("write the damaged file");
}

#[test]
fn damaged_files_fail_with_typed_errors_and_never_panic() {
    let template_dir = Scratch::new("sweep-template");
    fs::create_dir_all(template_dir.path()).expect("create the template directory");
    template(template_dir.path());

    let mut failed = 0usize;
    let mut succeeded = 0usize;
    let mut round = 0usize;
    for file in files_in(template_dir.path()) {
        let len = fs::metadata(&file).expect("stat a template file").len();
        let name = file.file_name().expect("a file name").to_owned();
        for damage in damages(len as usize) {
            round += 1;
            let work = Scratch::new(&format!("sweep-{round}"));
            fs::create_dir_all(work.path()).expect("create the damaged copy");
            copy_into(template_dir.path(), work.path());
            apply(&work.path().join(&name), &damage);
            match Db::open(work.path(), opts()) {
                Err(_) => failed += 1,
                Ok(db) => {
                    for outcome in exercise(&db) {
                        match outcome {
                            Ok(()) => succeeded += 1,
                            Err(_) => failed += 1,
                        }
                    }
                    match db.close() {
                        Ok(()) => succeeded += 1,
                        Err(_) => failed += 1,
                    }
                }
            }
        }
    }
    assert!(failed > 0, "damage must surface as errors");
    assert!(succeeded > 0, "some damage must be harmless");
}
