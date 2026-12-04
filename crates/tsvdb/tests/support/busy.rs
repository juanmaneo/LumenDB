//! A database holding every kind of data the public API can make, and a
//! session that drives it. Shared by the damage sweep and the fault sweep.

use lumen_tsvdb::{Agg, Db, DbOptions, Fill, Query};
use std::fs;
use std::path::{Path, PathBuf};

pub const HOUR: i64 = 3_600_000_000_000;
pub const START: i64 = 1_700_000_000_000_000_000;

pub fn lines(from: i64, count: i64) -> String {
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
pub fn template(dir: &Path, opts: DbOptions) {
    let kv_opts = opts.kv.clone();
    let db = Db::open(dir, opts).expect("open a new database");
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
    // Move the store's log into table files, so that reads of it hit the files.
    let kv = flashkv::Db::open(dir, kv_opts).expect("reopen the store");
    kv.flush().expect("flush the store");
    kv.close().expect("close the store");
}

/// Every read, write, flush, compaction, rollup and retention the API offers,
/// each returning its own result so a caller can see which step failed.
pub fn exercise(db: &Db) -> Vec<lumen_tsvdb::Result<()>> {
    let usage = || Query::new("cpu", "usage");
    let bytes = || Query::new("net", "bytes");
    let results = vec![
        db.query(&usage().range(i64::MIN, i64::MAX)).map(|_| ()),
        db.query(&usage().every(HOUR).agg(Agg::Mean)).map(|_| ()),
        db.query(&usage().filter("host", "h1").agg(Agg::Count)).map(|_| ()),
        db.query(&usage().agg(Agg::Max)).map(|_| ()),
        db.query(&usage().latest()).map(|_| ()),
        db.query(&usage().every(HOUR).agg(Agg::Mean).fill(Fill::Linear))
            .map(|_| ()),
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

pub fn files_in(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .expect("list the template")
        .map(|entry| entry.expect("read a directory entry").path())
        .filter(|path| path.is_file())
        .collect();
    files.sort();
    files
}

pub fn copy_into(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create the copy");
    for file in files_in(from) {
        let name = file.file_name().expect("a file name");
        fs::copy(&file, to.join(name)).expect("copy a template file");
    }
}
