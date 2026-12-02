#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

mod io_support;

use io_support::temp_dir;
use lumen_flashkv::batch::WriteBatch;
use lumen_flashkv::db::{Db, DbOptions, prefix_successor};
use lumen_flashkv::env::{Env, FaultEnv, LockGuard, OsEnv, RandomAccessFile, WritableFile};
use lumen_flashkv::error::{Error, Result};
use lumen_flashkv::log;
use lumen_flashkv::manifest::{FileKind, file_name};
use lumen_flashkv::sstable::TableOptions;
use lumen_flashkv::version::LevelOptions;
use parking_lot::{Condvar, Mutex};
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Small buffers, no background thread and no fsync, so a few hundred writes
/// reach flushes and compactions.
fn small(env: Arc<dyn Env>) -> DbOptions {
    DbOptions {
        env,
        write_buffer_size: 4 << 10,
        target_file_size: 8 << 10,
        table: TableOptions {
            block_size: 512,
            ..TableOptions::default()
        },
        levels: LevelOptions {
            l0_trigger: 2,
            base_bytes: 16 << 10,
            multiplier: 4,
        },
        background: false,
        sync: false,
        ..DbOptions::default()
    }
}

/// Every write freezes the memtable, and the background thread flushes it.
fn gated(env: Arc<dyn Env>) -> DbOptions {
    DbOptions {
        write_buffer_size: 1,
        background: true,
        ..small(env)
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

fn val(i: u32, round: u32) -> Vec<u8> {
    format!("value-{i}-{round}-{}", "p".repeat((i % 40) as usize)).into_bytes()
}

fn fill(db: &Db, n: u32, round: u32) {
    for i in 0..n {
        db.put(&key(i), &val(i, round))
            .expect("a write on a healthy database should succeed");
    }
}

/// How long a blocked table creation waits before it fails, so a broken test
/// reports an error instead of hanging in `Db::drop`.
const GATE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Gate {
    Held,
    Open,
    Failing,
}

struct GateState {
    gate: Mutex<Gate>,
    changed: Condvar,
}

/// Filesystem whose table creations block until the test releases them. It
/// holds a background flush in the middle of its work, so a test can look at
/// the engine while a memtable is frozen. WAL and manifest I/O is not gated.
struct GateEnv {
    inner: Arc<dyn Env>,
    state: Arc<GateState>,
}

/// Releases a [`GateEnv`]: `open` lets blocked and later table creations
/// proceed, `fail` makes them fail.
struct GateRelease(Arc<GateState>);

impl GateEnv {
    fn new(inner: Arc<dyn Env>) -> (GateEnv, GateRelease) {
        let state = Arc::new(GateState {
            gate: Mutex::new(Gate::Held),
            changed: Condvar::new(),
        });
        (
            GateEnv {
                inner,
                state: state.clone(),
            },
            GateRelease(state),
        )
    }

    fn pass_gate(&self) -> io::Result<()> {
        let deadline = Instant::now() + GATE_TIMEOUT;
        let mut gate = self.state.gate.lock();
        while *gate == Gate::Held {
            if self.state.changed.wait_until(&mut gate, deadline).timed_out() {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "test gate was never released"));
            }
        }
        match *gate {
            Gate::Failing => Err(io::Error::other("injected table creation failure")),
            Gate::Open | Gate::Held => Ok(()),
        }
    }
}

impl GateRelease {
    fn open(&self) {
        self.set(Gate::Open);
    }

    fn fail(&self) {
        self.set(Gate::Failing);
    }

    fn set(&self, gate: Gate) {
        *self.0.gate.lock() = gate;
        self.0.changed.notify_all();
    }
}

impl Env for GateEnv {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        if path.extension().is_some_and(|x| x == "sst") {
            self.pass_gate()?;
        }
        self.inner.create(path)
    }

    fn open(&self, path: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        self.inner.open(path)
    }

    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.read_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.inner.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.inner.list(dir)
    }

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.inner.create_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.inner.sync_dir(dir)
    }

    fn lock(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock(path)
    }
}

#[test]
fn put_get_delete_and_scans() {
    let d = temp_dir("db-basic").unwrap();
    let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
    assert_eq!(db.get(b"missing").unwrap(), None);
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    db.put(b"ba", b"3").unwrap();
    db.delete(b"a").unwrap();
    db.write(&WriteBatch::new()).unwrap();
    assert_eq!(db.get(b"a").unwrap(), None);
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.scan_prefix(b"b").unwrap().len(), 2);
    assert_eq!(db.scan(b"", None).unwrap().len(), 2);
    assert_eq!(db.scan(b"b", Some(b"ba")).unwrap().len(), 1);
    assert_eq!(db.scan_prefix(&[0xff]).unwrap().len(), 0);
    assert_eq!(db.stats().last_sequence, 4);
    db.sync().unwrap();
    db.close().unwrap();
}

#[test]
fn prefix_successor_cases() {
    assert_eq!(prefix_successor(b"ab"), Some(b"ac".to_vec()));
    assert_eq!(prefix_successor(&[1, 0xff]), Some(vec![2]));
    assert_eq!(prefix_successor(&[0xff, 0xff]), None);
    assert_eq!(prefix_successor(b""), None);
}

#[test]
fn flush_compact_and_reopen() {
    let d = temp_dir("db-compact").unwrap();
    let opts = small(Arc::new(OsEnv));
    let db = Db::open(&d, opts.clone()).unwrap();
    for round in 0..4 {
        fill(&db, 1500, round);
    }
    for i in (0..1500).step_by(3) {
        db.delete(&key(i)).unwrap();
    }
    db.flush().unwrap();
    db.flush().unwrap();
    let st = db.stats();
    assert!(st.flushes > 5 && st.compactions > 0, "{st:?}");
    assert!(st.files_per_level[1..].iter().sum::<usize>() > 0);
    let check = |db: &Db, extra: usize| {
        for i in 0..1500 {
            let want = (i % 3 != 0).then(|| val(i, 3));
            assert_eq!(db.get(&key(i)).unwrap(), want, "key {i}");
        }
        assert_eq!(db.scan(b"", None).unwrap().len(), 1000 + extra);
    };
    check(&db, 0);
    drop(db);
    let db = Db::open(&d, opts.clone()).unwrap();
    check(&db, 0);
    assert!(db.num_files() > 0);
    db.close().unwrap();

    let db = Db::open(&d, opts.clone()).unwrap();
    db.put(b"wal-only", b"x").unwrap();
    db.close().unwrap();
    let db = Db::open(&d, opts).unwrap();
    assert_eq!(db.get(b"wal-only").unwrap(), Some(b"x".to_vec()));
    check(&db, 1);
}

#[test]
fn snapshots_survive_compaction() {
    let d = temp_dir("db-snap").unwrap();
    let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
    fill(&db, 500, 0);
    let s0 = db.snapshot();
    let s0b = db.snapshot();
    assert_eq!(s0.sequence(), 500);
    for round in 1..5 {
        fill(&db, 500, round);
    }
    db.delete(&key(7)).unwrap();
    db.flush().unwrap();
    assert_eq!(db.stats().live_snapshots, 2);
    assert_eq!(db.get_at(&key(7), &s0).unwrap(), Some(val(7, 0)));
    assert_eq!(db.get(&key(7)).unwrap(), None);
    assert_eq!(db.iter_at(&s0, b"", None).count(), 500);
    assert_eq!(db.iter(b"", None).count(), 499);
    drop(s0b);
    drop(s0);
    assert_eq!(db.stats().live_snapshots, 0);
    // compaction may now drop the old versions
    fill(&db, 500, 9);
    db.flush().unwrap();
    assert_eq!(db.get(&key(1)).unwrap(), Some(val(1, 9)));
}

#[test]
fn open_errors_and_lock() {
    let d = temp_dir("db-open").unwrap();
    let opts = DbOptions {
        create_if_missing: false,
        ..small(Arc::new(OsEnv))
    };
    assert!(
        Db::open(&d, opts.clone())
            .err()
            .expect("opening a missing database without create_if_missing should fail")
            .to_string()
            .contains("no database")
    );
    let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
    assert!(Db::open(&d, small(Arc::new(OsEnv))).is_err()); // locked
    drop(db);
    Db::open(&d, opts).unwrap();
    // corrupt batch inside a valid WAL record is an error, not data loss
    let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
    db.put(b"k", b"v").unwrap();
    drop(db);
    let wal = std::fs::read_dir(&d)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .max()
        .unwrap();
    let acked = std::fs::read(&wal).unwrap();
    let mut bytes = Vec::new();
    log::frame(&mut bytes, &[1, 2, 3]);
    std::fs::write(&wal, bytes).unwrap();
    assert!(Db::open(&d, small(Arc::new(OsEnv))).is_err());

    let mut flipped = acked.clone();
    flipped[log::HEADER + 2] ^= 1;
    std::fs::write(&wal, flipped).unwrap();
    let e = Db::open(&d, small(Arc::new(OsEnv)))
        .err()
        .expect("a damaged acknowledged record should fail the open")
        .to_string();
    assert!(e.contains("damaged record at offset 0"), "{e}");

    let mut torn = acked;
    torn.extend_from_slice(&[9, 9, 9]);
    std::fs::write(&wal, torn).unwrap();
    drop(Db::open(&d, small(Arc::new(OsEnv))).unwrap());
    std::fs::remove_file(&wal).unwrap();
    // stray temp files are collected; a missing table is an error
    std::fs::write(d.join(file_name(FileKind::Temp, 999)), b"").unwrap();
    let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
    assert!(!d.join(file_name(FileKind::Temp, 999)).exists());
    db.put(b"k", b"v").unwrap();
    db.flush().unwrap();
    drop(db);
    let sst = std::fs::read_dir(&d)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "sst"))
        .unwrap();
    std::fs::remove_file(sst).unwrap();
    assert!(Db::open(&d, small(Arc::new(OsEnv))).is_err());
}

#[test]
fn transactions_detect_conflicts() {
    let d = temp_dir("db-txn").unwrap();
    let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
    db.put(b"x", b"0").unwrap();
    let mut t = db.begin_transaction();
    assert_eq!(t.get(b"x").unwrap(), Some(b"0".to_vec()));
    db.put(b"x", b"1").unwrap();
    t.put(b"y", b"1");
    assert!(t.commit().unwrap_err().to_string().contains("conflict"));
    let mut t = db.begin_transaction();
    assert_eq!(t.get(b"nope").unwrap(), None);
    t.put(b"x", b"2");
    t.commit().unwrap();
    assert_eq!(db.get(b"x").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn background_thread_flushes_and_compacts() {
    let d = temp_dir("db-bg").unwrap();
    let opts = DbOptions {
        background: true,
        ..small(Arc::new(OsEnv))
    };
    let db = Db::open(&d, opts.clone()).unwrap();
    for round in 0..3 {
        fill(&db, 1000, round);
    }
    db.flush().unwrap();
    assert!(db.stats().compactions > 0);
    for i in 0..1000 {
        assert_eq!(db.get(&key(i)).unwrap(), Some(val(i, 2)));
    }
    db.close().unwrap();
    let db = Db::open(&d, opts).unwrap();
    assert_eq!(db.scan(b"", None).unwrap().len(), 1000);
}

#[test]
fn reads_and_scans_see_the_frozen_memtable() {
    let d = temp_dir("db-frozen").unwrap();
    let (env, gate) = GateEnv::new(Arc::new(OsEnv));
    let db = Db::open(&d, gated(Arc::new(env))).unwrap();
    // The write freezes its memtable; the background flush parks at its first table creation.
    db.put(b"k", b"v").unwrap();
    assert_eq!(db.stats().flushes, 0);
    assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(db.get(b"other").unwrap(), None);
    assert_eq!(db.scan(b"", None).unwrap().len(), 1);
    gate.open();
    db.flush().unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(db.stats().flushes, 1);
}

#[test]
fn writes_wait_for_the_pending_flush() {
    let d = temp_dir("db-stall").unwrap();
    let (env, gate) = GateEnv::new(Arc::new(OsEnv));
    let db = Arc::new(Db::open(&d, gated(Arc::new(env))).unwrap());
    db.put(b"k", b"v").unwrap();
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || db.put(b"k2", b"v2"))
    };
    // Gives the writer time to reach the stall. The result is the same if it
    // arrives after the gate opens, so the sleep only makes the stall path likely.
    std::thread::sleep(Duration::from_millis(200));
    gate.open();
    writer
        .join()
        .expect("the writer thread should not panic")
        .expect("a write should wait for the flush, then succeed");
    db.flush().unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(db.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(db.stats().flushes, 2);
}

#[test]
fn failed_flush_during_a_stall_poisons_later_writes() {
    let d = temp_dir("db-stall-fail").unwrap();
    let (env, gate) = GateEnv::new(Arc::new(OsEnv));
    let db = Arc::new(Db::open(&d, gated(Arc::new(env))).unwrap());
    db.put(b"k", b"v").unwrap();
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || db.put(b"k2", b"v2"))
    };
    // Same timing margin as above. Whether the writer reached the stall or
    // started after the failure, the failure is the sticky error.
    std::thread::sleep(Duration::from_millis(200));
    gate.fail();
    let stalled = writer.join().expect("the writer thread should not panic");
    assert!(matches!(stalled, Ok(()) | Err(Error::Background(_))), "{stalled:?}");
    assert!(db.background_error().is_some());
    assert!(matches!(db.put(b"k3", b"v3"), Err(Error::Background(_))));
    assert!(db.flush().is_err());
}

#[test]
fn manifest_rolls_over() {
    let d = temp_dir("db-manifest-roll").unwrap();
    let opts = DbOptions {
        max_manifest_size: 1,
        ..small(Arc::new(OsEnv))
    };
    let db = Db::open(&d, opts.clone()).unwrap();
    fill(&db, 1000, 0);
    db.flush().unwrap();
    drop(db);
    let manifests = std::fs::read_dir(&d)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("MANIFEST"))
        .count();
    assert_eq!(manifests, 1);
    let db = Db::open(&d, opts).unwrap();
    assert_eq!(db.scan(b"", None).unwrap().len(), 1000);
}

#[test]
fn background_failure_is_sticky() {
    let d = temp_dir("db-bg-fail").unwrap();
    let env = FaultEnv::new(Arc::new(OsEnv));
    let opts = DbOptions {
        background: true,
        ..small(Arc::new(env.clone()))
    };
    let db = Db::open(&d, opts).unwrap();
    db.put(b"a", b"1").unwrap();
    // writes succeed (WAL), then the flush on the background thread fails
    env.fail_after(3);
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut i = 0;
    while db.background_error().is_none() && Instant::now() < deadline {
        if let Err(e) = db.put(&key(i), &val(i, 0)) {
            assert!(matches!(e, Error::Background(_)), "{e}");
        }
        i += 1;
    }
    assert!(db.background_error().is_some());
    assert!(matches!(db.put(b"b", b"2"), Err(Error::Background(_))));
    assert!(db.flush().is_err());
    env.heal();
    assert!(db.close().is_err());
}

#[test]
fn flush_reports_rotation_failure() {
    let d = temp_dir("db-flush-fail").unwrap();
    let env = FaultEnv::new(Arc::new(OsEnv));
    let db = Db::open(&d, small(Arc::new(env.clone()))).unwrap();
    db.put(b"a", b"1").unwrap();
    env.fail_after(0);
    assert!(db.flush().is_err());
    assert!(db.background_error().is_some());
    env.heal();
    db.sync().expect("fsync should succeed once the faults stop");
}

/// Run a workload against an env that fails at operation `n`. Returns the
/// outcome and the number of keys acknowledged before it stopped.
fn faulty_run(d: &Path, env: &FaultEnv, n: u64, max_manifest_size: u64) -> (Result<()>, u32) {
    let opts = DbOptions {
        sync: true,
        max_manifest_size,
        target_file_size: 2 << 10,
        ..small(Arc::new(env.clone()))
    };
    env.fail_after(n);
    let mut acked = 0;
    let outcome = (|| -> Result<()> {
        let db = Db::open(d, opts.clone())?;
        for i in 0..100 {
            db.put(&key(i), &val(i, 0))?;
            acked = i + 1;
        }
        drop(db);
        let db = Db::open(d, opts)?; // recovery runs under faults too
        for i in 100..200 {
            db.put(&key(i), &val(i, 0))?;
            acked = i + 1;
        }
        let mut it = db.iter(b"", None);
        it.next().transpose()?;
        db.get(&key(1))?;
        let mut t = db.begin_transaction();
        t.get(&key(5))?;
        t.put(&key(5), &val(5, 0));
        t.commit()?;
        db.flush()?;
        db.close()
    })();
    (outcome, acked)
}

fn power_loss_sweep(max_manifest_size: u64) {
    let mut n = 0;
    loop {
        let d = temp_dir(&format!("db-faults-{max_manifest_size}-{n}")).unwrap();
        let env = FaultEnv::new(Arc::new(OsEnv));
        let (outcome, acked) = faulty_run(&d, &env, n, max_manifest_size);
        let completed = match outcome {
            Ok(()) => true,
            Err(e) => {
                assert!(
                    matches!(e, Error::Io(_) | Error::Background(_)),
                    "fault {n} should surface as an I/O or sticky background error: {e}"
                );
                false
            }
        };
        env.heal();
        env.crash().unwrap();

        let db = Db::open(&d, small(Arc::new(OsEnv))).unwrap();
        for i in 0..acked {
            assert_eq!(db.get(&key(i)).unwrap(), Some(val(i, 0)), "fault at {n}, key {i}");
        }
        drop(db);
        std::fs::remove_dir_all(&d).expect("the test directory should be removable");
        if completed {
            break;
        }
        n += 1;
    }
    assert!(n > 50, "only {n} fault points");
}

#[test]
fn fault_injection_then_power_loss_keeps_acknowledged_writes() {
    for max_manifest_size in [u64::MAX, 1] {
        power_loss_sweep(max_manifest_size);
    }
}
