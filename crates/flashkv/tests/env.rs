#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

mod io_support;

use lumen_flashkv::env::{Env, FaultEnv, LockGuard, OsEnv, RandomAccessFile, WritableFile};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[test]
fn fault_env_propagates_destination_read_errors_before_rename() {
    let dir = io_support::temp_dir("rename-error").unwrap();
    let fault_env = FaultEnv::new(Arc::new(OsEnv));
    let source = dir.join("source");
    let destination = dir.join("destination");

    let mut file = fault_env.create(&source).unwrap();
    file.append(b"source").unwrap();
    file.sync().unwrap();
    fault_env.create_dir_all(&destination).unwrap();

    let error = fault_env.rename(&source, &destination).unwrap_err();
    assert!(
        error.raw_os_error().is_some(),
        "the destination read error should retain its operating-system cause"
    );
}

#[test]
fn os_env_roundtrip() {
    let d = io_support::temp_dir("env-os").unwrap();
    let e = OsEnv;
    let p = d.join("a");
    let mut w = e.create(&p).unwrap();
    w.append(b"hello").unwrap();
    w.sync().unwrap();
    drop(w);
    let r = e.open(&p).unwrap();
    assert_eq!(r.len(), 5);
    assert!(!r.is_empty());
    let mut buf = [0u8; 3];
    r.read_at(&mut buf, 1).unwrap();
    assert_eq!(&buf, b"ell");
    assert!(r.read_at(&mut buf, 4).is_err());
    assert_eq!(e.read_all(&p).unwrap(), b"hello");
    e.rename(&p, &d.join("b")).unwrap();
    assert_eq!(e.list(&d).unwrap(), vec!["b".to_string()]);
    e.sync_dir(&d).unwrap();
    e.remove(&d.join("b")).unwrap();
    e.create_dir_all(&d.join("x/y")).unwrap();
    let g = e.lock(&d.join("LOCK")).unwrap();
    let err = e.lock(&d.join("LOCK")).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    drop(g);
    e.lock(&d.join("LOCK")).unwrap();
}

#[test]
fn os_env_errors() {
    let e = OsEnv;
    let missing = Path::new("/nonexistent-flashkv/dir/f");
    assert!(e.create(missing).is_err());
    assert!(e.open(missing).is_err());
    assert!(e.read_all(missing).is_err());
    assert!(e.rename(missing, missing).is_err());
    assert!(e.remove(missing).is_err());
    assert!(e.list(missing).is_err());
    assert!(e.sync_dir(missing).is_err());
    assert!(e.lock(missing).is_err());
    assert!(e.create_dir_all(Path::new("/proc/flashkv-nope")).is_err());
}

#[test]
fn fault_env_preserves_underlying_create_failure() {
    let directory = io_support::temp_dir("env-create-failure").expect("the test directory should be created");
    let fault_env = FaultEnv::new(Arc::new(OsEnv));
    let missing_parent = directory.join("missing").join("file");
    let error = fault_env
        .create(&missing_parent)
        .err()
        .expect("creating a file under a missing parent should fail");

    assert_eq!(
        error.kind(),
        io::ErrorKind::NotFound,
        "the underlying create error must propagate"
    );
}

#[test]
fn fault_env_counts_fails_and_heals() {
    let d = io_support::temp_dir("env-fault").unwrap();
    let f = FaultEnv::new(Arc::new(OsEnv));
    let p = d.join("a");
    let mut w = f.create(&p).unwrap();
    w.append(b"abc").unwrap();
    w.sync().unwrap();
    let r = f.open(&p).unwrap();
    let mut b = [0u8; 3];
    r.read_at(&mut b, 0).unwrap();
    assert_eq!(r.len(), 3);
    assert_eq!(f.ops(), 5);
    f.fail_after(0);
    assert!(w.append(b"x").is_err());
    assert!(w.sync().is_err());
    assert!(r.read_at(&mut b, 0).is_err());
    assert!(f.create(&p).is_err());
    assert!(f.open(&p).is_err());
    assert!(f.read_all(&p).is_err());
    assert!(f.rename(&p, &p).is_err());
    assert!(f.remove(&p).is_err());
    assert!(f.list(&d).is_err());
    assert!(f.create_dir_all(&d).is_err());
    assert!(f.sync_dir(&d).is_err());
    assert!(f.lock(&d.join("L")).is_err());
    f.heal();
    f.read_all(&p).unwrap();
    f.list(&d).unwrap();
    f.create_dir_all(&d).unwrap();
    f.lock(&d.join("L")).unwrap();
}

/// An `Env` whose files fail every operation, to check that `FaultEnv`
/// passes the inner error through unchanged.
struct BrokenEnv;

struct BrokenFile;

impl WritableFile for BrokenFile {
    fn append(&mut self, _: &[u8]) -> io::Result<()> {
        Err(io::Error::other("append failed"))
    }

    fn sync(&mut self) -> io::Result<()> {
        Err(io::Error::other("sync failed"))
    }
}

impl Env for BrokenEnv {
    fn create(&self, _: &Path) -> io::Result<Box<dyn WritableFile>> {
        Ok(Box::new(BrokenFile))
    }

    fn open(&self, _: &Path) -> io::Result<Arc<dyn RandomAccessFile>> {
        Err(io::Error::other("open failed"))
    }

    fn read_all(&self, _: &Path) -> io::Result<Vec<u8>> {
        Err(io::Error::other("read failed"))
    }

    fn rename(&self, _: &Path, _: &Path) -> io::Result<()> {
        Err(io::Error::other("rename failed"))
    }

    fn remove(&self, _: &Path) -> io::Result<()> {
        Err(io::Error::other("remove failed"))
    }

    fn list(&self, _: &Path) -> io::Result<Vec<String>> {
        Err(io::Error::other("list failed"))
    }

    fn create_dir_all(&self, _: &Path) -> io::Result<()> {
        Err(io::Error::other("create_dir_all failed"))
    }

    fn sync_dir(&self, _: &Path) -> io::Result<()> {
        Err(io::Error::other("sync_dir failed"))
    }

    fn lock(&self, _: &Path) -> io::Result<LockGuard> {
        Err(io::Error::other("lock failed"))
    }
}

#[test]
fn fault_env_inner_errors_propagate() {
    let f = FaultEnv::new(Arc::new(BrokenEnv));
    let p = Path::new("x");
    assert!(f.open(p).is_err());
    assert!(f.rename(p, p).is_err());
    assert!(f.remove(p).is_err());
    assert!(f.sync_dir(p).is_err());
    let mut w = f.create(p).unwrap();
    assert!(w.append(b"x").is_err());
    assert!(w.sync().is_err());
}

#[test]
fn crash_drops_unsynced_data_and_files() {
    let d = io_support::temp_dir("env-crash").unwrap();
    let f = FaultEnv::new(Arc::new(OsEnv));
    let durable = d.join("durable");
    let mut w = f.create(&durable).unwrap();
    w.append(b"synced").unwrap();
    w.sync().unwrap();
    w.append(b"-lost").unwrap();
    f.sync_dir(&d).unwrap();
    let ghost = d.join("ghost");
    let mut g = f.create(&ghost).unwrap();
    g.append(b"x").unwrap();
    g.sync().unwrap();
    let moved = d.join("moved");
    let mut m = f.create(&d.join("tmp")).unwrap();
    m.append(b"mm").unwrap();
    m.sync().unwrap();
    f.rename(&d.join("tmp"), &moved).unwrap();
    let gone = d.join("gone");
    f.create(&gone).unwrap();
    f.remove(&gone).unwrap();
    // a tracked file deleted behind the env's back is simply skipped
    let behind = d.join("behind");
    f.create(&behind).unwrap();
    f.sync_dir(&d).unwrap();
    fs::remove_file(&behind).unwrap();
    // `ghost` became durable with the second dir sync; `late` never did
    let late = d.join("late");
    f.create(&late).unwrap();
    // renames that were never made durable are undone
    fs::write(d.join("plain"), b"untracked").unwrap();
    f.rename(&d.join("plain"), &d.join("plain2")).unwrap();
    fs::write(d.join("cur"), b"old").unwrap();
    let mut t = f.create(&d.join("cur.tmp")).unwrap();
    t.append(b"new").unwrap();
    t.sync().unwrap();
    f.rename(&d.join("cur.tmp"), &d.join("cur")).unwrap();
    f.create(&d.join("n.tmp")).unwrap();
    f.rename(&d.join("n.tmp"), &d.join("fresh")).unwrap();
    f.crash().unwrap();
    assert_eq!(fs::read(d.join("cur")).unwrap(), b"old");
    assert!(!d.join("fresh").exists());
    assert_eq!(fs::read(&durable).unwrap(), b"synced");
    assert_eq!(fs::read(&moved).unwrap(), b"mm");
    assert!(ghost.exists());
    assert!(!late.exists());
}

/// Makes `path` a synced file in `dir`, then returns the env after a directory sync.
fn synced_file(dir: &Path, name: &str) -> (FaultEnv, PathBuf) {
    let f = FaultEnv::new(Arc::new(OsEnv));
    let path = dir.join(name);
    let mut w = f.create(&path).unwrap();
    w.append(b"abc").unwrap();
    w.sync().unwrap();
    f.sync_dir(dir).unwrap();
    (f, path)
}

#[test]
fn crash_fails_when_a_synced_path_is_now_a_directory() {
    let d = io_support::temp_dir("env-crash-dir").unwrap();
    let (f, path) = synced_file(&d, "f");
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(
        f.crash().is_err(),
        "a directory where a synced file was must surface as an error, not be skipped"
    );
}

#[cfg(unix)]
#[test]
fn crash_fails_when_a_synced_file_cannot_be_truncated() {
    let d = io_support::temp_dir("env-crash-trunc").unwrap();
    let (f, path) = synced_file(&d, "f");
    fs::remove_file(&path).unwrap();
    // A character device opens for writing but rejects truncation.
    std::os::unix::fs::symlink("/dev/full", &path).unwrap();
    assert!(f.crash().is_err(), "a failed truncate must surface as an error");
}

#[test]
fn crash_skips_a_synced_file_that_was_removed_outside_the_env() {
    let d = io_support::temp_dir("env-crash-gone").unwrap();
    let (f, path) = synced_file(&d, "f");
    fs::remove_file(&path).unwrap();
    f.crash()
        .expect("a synced file that no longer exists has nothing to truncate");
}

#[test]
fn crash_fails_when_an_undone_rename_cannot_be_restored() {
    let d = io_support::temp_dir("env-crash-rename").unwrap();
    let f = FaultEnv::new(Arc::new(OsEnv));
    let sub = d.join("sub");
    fs::create_dir(&sub).unwrap();
    fs::write(sub.join("to"), b"old").unwrap();
    let mut w = f.create(&d.join("from")).unwrap();
    w.append(b"new").unwrap();
    w.sync().unwrap();
    f.rename(&d.join("from"), &sub.join("to")).unwrap();
    fs::remove_dir_all(&sub).unwrap();
    assert!(
        f.crash().is_err(),
        "an undone rename that cannot restore its file must surface as an error"
    );
}
