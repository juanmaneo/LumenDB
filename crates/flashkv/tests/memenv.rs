#![allow(clippy::unwrap_used)] // Integration tests use unwrap as assertions.

use lumen_flashkv::db::{Db, DbOptions};
use lumen_flashkv::env::{Env, WritableFile};
use lumen_flashkv::memenv::*;
use std::io;
use std::path::Path;
use std::sync::Arc;

fn write(env: &MemEnv, path: &Path, data: &[u8], sync: bool) -> Box<dyn WritableFile> {
    let mut w = env.create(path).unwrap();
    w.append(data).unwrap();
    if sync {
        w.sync().unwrap();
    }
    w
}

#[test]
fn files_directories_and_locks() {
    let env = MemEnv::new();
    let d = Path::new("/db");
    assert_eq!(env.create(&d.join("a")).err().unwrap().kind(), io::ErrorKind::NotFound);
    env.create_dir_all(&d.join("sub")).unwrap();
    write(&env, &d.join("a"), b"hello", false);
    assert_eq!(env.read_all(&d.join("a")).unwrap(), b"hello");
    let r = env.open(&d.join("a")).unwrap();
    assert_eq!(r.len(), 5);
    let mut buf = [0u8; 3];
    r.read_at(&mut buf, 1).unwrap();
    assert_eq!(&buf, b"ell");
    assert_eq!(r.read_at(&mut buf, 4).unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    assert!(r.read_at(&mut buf, 99).is_err());

    write(&env, &d.join("a"), b"x", false);
    assert_eq!(env.read_all(&d.join("a")).unwrap(), b"x");
    env.rename(&d.join("a"), &d.join("b")).unwrap();
    write(&env, &d.join("sub/c"), b"", false);
    assert_eq!(env.list(d).unwrap(), vec!["b".to_string(), "sub".to_string()]);
    assert_eq!(env.list(&d.join("sub")).unwrap(), vec!["c".to_string()]);
    env.remove(&d.join("b")).unwrap();
    for missing in [d.join("a"), d.join("b")] {
        assert_eq!(env.read_all(&missing).unwrap_err().kind(), io::ErrorKind::NotFound);
        assert!(env.open(&missing).is_err());
        assert!(env.remove(&missing).is_err());
        assert!(env.rename(&missing, &d.join("z")).is_err());
    }
    assert!(env.rename(&d.join("sub/c"), Path::new("/nowhere/c")).is_err());
    assert!(env.list(Path::new("/nowhere")).is_err());
    assert!(env.sync_dir(Path::new("/nowhere")).is_err());
    // A bare file name lives in the empty directory.
    env.create_dir_all(Path::new("rel")).unwrap();
    write(&env, Path::new("top"), b"t", false);
    assert_eq!(
        env.list(Path::new("")).unwrap(),
        vec!["rel".to_string(), "top".to_string()]
    );
    let g = env.lock(&d.join("LOCK")).unwrap();
    assert!(env.lock(&d.join("LOCK")).unwrap_err().to_string().contains("locked"));
    drop(g);
    env.lock(&d.join("LOCK")).unwrap();
}

#[test]
fn crash_keeps_synced_bytes_and_durable_entries() {
    let env = MemEnv::new();
    let d = Path::new("/db");
    env.create_dir_all(d).unwrap();
    let mut w = write(&env, &d.join("durable"), b"synced", true);
    w.append(b"-torn").unwrap();
    write(&env, &d.join("gone"), b"x", true);
    write(&env, &d.join("old"), b"old", true);
    env.sync_dir(d).unwrap();

    write(&env, &d.join("late"), b"late", true);
    write(&env, &d.join("new.tmp"), b"new", true);
    env.rename(&d.join("new.tmp"), &d.join("old")).unwrap();
    env.remove(&d.join("gone")).unwrap();
    let mut asked = Vec::new();
    env.crash(&mut |unsynced| {
        asked.push(unsynced);
        3
    });
    assert_eq!(asked, vec![5, 0, 0]);
    assert_eq!(env.read_all(&d.join("durable")).unwrap(), b"synced-to");
    assert_eq!(env.read_all(&d.join("old")).unwrap(), b"old");
    assert_eq!(env.read_all(&d.join("gone")).unwrap(), b"x");
    assert!(env.read_all(&d.join("late")).is_err());
    // Torn bytes that survived are durable now; asking for more than
    // there is gets clamped.
    env.crash(&mut |_| 100);
    assert_eq!(env.read_all(&d.join("durable")).unwrap(), b"synced-to");

    env.rename(&d.join("old"), &d.join("moved")).unwrap();
    env.sync_dir(d).unwrap();
    env.crash(&mut |_| 0);
    assert_eq!(env.read_all(&d.join("moved")).unwrap(), b"old");
    assert!(env.read_all(&d.join("old")).is_err());
}

#[test]
fn bit_flips_and_injected_failures() {
    let env = MemEnv::new();
    let p = Path::new("f");
    env.create_dir_all(Path::new("")).unwrap();
    let mut w = write(&env, p, &[0, 0], true);
    env.flip_bit(p, 9).unwrap();
    assert_eq!(env.read_all(p).unwrap(), [0, 2]);
    assert_eq!(env.flip_bit(p, 16).unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert!(env.flip_bit(Path::new("missing"), 0).is_err());
    let r = env.open(p).unwrap();
    let ops = env.ops();
    env.fail_after(0);
    assert_eq!(env.ops(), ops);
    let mut b = [0u8; 1];
    assert!(w.append(b"x").is_err());
    assert!(w.sync().is_err());
    assert!(r.read_at(&mut b, 0).is_err());
    assert!(env.create(p).is_err());
    assert!(env.open(p).is_err());
    assert!(env.read_all(p).is_err());
    assert!(env.rename(p, p).is_err());
    assert!(env.remove(p).is_err());
    assert!(env.list(Path::new("")).is_err());
    assert!(env.create_dir_all(Path::new("")).is_err());
    assert!(env.sync_dir(Path::new("")).is_err());
    assert!(env.lock(Path::new("L")).is_err());
    assert_eq!(env.injected(), 12);
    env.heal();
    assert_eq!(env.injected(), 0);
    assert_eq!(env.read_all(p).unwrap(), [0, 2]);
}

/// flashkv itself over `MemEnv`: torn writes at a power loss never lose an
/// acknowledged (synced) write, through flushes and compactions.
#[test]
fn db_survives_power_loss_with_torn_writes() {
    let env = MemEnv::new();
    let dir = Path::new("/kv");
    let opts = || DbOptions {
        env: Arc::new(env.clone()),
        write_buffer_size: 2 << 10,
        target_file_size: 4 << 10,
        ..DbOptions::default()
    };
    let mut acked = 0u32;
    for round in 0..8u32 {
        let db = Db::open(dir, opts()).unwrap();
        for i in 0..acked {
            let want = format!("value-{i:05}");
            assert_eq!(
                db.get(format!("key-{i:05}").as_bytes()).unwrap(),
                Some(want.into_bytes())
            );
        }
        for _ in 0..150 {
            let (k, v) = (format!("key-{acked:05}"), format!("value-{acked:05}"));
            db.put(k.as_bytes(), v.as_bytes()).unwrap();
            acked += 1;
        }
        drop(db);
        env.crash(&mut |unsynced| unsynced * usize::try_from(round).unwrap() / 8);
    }
}
