#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

mod io_support;

use lumen_flashkv::db::{Db, DbOptions};

#[test]
fn read_your_writes_conflicts_and_rollback() {
    let dir = io_support::temp_dir("txn").unwrap();
    let db = Db::open(&dir, DbOptions::default()).unwrap();
    db.put(b"a", b"1").unwrap();
    let mut t = db.begin_transaction();
    assert_eq!(t.read_sequence(), 1);
    assert_eq!(t.get(b"a").unwrap(), Some(b"1".to_vec()));
    t.put(b"b", b"2").delete(b"a");
    assert_eq!(t.get(b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(t.get(b"a").unwrap(), None);
    db.put(b"unrelated", b"z").unwrap();
    t.commit().unwrap();
    assert_eq!(db.get(b"a").unwrap(), None);
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));

    let mut t1 = db.begin_transaction();
    t1.get(b"b").unwrap();
    db.put(b"b", b"3").unwrap();
    t1.put(b"c", b"x");
    assert!(t1.commit().unwrap_err().to_string().contains("conflict"));
    assert_eq!(db.get(b"c").unwrap(), None);

    let mut t2 = db.begin_transaction();
    t2.put(b"ghost", b"nope");
    t2.rollback();
    assert_eq!(db.get(b"ghost").unwrap(), None);
    assert_eq!(db.stats().live_snapshots, 0);
}
