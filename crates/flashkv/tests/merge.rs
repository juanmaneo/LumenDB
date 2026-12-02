#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

use lumen_flashkv::error::Error;
use lumen_flashkv::merge::{Entry, GcFilter, Merge, Source, Visible};

fn e(key: &str, seq: u64, value: Option<&str>) -> Entry {
    Entry {
        key: key.as_bytes().to_vec(),
        seq,
        value: value.map(|v| v.as_bytes().to_vec()),
    }
}

fn src(v: Vec<Entry>) -> Source {
    Box::new(v.into_iter().map(Ok))
}

#[test]
fn merges_in_key_then_seq_order() {
    let m = Merge::new(vec![
        src(vec![e("a", 5, Some("a5")), e("c", 1, Some("c1"))]),
        src(vec![]),
        src(vec![e("a", 7, None), e("b", 2, Some("b2"))]),
    ]);
    let got: Vec<(String, u64)> = m
        .map(|r| r.unwrap())
        .map(|x| (String::from_utf8(x.key).unwrap(), x.seq))
        .collect();
    assert_eq!(
        got,
        vec![("a".into(), 7), ("a".into(), 5), ("b".into(), 2), ("c".into(), 1)]
    );
}

#[test]
fn errors_surface_once() {
    let bad: Source = Box::new(vec![Err(Error::Corruption("x".into()))].into_iter());
    let mut m = Merge::new(vec![bad, src(vec![e("a", 1, Some("1"))])]);
    assert!(m.next().unwrap().is_err());
    assert_eq!(m.next().unwrap().unwrap().key, b"a");
    assert!(m.next().is_none());
    let mut v = Visible::new(
        Merge::new(vec![Box::new(vec![Err(Error::Corruption("y".into()))].into_iter())]),
        9,
    );
    assert!(v.next().unwrap().is_err());
    assert!(v.next().is_none());
}

#[test]
fn visible_respects_snapshot_and_tombstones() {
    let mk = || {
        Merge::new(vec![src(vec![
            e("a", 9, None),
            e("a", 4, Some("a4")),
            e("b", 6, Some("b6")),
            e("b", 3, Some("b3")),
            e("c", 2, None),
        ])])
    };
    let all = |snap| -> Vec<(Vec<u8>, Vec<u8>)> { Visible::new(mk(), snap).map(|r| r.unwrap()).collect() };
    assert_eq!(all(100), vec![(b"b".to_vec(), b"b6".to_vec())]);
    assert_eq!(
        all(5),
        vec![(b"a".to_vec(), b"a4".to_vec()), (b"b".to_vec(), b"b3".to_vec())]
    );
    assert!(all(1).is_empty());
}

#[test]
fn gc_filter_rules() {
    let mut f = GcFilter::new(5, true);
    assert!(f.keep(&e("a", 9, Some("x")))); // newer than snapshot
    assert!(f.keep(&e("a", 4, Some("y")))); // needed by snapshot 5
    assert!(!f.keep(&e("a", 3, Some("z")))); // shadowed by seq 4
    assert!(!f.keep(&e("b", 2, None))); // dead tombstone
    assert!(!f.keep(&e("b", 1, Some("old")))); // under the tombstone
    assert!(f.keep(&e("c", 7, None))); // tombstone newer than snapshot
    let mut keep_tomb = GcFilter::new(5, false);
    assert!(keep_tomb.keep(&e("b", 2, None)));
    assert!(!keep_tomb.keep(&e("b", 1, Some("old"))));
}
