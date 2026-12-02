#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

use lumen_flashkv::batch::{SeqRange, WriteBatch};
use lumen_flashkv::memtable::Memtable;

fn range(first: u64, batch: &WriteBatch) -> SeqRange<'_> {
    SeqRange::for_batch(first, batch).expect("the sequence range should fit in u64")
}

#[test]
fn versions_and_snapshots() {
    let m = Memtable::new();
    assert!(m.is_empty());
    let mut b = WriteBatch::new();
    b.put(b"a", b"1").put(b"b", b"2");
    m.apply(range(1, &b));
    let mut updates = WriteBatch::new();
    updates.put(b"a", b"3").delete(b"b");
    m.apply(range(3, &updates));
    assert_eq!(m.len(), 4);
    assert!(m.approximate_size() > 0);
    assert_eq!(m.get(b"a", 10), Some((3, Some(b"3".to_vec()))));
    assert_eq!(m.get(b"a", 2), Some((1, Some(b"1".to_vec()))));
    assert_eq!(m.get(b"a", 0), None);
    assert_eq!(m.get(b"b", 10), Some((4, None)));
    assert_eq!(m.get(b"c", 10), None);
    assert_eq!(m.get(b"0", 10), None);
    let all = m.entries(b"", None);
    assert_eq!(all.len(), 4);
    assert_eq!((all[0].key.as_slice(), all[0].seq), (&b"a"[..], 3));
    let only_a = m.entries(b"a", Some(b"b"));
    assert_eq!(only_a.len(), 2);
    assert!(m.entries(b"c", None).is_empty());
}

#[test]
fn sequence_range_rejects_overflow() {
    let mut b = WriteBatch::new();
    b.put(b"a", b"1").put(b"b", b"2");
    assert!(
        SeqRange::for_batch(u64::MAX, &b).is_none(),
        "two operations starting at u64::MAX overflow the sequence range"
    );
    assert!(SeqRange::for_batch(u64::MAX - 1, &b).is_some());
}

#[test]
fn empty_batch_uses_no_sequence_numbers() {
    let m = Memtable::new();
    let empty = WriteBatch::new();
    let seqs =
        SeqRange::for_batch(u64::MAX, &empty).expect("an empty batch uses no sequence numbers, so it cannot overflow");
    m.apply(seqs);
    assert!(m.is_empty());
}
