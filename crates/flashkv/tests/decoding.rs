#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test failures are assertions.

use lumen_flashkv::batch::{SeqRange, WriteBatch};
use lumen_flashkv::memtable::Memtable;
use lumen_flashkv::varint::{decode_uvarint64, get_len_prefixed, put_len_prefixed};

#[test]
fn varint_rejects_high_bits_in_tenth_byte() {
    let mut encoded = vec![0x80; 9];
    encoded.push(0x02);
    assert!(decode_uvarint64(&encoded).is_err());
}

#[test]
fn length_prefix_rejects_unrepresentable_extent() {
    let mut encoded = Vec::new();
    put_len_prefixed(&mut encoded, b"key");
    let (decoded, consumed) = get_len_prefixed(&encoded).unwrap();
    assert_eq!(decoded, b"key");
    assert_eq!(consumed, encoded.len());

    assert!(get_len_prefixed(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]).is_err());
}

#[test]
fn empty_batch_does_not_change_memtable_state() {
    let batch = WriteBatch::new();
    let memtable = Memtable::new();
    let seqs = SeqRange::for_batch(u64::MAX, &batch).unwrap();

    memtable.apply(seqs);

    assert!(memtable.is_empty(), "an empty batch should add no entries");
    assert_eq!(memtable.approximate_size(), 0, "an empty batch has no size");
}

#[test]
fn valid_batch_operations_are_reported() {
    let mut batch = WriteBatch::new();
    batch.put(b"key", b"value");
    assert_eq!(batch.ops().count(), 1);
}
