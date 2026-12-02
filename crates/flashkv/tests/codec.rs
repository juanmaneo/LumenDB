#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // Integration tests assert with unwrap/expect.

use lumen_flashkv::codec::Decoder;
use lumen_flashkv::varint::{put_len_prefixed, put_uvarint64};

#[test]
fn decodes_values_in_order() {
    let mut encoded = vec![7u8];
    encoded.extend_from_slice(&42u64.to_le_bytes());
    put_uvarint64(&mut encoded, 300);
    put_len_prefixed(&mut encoded, b"key");
    let mut d = Decoder::new(&encoded);

    assert_eq!(d.u8(), 7, "the leading byte should decode first");
    assert_eq!(d.u64(), 42, "the little-endian u64 should follow");
    assert_eq!(d.varint(), 300, "the varint should decode after the u64");
    assert_eq!(d.lp(), b"key", "the length-prefixed slice should decode last");
}

#[test]
fn consumed_input_is_done_without_error() {
    let mut encoded = vec![7u8];
    put_len_prefixed(&mut encoded, b"key");
    let mut d = Decoder::new(&encoded);
    d.u8();
    d.lp();

    assert!(d.is_done(), "fully consumed input should be done");
    assert_eq!(d.remaining(), 0, "no bytes should remain");
    d.finish("record").unwrap();
}

#[test]
fn reading_past_the_end_yields_neutral_values() {
    let mut d = Decoder::new(&[1, 2]);

    assert_eq!(d.u64(), 0, "a short u64 should decode as zero");
    assert!(d.is_done(), "a failed decoder should report done");
    assert_eq!(d.u8(), 0, "reads after a failure should yield zero");
    assert_eq!(d.varint(), 0, "varints after a failure should yield zero");
    assert!(
        d.lp().is_empty(),
        "length-prefixed reads after a failure should be empty"
    );
}

#[test]
fn finish_names_the_structure_after_a_failed_read() {
    let mut d = Decoder::new(&[1, 2]);
    d.u64();

    let error = d.finish("thing").unwrap_err();

    assert!(
        error.to_string().contains("thing"),
        "the error should name the structure being decoded, got: {error}"
    );
}

#[test]
fn malformed_varint_is_reported_by_finish() {
    let mut d = Decoder::new(&[0x80]);

    assert_eq!(d.varint(), 0, "a truncated varint should decode as zero");
    assert!(d.finish("v").is_err(), "a malformed varint should fail finish");
}

#[test]
fn length_past_the_end_is_reported_by_finish() {
    let mut d = Decoder::new(&[5, 1]);

    assert!(d.lp().is_empty(), "a length beyond the input should yield no bytes");
    assert!(d.finish("lp").is_err(), "a length beyond the input should fail finish");
}

#[test]
fn unconsumed_input_is_not_done() {
    let d = Decoder::new(&[1]);

    assert!(!d.is_done(), "input with unread bytes should not be done");
}
