#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // Integration tests assert with unwrap/expect.

use lumen_flashkv::varint::{
    MAX_VARINT64_LEN, decode_uvarint64, get_len_prefixed, get_uvarint64, put_len_prefixed, put_uvarint32, put_uvarint64,
};

#[test]
fn varint_round_trips_boundary_values() {
    for v in [0u64, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
        let mut buf = Vec::new();
        put_uvarint64(&mut buf, v);

        assert!(
            buf.len() <= MAX_VARINT64_LEN,
            "varint for {v} should fit in {MAX_VARINT64_LEN} bytes"
        );
        assert_eq!(
            decode_uvarint64(&buf).unwrap(),
            (v, buf.len()),
            "decoding should return {v} and consume every encoded byte"
        );
        assert_eq!(get_uvarint64(&buf).unwrap(), v, "get should return {v}");
    }
}

#[test]
fn varint_uses_leb128_layout() {
    let mut buf = Vec::new();
    put_uvarint64(&mut buf, 300);

    assert_eq!(buf, [0xac, 0x02], "300 should encode as little-endian base-128 groups");
}

#[test]
fn decode_rejects_empty_input() {
    assert!(decode_uvarint64(&[]).is_err(), "an empty buffer should not decode");
}

#[test]
fn decode_rejects_truncated_varint() {
    assert!(
        decode_uvarint64(&[0x80]).is_err(),
        "a continuation byte without a successor should not decode"
    );
}

#[test]
fn decode_rejects_overlong_varint() {
    let mut buf = vec![0xffu8; 11];
    buf[10] = 0x01;

    assert!(decode_uvarint64(&buf).is_err(), "an 11-byte varint should not decode");
}

#[test]
fn get_uvarint64_rejects_trailing_bytes() {
    let mut buf = Vec::new();
    put_uvarint64(&mut buf, 1);
    buf.push(0);

    assert!(
        get_uvarint64(&buf).is_err(),
        "bytes after the varint should be rejected"
    );
}

#[test]
fn get_uvarint64_rejects_truncated_input() {
    assert!(get_uvarint64(&[0x80]).is_err(), "a truncated varint should be rejected");
}

#[test]
fn put_uvarint32_encodes_a_u32_value() {
    let mut buf = Vec::new();
    put_uvarint32(&mut buf, 70000);

    assert_eq!(
        decode_uvarint64(&buf).unwrap().0,
        70000,
        "a u32 varint should decode back to its value"
    );
}

#[test]
fn len_prefixed_round_trips_consecutive_strings() {
    let mut buf = Vec::new();
    put_len_prefixed(&mut buf, b"hello");
    put_len_prefixed(&mut buf, b"");
    put_len_prefixed(&mut buf, &[7u8; 1000]);

    let (first, first_len) = get_len_prefixed(&buf).unwrap();
    assert_eq!(first, b"hello", "the first string should decode");
    let (second, second_len) = get_len_prefixed(&buf[first_len..]).unwrap();
    assert!(second.is_empty(), "the empty string should decode as empty");
    let (third, third_len) = get_len_prefixed(&buf[first_len + second_len..]).unwrap();
    assert_eq!(third.len(), 1000, "the 1000-byte string should decode in full");
    assert_eq!(
        first_len + second_len + third_len,
        buf.len(),
        "the three strings should consume the whole buffer"
    );
}

#[test]
fn len_prefixed_rejects_length_past_end_of_input() {
    let mut buf = Vec::new();
    put_uvarint32(&mut buf, 100);
    buf.extend_from_slice(b"short");

    assert!(
        get_len_prefixed(&buf).is_err(),
        "a declared length longer than the input should be rejected"
    );
}

#[test]
fn len_prefixed_rejects_truncated_length() {
    assert!(
        get_len_prefixed(&[0x80]).is_err(),
        "a truncated length should be rejected"
    );
}
