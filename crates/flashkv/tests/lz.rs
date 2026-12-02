#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // Integration tests assert with unwrap/expect.

use lumen_flashkv::lz::{compress, decompress};

fn roundtrip(data: &[u8]) -> usize {
    let compressed = compress(data);
    assert_eq!(
        decompress(&compressed).unwrap(),
        data,
        "decompressing should restore the input"
    );
    compressed.len()
}

fn noise() -> Vec<u8> {
    (0..5000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 11) as u8)
        .collect()
}

#[test]
fn empty_input_round_trips_in_at_most_two_bytes() {
    assert!(
        roundtrip(b"") <= 2,
        "an empty input should compress to at most two bytes"
    );
}

#[test]
fn short_input_round_trips() {
    roundtrip(b"abc");
}

#[test]
fn repeated_pattern_round_trips() {
    roundtrip(b"abcdabcdabcdabcdabcd");
}

#[test]
fn long_run_compresses_well() {
    let run = [b'a'; 10_000];

    assert!(
        roundtrip(&run) < 100,
        "a 10000-byte run should compress below 100 bytes"
    );
}

#[test]
fn incompressible_noise_round_trips() {
    roundtrip(&noise());
}

#[test]
fn repetitive_text_compresses_by_at_least_four_times() {
    let text = "key00001234 value-xxxxxxxx ".repeat(300);

    assert!(
        roundtrip(text.as_bytes()) < text.len() / 4,
        "repetitive text should compress to under a quarter of its size"
    );
}

#[test]
fn match_beyond_the_window_round_trips() {
    // The compressor's match window is 64 KiB; this repeat lies beyond it.
    const WINDOW: usize = 1 << 16;
    let filler = noise();
    let mut far = b"WXYZ".to_vec();
    far.extend(filler.iter().cycle().take(WINDOW + 10));
    far.extend_from_slice(b"WXYZ");

    roundtrip(&far);
}

#[test]
fn empty_stream_is_rejected() {
    assert!(decompress(&[]).is_err(), "an empty stream has no final sequence");
}

#[test]
fn literal_run_past_end_is_rejected() {
    assert!(
        decompress(&[5, b'a']).is_err(),
        "a literal run longer than the input should be rejected"
    );
}

#[test]
fn truncated_match_length_is_rejected() {
    assert!(
        decompress(&[1, b'a']).is_err(),
        "a missing match length should be rejected"
    );
}

#[test]
fn match_without_offset_is_rejected() {
    assert!(
        decompress(&[1, b'a', 4]).is_err(),
        "a match without an offset should be rejected"
    );
}

#[test]
fn zero_offset_is_rejected() {
    assert!(
        decompress(&[1, b'a', 4, 0]).is_err(),
        "a zero match offset should be rejected"
    );
}

#[test]
fn offset_beyond_output_is_rejected() {
    assert!(
        decompress(&[1, b'a', 4, 2]).is_err(),
        "a match offset past the output should be rejected"
    );
}

#[test]
fn trailing_bytes_after_final_sequence_are_rejected() {
    assert!(
        decompress(&[0, 0, 9]).is_err(),
        "bytes after the final sequence should be rejected"
    );
}

#[test]
fn overlapping_match_expands_the_last_byte() {
    assert_eq!(
        decompress(&[1, b'a', 4, 1, 0, 0]).unwrap(),
        b"aaaaa",
        "a match at offset 1 should repeat the preceding byte"
    );
}
