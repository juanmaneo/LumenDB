#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // Integration tests assert with unwrap/expect.

use lumen_flashkv::bloom::{build, hash, may_contain};

#[test]
fn every_inserted_key_may_be_contained() {
    let hashes: Vec<u64> = (0..10_000u32).map(|i| hash(format!("key{i}").as_bytes())).collect();
    let filter = build(&hashes, 10);

    assert!(
        hashes.iter().all(|&h| may_contain(&filter, h)),
        "a bloom filter must never report an inserted key as absent"
    );
}

#[test]
fn absent_keys_are_mostly_rejected() {
    let hashes: Vec<u64> = (0..10_000u32).map(|i| hash(format!("key{i}").as_bytes())).collect();
    let filter = build(&hashes, 10);

    let false_positives = (0..10_000u32)
        .filter(|i| may_contain(&filter, hash(format!("other{i}").as_bytes())))
        .count();

    assert!(
        false_positives < 300,
        "at 10 bits per key about 1% of absent keys should pass, got {false_positives} of 10000"
    );
}

#[test]
fn empty_key_set_builds_a_minimal_filter_that_rejects_everything() {
    let filter = build(&[], 10);

    assert_eq!(
        filter.len(),
        9,
        "an empty filter should be 8 bitmap bytes plus the probe count"
    );
    assert!(
        !may_contain(&filter, hash(b"x")),
        "an empty filter should reject every key"
    );
}

#[test]
fn malformed_filters_answer_maybe_present() {
    assert!(
        may_contain(&[], 1),
        "an empty filter is malformed and should answer true"
    );
    assert!(may_contain(&[3], 1), "a filter without bitmap bytes should answer true");
    assert!(may_contain(&[0xff, 0], 1), "a zero probe count should answer true");
    assert!(may_contain(&[0xff, 31], 1), "a probe count above 30 should answer true");
}

#[test]
fn build_records_probe_count_in_last_byte() {
    let filter = build(&[1], 1);

    assert_eq!(
        filter[8], 1,
        "one bit per key should give one probe, stored after the bitmap"
    );
}

#[test]
fn hash_separates_distinct_keys() {
    assert_ne!(hash(b"a"), hash(b"b"), "distinct keys should hash differently");
}
