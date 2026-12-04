use lumen_tsvdb::partition::{decode_bucket, encode_bucket, Partitioner, HOUR_NS};

#[test]
fn public_partitioner_handles_buckets_and_bounds() {
    let partitioner = Partitioner::default();
    assert_eq!(
        partitioner.duration(),
        HOUR_NS,
        "the default partition duration should be one hour"
    );
    assert_eq!(partitioner.bucket(0), 0, "zero belongs to bucket zero");
    assert_eq!(
        partitioner.bucket(HOUR_NS - 1),
        0,
        "the final instant before an hour boundary stays in that hour"
    );
    assert_eq!(
        partitioner.bucket(HOUR_NS),
        1,
        "an exact hour boundary starts the next bucket"
    );
    assert_eq!(
        partitioner.bucket(-1),
        -1,
        "negative timestamps should use Euclidean bucket division"
    );
    assert_eq!(
        partitioner.start(2),
        2 * HOUR_NS,
        "bucket starts should be computed from the duration"
    );
    assert_eq!(
        partitioner.start(i64::MAX),
        i64::MAX,
        "overflowing starts should saturate at i64::MAX"
    );
    assert_eq!(
        partitioner.buckets(0, HOUR_NS),
        0..=0,
        "a half-open range ending at the boundary has one bucket"
    );
    assert_eq!(
        partitioner.buckets(-1, HOUR_NS + 1),
        -1..=1,
        "ranges should include every overlapped bucket"
    );
    assert_eq!(
        partitioner.buckets(i64::MIN, i64::MAX),
        partitioner.bucket(i64::MIN)..=partitioner.bucket(i64::MAX - 1),
        "extreme ranges should remain bounded"
    );
    assert_eq!(
        Partitioner::new(0).duration(),
        1,
        "zero duration should normalize to one"
    );
}

#[test]
fn public_partitioner_groups_sorted_timestamps_by_bucket() {
    let partitioner = Partitioner::new(10);
    assert_eq!(partitioner.runs(&[]), vec![], "empty timestamps should produce no runs");
    assert_eq!(
        partitioner.runs(&[3]),
        vec![(0, 0..1)],
        "one timestamp should produce one run"
    );
    assert_eq!(
        partitioner.runs(&[-7, -1, 3, 9, 11, 12, 35]),
        vec![(-1, 0..2), (0, 2..4), (1, 4..6), (3, 6..7)],
        "sorted timestamps should group into contiguous bucket runs"
    );
}

#[test]
fn public_bucket_encoding_preserves_order() {
    let values = [i64::MIN, -5, -1, 0, 1, 7, i64::MAX];
    for pair in values.windows(2) {
        assert!(
            encode_bucket(pair[0]) < encode_bucket(pair[1]),
            "bucket encoding should preserve signed order"
        );
    }
    for value in values {
        assert_eq!(
            decode_bucket(encode_bucket(value)),
            value,
            "bucket encoding should roundtrip"
        );
    }
}
