use lumen_tsvdb::tags::{Series, SeriesIndex};
use std::collections::{BTreeMap, BTreeSet};

fn tags(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|&(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn filter(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

fn ids(index: &SeriesIndex, measurement: &str, filters: &[(String, String)]) -> Vec<u64> {
    index.lookup(measurement, filters).iter().map(|s| s.id).collect()
}

#[test]
fn public_series_index_supports_insert_and_lookup() {
    let mut index = SeriesIndex::new();
    assert!(index.is_empty(), "a new index should be empty");
    let (a, new_a) = index.insert("cpu", &tags(&[("host", "a"), ("dc", "eu")]));
    let (b, _) = index.insert("cpu", &tags(&[("host", "b"), ("dc", "eu")]));
    let (c, _) = index.insert("mem", &tags(&[("host", "a")]));
    let (a2, new_a2) = index.insert("cpu", &tags(&[("dc", "eu"), ("host", "a")]));
    assert!(new_a && !new_a2 && a == a2, "canonical tags should reuse a series id");
    assert_eq!(index.len(), 3, "the index should contain three unique series");
    assert_eq!(
        ids(&index, "cpu", &[]),
        vec![a, b],
        "measurement lookup should find its series"
    );
    assert_eq!(
        ids(&index, "cpu", &[filter("dc", "eu")]),
        vec![a, b],
        "a tag predicate should retain matching series"
    );
    assert_eq!(
        ids(&index, "cpu", &[filter("dc", "eu"), filter("host", "b")]),
        vec![b],
        "multiple predicates should intersect"
    );
    assert!(
        ids(&index, "cpu", &[filter("host", "zz")]).is_empty(),
        "unknown tag values should match nothing"
    );
    assert!(
        ids(&index, "disk", &[]).is_empty(),
        "unknown measurements should match nothing"
    );
    assert_eq!(
        ids(&index, "mem", &[filter("host", "a")]),
        vec![c],
        "the second measurement should be indexed"
    );
    assert_eq!(
        index.measurements(),
        vec!["cpu".to_string(), "mem".to_string()],
        "measurements should be sorted"
    );
    assert_eq!(
        index.tag_values("cpu", "host").into_iter().collect::<Vec<_>>(),
        vec!["a", "b"],
        "tag values should be distinct and sorted"
    );
    assert!(
        index.tag_values("cpu", "nope").is_empty(),
        "an unknown tag key should have no values"
    );
    assert_eq!(
        index.series(a).expect("the inserted series should be indexed").key(),
        "cpu,dc=eu,host=a",
        "series keys should be canonical"
    );
    assert_eq!(
        index.get("cpu,dc=eu,host=a"),
        Some(a),
        "canonical keys should resolve to ids"
    );
}

#[test]
fn public_series_encoding_roundtrips_and_rebuilds_index() {
    let series = Series::new(42, "net work".into(), tags(&[("k,1", "v=2"), ("z", "")]));
    assert_eq!(
        series.key(),
        "net\\ work,k\\,1=v\\=2,z=",
        "series keys should escape special characters"
    );
    let encoded = series.encode();
    let decoded = Series::decode(&encoded).expect("encoded series should decode");
    assert_eq!(decoded, series, "decoding should preserve the series");
    assert!(
        Series::decode(&encoded[..10]).is_err(),
        "truncated series should be rejected"
    );

    let mut index = SeriesIndex::new();
    index.restore(series);
    assert_eq!(
        index.insert("x", &BTreeMap::new()),
        (43, true),
        "restored ids should advance allocation"
    );
    assert_eq!(
        index.tag_values("net work", "k,1"),
        BTreeSet::from(["v=2".to_string()]),
        "restored tags should be searchable"
    );
}
