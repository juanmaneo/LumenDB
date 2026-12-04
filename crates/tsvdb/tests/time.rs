use lumen_tsvdb::time::{now_ns, parse_duration, parse_time};

const SECOND: i64 = 1_000_000_000;

#[test]
fn public_duration_parser_accepts_supported_units_and_rejects_invalid_values() {
    for (text, nanoseconds) in [
        ("0", 0),
        ("7", 7),
        ("7ns", 7),
        ("3us", 3_000),
        ("5ms", 5_000_000),
        ("10s", 10 * SECOND),
        ("2m", 120 * SECOND),
        ("1h", 3_600 * SECOND),
        ("1d", 86_400 * SECOND),
        ("2w", 14 * 86_400 * SECOND),
    ] {
        assert_eq!(parse_duration(text), Some(nanoseconds), "duration {text} should parse");
    }
    for text in [
        "",
        "s",
        "h",
        "1x",
        "1 h",
        "-5s",
        "+5s",
        "1.5s",
        "1M",
        "1y",
        "1hh",
        "99999999999999999999",
        "9223372036854775807w",
    ] {
        assert_eq!(parse_duration(text), None, "invalid duration {text} should be rejected");
    }
}

#[test]
fn public_instant_parser_accepts_supported_formats() {
    let now = 1_700_000_000 * SECOND;
    for (text, expected) in [
        ("0", 0),
        ("-5", -5),
        ("1700000000000000000", now),
        ("now", now),
        ("now-1h", now - 3_600 * SECOND),
        ("now+30s", now + 30 * SECOND),
        ("1970-01-01", 0),
        ("1970-01-01T00:00:01Z", SECOND),
        ("2023-11-14T22:13:20Z", now),
        ("2023-11-14 22:13:20", now),
        ("2023-11-14T22:13:20z", now),
        ("2023-11-14T22:13:20.5Z", now + SECOND / 2),
        ("2023-11-14T22:13:20.000000001", now + 1),
        ("2023-11-15T00:13:20+02:00", now),
        ("2023-11-14T20:43:20-01:30", now),
        ("1969-12-31T23:59:59Z", -SECOND),
        ("2024-02-29", 1_709_164_800 * SECOND),
        ("2000-02-29", 951_782_400 * SECOND),
        ("2262-04-11T23:47:16.854775807Z", i64::MAX),
    ] {
        assert_eq!(parse_time(text, now), Some(expected), "instant {text} should parse");
    }
}

#[test]
fn public_instant_parser_rejects_invalid_values_and_overflow() {
    let now = 0;
    for text in [
        "",
        "soon",
        "now-",
        "now+",
        "now*1h",
        "now-x",
        "now1h",
        "now-é",
        "nowé",
        "9223372036854775808",
        "2023-13-01",
        "2023-00-01",
        "2023-04-31",
        "2023-02-29",
        "1900-02-29",
        "2023-01-00",
        "2023-1-01",
        "2023/01/01",
        "2023-01-01x",
        "2023-01-01T24:00:00Z",
        "2023-01-01T00:60:00Z",
        "2023-01-01T00:00:60Z",
        "2023-01-01T00:00:00.Z",
        "2023-01-01T00:00:00.1234567890Z",
        "2023-01-01T00:00:00+24:00",
        "2023-01-01T00:00:00+00:60",
        "2023-01-01T00:00:00+0000",
        "2023-01-01T00:00:00+00:00x",
        "2023-01-01T00:00:00*00:00",
        "2023-01-01T00:00:00Zx",
        "+2023-01-01",
        "٢٠٢٣-01-01",
        "2262-04-11T23:47:16.854775808Z",
        "9999-12-31",
        "0000-01-01",
    ] {
        assert_eq!(parse_time(text, now), None, "invalid instant {text} should be rejected");
    }
    assert_eq!(
        parse_time("now-1h", i64::MIN),
        None,
        "subtracting past i64::MIN should fail"
    );
    assert_eq!(parse_time("now+1h", i64::MAX), None, "adding past i64::MAX should fail");

    let full = "2023-11-14T22:13:20.123456789+02:00";
    let valid: Vec<usize> = (0..full.len())
        .filter(|&length| parse_time(&full[..length], now).is_some())
        .collect();
    let expected: Vec<usize> = [1, 2, 3, 4, 10, 19].into_iter().chain(21..=29).collect();
    assert_eq!(valid, expected, "only valid prefixes should parse as complete instants");
}

#[test]
fn public_wall_clock_is_after_2023() {
    assert!(now_ns() > 1_700_000_000 * SECOND, "the wall clock should be after 2023");
}
