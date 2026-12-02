//! Durations and instants as a person writes them, for the command line:
//! `90s`, `1h`, `2024-05-01`, `2024-05-01T12:30:00.5+02:00`, `now-1h`.
//! They all end up as integer nanoseconds, UTC, since 1970-01-01. Months and
//! years are not units: their length varies, and a window of "one month" would
//! not be a fixed number of nanoseconds.

use std::time::{SystemTime, UNIX_EPOCH};

const SECOND: i64 = 1_000_000_000;

/// Units of a duration, longest suffix first (`ms` before `s`).
const UNITS: [(&str, i64); 8] = [
    ("ns", 1),
    ("us", 1_000),
    ("ms", 1_000_000),
    ("s", SECOND),
    ("m", 60 * SECOND),
    ("h", 3_600 * SECOND),
    ("d", 86_400 * SECOND),
    ("w", 7 * 86_400 * SECOND),
];

/// The wall clock, in ns since the epoch.
pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

/// `<digits><unit>` with the unit one of `ns us ms s m h d w`, or digits
/// alone for ns. `None` for anything else, a sign, and an overflow.
pub fn parse_duration(s: &str) -> Option<i64> {
    let (digits, unit) = UNITS
        .iter()
        .find_map(|&(name, ns)| s.strip_suffix(name).map(|d| (d, ns)))
        .unwrap_or((s, 1));
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = match digits.parse::<i64>() {
        Ok(value) => value,
        Err(_) => return None,
    };
    value.checked_mul(unit)
}

/// An instant: an integer (ns since the epoch, possibly negative), `now`,
/// `now-DURATION` or `now+DURATION` (relative to `now`), or an RFC 3339
/// date, `YYYY-MM-DD[Thh:mm:ss[.f]][Z|+hh:mm|-hh:mm]` (a space also
/// separates the date from the time; no offset means UTC).
pub fn parse_time(s: &str, now: i64) -> Option<i64> {
    match s.strip_prefix("now") {
        Some("") => Some(now),
        Some(rest) => {
            let duration = parse_duration(rest.get(1..)?)?;
            match rest.as_bytes()[0] {
                b'-' => now.checked_sub(duration),
                b'+' => now.checked_add(duration),
                _ => None,
            }
        }
        None => s.parse::<i64>().map_or_else(|_| parse_rfc3339(s), Some),
    }
}

/// Exactly `n` ASCII digits at the start of `s`, and what follows them.
fn digits(s: &str, n: usize) -> Option<(i64, &str)> {
    let head = s.get(..n)?;
    let value = head
        .bytes()
        .try_fold(0, |acc, b| b.is_ascii_digit().then(|| acc * 10 + i64::from(b - b'0')))?;
    Some((value, &s[n..]))
}

fn parse_rfc3339(s: &str) -> Option<i64> {
    let (year, after_year) = digits(s, 4)?;
    let (month, after_month) = digits(after_year.strip_prefix('-')?, 2)?;
    let (day, after_day) = digits(after_month.strip_prefix('-')?, 2)?;
    if !(1..=12).contains(&month) | (day < 1) | (day > days_in_month(year, month)) {
        return None;
    }
    let mut seconds = days_from_civil(year, month, day) * 86_400;
    let mut nanos = 0;
    let mut zone = after_day;
    if let Some(time_part) = after_day.strip_prefix(['T', ' ']) {
        let (hour, after_hour) = digits(time_part, 2)?;
        let (minute, after_minute) = digits(after_hour.strip_prefix(':')?, 2)?;
        let (second, after_second) = digits(after_minute.strip_prefix(':')?, 2)?;
        if (hour > 23) | (minute > 59) | (second > 59) {
            return None;
        }
        seconds += hour * 3_600 + minute * 60 + second;
        zone = after_second;
        if let Some(fraction_part) = after_second.strip_prefix('.') {
            let digit_count = fraction_part.bytes().take_while(u8::is_ascii_digit).count();
            if !(1..=9).contains(&digit_count) {
                return None;
            }
            let fraction = fraction_part
                .bytes()
                .take(digit_count)
                .fold(0, |acc, b| acc * 10 + i64::from(b - b'0'));
            nanos = fraction * 10_i64.pow(9 - digit_count as u32);
            zone = &fraction_part[digit_count..];
        }
    }
    seconds -= parse_zone(zone)?;
    i64::try_from(i128::from(seconds) * i128::from(SECOND) + i128::from(nanos))
        .iter()
        .copied()
        .next()
}

/// The offset of a zone from UTC, in seconds: `Z`, nothing, `+hh:mm`, `-hh:mm`.
fn parse_zone(z: &str) -> Option<i64> {
    if matches!(z, "" | "Z" | "z") {
        return Some(0);
    }
    let sign = match z.as_bytes()[0] {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let (hour, tail) = digits(&z[1..], 2)?;
    let (minute, remainder) = digits(tail.strip_prefix(':')?, 2)?;
    if (hour > 23) | (minute > 59) | !remainder.is_empty() {
        return None;
    }
    Some(sign * (hour * 3_600 + minute * 60))
}

fn days_in_month(year: i64, month: i64) -> i64 {
    let leap = (year % 4 == 0) & ((year % 100 != 0) | (year % 400 == 0));
    match month {
        2 => 28 + i64::from(leap),
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days from 1970-01-01 to a valid date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let year_of_era = y - era * 400;
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}
