//! The plain kind of line protocol, straight into columns.
//!
//! Most of what is written is lines of series that have been seen, with the
//! same fields, in the same order, as every line before: `cpu,host=a usage=1.5,
//! idle=3i 1700000000000000000`. For those there is no need to make a point
//! of a line, with a `String` for the measurement, a tree for the tags and
//! another for the fields. The text of a series (`cpu,host=a`) is looked up
//! as it is, and says which columns the fields of the line go to, so the
//! values are parsed straight into the vectors of those columns.
//!
//! Only lines without a backslash or a quote are plain. A line of a series
//! that is not known, a field that is not where the last line had it, a value
//! that is not of the type of its column, a string: the whole payload is then
//! left to [`crate::lineproto`], which does everything and says what is wrong
//! with it. What this makes is what that makes (and the tests say so).

use crate::batch::{Batch, ColumnPoints};
use crate::chunk::Column;
use crate::lineproto::FieldType;
use std::collections::HashMap;
use std::str::FromStr;

/// The most series that are remembered.
pub(crate) const MAX_SERIES: usize = 1 << 20;

/// The fields of the lines of a series, in order, and where they go.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum FastType {
    Float,
    Int,
    UInt,
    Bool,
}

impl FastType {
    pub(crate) fn from_field_type(field_type: FieldType) -> Option<Self> {
        match field_type {
            FieldType::Float => Some(Self::Float),
            FieldType::Int => Some(Self::Int),
            FieldType::UInt => Some(Self::UInt),
            FieldType::Bool => Some(Self::Bool),
            FieldType::Str => None,
        }
    }

    fn column_points(self, capacity: usize) -> FastColumnPoints {
        FastColumnPoints {
            ts: Vec::with_capacity(capacity),
            values: match self {
                Self::Float => FastValues::Float(Vec::with_capacity(capacity)),
                Self::Int => FastValues::Int(Vec::with_capacity(capacity)),
                Self::UInt => FastValues::UInt(Vec::with_capacity(capacity)),
                Self::Bool => FastValues::Bool(Vec::with_capacity(capacity)),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Fields(pub Vec<(Box<str>, u64, FastType)>);

/// The series that plain lines can be made of, by the text of the line up to
/// the first space: measurement and tags, as written.
pub(crate) type Cache = HashMap<Box<str>, Fields>;

enum FastValues {
    Float(Vec<f64>),
    Int(Vec<i64>),
    UInt(Vec<u64>),
    Bool(Vec<bool>),
}

pub(crate) struct FastColumnPoints {
    ts: Vec<i64>,
    values: FastValues,
}

impl FastColumnPoints {
    fn into_column_points(self) -> ColumnPoints {
        let values = match self.values {
            FastValues::Float(values) => Column::Float(values),
            FastValues::Int(values) => Column::Int(values),
            FastValues::UInt(values) => Column::UInt(values),
            FastValues::Bool(values) => Column::Bool(values),
        };
        ColumnPoints { ts: self.ts, values }
    }
}

/// What a line is made of, if it is plain: the text of the series, the text
/// of the fields, and the timestamp, if there is one. `None` for what is not
/// a plain line (which includes a line that should be left out, and a
/// payload with one: this is about lines to write).
fn split(line: &str) -> Option<(&str, &str, Option<&str>)> {
    let line_bytes = line.as_bytes();
    let special = |b: &u8| matches!(b, b' ' | b'\\' | b'"' | b'\r');
    let first = line_bytes.iter().position(special).filter(|&i| line_bytes[i] == b' ')?;
    let field_text = &line[first + 1..];
    let field_bytes = field_text.as_bytes();
    match field_bytes.iter().position(special) {
        None => Some((&line[..first], field_text, None)),
        Some(i) if field_bytes[i] == b' ' => {
            let time = &field_text[i + 1..];
            let plain = time.bytes().all(|b| b.is_ascii_digit() | (b == b'-'));
            plain.then_some((&line[..first], &field_text[..i], Some(time)))
        }
        Some(_) => None,
    }
}

/// The float that starts `bytes`, if it is of the plain form (an optional
/// minus, digits, a dot and digits, at most 15 of them altogether), and how
/// many bytes it is. A number that has at most 15 digits is exact as a
/// double, and so is the power of ten that it is divided by (up to 10^22):
/// the quotient is the double that is nearest to the number, which is what
/// parsing makes.
fn float_prefix(bytes: &[u8]) -> Option<(f64, usize)> {
    const POWERS: [f64; 16] = [
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
    ];
    let negative = bytes.first() == Some(&b'-');
    let start = usize::from(negative);
    let (mut mantissa, mut digits, mut dot) = (0u64, 0usize, None::<usize>);
    let mut end = start;
    for &b in &bytes[start..] {
        match b {
            b'0'..=b'9' => mantissa = mantissa.wrapping_mul(10).wrapping_add(u64::from(b - b'0')),
            b'.' if dot.is_none() => dot = Some(end),
            _ => break,
        }
        end += 1;
        digits += usize::from(b != b'.');
    }
    // Digits on both sides of a dot, or no dot, and not too many.
    let after_dot = dot.map_or(0, |at| end - at - 1);
    let whole = (digits > after_dot) | (dot.is_none() & (digits > 0));
    if !whole | (digits > 15) | (dot.is_some() & (after_dot == 0)) {
        return None;
    }
    let value = mantissa as f64 / POWERS[after_dot];
    Some((if negative { -value } else { value }, end))
}

/// Falls back to the standard parser for non-plain floats; rejects non-finite values.
fn parse_float(text: &str) -> Option<f64> {
    match text.parse::<f64>() {
        Ok(value) if value.is_finite() => Some(value),
        Ok(_) | Err(_) => None,
    }
}

/// An integer of at most 18 digits (so that it fits), with a minus if the
/// type has it, at the start of `bytes`: its value, and how many bytes it is.
fn int_prefix(bytes: &[u8], signed: bool) -> Option<(i64, usize)> {
    let negative = signed & (bytes.first() == Some(&b'-'));
    let start = usize::from(negative);
    let digits = bytes[start..].iter().take_while(|b| b.is_ascii_digit()).count();
    if !(1..=18).contains(&digits) {
        return None;
    }
    let end = start + digits;
    let value = bytes[start..end]
        .iter()
        .fold(0i64, |v, &b| v * 10 + i64::from(b - b'0'));
    Some((if negative { -value } else { value }, end))
}

/// Whether `bytes` goes on with the end of a value, or of the line.
fn ends_value(bytes: &[u8], at: usize) -> bool {
    matches!(bytes.get(at), None | Some(b',' | b' '))
}

/// The length of the value that starts `bytes`.
fn value_len(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .position(|b| matches!(b, b',' | b' '))
        .unwrap_or(bytes.len())
}

fn parse_bool(text: &str) -> Option<bool> {
    match text {
        "t" | "T" | "true" | "True" | "TRUE" => Some(true),
        "f" | "F" | "false" | "False" | "FALSE" => Some(false),
        _ => None,
    }
}

/// The integer that starts `text` and ends with `suffix`, as `T` (which
/// `i64` turns into without loss), and the length of both: the quick form
/// when there are at most 18 digits, else what `str::parse` makes.
fn suffixed<T: FromStr + From<i64>>(text: &str, suffix: u8, signed: bool) -> Option<(T, usize)> {
    let bytes = text.as_bytes();
    let (value, used) = match int_prefix(bytes, signed) {
        Some((v, used)) => (T::from(v), used),
        None => {
            let digits = value_len(bytes).checked_sub(1)?;
            let value = match text.get(..digits)?.parse() {
                Ok(value) => value,
                Err(_) => return None,
            };
            (value, digits)
        }
    };
    (bytes.get(used) == Some(&suffix) && ends_value(bytes, used + 1)).then_some((value, used + 1))
}

/// The unsigned integer that starts `text` and ends with `u`, and the length
/// of both.
fn unsigned(text: &str) -> Option<(u64, usize)> {
    let bytes = text.as_bytes();
    let (value, used) = match int_prefix(bytes, false) {
        Some((v, used)) => (v as u64, used),
        None => {
            let digits = value_len(bytes).checked_sub(1)?;
            let value = match text.get(..digits)?.parse() {
                Ok(value) => value,
                Err(_) => return None,
            };
            (value, digits)
        }
    };
    (bytes.get(used) == Some(&b'u') && ends_value(bytes, used + 1)).then_some((value, used + 1))
}

/// Adds the value that starts `bytes` to `column` as a point at `ts`, if it
/// is of the type of the column and a plain one; returns the length of the
/// value. What is not made with the quick forms is left to `str::parse`, which
/// does what the line protocol parser does.
fn push(column: &mut FastColumnPoints, ts: i64, text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let len = match &mut column.values {
        FastValues::Float(v) => {
            let (value, len) = match float_prefix(bytes).filter(|&(_, used)| ends_value(bytes, used)) {
                Some(found) => found,
                None => {
                    let len = value_len(bytes);
                    (parse_float(&text[..len])?, len)
                }
            };
            v.push(value);
            len
        }
        FastValues::Int(v) => {
            let (value, len) = suffixed::<i64>(text, b'i', true)?;
            v.push(value);
            len
        }
        FastValues::UInt(v) => {
            let (value, len) = unsigned(text)?;
            v.push(value);
            len
        }
        FastValues::Bool(v) => {
            let len = value_len(bytes);
            v.push(parse_bool(&text[..len])?);
            len
        }
    };
    column.ts.push(ts);
    Some(len)
}

/// The points of the plain lines of `text`, by column, and how many lines
/// there are: if all the lines are plain, of series that are in `cache`, with
/// the fields in the order that it says, and values of the types it says. A
/// line that has no timestamp gets `now`. `None` if there is a line that is
/// not like that.
pub(crate) fn parse(text: &str, cache: &Cache, now: i64) -> Option<(HashMap<u64, FastColumnPoints>, usize)> {
    let mut batch = HashMap::new();
    let mut lines = 0;
    // A column gets about as many points as there are lines for a series.
    let per_series = text.bytes().filter(|&b| b == b'\n').count() / cache.len().max(1);
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        // The text of a series that is in the cache has no backslash, no
        // quote and no space in it; so there is nothing to look for in it.
        let (series, line_tail) = line.split_once(' ')?;
        let Fields(slots) = cache.get(series)?;
        let (fields, ts) = match line_tail.split_once(' ') {
            Some((fields, time)) if time.bytes().all(|b| b.is_ascii_digit() | (b == b'-')) => {
                let timestamp = match time.parse::<i64>() {
                    Ok(timestamp) => timestamp,
                    Err(_) => return None,
                };
                (fields, timestamp)
            }
            Some(_) => return None,
            None => (line_tail, now),
        };
        let mut remaining_fields = fields;
        for (i, (name, col, ty)) in slots.iter().enumerate() {
            remaining_fields = remaining_fields.strip_prefix(&**name)?.strip_prefix('=')?;
            let column = batch.entry(*col).or_insert_with(|| ty.column_points(per_series + 1));
            // (A value ends at a comma or a space, so the cut is at a character.)
            remaining_fields = &remaining_fields[push(column, ts, remaining_fields)?..];
            remaining_fields = match (remaining_fields.as_bytes().first(), i + 1 == slots.len()) {
                (Some(b','), false) => &remaining_fields[1..],
                (None, true) => remaining_fields,
                _ => return None,
            };
        }
        lines += 1;
    }
    Some((batch, lines))
}

pub(crate) fn into_batch(batch: HashMap<u64, FastColumnPoints>) -> Batch {
    batch
        .into_iter()
        .map(|(column, points)| (column, points.into_column_points()))
        .collect()
}

/// `text` in pieces of about `size` bytes that are made of whole lines.
pub(crate) fn segments(text: &str, size: usize) -> Vec<&str> {
    let mut pieces = Vec::new();
    let mut rest = text;
    while rest.len() > size {
        let Some(end) = rest.as_bytes()[size..].iter().position(|&b| b == b'\n') else {
            break;
        };
        let (piece, tail) = rest.split_at(size + end + 1);
        pieces.push(piece);
        rest = tail;
    }
    if !(rest.is_empty() & !pieces.is_empty()) {
        pieces.push(rest);
    }
    pieces
}

/// What `line`, if plain, says about its series: its text, and the names of
/// its fields in the order they are in.
pub(crate) fn plain_fields(line: &str) -> Option<(&str, Vec<&str>)> {
    let (series, fields, _) = split(line)?;
    let names = fields
        .split(',')
        .map(|f| f.split_once('=').map(|(name, _)| name))
        .collect::<Option<Vec<_>>>()?;
    Some((series, names))
}
