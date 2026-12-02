//! Points as the columns they go to: the timestamps and the values of a
//! column, as typed vectors, in the order they were written. That is what a
//! write is turned into, what the write buffer holds, and what a record of
//! the write-ahead log is made of; no point has a value of its own that is
//! boxed or tagged.
//!
//! The record of the log: `version u8 | body...`, a body being `columns
//! uvarint | column...` and a column `id uvarint | type u8 | n uvarint | n
//! timestamps (zigzag varints of the differences of the differences) | n
//! values`, a float as its 8 bytes, a signed integer zigzag and an unsigned
//! one as a varint, a boolean as a byte and a string with its length. A
//! write that is parsed in pieces on several threads has a body for each
//! piece, which are put one after the other without being merged.

use crate::chunk::{unzigzag, zigzag, Column};
use crate::error::{Error, Result};
use crate::hash::ColumnMap;
use crate::lineproto::{FieldType, FieldValue};
use flashkv::codec::Decoder;
use flashkv::varint::{put_len_prefixed, put_uvarint64};
use std::collections::hash_map::Entry;

const VERSION: u8 = 1;

/// The points of one column, in the order they were written (not sorted,
/// and a timestamp can be there more than once: the last one wins).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ColumnPoints {
    pub ts: Vec<i64>,
    pub values: Column,
}

impl ColumnPoints {
    pub fn new(ty: FieldType) -> ColumnPoints {
        ColumnPoints {
            ts: Vec::new(),
            values: Column::new(ty),
        }
    }

    /// An empty column with room for `n` points.
    pub fn with_capacity(ty: FieldType, n: usize) -> ColumnPoints {
        let mut points = ColumnPoints::new(ty);
        points.reserve(n);
        points
    }

    /// Makes room for `n` more points.
    pub fn reserve(&mut self, n: usize) {
        self.ts.reserve(n);
        self.values.reserve(n);
    }

    pub fn len(&self) -> usize {
        self.ts.len()
    }

    /// Adds a point; the value must have the type of the column.
    pub fn push(&mut self, ts: i64, value: FieldValue) -> Result<()> {
        self.values.push(value)?;
        self.ts.push(ts);
        Ok(())
    }

    /// Adds the points of `later`, which are newer, of the same type.
    pub fn append(&mut self, later: ColumnPoints) -> Result<()> {
        self.values.append(later.values)?;
        self.ts.extend(later.ts);
        Ok(())
    }
}

/// The points of a write, by column.
pub(crate) type Batch = ColumnMap<ColumnPoints>;

/// The number of points in `batch`, saturating: callers compare it with a
/// limit far below `usize::MAX`, so a saturated count still exceeds the limit.
pub(crate) fn points_in(batch: &Batch) -> usize {
    batch
        .values()
        .fold(0usize, |count, points| count.saturating_add(points.len()))
}

/// The part of a record that is the columns of `batch`.
pub(crate) fn encode_body(batch: &Batch) -> Vec<u8> {
    let mut out = Vec::new();
    let mut columns: Vec<_> = batch.iter().collect();
    columns.sort_unstable_by_key(|c| c.0);
    put_uvarint64(&mut out, columns.len() as u64);
    for (&id, points) in columns {
        put_uvarint64(&mut out, id);
        out.push(points.values.field_type() as u8);
        put_uvarint64(&mut out, points.len() as u64);
        // The timestamps as the differences of the differences, which are
        // zero for a column that is written at a regular pace.
        let (mut previous, mut step) = (0i64, 0i64);
        for &t in &points.ts {
            let delta = t.wrapping_sub(previous);
            put_uvarint64(&mut out, zigzag(delta.wrapping_sub(step)));
            (previous, step) = (t, delta);
        }
        match &points.values {
            Column::Float(v) => v.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes())),
            Column::Int(v) => v.iter().for_each(|&x| put_uvarint64(&mut out, zigzag(x))),
            Column::UInt(v) => v.iter().for_each(|&x| put_uvarint64(&mut out, x)),
            Column::Bool(v) => out.extend(v.iter().map(|&b| u8::from(b))),
            Column::Str(v) => v.iter().for_each(|s| put_len_prefixed(&mut out, s.as_bytes())),
        }
    }
    out
}

/// The record of the log made of the bodies of the batches of a write, in the
/// order they are to be applied.
pub(crate) fn record(bodies: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + bodies.iter().map(Vec::len).sum::<usize>());
    out.push(VERSION);
    bodies.iter().for_each(|b| out.extend_from_slice(b));
    out
}

/// The record of the log for `batch`.
pub(crate) fn encode(batch: &Batch) -> Vec<u8> {
    record(&[encode_body(batch)])
}

/// The batch that a record of the log holds (all its bodies, one after the
/// other). Bytes that are not a record are an error, never a panic, however
/// they came to be.
pub(crate) fn decode(record: &[u8]) -> Result<Batch> {
    let bad = || Error::Corrupt("record of the log".into());
    let mut d = Decoder::new(record);
    if d.u8() != VERSION {
        return Err(bad());
    }
    let mut batch = Batch::default();
    while !d.is_done() {
        let mut body = Batch::default();
        // Every column takes at least 3 bytes, and every point 2: a count that
        // is more than that is not one.
        let declared_columns = d.varint();
        let columns = declared_columns.min(d.remaining() as u64 / 3);
        if columns != declared_columns {
            return Err(bad());
        }
        for _ in 0..columns {
            let id = d.varint();
            let ty = FieldType::from_u8(d.u8()).ok_or_else(bad)?;
            let declared_points = d.varint();
            let point_count_u64 = declared_points.min(d.remaining() as u64 / 2);
            if point_count_u64 != declared_points {
                return Err(bad());
            }
            let point_count = point_count_u64 as usize;
            let mut ts = Vec::with_capacity(point_count);
            let (mut previous, mut step) = (0i64, 0i64);
            for _ in 0..point_count {
                step = step.wrapping_add(unzigzag(d.varint()));
                previous = previous.wrapping_add(step);
                ts.push(previous);
            }
            let values = match ty {
                FieldType::Float => Column::Float((0..point_count).map(|_| f64::from_bits(d.u64())).collect()),
                FieldType::Int => Column::Int((0..point_count).map(|_| unzigzag(d.varint())).collect()),
                FieldType::UInt => Column::UInt((0..point_count).map(|_| d.varint()).collect()),
                FieldType::Bool => Column::Bool((0..point_count).map(|_| d.u8() == 1).collect()),
                FieldType::Str => Column::Str(
                    (0..point_count)
                        .map(|_| String::from_utf8_lossy(d.lp()).into_owned())
                        .collect(),
                ),
            };
            if body.insert(id, ColumnPoints { ts, values }).is_some() {
                return Err(bad());
            }
        }
        for (id, points) in body {
            match batch.entry(id) {
                Entry::Vacant(free) => {
                    free.insert(points);
                }
                Entry::Occupied(mut held) => held
                    .get_mut()
                    .append(points)
                    .map_err(|source| Error::WalRecord(Box::new(crate::error::WalRecordError(source))))?,
            }
        }
    }
    d.finish("record of the log")?;
    Ok(batch)
}
