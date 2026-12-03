//! Immutable columnar chunk: the timestamps and values of one column (series
//! × field) inside one partition, compressed in the spirit of Gorilla
//! (Pelkonen et al., VLDB 2015) without any external codec:
//!
//! - timestamps: first value, then zigzag varint *delta-of-deltas* (regular
//!   sampling costs one byte per point);
//! - floats: XOR with the previous value, storing only the meaningful bits
//!   with a reusable leading/trailing-zero window (bit-packed);
//! - integers / unsigned: zigzag varint deltas;
//! - booleans: one bit each; strings: length-prefixed.
//!
//! Layout: `type u8 | n varint | t0 zigzag | n dod varints | values`.
//! Decoding is bounds-checked: corrupt input yields an error, never a panic.

use crate::agg::Slice;
use crate::error::{Error, Result};
use crate::lineproto::{FieldType, FieldValue};
use flashkv::codec::Decoder;
use flashkv::varint::{put_len_prefixed, put_uvarint64};

#[derive(Clone, Debug, PartialEq)]
pub enum Column {
    Float(Vec<f64>),
    Int(Vec<i64>),
    UInt(Vec<u64>),
    Bool(Vec<bool>),
    Str(Vec<String>),
}

impl Column {
    pub fn new(ty: FieldType) -> Column {
        match ty {
            FieldType::Float => Column::Float(Vec::new()),
            FieldType::Int => Column::Int(Vec::new()),
            FieldType::UInt => Column::UInt(Vec::new()),
            FieldType::Bool => Column::Bool(Vec::new()),
            FieldType::Str => Column::Str(Vec::new()),
        }
    }

    pub fn field_type(&self) -> FieldType {
        self.view().field_type()
    }

    /// The values, borrowed.
    pub(crate) fn view(&self) -> ColumnRef<'_> {
        match self {
            Column::Float(v) => ColumnRef::Float(v),
            Column::Int(v) => ColumnRef::Int(v),
            Column::UInt(v) => ColumnRef::UInt(v),
            Column::Bool(v) => ColumnRef::Bool(v),
            Column::Str(v) => ColumnRef::Str(v),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Column::Float(v) => v.len(),
            Column::Int(v) => v.len(),
            Column::UInt(v) => v.len(),
            Column::Bool(v) => v.len(),
            Column::Str(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Appends `v`, which must have the column's type.
    pub fn push(&mut self, v: FieldValue) -> Result<()> {
        match (self, v) {
            (Column::Float(c), FieldValue::Float(x)) => c.push(x),
            (Column::Int(c), FieldValue::Int(x)) => c.push(x),
            (Column::UInt(c), FieldValue::UInt(x)) => c.push(x),
            (Column::Bool(c), FieldValue::Bool(x)) => c.push(x),
            (Column::Str(c), FieldValue::Str(x)) => c.push(x),
            (column, wrong_value) => {
                return Err(Error::Schema(format!(
                    "{:?} value in a {:?} column",
                    wrong_value.field_type(),
                    column.field_type()
                )))
            }
        }
        Ok(())
    }

    /// Appends the values of `later`, which must have the column's type.
    pub fn append(&mut self, later: Column) -> Result<()> {
        match (self, later) {
            (Column::Float(c), Column::Float(x)) => c.extend(x),
            (Column::Int(c), Column::Int(x)) => c.extend(x),
            (Column::UInt(c), Column::UInt(x)) => c.extend(x),
            (Column::Bool(c), Column::Bool(x)) => c.extend(x),
            (Column::Str(c), Column::Str(x)) => c.extend(x),
            (c, x) => {
                return Err(Error::Schema(format!(
                    "{:?} values in a {:?} column",
                    x.field_type(),
                    c.field_type()
                )))
            }
        }
        Ok(())
    }

    /// The values `from..to`.
    pub fn range(&self, from: usize, to: usize) -> Column {
        self.view().range(from, to).to_column()
    }

    /// The values at `indexes`, in that order.
    pub fn gather(&self, indexes: &[usize]) -> Column {
        match self {
            Column::Float(v) => Column::Float(indexes.iter().map(|&i| v[i]).collect()),
            Column::Int(v) => Column::Int(indexes.iter().map(|&i| v[i]).collect()),
            Column::UInt(v) => Column::UInt(indexes.iter().map(|&i| v[i]).collect()),
            Column::Bool(v) => Column::Bool(indexes.iter().map(|&i| v[i]).collect()),
            Column::Str(v) => Column::Str(indexes.iter().map(|&i| v[i].clone()).collect()),
        }
    }

    /// Value at `i` (panics if out of bounds, like slice indexing).
    pub fn get(&self, i: usize) -> FieldValue {
        match self {
            Column::Float(v) => FieldValue::Float(v[i]),
            Column::Int(v) => FieldValue::Int(v[i]),
            Column::UInt(v) => FieldValue::UInt(v[i]),
            Column::Bool(v) => FieldValue::Bool(v[i]),
            Column::Str(v) => FieldValue::Str(v[i].clone()),
        }
    }
}

/// Borrowed values of a column, which a flush encodes without copying them.
#[derive(Clone, Copy)]
pub(crate) enum ColumnRef<'a> {
    Float(&'a [f64]),
    Int(&'a [i64]),
    UInt(&'a [u64]),
    Bool(&'a [bool]),
    Str(&'a [String]),
}

impl ColumnRef<'_> {
    pub(crate) fn field_type(self) -> FieldType {
        match self {
            ColumnRef::Float(_) => FieldType::Float,
            ColumnRef::Int(_) => FieldType::Int,
            ColumnRef::UInt(_) => FieldType::UInt,
            ColumnRef::Bool(_) => FieldType::Bool,
            ColumnRef::Str(_) => FieldType::Str,
        }
    }

    /// The values `from..to`, borrowed.
    pub(crate) fn range(self, from: usize, to: usize) -> Self {
        match self {
            ColumnRef::Float(v) => ColumnRef::Float(&v[from..to]),
            ColumnRef::Int(v) => ColumnRef::Int(&v[from..to]),
            ColumnRef::UInt(v) => ColumnRef::UInt(&v[from..to]),
            ColumnRef::Bool(v) => ColumnRef::Bool(&v[from..to]),
            ColumnRef::Str(v) => ColumnRef::Str(&v[from..to]),
        }
    }

    pub(crate) fn to_column(self) -> Column {
        match self {
            ColumnRef::Float(v) => Column::Float(v.to_vec()),
            ColumnRef::Int(v) => Column::Int(v.to_vec()),
            ColumnRef::UInt(v) => Column::UInt(v.to_vec()),
            ColumnRef::Bool(v) => Column::Bool(v.to_vec()),
            ColumnRef::Str(v) => Column::Str(v.to_vec()),
        }
    }
}

/// Sorts by timestamp (stable) and keeps the *last* value written for each
/// timestamp, which is InfluxDB's overwrite semantics.
pub fn normalize(mut points: Vec<(i64, FieldValue)>) -> Vec<(i64, FieldValue)> {
    points.sort_by_key(|p| p.0);
    let mut out: Vec<(i64, FieldValue)> = Vec::with_capacity(points.len());
    for p in points {
        match out.last_mut() {
            Some(last) if last.0 == p.0 => *last = p,
            _ => out.push(p),
        }
    }
    out
}

/// A number of one of the three numeric types, as a column of it holds them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Num {
    Float(f64),
    Int(i64),
    UInt(u64),
}

impl Num {
    pub fn value(self) -> FieldValue {
        match self {
            Num::Float(x) => FieldValue::Float(x),
            Num::Int(x) => FieldValue::Int(x),
            Num::UInt(x) => FieldValue::UInt(x),
        }
    }

    /// The type (1, 2 or 3, as stored) and the bits.
    fn parts(self) -> (u8, u64) {
        match self {
            Num::Float(x) => (1, x.to_bits()),
            Num::Int(x) => (2, x as u64),
            Num::UInt(x) => (3, x),
        }
    }

    fn from_parts(tag: u8, bits: u64) -> Option<Num> {
        match tag {
            1 => Some(Num::Float(f64::from_bits(bits))),
            2 => Some(Num::Int(bits as i64)),
            3 => Some(Num::UInt(bits)),
            _ => None,
        }
    }
}

/// What a column of numbers says about a chunk of it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Numbers {
    /// The sum of the values as floats (compensated, see `agg::add`).
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    /// The values of the earliest and of the latest point.
    pub first: Num,
    pub last: Num,
}

/// What is known of a chunk without decoding it. It is stored under a key of
/// its own, next to the chunk's, so that a query can find out from a few
/// small entries which chunks it has to read, and answer from these alone
/// for a chunk that lies inside one window of its aggregate.
#[derive(Clone, Debug, PartialEq)]
pub struct ChunkStats {
    pub count: u64,
    /// The earliest and the latest timestamp.
    pub min_ts: i64,
    pub max_ts: i64,
    /// For a column of numbers.
    pub numbers: Option<Numbers>,
}

impl ChunkStats {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uvarint64(&mut out, self.count);
        put_uvarint64(&mut out, zigzag(self.min_ts));
        put_uvarint64(&mut out, zigzag(self.max_ts));
        match self.numbers {
            None => out.push(0),
            Some(n) => {
                let (tag, first) = n.first.parts();
                out.push(tag);
                for bits in [
                    n.sum.to_bits(),
                    n.min.to_bits(),
                    n.max.to_bits(),
                    first,
                    n.last.parts().1,
                ] {
                    out.extend_from_slice(&bits.to_le_bytes());
                }
            }
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<ChunkStats> {
        let mut d = Decoder::new(buf);
        let count = d.varint();
        let (min_ts, max_ts) = (unzigzag(d.varint()), unzigzag(d.varint()));
        let tag = d.u8();
        let numbers = (tag != 0).then(|| {
            let mut next = || d.u64();
            let (sum, min, max) = (next(), next(), next());
            let (first_num, last_num) = (Num::from_parts(tag, next()), Num::from_parts(tag, next()));
            first_num.zip(last_num).map(|(first_value, last_value)| Numbers {
                sum: f64::from_bits(sum),
                min: f64::from_bits(min),
                max: f64::from_bits(max),
                first: first_value,
                last: last_value,
            })
        });
        d.finish("chunk statistics")?;
        if !d.is_done() | (count == 0) | (min_ts > max_ts) {
            return Err(Error::Corrupt("chunk statistics".into()));
        }
        match numbers {
            None => Ok(ChunkStats {
                count,
                min_ts,
                max_ts,
                numbers: None,
            }),
            Some(None) => Err(Error::Corrupt("chunk statistics: number type".into())),
            Some(n) => Ok(ChunkStats {
                count,
                min_ts,
                max_ts,
                numbers: n,
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Chunk {
    ts: Vec<i64>,
    col: Column,
}

pub(crate) fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

pub(crate) fn unzigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

/// Writes bits, most significant first, through a 64-bit accumulator.
#[derive(Default)]
struct BitWriter {
    buf: Vec<u8>,
    /// The bits not yet in `buf`, in the low `filled` bits.
    acc: u64,
    filled: u32,
}

impl BitWriter {
    /// Appends the low `n` bits of `v` (`n` is at most 64).
    fn put(&mut self, v: u64, n: u32) {
        let masked_bits = v & u64::MAX.checked_shr(64 - n).unwrap_or(0);
        // The accumulator is never full: `filled` is below 64.
        let room = 64 - self.filled;
        if n < room {
            self.acc = self.acc.checked_shl(n).unwrap_or(0) | masked_bits;
            self.filled += n;
        } else {
            // `v` fills the accumulator, which goes to the buffer, and what
            // is left of `v` starts the next one.
            let rest = n - room;
            let word = self.acc.checked_shl(room).unwrap_or(0) | (masked_bits >> rest);
            self.buf.extend_from_slice(&word.to_be_bytes());
            self.acc = masked_bits & (1u64 << rest).wrapping_sub(1);
            self.filled = rest;
        }
    }

    /// The bytes, the last one padded with zero bits.
    fn finish(mut self) -> Vec<u8> {
        let bytes = self.filled.div_ceil(8) as usize;
        let last = self.acc.checked_shl(64 - self.filled).unwrap_or(0);
        self.buf.extend_from_slice(&last.to_be_bytes()[..bytes]);
        self.buf
    }
}

struct BitReader<'a> {
    buf: &'a [u8],
    pos: usize,
    bad: bool,
}

impl<'a> BitReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        BitReader {
            buf,
            pos: 0,
            bad: false,
        }
    }

    /// The 8 bytes from byte `i` on (zeros past the end), as a number.
    fn word(&self, i: usize) -> u64 {
        let start = i.min(self.buf.len());
        let rest = &self.buf[start..];
        match rest.first_chunk::<8>() {
            Some(word) => u64::from_be_bytes(*word),
            None => {
                let mut padded = [0u8; 8];
                padded[..rest.len()].copy_from_slice(rest);
                u64::from_be_bytes(padded)
            }
        }
    }

    /// Next `n` bits (sticky failure: 0 once the input is exhausted).
    fn get(&mut self, n: u32) -> u64 {
        if self.bad | (self.pos + n as usize > self.buf.len() * 8) {
            self.bad = true;
            return 0;
        }
        if n > 56 {
            // A word holds at most 57 bits from any bit position.
            let high = self.get(n - 32);
            return (high << 32) | self.get(32);
        }
        let v = (self.word(self.pos / 8) << (self.pos % 8))
            .checked_shr(64 - n)
            .unwrap_or(0);
        self.pos += n as usize;
        v
    }
}

fn encode_floats(vals: &[f64]) -> Vec<u8> {
    let mut w = BitWriter::default();
    let (mut prev, mut lead, mut trail) = (0u64, u32::MAX, 0u32);
    for v in vals {
        let bits = v.to_bits();
        let x = bits ^ prev;
        prev = bits;
        if x == 0 {
            w.put(0, 1);
            continue;
        }
        w.put(1, 1);
        let (l, t) = (x.leading_zeros().min(31), x.trailing_zeros());
        if (l >= lead) & (t >= trail) {
            w.put(0, 1);
            w.put(x >> trail, 64 - lead - trail);
        } else {
            let len = 64 - l - t;
            w.put(1, 1);
            w.put(u64::from(l), 5);
            w.put(u64::from(len - 1), 6);
            w.put(x >> t, len);
            (lead, trail) = (l, t);
        }
    }
    w.finish()
}

fn decode_floats(buf: &[u8], n: usize) -> (Vec<f64>, bool) {
    let mut r = BitReader::new(buf);
    let (mut prev, mut lead, mut trail) = (0u64, 0u32, 0u32);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        if r.get(1) == 1 {
            if r.get(1) == 1 {
                lead = r.get(5) as u32;
                let len = r.get(6) as u32 + 1;
                trail = 64u32.saturating_sub(lead + len);
            }
            prev ^= r.get(64 - lead - trail) << trail;
        }
        out.push(f64::from_bits(prev));
    }
    (out, !r.bad)
}

fn put_deltas(out: &mut Vec<u8>, vals: impl Iterator<Item = i64>) {
    let mut prev = 0i64;
    for v in vals {
        put_uvarint64(out, zigzag(v.wrapping_sub(prev)));
        prev = v;
    }
}

fn get_deltas(d: &mut Decoder, n: usize) -> Vec<i64> {
    let mut prev = 0i64;
    (0..n)
        .map(|_| {
            prev = prev.wrapping_add(unzigzag(d.varint()));
            prev
        })
        .collect()
}

impl Chunk {
    /// Builds a chunk of type `ty` from points in any order (see [`normalize`]).
    pub fn from_points(ty: FieldType, points: Vec<(i64, FieldValue)>) -> Result<Chunk> {
        let mut col = Column::new(ty);
        let mut ts = Vec::with_capacity(points.len());
        for (t, v) in points {
            col.push(v)?;
            ts.push(t);
        }
        Ok(Chunk::from_columns(ts, col))
    }

    /// A chunk of the points `(ts[i], col[i])`, which are in the order they
    /// were written: sorted by time, and with the last value written for a
    /// timestamp if there are several.
    pub fn from_columns(ts: Vec<i64>, col: Column) -> Chunk {
        if ts.windows(2).all(|w| w[0] < w[1]) {
            return Chunk { ts, col };
        }
        // A stable sort: points of the same time stay in the order written.
        let mut order: Vec<usize> = (0..ts.len()).collect();
        order.sort_by_key(|&i| ts[i]);
        let last_of_its_time = |k: usize| order.get(k + 1).is_none_or(|&next| ts[next] != ts[order[k]]);
        let keep: Vec<usize> = (0..order.len())
            .filter(|&k| last_of_its_time(k))
            .map(|k| order[k])
            .collect();
        Chunk {
            ts: keep.iter().map(|&i| ts[i]).collect(),
            col: col.gather(&keep),
        }
    }

    /// The points `from..to`, as a chunk.
    pub fn slice(&self, from: usize, to: usize) -> Chunk {
        Chunk {
            ts: self.ts[from..to].to_vec(),
            col: self.col.range(from, to),
        }
    }

    pub fn len(&self) -> usize {
        self.ts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }

    pub fn field_type(&self) -> FieldType {
        self.col.field_type()
    }

    /// Sorted, unique timestamps.
    pub fn timestamps(&self) -> &[i64] {
        &self.ts
    }

    pub fn column(&self) -> &Column {
        &self.col
    }

    /// What a query can know of the chunk without decoding it; `None` for
    /// an empty chunk.
    pub fn stats(&self) -> Option<ChunkStats> {
        Self::column_stats(&self.ts, self.col.view())
    }

    /// Statistics without copying a buffer already sorted by timestamp; `None`
    /// for an empty buffer.
    pub(crate) fn column_stats(ts: &[i64], col: ColumnRef<'_>) -> Option<ChunkStats> {
        if ts.is_empty() {
            return None;
        }
        Some(Self::run_stats(ts, col))
    }

    /// Statistics of a run known to be non-empty. Total, so flush paths need no
    /// error arm for a run that cannot be empty.
    pub(crate) fn run_stats(ts: &[i64], col: ColumnRef<'_>) -> ChunkStats {
        let (min_ts, max_ts) = ts
            .iter()
            .fold((i64::MAX, i64::MIN), |(lo, hi), &t| (lo.min(t), hi.max(t)));
        ChunkStats {
            count: ts.len() as u64,
            min_ts,
            max_ts,
            numbers: Slice::of(col).map(|slice| slice.numbers()),
        }
    }

    pub fn points(&self) -> Vec<(i64, FieldValue)> {
        self.ts.iter().enumerate().map(|(i, &t)| (t, self.col.get(i))).collect()
    }

    pub fn encode(&self) -> Vec<u8> {
        Self::encode_column(&self.ts, self.col.view())
    }

    /// Encodes a sorted buffer directly; it stays owned by the write buffer
    /// until the flush commits, without an extra copy on the common path.
    pub(crate) fn encode_column(ts: &[i64], col: ColumnRef<'_>) -> Vec<u8> {
        let mut out = vec![col.field_type() as u8];
        put_uvarint64(&mut out, ts.len() as u64);
        let t0 = ts.first().copied().unwrap_or(0);
        put_uvarint64(&mut out, zigzag(t0));
        let (mut prev, mut prev_delta) = (t0, 0i64);
        for &t in ts {
            let delta = t.wrapping_sub(prev);
            put_uvarint64(&mut out, zigzag(delta.wrapping_sub(prev_delta)));
            (prev, prev_delta) = (t, delta);
        }
        match col {
            ColumnRef::Float(v) => put_len_prefixed(&mut out, &encode_floats(v)),
            ColumnRef::Int(v) => put_deltas(&mut out, v.iter().copied()),
            ColumnRef::UInt(v) => put_deltas(&mut out, v.iter().map(|&x| x as i64)),
            ColumnRef::Bool(v) => {
                let mut w = BitWriter::default();
                v.iter().for_each(|&b| w.put(u64::from(b), 1));
                put_len_prefixed(&mut out, &w.finish());
            }
            ColumnRef::Str(v) => v.iter().for_each(|s| put_len_prefixed(&mut out, s.as_bytes())),
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Chunk> {
        let mut d = Decoder::new(buf);
        let ty = FieldType::from_u8(d.u8()).ok_or_else(|| Error::Corrupt("chunk type".into()))?;
        // Every timestamp takes at least one byte: a corrupt count cannot
        // make us allocate or loop beyond the input size.
        let n = d.varint().min(d.remaining() as u64) as usize;
        let t0 = unzigzag(d.varint());
        let (mut prev, mut prev_delta) = (t0, 0i64);
        let ts: Vec<i64> = (0..n)
            .map(|_| {
                prev_delta = prev_delta.wrapping_add(unzigzag(d.varint()));
                prev = prev.wrapping_add(prev_delta);
                prev
            })
            .collect();
        let (col, bits_ok) = match ty {
            FieldType::Float => {
                let (v, ok) = decode_floats(d.lp(), n);
                (Column::Float(v), ok)
            }
            FieldType::Int => (Column::Int(get_deltas(&mut d, n)), true),
            FieldType::UInt => (
                Column::UInt(get_deltas(&mut d, n).into_iter().map(|x| x as u64).collect()),
                true,
            ),
            FieldType::Bool => {
                let mut r = BitReader::new(d.lp());
                let v = (0..n).map(|_| r.get(1) == 1).collect();
                (Column::Bool(v), !r.bad)
            }
            FieldType::Str => (
                Column::Str((0..n).map(|_| String::from_utf8_lossy(d.lp()).into_owned()).collect()),
                true,
            ),
        };
        d.finish("chunk")?;
        if !bits_ok | !d.is_done() {
            return Err(Error::Corrupt("chunk bit stream or trailing bytes".into()));
        }
        Ok(Chunk { ts, col })
    }
}
