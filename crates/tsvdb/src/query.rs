//! Queries: a time range over one field of a measurement, filtered by tag
//! equality, optionally aggregated (sum/count/min/max/mean/first/last) per
//! series and per time window (`GROUP BY time(every)`), plus top-N ranking — e.g. the
//! heaviest flows of an ingested capture ([`top_flows`]).

use crate::agg;
use crate::db::Db;
use crate::error::{Error, Result};
use crate::lineproto::FieldValue;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

/// The most rows that filling the empty windows of a query may make, unless
/// [`crate::DbOptions::max_fill_rows`] says otherwise: a tiny window over a
/// long range must be an error, not an out-of-memory kill.
pub const MAX_FILL_ROWS: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agg {
    Sum,
    Count,
    Min,
    Max,
    Mean,
    /// The value of the earliest point of the window, of any field type.
    First,
    /// The value of the latest point of the window, of any field type.
    Last,
}

impl Agg {
    pub fn parse(s: &str) -> Option<Agg> {
        match s {
            "sum" => Some(Agg::Sum),
            "count" => Some(Agg::Count),
            "min" => Some(Agg::Min),
            "max" => Some(Agg::Max),
            "mean" => Some(Agg::Mean),
            "first" => Some(Agg::First),
            "last" => Some(Agg::Last),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Agg::Sum => "sum",
            Agg::Count => "count",
            Agg::Min => "min",
            Agg::Max => "max",
            Agg::Mean => "mean",
            Agg::First => "first",
            Agg::Last => "last",
        }
    }
}

/// What to put in the windows of a series that have no points (QuestDB's
/// `FILL`). Without a fill, such windows are left out. There is no null in
/// tsvdb: a window that a fill has nothing for is left out too, and a series
/// with no point in the range has no rows.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fill {
    /// The value of the closest window before. Nothing before the first one.
    Prev,
    /// A straight line, by window start, from the closest window before to
    /// the closest one after. Nothing before the first or after the last.
    Linear,
    /// A constant, of the type of the aggregate's result (rounded for an
    /// integer one). The range of the windows is the range of the query when
    /// it has a start and an end, and the data's otherwise.
    Value(f64),
}

impl Fill {
    /// `prev`, `linear`, or a finite number.
    pub fn parse(s: &str) -> Option<Fill> {
        match s {
            "prev" => Some(Fill::Prev),
            "linear" => Some(Fill::Linear),
            _ => match s.parse::<f64>() {
                Ok(value) if value.is_finite() => Some(Fill::Value(value)),
                Ok(_) | Err(_) => None,
            },
        }
    }

    /// What [`Fill::parse`] reads back.
    pub fn name(self) -> String {
        match self {
            Fill::Prev => "prev".to_string(),
            Fill::Linear => "linear".to_string(),
            Fill::Value(v) => v.to_string(),
        }
    }
}

/// Where the windows of an aggregation (`every`) start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Align {
    /// At multiples of the window, counted from 1970-01-01 UTC: a one-hour
    /// window starts on the hour and a one-day window at midnight, whatever
    /// the range asked for, and two queries (or two rollups) over different
    /// ranges cut time the same way. This is the default.
    Calendar,
    /// At the start of the range (`start`), like InfluxDB's `GROUP BY time()`
    /// with an offset. Without a start, the first window starts at `i64::MIN`.
    Start,
}

impl Align {
    pub fn parse(s: &str) -> Option<Align> {
        match s {
            "calendar" => Some(Align::Calendar),
            "start" => Some(Align::Start),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Align::Calendar => "calendar",
            Align::Start => "start",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub measurement: String,
    pub field: String,
    /// `tag = value` predicates, all of which must hold.
    pub filters: Vec<(String, String)>,
    /// Inclusive start, exclusive end (ns).
    pub start: i64,
    pub end: i64,
    pub agg: Option<Agg>,
    /// Aggregation window (ns); `None` aggregates the whole range.
    pub every: Option<i64>,
    /// Where the windows start.
    pub align: Align,
    /// What to do with windows without points; needs `agg` and `every`.
    pub fill: Option<Fill>,
    /// Only the newest point of each series in the range, with its own
    /// timestamp (QuestDB's `LATEST ON`). No aggregate, no window.
    pub latest: bool,
}

impl Query {
    /// All of time, raw values.
    pub fn new(measurement: impl Into<String>, field: impl Into<String>) -> Self {
        Query {
            measurement: measurement.into(),
            field: field.into(),
            filters: Vec::new(),
            start: i64::MIN,
            end: i64::MAX,
            agg: None,
            every: None,
            align: Align::Calendar,
            fill: None,
            latest: false,
        }
    }

    pub fn filter(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.filters.push((k.into(), v.into()));
        self
    }

    pub fn range(mut self, start: i64, end: i64) -> Self {
        (self.start, self.end) = (start, end);
        self
    }

    pub fn agg(mut self, agg: Agg) -> Self {
        self.agg = Some(agg);
        self
    }

    pub fn every(mut self, every: i64) -> Self {
        self.every = Some(every);
        self
    }

    pub fn align(mut self, align: Align) -> Self {
        self.align = align;
        self
    }

    pub fn latest(mut self) -> Self {
        self.latest = true;
        self
    }

    pub fn fill(mut self, fill: Fill) -> Self {
        self.fill = Some(fill);
        self
    }

    pub fn validate(&self) -> Result<()> {
        if (self.start >= self.end) | (self.every.unwrap_or(1) <= 0) {
            return Err(Error::Query(format!(
                "need start < end and a positive window: {self:?}"
            )));
        }
        if self.latest & (self.agg.is_some() | self.every.is_some()) {
            return Err(Error::Query("the latest point takes no aggregate and no window".into()));
        }
        if self.fill.is_some() & (self.agg.is_none() | self.every.is_none()) {
            return Err(Error::Query("a fill needs an aggregate and a window".into()));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    /// Canonical series key, e.g. `flows,proto=tcp,...`. The rows of a
    /// series share it, and its tags.
    pub series: Arc<str>,
    pub tags: Arc<BTreeMap<String, String>>,
    pub ts: i64,
    pub value: FieldValue,
}

/// Neumaier's compensated sum: the rounding error of each addition is
/// accumulated on the side and added back, so a long series of floats of
/// very different sizes does not lose the small ones (`1e100 + 1 - 1e100` is
/// 1, not 0). A sum that is infinite or NaN is the plain one.
fn sum(values: &[f64]) -> f64 {
    let (mut total, mut error) = (0.0, 0.0);
    values.iter().for_each(|&x| agg::add(&mut total, &mut error, x));
    agg::compensated(total, error)
}

fn reduce(agg: Agg, window: &[(i64, FieldValue)]) -> Result<FieldValue> {
    let numeric = || -> Result<Vec<f64>> {
        window
            .iter()
            .map(|(_, v)| {
                v.as_f64()
                    .ok_or_else(|| Error::Query(format!("{} of a non-numeric field", agg.name())))
            })
            .collect()
    };
    Ok(match agg {
        Agg::Count => FieldValue::UInt(window.len() as u64),
        Agg::First => window[0].1.clone(),
        Agg::Last => window[window.len() - 1].1.clone(),
        Agg::Sum => FieldValue::Float(sum(&numeric()?)),
        Agg::Min => FieldValue::Float(numeric()?.into_iter().fold(f64::INFINITY, f64::min)),
        Agg::Max => FieldValue::Float(numeric()?.into_iter().fold(f64::NEG_INFINITY, f64::max)),
        Agg::Mean => {
            let v = numeric()?;
            FieldValue::Float(sum(&v) / v.len() as f64)
        }
    })
}

/// A window's number (counted from the origin of the windows) and its value.
pub(crate) type Window = (i128, FieldValue);

fn not_numeric() -> Error {
    Error::Query("a fill with a number or a line needs a numeric result".into())
}

/// A value of the type of `reference` (what an aggregate returned), made
/// from `x`.
fn like(reference: &FieldValue, x: f64) -> Result<FieldValue> {
    match reference {
        FieldValue::Float(_) => Ok(FieldValue::Float(x)),
        FieldValue::Int(_) => Ok(FieldValue::Int(x.round() as i64)),
        FieldValue::UInt(_) => Ok(FieldValue::UInt(x.round() as u64)),
        FieldValue::Bool(_) | FieldValue::Str(_) => Err(not_numeric()),
    }
}

/// The value at window `at`, on the line between two windows.
fn line(before: &Window, after: &Window, at: i128) -> Result<FieldValue> {
    let (x, y) = before.1.as_f64().zip(after.1.as_f64()).ok_or_else(not_numeric)?;
    let t = (at - before.0) as f64 / (after.0 - before.0) as f64;
    like(&before.1, x + (y - x) * t)
}

#[derive(Clone, Copy)]
enum Neighbors<'a> {
    Leading(&'a Window),
    Between(&'a Window, &'a Window),
    Trailing(&'a Window),
}

/// Every gap in a nonempty series has at least one neighboring window.
fn fill_gap(
    out: &mut Vec<(i64, FieldValue)>,
    gap: Range<i128>,
    fill: Fill,
    neighbors: Neighbors<'_>,
    stamp: &dyn Fn(i128) -> i64,
) -> Result<()> {
    for at in gap {
        let value = match (fill, neighbors) {
            (Fill::Prev, Neighbors::Between(before, _) | Neighbors::Trailing(before)) => Some(before.1.clone()),
            (Fill::Linear, Neighbors::Between(before, after)) => Some(line(before, after, at)?),
            (Fill::Value(constant), _) => {
                let beside = match neighbors {
                    Neighbors::Leading(after) => after,
                    Neighbors::Between(before, _) | Neighbors::Trailing(before) => before,
                };
                Some(like(&beside.1, constant)?)
            }
            _ => None,
        };
        out.extend(value.map(|v| (stamp(at), v)));
    }
    Ok(())
}

/// Applies `q`'s aggregation to the sorted points of one series. Raw points
/// are returned as-is; aggregated rows are stamped with their window start.
/// A fill makes at most [`MAX_FILL_ROWS`] rows. Invalid queries return an
/// error, including when `points` is empty.
pub fn evaluate(points: &[(i64, FieldValue)], q: &Query) -> Result<Vec<(i64, FieldValue)>> {
    q.validate()?;
    evaluate_within(points, q, MAX_FILL_ROWS)
}

/// Where the windows of a query are: window `w` starts at `origin + w * width`.
#[derive(Clone, Copy)]
pub(crate) struct Geometry {
    origin: i128,
    width: i128,
}

impl Geometry {
    pub(crate) fn of(q: &Query) -> Geometry {
        // Without a window, one window that starts at the start of the range.
        let (origin, width) = match q.every {
            None => (i128::from(q.start), i128::MAX),
            Some(every) if q.align == Align::Start => (i128::from(q.start), i128::from(every)),
            Some(every) => (0, i128::from(every)),
        };
        Geometry { origin, width }
    }

    /// The number of the window that `ts` is in.
    pub(crate) fn window(&self, ts: i64) -> i128 {
        let offset = i128::from(ts) - self.origin;
        // A division of 128 bits is slow, and this is done once per chunk.
        match (u64::try_from(self.width), u64::try_from(offset)) {
            (Ok(width), Ok(offset_u64)) => i128::from(offset_u64 / width),
            (Ok(width), Err(_)) => offset.div_euclid(i128::from(width)),
            // A window of 2^64 or more holds all the timestamps that are
            // not before the origin, and those before it are in the one before.
            (Err(_), _) => offset >> 127,
        }
    }

    /// Where window `w` starts (saturating, for the last window of all).
    pub(crate) fn start(&self, w: i128) -> i128 {
        match u64::try_from(self.width) {
            // The windows of a range of timestamps are at most 2^65 apart
            // from the origin: no overflow, and no slow checked product.
            Ok(width) => self.origin + w * i128::from(width),
            Err(_) => self.origin.saturating_add(w.saturating_mul(self.width)),
        }
    }

    /// The timestamp of a row for window `w`: its start, as near as a
    /// timestamp can be.
    fn stamp(&self, w: i128) -> i64 {
        self.start(w).clamp(i64::MIN.into(), i64::MAX.into()) as i64
    }
}

/// [`evaluate`], where a fill may make `budget` rows.
pub(crate) fn evaluate_within(
    points: &[(i64, FieldValue)],
    q: &Query,
    budget: usize,
) -> Result<Vec<(i64, FieldValue)>> {
    let Some(agg) = q.agg else {
        return Ok(points.to_vec());
    };
    let geometry = Geometry::of(q);
    let windows = points
        .chunk_by(|a, b| geometry.window(a.0) == geometry.window(b.0))
        .map(|w| Ok((geometry.window(w[0].0), reduce(agg, w)?)))
        .collect::<Result<Vec<Window>>>()?;
    fill_windows(windows, q, budget)
}

/// The rows for the windows of a series (those that have points, in order):
/// stamped with their start, and with the windows between them made by the
/// fill of `q`, if it has one, at most `budget` of them.
pub(crate) fn fill_windows(windows: Vec<Window>, q: &Query, budget: usize) -> Result<Vec<(i64, FieldValue)>> {
    let geometry = Geometry::of(q);
    let window = |ts: i64| geometry.window(ts);
    let stamp = |w: i128| geometry.stamp(w);
    let Some(fill) = q.fill else {
        return Ok(windows.into_iter().map(|(w, v)| (stamp(w), v)).collect());
    };
    let Some((head, tail)) = windows.split_first() else {
        return Ok(Vec::new());
    };
    // Fill from the window of the start of the range to that of its end, or
    // where the data begins and ends if the range is open on that side.
    let first = if q.start == i64::MIN { head.0 } else { window(q.start) };
    let last = if q.end == i64::MAX {
        windows[windows.len() - 1].0
    } else {
        window(q.end.saturating_sub(1))
    };
    let count = last - first + 1;
    if count > budget as i128 {
        return Err(Error::Query(format!(
            "filling would make {count} rows, more than the {budget} allowed: use a larger window or a narrower range"
        )));
    }
    let mut out = Vec::new();
    fill_gap(&mut out, first..head.0, fill, Neighbors::Leading(head), &stamp)?;
    out.push((stamp(head.0), head.1.clone()));
    let (mut before, mut next) = (head, head.0 + 1);
    for current in tail {
        fill_gap(
            &mut out,
            next..current.0,
            fill,
            Neighbors::Between(before, current),
            &stamp,
        )?;
        out.push((stamp(current.0), current.1.clone()));
        (before, next) = (current, current.0 + 1);
    }
    fill_gap(&mut out, next..last + 1, fill, Neighbors::Trailing(before), &stamp)?;
    Ok(out)
}

/// The `n` rows with the largest numeric values, largest first.
pub fn top_n(mut rows: Vec<Row>, n: usize) -> Vec<Row> {
    let key = |r: &Row| r.value.as_f64().unwrap_or(f64::NEG_INFINITY);
    rows.sort_by(|a, b| key(b).total_cmp(&key(a)));
    rows.truncate(n);
    rows
}

/// Heaviest flows by bytes in `[start, end)` of a capture ingested with
/// [`Db::ingest_capture`].
pub fn top_flows(db: &Db, start: i64, end: i64, n: usize) -> Result<Vec<Row>> {
    let q = Query::new("flows", "bytes").range(start, end).agg(Agg::Sum);
    Ok(top_n(db.query(&q)?, n))
}
