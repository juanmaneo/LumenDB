//! Time partitioning (InfluxDB v3 partitions data by time, one hour by
//! default). Bucket `b` covers `[b * duration, (b + 1) * duration)`, also for
//! negative timestamps (Euclidean division). Buckets are encoded big-endian
//! with the sign bit flipped so that byte order equals time order in flashkv.

use std::ops::{Range, RangeInclusive};

pub const HOUR_NS: i64 = 3_600 * 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Partitioner {
    duration: i64,
}

impl Default for Partitioner {
    fn default() -> Self {
        Partitioner::hourly()
    }
}

impl Partitioner {
    pub fn hourly() -> Self {
        Partitioner { duration: HOUR_NS }
    }

    /// Partitions of `duration` ns (at least 1).
    pub fn new(duration: i64) -> Self {
        Partitioner {
            duration: duration.max(1),
        }
    }

    pub fn duration(&self) -> i64 {
        self.duration
    }

    pub fn bucket(&self, ts: i64) -> i64 {
        ts.div_euclid(self.duration)
    }

    /// First timestamp of `bucket` (saturating).
    pub fn start(&self, bucket: i64) -> i64 {
        bucket.saturating_mul(self.duration)
    }

    /// Buckets overlapping the non-empty range `[start, end)`.
    pub fn buckets(&self, start: i64, end: i64) -> RangeInclusive<i64> {
        self.bucket(start)..=self.bucket(end.saturating_sub(1).max(start))
    }

    /// The runs of `ts`, which is sorted, that are in one bucket each: the
    /// bucket and the indexes of its points.
    pub fn runs(&self, ts: &[i64]) -> Vec<(i64, Range<usize>)> {
        let mut runs: Vec<(i64, Range<usize>)> = Vec::new();
        for (i, &t) in ts.iter().enumerate() {
            let bucket = self.bucket(t);
            match runs.last_mut() {
                Some((b, run)) if *b == bucket => run.end = i + 1,
                _ => runs.push((bucket, i..i + 1)),
            }
        }
        runs
    }
}

/// Order-preserving encoding of a bucket number.
pub fn encode_bucket(b: i64) -> [u8; 8] {
    ((b as u64) ^ (1 << 63)).to_be_bytes()
}

pub fn decode_bucket(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ (1 << 63)) as i64
}
