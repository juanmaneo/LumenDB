//! Retention for time-series data.

use crate::db::{data_key, key_parts, stats_key, Db};
use crate::error::{Error, Result};
use crate::query::Query;
use flashkv::WriteBatch;
use std::sync::Arc;

const DROP_BATCH: usize = 4096;

impl Db {
    /// The time before which data is to be dropped to keep `ttl` ns of it
    /// (`measurement`'s, or everyone's): the earlier of `now` and the newest
    /// point, minus `ttl`. `None` when there is no point at all.
    pub fn retention_cutoff(&self, measurement: Option<&str>, ttl: i64, now: i64) -> Result<Option<i64>> {
        self.state.lock().healthy()?;
        if ttl <= 0 {
            return Err(Error::Query("the time to keep data must be positive".into()));
        }
        let measurements = match measurement {
            Some(m) => vec![m.to_string()],
            None => self.measurements(),
        };
        let mut newest: Option<i64> = None;
        for m in &measurements {
            for field in self.fields(m).into_keys() {
                for row in self.query(&Query::new(m, &field).latest())? {
                    newest = newest.max(Some(row.ts));
                }
            }
        }
        Ok(newest.map(|n| n.min(now).saturating_sub(ttl)))
    }

    /// Keeps the last `ttl` ns of the data of `measurement` (of everything
    /// if `None`): [`Db::retention_cutoff`], then [`Db::drop_before`].
    /// Returns the cutoff and the number of chunks dropped, or `None` when
    /// there is no data.
    pub fn retain(&self, measurement: Option<&str>, ttl: i64, now: i64) -> Result<Option<(i64, usize)>> {
        let Some(cutoff) = self.retention_cutoff(measurement, ttl, now)? else {
            return Ok(None);
        };
        Ok(Some((cutoff, self.drop_before(measurement, cutoff)?)))
    }

    /// Drops the partitions of `measurement` (of every measurement if
    /// `None`) that end at or before `cutoff`: every point older than the
    /// start of the partition that holds `cutoff`. Returns the number of
    /// chunks dropped. Not atomic, but it can be repeated: after a failure
    /// some chunks are gone and the others go with the next call.
    pub fn drop_before(&self, measurement: Option<&str>, cutoff: i64) -> Result<usize> {
        let _serial = self.compact_lock.lock();
        self.flush()?;
        let first_kept = self.opts.partition.bucket(cutoff);
        let mut keys = self.columns(measurement).into_iter().flat_map(|col| {
            let (lo, hi) = (data_key(col, i64::MIN, 0), data_key(col, first_kept, 0));
            self.kv.iter(&lo, Some(&hi)).map(|item| item.map(|(key, _)| key))
        });
        let mut dropped = 0;
        loop {
            let doomed: Vec<Vec<u8>> = keys.by_ref().take(DROP_BATCH).collect::<flashkv::Result<_>>()?;
            if doomed.is_empty() {
                return Ok(dropped);
            }
            // Parsed before the batch is written: a damaged key fails the call
            // instead of leaving its chunk behind while the others go.
            let parts = doomed
                .iter()
                .map(|key| key_parts(key, "chunk data key"))
                .collect::<Result<Vec<_>>>()?;
            let mut batch = WriteBatch::new();
            doomed.iter().for_each(|key| {
                batch.delete(key);
                batch.delete(&stats_key(key));
            });
            let mut guard = self.state.lock();
            self.kv.write(&batch)?;
            for (col, bucket, seq) in parts {
                if let Some(catalog) = guard.catalog.get_mut(&col) {
                    Arc::make_mut(catalog).remove(&(bucket, seq));
                }
            }
            drop(guard);
            dropped += doomed.len();
        }
    }
}
