//! Background compaction and downsampling.
//!
//! Every flush adds one chunk per column and partition, so a busy partition
//! accumulates many small chunks. [`Db::compact`] merges them (sorted,
//! deduplicated, last write wins) into one, the eguan/ibs way: it works from
//! a flashkv snapshot without holding the database lock, and publishes with a
//! single atomic batch that deletes the inputs and overwrites the newest
//! input's key. Readers keep using their own snapshots and are never blocked;
//! chunks flushed meanwhile have higher sequence numbers, so they still win.
//!
//! [`Db::rollup`] downsamples: it writes the windowed aggregates of a query as
//! a new measurement (e.g. 1-minute means of 10-second samples).
//! [`Compactor`] runs `compact` periodically on a background thread.

use crate::chunk::Chunk;
use crate::chunk::ChunkStats;
use crate::db::{key_parts, Db, PARTITION_PREFIX};
use crate::error::{Error, Result};
use crate::lineproto::Point;
use crate::query::Query;
use flashkv::WriteBatch;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// The column, partition and sequence number of a chunk.
type ChunkId = (u64, i64, u64);

/// A partition of a column that was merged: the chunks that went, and the
/// one that is left with the statistics of all of them.
struct Merged {
    removed: Vec<ChunkId>,
    key: ChunkId,
    stats: ChunkStats,
}

impl Db {
    /// Merges every partition holding at least `compact_min_chunks` chunks
    /// (and at least 2). Returns the number of partitions merged. Only the
    /// small entries with the statistics of all the chunks are read to find
    /// them, and the chunks of the partitions that are merged.
    pub fn compact(&self) -> Result<usize> {
        let _serial = self.compact_lock.lock();
        self.state.lock().healthy()?;
        let snapshot = self.kv.snapshot();
        let mut batch = WriteBatch::new();
        let mut merges = Vec::new();
        let mut group: Vec<Vec<u8>> = Vec::new();
        for item in self.kv.iter_at(&snapshot, b"E", Some(b"F")) {
            let (k, _) = item?;
            if group
                .first()
                .is_some_and(|g| g.get(..PARTITION_PREFIX) != k.get(..PARTITION_PREFIX))
            {
                merges.extend(self.merge_group(&snapshot, &group, &mut batch)?);
                group.clear();
            }
            group.push(k);
        }
        merges.extend(self.merge_group(&snapshot, &group, &mut batch)?);
        // The store and the statistics that queries have copied change together.
        let mut guard = self.state.lock();
        self.kv.write(&batch)?;
        for m in &merges {
            for (col, bucket, seq) in &m.removed {
                if let Some(catalog) = guard.catalog.get_mut(col) {
                    Arc::make_mut(catalog).remove(&(*bucket, *seq));
                }
            }
            let (col, bucket, seq) = m.key;
            if let Some(catalog) = guard.catalog.get_mut(&col) {
                Arc::make_mut(catalog).insert((bucket, seq), m.stats.clone());
            }
        }
        self.compactions.fetch_add(merges.len() as u64, Ordering::Relaxed);
        Ok(merges.len())
    }

    /// Puts the merging of the chunks that the statistics `keys` (of one
    /// partition of a column, in the order they were written) are of in
    /// `batch`, if there are enough of them.
    fn merge_group(
        &self,
        snapshot: &flashkv::Snapshot,
        keys: &[Vec<u8>],
        batch: &mut WriteBatch,
    ) -> Result<Option<Merged>> {
        let (newest, older) = match keys.split_last() {
            Some((newest, older)) if keys.len() >= self.opts.compact_min_chunks.max(2) => (newest, older),
            _ => return Ok(None),
        };
        // Parsed before anything is put in `batch`: a damaged key fails the
        // whole pass instead of leaving its chunk out of the merge.
        let removed = older
            .iter()
            .map(|k| key_parts(k, "chunk statistics key"))
            .collect::<Result<Vec<_>>>()?;
        let key = key_parts(newest, "chunk statistics key")?;
        let data_keys: Vec<Vec<u8>> = keys.iter().map(|k| data_key_of(k)).collect();
        let chunks = data_keys
            .iter()
            .map(|k| self.chunk_at(snapshot, k))
            .collect::<Result<Vec<_>>>()?;
        // The group has at least two keys (see the match above), so `chunks[0]` exists.
        let ty = chunks[0].field_type();
        let points = chunks.iter().flat_map(Chunk::points).collect();
        let merged = Chunk::from_points(ty, points)
            .map_err(|err| Error::Corrupt(format!("compaction group mixes column types: {err}")))?;
        // A flush never writes an empty chunk, so one in the group means damaged data.
        let stats = merged
            .stats()
            .filter(|_| chunks.iter().all(|chunk| !chunk.is_empty()))
            .ok_or_else(|| Error::Corrupt("compaction group has an empty chunk".into()))?;
        for k in older {
            batch.delete(&data_key_of(k));
            batch.delete(k);
        }
        batch.put(&data_key_of(newest), &merged.encode());
        batch.put(newest, &stats.encode());
        Ok(Some(Merged { removed, key, stats }))
    }

    /// Writes the aggregated rows of `q` (which needs an aggregate and a
    /// window) as points of measurement `target`, same tags, field
    /// `q.field`. Returns the number of points written.
    pub fn rollup(&self, q: &Query, target: &str) -> Result<usize> {
        if q.agg.is_none() | q.every.is_none() {
            return Err(Error::Query("rollup needs an aggregate and a window".into()));
        }
        let points: Vec<Point> = self
            .query(q)?
            .into_iter()
            .map(|r| Point {
                measurement: target.to_string(),
                tags: (*r.tags).clone(),
                fields: [(q.field.clone(), r.value)].into(),
                timestamp: Some(r.ts),
            })
            .collect();
        self.write_all(&points)
    }
}

/// The key of the chunk that the statistics `stats_key` are of.
fn data_key_of(stats_key: &[u8]) -> Vec<u8> {
    let mut key = stats_key.to_vec();
    key[0] = b'D';
    key
}

/// Periodic background compaction; stops on [`Compactor::stop`] or drop.
pub struct Compactor {
    // Options so that `stop` and `Drop` can both take them out of `&mut self`.
    stop: Option<mpsc::Sender<()>>,
    handle: Option<JoinHandle<Result<u64>>>,
}

impl Compactor {
    /// Compacts now and then every `every` until stopped or a pass fails.
    /// Thread creation failures are returned to the caller.
    pub fn start(db: Arc<Db>, every: Duration) -> Result<Compactor> {
        let (stop, rx) = mpsc::channel();
        let handle = thread::Builder::new().name("tsvdb-compactor".into()).spawn(move || {
            let mut passes = 0u64;
            loop {
                db.compact()?;
                passes = passes.saturating_add(1);
                match rx.recv_timeout(every) {
                    Err(RecvTimeoutError::Timeout) => {}
                    _ => return Ok(passes),
                }
            }
        })?;
        Ok(Compactor {
            stop: Some(stop),
            handle: Some(handle),
        })
    }

    /// Stops the thread; returns the completed pass count, or its failure.
    pub fn stop(mut self) -> Result<u64> {
        self.join()
    }

    fn join(&mut self) -> Result<u64> {
        // Disconnecting wakes recv_timeout even if the worker already exited.
        drop(self.stop.take());
        match self.handle.take() {
            Some(handle) => handle.join().map_err(|_| Error::WorkerPanic("compactor"))?,
            None => Ok(0),
        }
    }
}

impl Drop for Compactor {
    fn drop(&mut self) {
        // Drop cannot return a failure; `stop` is the way to observe it.
        let _ = self.join();
    }
}
