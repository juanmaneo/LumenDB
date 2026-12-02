//! K-way merge of sorted entry streams, snapshot visibility and the
//! compaction garbage filter.
//!
//! Every source (memtable, immutable memtable, SSTables) yields entries in
//! `(key asc, seq desc)` order; the merge preserves it with a binary heap.

use crate::error::{Error, Result};
use std::cmp::Reverse;
use std::collections::BinaryHeap;

/// One version of a key; `value == None` is a tombstone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Vec<u8>,
    pub seq: u64,
    pub value: Option<Vec<u8>>,
}

/// A sorted stream of entries.
pub type Source = Box<dyn Iterator<Item = Result<Entry>> + Send>;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Head {
    key: Vec<u8>,
    seq: Reverse<u64>,
    src: usize,
    value: Option<Vec<u8>>,
}

pub struct Merge {
    sources: Vec<Source>,
    heap: BinaryHeap<Reverse<Head>>,
    err: Option<Error>,
}

impl Merge {
    pub fn new(sources: Vec<Source>) -> Self {
        let mut m = Merge {
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            err: None,
        };
        for i in 0..m.sources.len() {
            m.pull(i);
        }
        m
    }

    fn pull(&mut self, src: usize) {
        match self.sources[src].next() {
            Some(Ok(e)) => self.heap.push(Reverse(Head {
                key: e.key,
                seq: Reverse(e.seq),
                src,
                value: e.value,
            })),
            Some(Err(e)) => self.err = Some(e),
            None => {}
        }
    }
}

impl Iterator for Merge {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Result<Entry>> {
        if let Some(e) = self.err.take() {
            return Some(Err(e));
        }
        let Reverse(h) = self.heap.pop()?;
        self.pull(h.src);
        Some(Ok(Entry {
            key: h.key,
            seq: h.seq.0,
            value: h.value,
        }))
    }
}

/// User-visible `(key, value)` pairs as of snapshot `snap`: the newest
/// version `<= snap` of each key, tombstones hidden.
pub struct Visible {
    inner: Merge,
    snap: u64,
    last: Option<Vec<u8>>,
}

impl Visible {
    pub fn new(inner: Merge, snap: u64) -> Self {
        Visible {
            inner,
            snap,
            last: None,
        }
    }
}

impl Iterator for Visible {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let e = match self.inner.next()? {
                Ok(e) => e,
                Err(err) => return Some(Err(err)),
            };
            if e.seq > self.snap || self.last.as_deref() == Some(e.key.as_slice()) {
                continue;
            }
            self.last = Some(e.key.clone());
            if let Some(v) = e.value {
                return Some(Ok((e.key, v)));
            }
        }
    }
}

/// LevelDB's compaction drop rule. An entry is garbage when a newer version
/// of the same key is already visible to every live snapshot, or when it is a
/// tombstone visible to every snapshot and no older data can exist below the
/// output level (`drop_tombstones`).
pub struct GcFilter {
    smallest_snapshot: u64,
    drop_tombstones: bool,
    key: Option<Vec<u8>>,
    last_seq: u64,
}

impl GcFilter {
    pub fn new(smallest_snapshot: u64, drop_tombstones: bool) -> Self {
        GcFilter {
            smallest_snapshot,
            drop_tombstones,
            key: None,
            last_seq: 0,
        }
    }

    /// True if `e` must be written to the compaction output.
    pub fn keep(&mut self, e: &Entry) -> bool {
        let same_key = self.key.as_deref() == Some(e.key.as_slice());
        if !same_key {
            self.key = Some(e.key.clone());
        }
        let shadowed = same_key && self.last_seq <= self.smallest_snapshot;
        let dead_tombstone = e.value.is_none() && e.seq <= self.smallest_snapshot && self.drop_tombstones;
        self.last_seq = e.seq;
        !shadowed && !dead_tombstone
    }
}
