//! Multi-version in-memory table.
//!
//! An ordered map keyed by `(user_key, Reverse(seq))`, so all versions of a
//! key are adjacent with the newest first — exactly the SSTable order, which
//! makes flushing a straight sequential write. Readers and the single writer
//! share it through a `RwLock` held only for the duration of one operation.

use crate::batch::SeqRange;
use crate::merge::Entry;
use parking_lot::RwLock;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};

type Map = BTreeMap<(Vec<u8>, Reverse<u64>), Option<Vec<u8>>>;

#[derive(Default)]
pub struct Memtable {
    map: RwLock<Map>,
    size: AtomicUsize,
}

impl Memtable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert every operation of the batch bound to `seqs`, with its validated sequence numbers.
    pub fn apply(&self, seqs: SeqRange<'_>) {
        let added = seqs.batch.ops().fold(0usize, |added, (key, value)| {
            let entry_size = key
                .len()
                .saturating_add(value.map_or(0, <[u8]>::len))
                .saturating_add(32);
            added.saturating_add(entry_size)
        });

        let mut map = self.map.write();
        let estimated_size = self.size.load(Ordering::Relaxed).saturating_add(added);
        for ((key, value), seq) in seqs.batch.ops().zip(seqs.iter()) {
            map.insert((key.to_vec(), Reverse(seq)), value.map(<[u8]>::to_vec));
        }
        self.size.store(estimated_size, Ordering::Relaxed);
    }

    /// Newest version of `key` with `seq <= snap`: `(seq, value)`; a `None`
    /// value is a tombstone.
    pub fn get(&self, key: &[u8], snap: u64) -> Option<(u64, Option<Vec<u8>>)> {
        let map = self.map.read();
        let start = (key.to_vec(), Reverse(snap));
        let ((k, Reverse(seq)), v) = map.range(start..).next()?;
        (k.as_slice() == key).then(|| (*seq, v.clone()))
    }

    /// All versions with `start <= key < end` (`end == None`: unbounded).
    pub fn entries(&self, start: &[u8], end: Option<&[u8]>) -> Vec<Entry> {
        let map = self.map.read();
        let lo = Bound::Included((start.to_vec(), Reverse(u64::MAX)));
        let hi = end.map_or(Bound::Unbounded, |e| Bound::Excluded((e.to_vec(), Reverse(u64::MAX))));
        map.range((lo, hi))
            .map(|((k, Reverse(seq)), v)| Entry {
                key: k.clone(),
                seq: *seq,
                value: v.clone(),
            })
            .collect()
    }

    pub fn approximate_size(&self) -> usize {
        self.size.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.map.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
