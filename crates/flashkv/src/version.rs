//! Immutable versions of the table layout and the edits between them.
//!
//! A [`Version`] is an immutable snapshot of which tables live on which
//! level. Readers clone an `Arc<Version>` and never take a lock while they
//! read; flush and compaction build a *new* version and swap the pointer
//! (eguan/ibs style), so they never block or slow the read path. Files of a
//! replaced version stay readable through their open descriptors until the
//! last reader drops it.
//!
//! Level 0 holds flushed memtables (overlapping, newest first); levels 1..N
//! hold sorted runs of non-overlapping tables (LevelDB leveled compaction).

use crate::codec::Decoder;
use crate::error::{Error, Result};
use crate::merge::Source;
use crate::sstable::Table;
use crate::varint::{put_len_prefixed, put_uvarint64};
use std::sync::Arc;

pub const NUM_LEVELS: usize = 7;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMeta {
    pub number: u64,
    pub size: u64,
    pub entries: u64,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
}

impl FileMeta {
    /// Does `[lo, hi]` intersect this file's key range?
    pub fn overlaps(&self, lo: &[u8], hi: &[u8]) -> bool {
        self.largest.as_slice() >= lo && self.smallest.as_slice() <= hi
    }
}

pub struct TableFile {
    pub meta: FileMeta,
    pub table: Arc<Table>,
}

/// A delta between versions, persisted in the manifest. An edit holding
/// every live file is a full snapshot of the database layout.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionEdit {
    pub log_number: Option<u64>,
    pub next_file: Option<u64>,
    pub last_seq: Option<u64>,
    pub deleted: Vec<(usize, u64)>,
    pub added: Vec<(usize, FileMeta)>,
}

const TAG_LOG: u64 = 1;
const TAG_NEXT_FILE: u64 = 2;
const TAG_LAST_SEQ: u64 = 3;
const TAG_DELETE: u64 = 4;
const TAG_ADD: u64 = 5;

impl VersionEdit {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (tag, v) in [
            (TAG_LOG, self.log_number),
            (TAG_NEXT_FILE, self.next_file),
            (TAG_LAST_SEQ, self.last_seq),
        ] {
            if let Some(value) = v {
                put_uvarint64(&mut out, tag);
                put_uvarint64(&mut out, value);
            }
        }
        for &(level, number) in &self.deleted {
            put_uvarint64(&mut out, TAG_DELETE);
            put_uvarint64(&mut out, level as u64);
            put_uvarint64(&mut out, number);
        }
        for (level, f) in &self.added {
            put_uvarint64(&mut out, TAG_ADD);
            for v in [*level as u64, f.number, f.size, f.entries] {
                put_uvarint64(&mut out, v);
            }
            put_len_prefixed(&mut out, &f.smallest);
            put_len_prefixed(&mut out, &f.largest);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<VersionEdit> {
        let mut d = Decoder::new(buf);
        let mut e = VersionEdit::default();
        while !d.is_done() {
            let tag = d.varint();
            match tag {
                TAG_LOG => e.log_number = Some(d.varint()),
                TAG_NEXT_FILE => e.next_file = Some(d.varint()),
                TAG_LAST_SEQ => e.last_seq = Some(d.varint()),
                TAG_DELETE => e.deleted.push((d.varint() as usize, d.varint())),
                TAG_ADD => {
                    let (level, number, size, entries) = (d.varint() as usize, d.varint(), d.varint(), d.varint());
                    let smallest = d.lp().to_vec();
                    let largest = d.lp().to_vec();
                    e.added.push((
                        level,
                        FileMeta {
                            number,
                            size,
                            entries,
                            smallest,
                            largest,
                        },
                    ));
                }
                _ => return Err(Error::corruption(format!("unknown version edit tag {tag}"))),
            }
        }
        d.finish("version edit")?;
        let bad_level = e
            .deleted
            .iter()
            .map(|deleted| deleted.0)
            .chain(e.added.iter().map(|added| added.0));
        if bad_level.max().is_some_and(|l| l >= NUM_LEVELS) {
            return Err(Error::corruption("version edit level out of range"));
        }
        Ok(e)
    }

    /// Fold `other` into this edit (used to compact the manifest on replay).
    pub fn absorb(&mut self, other: &VersionEdit) {
        self.log_number = other.log_number.or(self.log_number);
        self.next_file = other.next_file.or(self.next_file);
        self.last_seq = other.last_seq.or(self.last_seq);
        for d in &other.deleted {
            self.added.retain(|(l, f)| (*l, f.number) != *d);
        }
        self.added.extend(other.added.iter().cloned());
    }
}

/// Tunables for compaction picking.
#[derive(Clone, Copy, Debug)]
pub struct LevelOptions {
    /// Compact level 0 once it holds this many tables.
    pub l0_trigger: usize,
    /// Byte budget of level 1; each next level is `multiplier` times larger.
    pub base_bytes: u64,
    pub multiplier: u64,
}

/// A chosen compaction: merge `inputs` (on `level`) with the overlapping
/// `next` files of `level + 1` into new `level + 1` tables.
pub struct Compaction {
    pub level: usize,
    pub inputs: Vec<Arc<TableFile>>,
    pub next: Vec<Arc<TableFile>>,
    /// No older data can exist below the output: tombstones may be dropped.
    pub bottom: bool,
}

#[derive(Clone, Default)]
pub struct Version {
    pub levels: [Vec<Arc<TableFile>>; NUM_LEVELS],
}

pub type Opener<'a> = &'a dyn Fn(&FileMeta) -> Result<Arc<Table>>;

impl Version {
    /// A new version with `edit` applied; added tables are opened via `open`.
    pub fn with_edit(&self, edit: &VersionEdit, open: Opener<'_>) -> Result<Version> {
        let mut v = self.clone();
        for &(level, number) in &edit.deleted {
            v.levels[level].retain(|f| f.meta.number != number);
        }
        for (level, meta) in &edit.added {
            let table = open(meta)?;
            v.levels[*level].push(Arc::new(TableFile {
                meta: meta.clone(),
                table,
            }));
        }
        v.levels[0].sort_by_key(|f| std::cmp::Reverse(f.meta.number));
        for l in &mut v.levels[1..] {
            l.sort_by(|a, b| a.meta.smallest.cmp(&b.meta.smallest));
        }
        Ok(v)
    }

    /// Every live file as a snapshot edit.
    pub fn snapshot_edit(&self) -> VersionEdit {
        let mut e = VersionEdit::default();
        for (level, files) in self.levels.iter().enumerate() {
            e.added.extend(files.iter().map(|f| (level, f.meta.clone())));
        }
        e
    }

    pub fn num_files(&self) -> usize {
        self.levels.iter().map(Vec::len).sum()
    }

    pub fn level_bytes(&self, level: usize) -> u64 {
        self.levels[level].iter().map(|f| f.meta.size).sum()
    }

    /// Newest version of `key` with `seq <= snap` across all tables.
    pub fn get(&self, key: &[u8], snap: u64) -> Result<Option<(u64, Option<Vec<u8>>)>> {
        for f in &self.levels[0] {
            if f.meta.overlaps(key, key)
                && let Some(hit) = f.table.get(key, snap)?
            {
                return Ok(Some(hit));
            }
        }
        for files in &self.levels[1..] {
            let i = files.partition_point(|f| f.meta.largest.as_slice() < key);
            if let Some(f) = files.get(i).filter(|f| f.meta.smallest.as_slice() <= key)
                && let Some(hit) = f.table.get(key, snap)?
            {
                return Ok(Some(hit));
            }
        }
        Ok(None)
    }

    /// Files of `level` intersecting `[lo, hi]`.
    pub fn overlapping(&self, level: usize, lo: &[u8], hi: &[u8]) -> Vec<Arc<TableFile>> {
        self.levels[level]
            .iter()
            .filter(|f| f.meta.overlaps(lo, hi))
            .cloned()
            .collect()
    }

    /// One sorted source per table intersecting `[start, end)`.
    pub fn sources(&self, start: &[u8], end: Option<&[u8]>) -> Vec<Source> {
        self.levels
            .iter()
            .flatten()
            .filter(|f| f.meta.largest.as_slice() >= start && end.is_none_or(|e| f.meta.smallest.as_slice() < e))
            .map(|f| Box::new(f.table.iter(start, end)) as Source)
            .collect()
    }

    /// Pick the most urgent compaction, if any level is over budget.
    /// `cursor[level]` rotates which file of a level is compacted next.
    pub fn pick(&self, opts: &LevelOptions, cursor: &mut [Vec<u8>; NUM_LEVELS]) -> Option<Compaction> {
        let mut best = (1.0f64, usize::MAX);
        let mut budget = opts.base_bytes.max(1);
        for level in 0..NUM_LEVELS - 1 {
            let score = if level == 0 {
                self.levels[0].len() as f64 / opts.l0_trigger.max(1) as f64
            } else {
                let s = self.level_bytes(level) as f64 / budget as f64;
                budget = budget.saturating_mul(opts.multiplier.max(2));
                s
            };
            if score >= best.0 {
                best = (score, level);
            }
        }
        let level = best.1;
        let inputs: Vec<Arc<TableFile>> = match level {
            usize::MAX => return None,
            0 => self.levels[0].clone(),
            _ => {
                let files = &self.levels[level];
                let at = files.iter().position(|f| f.meta.smallest > cursor[level]).unwrap_or(0);
                cursor[level] = files[at].meta.largest.clone();
                vec![files[at].clone()]
            }
        };
        let bounds = inputs
            .iter()
            .map(|f| (&f.meta.smallest, &f.meta.largest))
            .reduce(|(lo, hi), (s, l)| (lo.min(s), hi.max(l)))
            .map(|(lo, hi)| (lo.clone(), hi.clone()));
        bounds.map(|(lo, hi)| {
            let next = self.overlapping(level + 1, &lo, &hi);
            let bottom = (level + 2..NUM_LEVELS).all(|l| self.overlapping(l, &lo, &hi).is_empty());
            Compaction {
                level,
                inputs,
                next,
                bottom,
            }
        })
    }
}
