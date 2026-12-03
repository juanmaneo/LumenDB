//! Raft log: entries indexed from 1, virtual sentinel at 0 (term 0).
//!
//! After a snapshot the log starts at a *base* `(base_index, base_term)`, the
//! last entry the snapshot covers: entries up to the base are gone, and the
//! first entry held has index `base_index + 1`. The base plays the part of the
//! sentinel, with `(0, 0)` for a log that was never compacted.
//!
//! Invariants, preserved by every mutating method (`append` is atomic: on
//! `Err` the log is unchanged):
//! - indices are contiguous starting at `base_index + 1`:
//!   `get(i).map(|e| e.index) == Some(i)` for every `base_index < i <= last_index()`,
//!   and `last_index() == base_index + len()`;
//! - terms are non-decreasing: `term_at(i) <= term_at(i + 1)`, from the base on;
//! - `term_at(base_index) == Some(base_term)` (sentinel), `term_at(i) == None`
//!   for `i < base_index` (compacted) and for `i > last_index()`;
//! - the cluster configuration follows the entries: `voters()` is the list in
//!   the last [`EntryKind::Config`] entry held, or the base's list when there
//!   is none. Truncation, appends and snapshots keep it so, and a config entry
//!   that holds no valid voter list is never accepted.

use crate::error::{Error, LogError, Result};
use crate::{Index, NodeId, Term};

/// What an entry means to the protocol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EntryKind {
    /// Application data (or, with empty data, a leader's no-op).
    #[default]
    Normal,
    /// The voter set the cluster uses from this entry on, in effect as soon
    /// as it is in the log, committed or not (Raft thesis section 4.1). The
    /// data is the whole set, see [`encode_voters`]. The application has
    /// nothing to apply for it.
    Config,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub index: Index,
    pub term: Term,
    pub kind: EntryKind,
    pub data: Vec<u8>,
}

/// A voter set as the data of a config entry: the ids in ascending order, 8
/// bytes each.
pub fn encode_voters(voters: &[NodeId]) -> Vec<u8> {
    voters.iter().flat_map(|v| v.to_le_bytes()).collect()
}

/// The voters in `data`; `None` unless it is [`encode_voters`] of a non-empty,
/// strictly ascending list.
pub fn decode_voters(data: &[u8]) -> Option<Vec<NodeId>> {
    let (chunks, rest) = data.as_chunks::<8>();
    if chunks.is_empty() | !rest.is_empty() {
        return None;
    }
    let ids: Vec<NodeId> = chunks.iter().map(|c| NodeId::from_le_bytes(*c)).collect();
    ids.windows(2).all(|w| w[0] < w[1]).then_some(ids)
}

impl LogEntry {
    /// An application entry.
    pub fn new(index: Index, term: Term, data: Vec<u8>) -> Self {
        LogEntry {
            index,
            term,
            kind: EntryKind::Normal,
            data,
        }
    }

    /// A configuration entry: from here on the voters are `voters`, which
    /// must be non-empty and ascending.
    pub fn config(index: Index, term: Term, voters: &[NodeId]) -> Self {
        LogEntry {
            index,
            term,
            kind: EntryKind::Config,
            data: encode_voters(voters),
        }
    }

    /// The voters of a valid configuration entry.
    pub fn voters(&self) -> Option<Vec<NodeId>> {
        match self.kind {
            EntryKind::Config => decode_voters(&self.data),
            EntryKind::Normal => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Log {
    entries: Vec<LogEntry>,
    base_index: Index,
    base_term: Term,
    /// The configuration at the base (empty: none known).
    base_voters: Vec<NodeId>,
    /// The configuration entries held, as `(index, voters)`, ascending.
    configs: Vec<(Index, Vec<NodeId>)>,
}

impl Log {
    pub fn new() -> Self {
        Log::default()
    }

    /// An empty log that starts after the snapshot `(base_index, base_term)`,
    /// whose configuration was `voters` (empty: none known).
    pub fn with_base(base_index: Index, base_term: Term, voters: Vec<NodeId>) -> Self {
        Log {
            base_index,
            base_term,
            base_voters: voters,
            ..Log::default()
        }
    }

    /// Index of the last entry the log has dropped (0 if never compacted).
    pub fn base_index(&self) -> Index {
        self.base_index
    }

    /// Term of the entry at [`Log::base_index`].
    pub fn base_term(&self) -> Term {
        self.base_term
    }

    /// The configuration in effect at the end of the log: committed or not,
    /// the last configuration entry decides. Empty when the log has none and
    /// its base knows none.
    pub fn voters(&self) -> &[NodeId] {
        self.configs.last().map_or(&self.base_voters, |c| &c.1)
    }

    /// The configuration in effect at `index`, which needs entries up to it:
    /// the last configuration entry at or below it, or the base's.
    pub fn voters_at(&self, index: Index) -> &[NodeId] {
        match self.configs.iter().rfind(|c| c.0 <= index) {
            Some(c) => &c.1,
            None => &self.base_voters,
        }
    }

    /// Index of the entry that set [`Log::voters`], 0 when it is the base's.
    pub fn config_index(&self) -> Index {
        self.configs.last().map_or(0, |c| c.0)
    }

    /// Index of the last entry (the base when no entry is held); pure.
    pub fn last_index(&self) -> Index {
        self.base_index + self.entries.len() as Index
    }

    /// Term of the last entry (the base term when no entry is held); pure.
    pub fn last_term(&self) -> Term {
        self.entries.last().map_or(self.base_term, |e| e.term)
    }

    /// Term at `index`: the base term at the base (`Some(0)` for 0 on a log
    /// never compacted), `None` below it and past the end; pure.
    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.base_index {
            Some(self.base_term)
        } else {
            self.get(index).map(|e| e.term)
        }
    }

    /// Like [`Log::term_at`], but past-the-end is a `LogInconsistency` error.
    pub fn term(&self, index: Index) -> Result<Term> {
        self.term_at(index).ok_or(Error::LogInconsistency(LogError::BeyondLast {
            index,
            last: self.last_index(),
        }))
    }

    /// The entries held, in index order (`entries()[i].index == base_index + i + 1`).
    pub fn entries(&self) -> &[LogEntry] {
        &self.entries
    }

    /// The entry at `index`; `None` at or below the base and past the end.
    pub fn get(&self, index: Index) -> Option<&LogEntry> {
        let offset = index.checked_sub(self.base_index + 1)?;
        self.entries.get(offset as usize)
    }

    /// The entries with index in `(from, to]`; `from` must not be below the base.
    pub fn entries_after(&self, from: Index, to: Index) -> Result<Vec<LogEntry>> {
        if from >= to {
            return Ok(Vec::new());
        }
        if (to > self.last_index()) | (from < self.base_index) {
            return Err(Error::LogInconsistency(LogError::InvalidRange {
                from,
                to,
                last: self.last_index(),
            }));
        }
        let (lo, hi) = (from - self.base_index, to - self.base_index);
        Ok(self.entries[lo as usize..hi as usize].to_vec())
    }

    /// Checks, without mutating, that `append(entries)` would succeed: entry
    /// indices are consecutive, the first is in `base_index + 1..=last_index() + 1`,
    /// terms are non-decreasing from `term_at(first - 1)` through the batch,
    /// and every configuration entry holds a valid voter list.
    pub fn check_append(&self, entries: &[LogEntry]) -> Result<()> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        let mut prev_index = first.index.wrapping_sub(1);
        let mut prev_term = self
            .term_at(prev_index)
            .ok_or(Error::LogInconsistency(LogError::NotContiguous {
                index: first.index,
                last: self.last_index(),
            }))?;
        for e in entries {
            if e.index != prev_index.wrapping_add(1) || e.term < prev_term {
                return Err(Error::LogInconsistency(LogError::DoesNotFollow {
                    index: e.index,
                    term: e.term,
                    prev_index,
                    prev_term,
                }));
            }
            if e.kind == EntryKind::Config && decode_voters(&e.data).is_none() {
                return Err(Error::LogInconsistency(LogError::BadConfig { index: e.index }));
            }
            prev_index = e.index;
            prev_term = e.term;
        }
        Ok(())
    }

    /// Appends `entries` (Raft AppendEntries semantics), atomically.
    ///
    /// Entries already present with the same term are kept; at the first index
    /// whose term differs, the log is truncated and the rest of the batch is
    /// pushed. Fails (leaving the log untouched) if [`Log::check_append`] does.
    pub fn append(&mut self, entries: &[LogEntry]) -> Result<()> {
        self.append_with(entries, || Ok(()))
    }

    /// Validate before persistence, then apply without another fallible step.
    /// The exclusive borrow keeps the validated log unchanged during `persist`.
    pub(crate) fn append_with(&mut self, entries: &[LogEntry], persist: impl FnOnce() -> Result<()>) -> Result<()> {
        self.check_append(entries)?;
        persist()?;
        self.append_validated(entries);
        Ok(())
    }

    pub(crate) fn append_validated(&mut self, entries: &[LogEntry]) {
        if let Some(k) = self.first_conflict(entries) {
            self.truncate_after(k - 1);
            let skip = (k - entries[0].index) as usize;
            self.entries.extend_from_slice(&entries[skip..]);
            let added = entries[skip..].iter().filter_map(|e| Some((e.index, e.voters()?)));
            self.configs.extend(added);
        }
    }

    /// Index of the first entry of `entries` that is not already in the log
    /// with the same term (`None` when the whole batch is already present).
    /// `append` truncates from there; `> last_index()` means a pure append.
    pub fn first_conflict(&self, entries: &[LogEntry]) -> Option<Index> {
        entries
            .iter()
            .find(|e| self.term_at(e.index) != Some(e.term))
            .map(|e| e.index)
    }

    /// Drops every entry with index `> index`, never past the base (no-op if
    /// `index >= last_index()`).
    pub fn truncate_after(&mut self, index: Index) {
        let keep = index.min(self.last_index()).saturating_sub(self.base_index);
        self.entries.truncate(keep as usize);
        self.configs.retain(|c| c.0 <= index);
    }

    /// Moves the base to the snapshot `(index, term)`, whose configuration
    /// was `voters` (empty: none known), and which must be above the current
    /// base. If the log has the entry `index` with term `term`, the entries
    /// after it are kept; otherwise the snapshot replaces the whole log,
    /// which is left empty. Atomic.
    pub fn install_snapshot(&mut self, index: Index, term: Term, voters: Vec<NodeId>) -> Result<()> {
        self.install_snapshot_with(index, term, voters, || Ok(()))
    }

    /// Like `append_with`: no validation can fail after persistence succeeds.
    pub(crate) fn install_snapshot_with(
        &mut self,
        index: Index,
        term: Term,
        voters: Vec<NodeId>,
        persist: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if index <= self.base_index {
            return Err(Error::LogInconsistency(LogError::NotAboveBase {
                index,
                base: self.base_index,
            }));
        }
        let agrees = self.term_at(index) == Some(term);
        persist()?;
        self.entries = match agrees {
            true => self.entries.split_off((index - self.base_index) as usize),
            false => Vec::new(),
        };
        self.configs.retain(|c| agrees & (c.0 > index));
        self.base_index = index;
        self.base_term = term;
        self.base_voters = voters;
        Ok(())
    }

    /// Number of entries held (not counting the compacted ones).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::{Log, LogEntry};
    use crate::error::{Error, LogError, Result};

    /// One closure type for every persistence outcome: `append_with` and
    /// `install_snapshot_with` are generic over it, and a path that only one
    /// closure type takes is missed by the others.
    fn persist(fails: bool) -> impl FnOnce() -> Result<()> {
        move || match fails {
            true => Err(Error::NotConfigured),
            false => Ok(()),
        }
    }

    #[test]
    fn append_with_validates_persists_then_applies() {
        let mut log = Log::new();
        let gap = log.append_with(&[LogEntry::new(5, 1, vec![1])], persist(false));
        assert!(matches!(gap, Err(Error::LogInconsistency(_))), "{gap:?}");
        let failed = log.append_with(&[LogEntry::new(1, 1, vec![1])], persist(true));
        assert!(matches!(failed, Err(Error::NotConfigured)), "{failed:?}");
        assert_eq!(log, Log::new());
        log.append_with(&[LogEntry::new(1, 1, vec![1])], persist(false))
            .expect("the entry appends");
        assert_eq!(log.last_index(), 1);
    }

    #[test]
    fn install_snapshot_with_validates_persists_then_applies() {
        let mut log = Log::new();
        log.append(&[LogEntry::new(1, 1, vec![1]), LogEntry::new(2, 1, vec![2])])
            .expect("entries append");
        let before = log.clone();
        let below = log.install_snapshot_with(0, 1, vec![1], persist(false));
        assert!(
            matches!(
                below,
                Err(Error::LogInconsistency(LogError::NotAboveBase { index: 0, base: 0 }))
            ),
            "{below:?}"
        );
        let failed = log.install_snapshot_with(1, 1, vec![1], persist(true));
        assert!(matches!(failed, Err(Error::NotConfigured)), "{failed:?}");
        assert_eq!(log, before);
        // The snapshot agrees with entry 1, so entry 2 stays.
        log.install_snapshot_with(1, 1, vec![1], persist(false))
            .expect("the snapshot installs");
        assert_eq!((log.base_index, log.last_index()), (1, 2));
        // The snapshot disagrees with entry 2, so the log is emptied.
        log.install_snapshot_with(2, 3, vec![1], persist(false))
            .expect("the snapshot installs");
        assert_eq!((log.base_index, log.last_index()), (2, 2));
        assert!(log.is_empty());
    }
}
