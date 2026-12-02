//! Optimistic transactions (FoundationDB-style): reads come from a snapshot
//! (plus the transaction's own buffered writes), writes are buffered, and
//! commit atomically checks that nothing read was overwritten since the
//! snapshot before applying the batch — serializable without read locks.

use crate::batch::WriteBatch;
use crate::db::{Db, Snapshot};
use crate::error::Result;
use std::collections::BTreeMap;

pub struct Transaction<'a> {
    db: &'a Db,
    snapshot: Snapshot,
    reads: Vec<Vec<u8>>,
    local: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    batch: WriteBatch,
}

impl<'a> Transaction<'a> {
    pub(crate) fn new(db: &'a Db, snapshot: Snapshot) -> Self {
        Transaction {
            db,
            snapshot,
            reads: Vec::new(),
            local: BTreeMap::new(),
            batch: WriteBatch::new(),
        }
    }

    /// Read `key` as of the snapshot, seeing this transaction's own writes.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(v) = self.local.get(key) {
            return Ok(v.clone());
        }
        let v = self.db.get_seq(key, self.snapshot.sequence())?;
        self.reads.push(key.to_vec());
        Ok(v)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> &mut Self {
        self.local.insert(key.to_vec(), Some(value.to_vec()));
        self.batch.put(key, value);
        self
    }

    pub fn delete(&mut self, key: &[u8]) -> &mut Self {
        self.local.insert(key.to_vec(), None);
        self.batch.delete(key);
        self
    }

    pub fn read_sequence(&self) -> u64 {
        self.snapshot.sequence()
    }

    /// Apply all writes atomically, or fail with `Error::Conflict`.
    pub fn commit(self) -> Result<()> {
        self.db.commit(self.snapshot.sequence(), &self.reads, &self.batch)
    }

    /// Discard the transaction (same as dropping it).
    pub fn rollback(self) {}
}
