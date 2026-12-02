//! Atomic write batches (LevelDB `WriteBatch`).
//!
//! The in-memory representation *is* the WAL encoding, so committing a batch
//! is a single append: `seq: u64le | count: varint | ops...` where each op is
//! `0 | lp(key)` (delete) or `1 | lp(key) | lp(value)` (put).

use crate::codec::Decoder;
use crate::error::{Error, Result};
use crate::varint::{put_len_prefixed, put_uvarint64};

const DEL: u8 = 0;
const PUT: u8 = 1;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteBatch {
    rep: Vec<u8>,
    count: usize,
}

/// One decoded operation: `value == None` is a deletion.
pub type Op<'a> = (&'a [u8], Option<&'a [u8]>);

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> &mut Self {
        self.rep.push(PUT);
        put_len_prefixed(&mut self.rep, key);
        put_len_prefixed(&mut self.rep, value);
        self.count += 1;
        self
    }

    pub fn delete(&mut self, key: &[u8]) -> &mut Self {
        self.rep.push(DEL);
        put_len_prefixed(&mut self.rep, key);
        self.count += 1;
        self
    }

    /// Number of operations.
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn clear(&mut self) {
        self.rep.clear();
        self.count = 0;
    }

    /// Encoded size in bytes (what the WAL will store).
    pub fn approximate_size(&self) -> usize {
        self.rep.len() + 18
    }

    /// Operations in insertion order.
    pub fn ops(&self) -> impl Iterator<Item = Op<'_>> + '_ {
        // The encoding is valid by construction: `put` and `delete` are the only
        // writers. Untrusted bytes go through `decode`, which validates them.
        let mut d = Decoder::new(&self.rep);
        std::iter::from_fn(move || {
            if d.is_done() {
                return None;
            }
            let kind = d.u8();
            let key = d.lp();
            let value = (kind == PUT).then(|| d.lp());
            Some((key, value))
        })
    }

    pub(crate) fn encode(&self, seq: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.approximate_size());
        out.extend_from_slice(&seq.to_le_bytes());
        put_uvarint64(&mut out, self.count as u64);
        out.extend_from_slice(&self.rep);
        out
    }

    /// Decode a WAL payload into `(first_seq, batch)`, validating every op.
    pub(crate) fn decode(payload: &[u8]) -> Result<(u64, WriteBatch)> {
        let mut d = Decoder::new(payload);
        let seq = d.u64();
        let encoded_count = d.varint();
        #[cfg(target_pointer_width = "64")]
        let count = encoded_count as usize;
        #[cfg(not(target_pointer_width = "64"))]
        let count = usize::try_from(encoded_count)
            .map_err(|_| Error::corruption("write batch operation count exceeds address space"))?;
        d.finish("write batch header")?;
        let rep = d.bytes(d.remaining());
        validate(rep, count)?;
        Ok((
            seq,
            WriteBatch {
                rep: rep.to_vec(),
                count,
            },
        ))
    }
}

/// Sequence numbers bound to an immutable batch, consecutive from `first`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeqRange<'a> {
    pub(crate) batch: &'a WriteBatch,
    first: u64,
    count: u64,
}

impl<'a> SeqRange<'a> {
    /// The range for `batch` starting at `first`, or `None` if it overflows `u64`.
    pub fn for_batch(first: u64, batch: &'a WriteBatch) -> Option<Self> {
        // usize is at most 64 bits on every supported target, so this widening is lossless.
        let count = batch.len() as u64;
        first.checked_add(count.saturating_sub(1))?;
        Some(Self { batch, first, count })
    }

    /// Last sequence number. For an empty range this is `first`, so callers
    /// skip empty batches.
    pub fn last(&self) -> u64 {
        self.first + self.count.saturating_sub(1)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = u64> {
        let first = self.first;
        (0..self.count).map(move |i| first + i)
    }
}

fn validate(rep: &[u8], count: usize) -> Result<()> {
    let mut d = Decoder::new(rep);
    let mut seen = 0usize;
    while !d.is_done() {
        match d.u8() {
            PUT => {
                d.lp();
                d.lp();
            }
            DEL => {
                d.lp();
            }
            kind => return Err(Error::corruption(format!("unknown batch op {kind}"))),
        }
        seen += 1;
    }
    d.finish("write batch")?;
    if seen != count {
        return Err(Error::corruption("write batch count mismatch"));
    }
    Ok(())
}
