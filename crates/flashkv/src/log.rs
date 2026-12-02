//! CRC-framed record log, shared by the WAL and the manifest.
//!
//! Record = `masked_crc32c(len ++ payload): u32le | len: u32le | payload`.
//! A hardware crash can leave a torn tail; [`parse`] returns the longest
//! valid prefix and where it ends, and [`tail`] tells a torn tail (a write
//! that never completed, so was never acknowledged: safe to drop) from
//! corruption (a bit flip or bad sector in data that may have been
//! acknowledged: never silently dropped). This is the storage fault model of
//! TigerBeetle and of protocol-aware recovery (Alagappan et al., FAST '18).

use crate::crc::masked_crc;
use crate::env::WritableFile;
use crate::error::{Error, Result};

pub const HEADER: usize = 8;

/// Append the framing of `payload` to `out`.
pub fn frame(out: &mut Vec<u8>, payload: &[u8]) {
    let len = (payload.len() as u32).to_le_bytes();
    out.extend_from_slice(&masked_crc(&len, payload).to_le_bytes());
    out.extend_from_slice(&len);
    out.extend_from_slice(payload);
}

/// Every intact record of `buf` in order, plus the byte offset where the
/// valid prefix ends (`== buf.len()` when the log is clean).
pub fn parse(buf: &[u8]) -> (Vec<&[u8]>, usize) {
    let mut out = Vec::new();
    let mut pos = 0;
    while buf.len() - pos >= HEADER {
        let crc = u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
        let len_bytes = &buf[pos + 4..pos + 8];
        let len = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
        let body = pos + HEADER;
        if len > buf.len() - body || masked_crc(len_bytes, &buf[body..body + len]) != crc {
            break;
        }
        out.push(&buf[body..body + len]);
        pos = body + len;
    }
    (out, pos)
}

/// What follows the valid prefix of a log, see [`tail`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
    /// Every byte belongs to an intact record.
    Clean,
    /// An incomplete last record, or zero fill: a write cut short by a crash.
    Torn,
    /// A complete record with a bad checksum, or intact records after a bad
    /// one: the data was damaged after it was written.
    Corrupt,
}

/// Classifies the bytes of `buf` after `end`, the valid prefix returned by
/// [`parse`].
///
/// A crash can only tear the last write, and a torn write is a prefix of a
/// record (or zeros where the file system extended the file before the data
/// landed). So a bad record whose declared length fits in the file, or any
/// intact record further on, means corruption. A bit flip in a length field
/// can make a damaged record look incomplete: further records still give it
/// away, and for the last record of the file the checksum is tried with the
/// length of the bytes actually there. Only a flipped length in a last record
/// followed by zero fill still passes for a torn write.
pub fn tail(buf: &[u8], end: usize) -> Tail {
    let rest = &buf[end..];
    if rest.is_empty() {
        return Tail::Clean;
    }
    if rest.iter().all(|&b| b == 0) {
        return Tail::Torn;
    }
    let complete = rest.len() >= HEADER && {
        let crc = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]);
        let declared = u32::from_le_bytes([rest[4], rest[5], rest[6], rest[7]]) as usize;
        let actual = rest.len() - HEADER;
        declared <= actual || masked_crc(&(actual as u32).to_le_bytes(), &rest[HEADER..]) == crc
    };
    if complete || (1..rest.len()).any(|i| !parse(&rest[i..]).0.is_empty()) {
        Tail::Corrupt
    } else {
        Tail::Torn
    }
}

/// [`parse`] for recovery: a torn tail is dropped, corruption is an error
/// naming `what` and the offset, so acknowledged data is never lost silently.
pub fn parse_checked<'a>(buf: &'a [u8], what: &str) -> Result<Vec<&'a [u8]>> {
    let (records, end) = parse(buf);
    match tail(buf, end) {
        Tail::Corrupt => Err(Error::corruption(format!("{what}: damaged record at offset {end}"))),
        Tail::Clean | Tail::Torn => Ok(records),
    }
}

/// Append-only record writer over a [`WritableFile`].
pub struct LogWriter {
    file: Box<dyn WritableFile>,
    buf: Vec<u8>,
    size: u64,
}

impl LogWriter {
    pub fn new(file: Box<dyn WritableFile>) -> Self {
        LogWriter {
            file,
            buf: Vec::new(),
            size: 0,
        }
    }

    /// Append one record with a single write; `sync` makes it durable.
    pub fn add(&mut self, payload: &[u8], sync: bool) -> Result<()> {
        self.buf.clear();
        frame(&mut self.buf, payload);
        self.file.append(&self.buf)?;
        self.size += self.buf.len() as u64;
        if sync {
            self.file.sync()?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        Ok(self.file.sync()?)
    }

    /// Bytes written so far.
    pub fn size(&self) -> u64 {
        self.size
    }
}
