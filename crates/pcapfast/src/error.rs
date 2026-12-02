//! Error type for capture parsing.

use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Underlying I/O failure (open, mmap, read).
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    /// The first bytes are neither a pcap nor a pcapng magic.
    #[error("unrecognized capture magic 0x{0:08x} (not pcap/pcapng)")]
    BadMagic(u32),
    /// Structurally invalid data at `offset` (torn tails are *not* errors).
    #[error("malformed capture at byte {offset}: {what}")]
    Malformed { offset: u64, what: &'static str },
}

pub type Result<T> = std::result::Result<T, Error>;
