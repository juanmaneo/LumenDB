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

/// Test helper: Debug rendering of the error in `r` (panics on `Ok`).
#[cfg(test)]
pub(crate) fn err_kind<T: std::fmt::Debug>(r: Result<T>) -> String {
    format!("{:?}", r.unwrap_err())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    #[test]
    fn display_source_and_from() {
        let io: Error = io::Error::other("boom").into();
        assert!(io.to_string().contains("boom"));
        assert!(io.source().is_some());
        let bad = Error::BadMagic(0xdead_beef);
        assert!(bad.to_string().contains("0xdeadbeef"));
        assert!(bad.source().is_none());
        let m = Error::Malformed { offset: 42, what: "x" };
        assert_eq!(m.to_string(), "malformed capture at byte 42: x");
        assert!(format!("{m:?}").contains("Malformed"));
    }
}
