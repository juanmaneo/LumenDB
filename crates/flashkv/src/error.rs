//! Error type shared by every flashkv module.

use std::io;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Underlying I/O failure (disk, permissions, injected fault...).
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    /// Persistent data failed validation (bad CRC, bad framing, bad magic).
    #[error("corruption: {0}")]
    Corruption(String),
    /// Caller supplied an invalid argument.
    #[error("invalid input: {0}")]
    InvalidInput(String),
    /// Optimistic transaction lost a read/write race.
    #[error("transaction conflict: {0}")]
    Conflict(String),
    /// A previous write or background flush/compaction failed; the database
    /// refuses further writes until reopened (LevelDB's sticky `bg_error_`).
    /// Holds the first failure, shared because an `io::Error` cannot be cloned.
    #[error(transparent)]
    Background(Arc<BackgroundError>),
}

/// Shared sticky failure whose source remains the original error, not its `Arc`.
#[derive(Debug, thiserror::Error)]
#[error("background error: {0}")]
pub struct BackgroundError(#[source] pub Error);

impl Error {
    pub(crate) fn corruption(msg: impl Into<String>) -> Self {
        Error::Corruption(msg.into())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
