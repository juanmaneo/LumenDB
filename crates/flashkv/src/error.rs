//! Error type shared by every flashkv module.

use std::fmt;
use std::io;
use std::sync::Arc;

#[derive(Debug)]
pub enum Error {
    /// Underlying I/O failure (disk, permissions, injected fault...).
    Io(io::Error),
    /// Persistent data failed validation (bad CRC, bad framing, bad magic).
    Corruption(String),
    /// Caller supplied an invalid argument.
    InvalidInput(String),
    /// Optimistic transaction lost a read/write race.
    Conflict(String),
    /// A previous write or background flush/compaction failed; the database
    /// refuses further writes until reopened (LevelDB's sticky `bg_error_`).
    /// Holds the first failure, shared because an `io::Error` cannot be cloned.
    Background(Arc<Error>),
}

impl Error {
    pub(crate) fn corruption(msg: impl Into<String>) -> Self {
        Error::Corruption(msg.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "io error: {e}"),
            Error::Corruption(m) => write!(f, "corruption: {m}"),
            Error::InvalidInput(m) => write!(f, "invalid input: {m}"),
            Error::Conflict(m) => write!(f, "transaction conflict: {m}"),
            Error::Background(e) => write!(f, "background error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Background(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;
