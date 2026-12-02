//! Error type shared by every tsvdb module.

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Malformed line protocol (1-based line number).
    #[error("line {line}: {source}")]
    Parse {
        line: usize,
        #[source]
        source: crate::lineproto::ParseError,
    },
    /// A programmatically constructed point failed validation.
    #[error("invalid point: {0}")]
    Validation(#[from] crate::lineproto::ValidationError),
    /// A field was written with a type different from its first write.
    #[error("schema conflict: {0}")]
    Schema(String),
    /// Stored data failed validation.
    #[error("corrupt data: {0}")]
    Corrupt(String),
    /// A file with the WAL suffix has an invalid generation number.
    #[error("invalid WAL filename {name:?}: {source}")]
    WalName {
        /// The directory entry that could not be parsed.
        name: String,
        /// The original generation parsing failure.
        #[source]
        source: std::num::ParseIntError,
    },
    /// A WAL record contains incompatible column bodies.
    #[error(transparent)]
    WalRecord(Box<WalRecordError>),
    /// Invalid query.
    #[error("invalid query: {0}")]
    Query(String),
    /// Storage engine failure.
    #[error("storage: {0}")]
    Kv(#[from] flashkv::Error),
    /// A worker unwound instead of completing its operation (not recoverable
    /// with an aborting panic strategy).
    #[error("{0} worker panicked")]
    WorkerPanic(&'static str),
    /// A deferred failure after an acknowledged, durable write.
    #[error(transparent)]
    Background(std::sync::Arc<BackgroundError>),
}

/// Shared context for a deferred failure. The transparent [`Error::Background`]
/// delegates through this wrapper so its source is the original [`Error`], not
/// the `Arc`, preserving downcasts without another allocation.
#[derive(Debug, thiserror::Error)]
#[error("background: {0}")]
pub struct BackgroundError(#[source] pub Error);

/// WAL decoding context retaining the original column error as its source.
#[derive(Debug, thiserror::Error)]
#[error("corrupt data: record of the log: {0}")]
pub struct WalRecordError(#[source] pub Error);

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Kv(e.into())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
