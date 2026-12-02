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

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Kv(e.into())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    #[test]
    fn display_and_source() {
        let cases = [
            (Error::Schema("s".into()), "schema conflict: s"),
            (Error::Corrupt("c".into()), "corrupt data: c"),
            (Error::Query("q".into()), "invalid query: q"),
        ];
        for (e, want) in cases {
            assert_eq!(e.to_string(), want);
            assert!(e.source().is_none());
        }
        let parse = Error::Parse {
            line: 3,
            source: crate::lineproto::ParseError::MissingFields,
        };
        assert_eq!(parse.to_string(), "line 3: missing fields");
        assert!(parse.source().is_some());
        let validation: Error = crate::lineproto::ValidationError::EmptyMeasurement.into();
        assert_eq!(validation.to_string(), "invalid point: empty measurement");
        assert!(validation.source().is_some());
        let kv: Error = flashkv::Error::Corruption("bad".into()).into();
        assert_eq!(kv.to_string(), "storage: corruption: bad");
        assert!(kv.source().is_some());
        let io: Error = std::io::Error::other("disk").into();
        assert_eq!(io.to_string(), "storage: io error: disk");
    }
}
