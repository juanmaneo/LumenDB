use crate::{Index, NodeId, Term};
use std::fmt;

/// Why a log operation was rejected.
///
/// Kept structured (formatted only in `Display`) so that error paths do no
/// string formatting: this keeps the kani proof of `Log::append` tractable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    /// `index` is past the last entry.
    BeyondLast { index: Index, last: Index },
    /// The range `(from, to]` is not inside the log.
    InvalidRange { from: Index, to: Index, last: Index },
    /// A batch starting at `index` would leave a gap (or starts at 0).
    NotContiguous { index: Index, last: Index },
    /// Entry `(index, term)` does not follow `(prev_index, prev_term)`.
    DoesNotFollow {
        index: Index,
        term: Term,
        prev_index: Index,
        prev_term: Term,
    },
    /// Appending would truncate committed entries.
    TruncatesCommitted,
    /// A snapshot at `index` does not move the base `base` forward.
    NotAboveBase { index: Index, base: Index },
    /// The configuration entry at `index` does not hold a valid voter list.
    BadConfig { index: Index },
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            LogError::BeyondLast { index, last } => write!(f, "index {index} beyond last {last}"),
            LogError::InvalidRange { from, to, last } => write!(f, "range ({from},{to}] invalid, last={last}"),
            LogError::NotContiguous { index, last } => write!(f, "entry index {index} not contiguous (last={last})"),
            LogError::DoesNotFollow {
                index,
                term,
                prev_index,
                prev_term,
            } => write!(
                f,
                "entry ({index}, term {term}) does not follow ({prev_index}, term {prev_term})"
            ),
            LogError::TruncatesCommitted => write!(f, "append would truncate committed entries"),
            LogError::NotAboveBase { index, base } => write!(f, "snapshot at {index} is not above the base {base}"),
            LogError::BadConfig { index } => write!(f, "configuration entry {index} holds no valid voter list"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Durable storage failed (I/O error, corruption); the node must stop.
    #[error("storage: {0}")]
    Storage(#[from] StorageError),

    /// Entries that would break the log invariants or a committed prefix.
    #[error("log inconsistency: {0}")]
    LogInconsistency(#[source] LogError),
    /// This node is not in its own voter set.
    #[error("node not in peer set")]
    NotConfigured,
    /// A membership change the leader refuses: the reason.
    #[error("membership change refused: {0}")]
    BadConfig(&'static str),
    /// Proposal sent to a non-leader; carries the known leader, if any.
    #[error("not leader (leader hint: {0:?})")]
    NotLeader(Option<NodeId>),
    /// The leader cannot take this now, retry shortly: a linearizable read
    /// or a membership change needs an entry of its own term committed (one
    /// is on its way), and while it hands leadership over it takes no writes.
    #[error("the leader is not ready (no entry of its term committed yet, or handing over), retry")]
    NotReady,
    /// A leadership transfer that was refused, or that the target did not
    /// complete: the reason.
    #[error("leadership transfer failed: {0}")]
    Transfer(&'static str),
    /// A snapshot the node cannot take: the reason.
    #[error("bad snapshot: {0}")]
    BadSnapshot(&'static str),
    /// Bytes that are not a message: the reason (see [`crate::wire`]).
    #[error("malformed message: {0}")]
    BadMessage(&'static str),
    /// Bytes that are not a message, as the decoder found them.
    #[error("malformed message")]
    Decode(#[source] flashkv::Error),
    /// A [`crate::Server`] call that did not finish in time.
    #[error("timed out")]
    Timeout,
    /// The [`crate::Server`] was shut down, or stopped on a storage error.
    #[error("the server has stopped")]
    Stopped,
}

/// Durable storage failures, including their original I/O or flashkv cause.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Flashkv(#[from] flashkv::Error),
    #[error("corrupt raft.state: wrong size {actual}, expected {expected}")]
    StateSize { actual: usize, expected: usize },
    #[error("corrupt raft.state: copies disagree")]
    StateCopiesDisagree,
    #[error("corrupt raft.state: both copies damaged")]
    StateCopiesDamaged,
    #[error("unknown entry kind {kind}")]
    UnknownEntryKind { kind: u8 },
    #[error("missing raft-{generation:06}.log")]
    MissingLog { generation: u64 },
    #[error("missing snapshot at index {index}")]
    MissingSnapshot { index: Index },
    #[error("snapshot at index {index} is damaged or is not the one raft.state names")]
    DamagedSnapshot { index: Index },
    #[error("the log base {base} does not match the snapshot index {snapshot}")]
    SnapshotBaseMismatch { base: Index, snapshot: Index },
}

impl StorageError {
    /// Finds the original I/O error, including one nested inside flashkv.
    pub fn io_error(&self) -> Option<&std::io::Error> {
        find_io_error(self)
    }
}

impl Error {
    /// Finds the original I/O error without discarding its kind or OS code.
    pub fn io_error(&self) -> Option<&std::io::Error> {
        find_io_error(self)
    }
}

pub(crate) fn find_io_error<'a>(mut error: &'a (dyn std::error::Error + 'static)) -> Option<&'a std::io::Error> {
    let mut original = None;
    loop {
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            original = Some(io);
        }
        match error.source() {
            Some(source) => error = source,
            None => return original,
        }
    }
}

/// A worker unwound. Panic payloads are not error sources; recognizable
/// string payloads are retained for diagnostics, other payloads are marked.
#[derive(Debug, thiserror::Error)]
#[error("worker panicked: {message}")]
pub struct WorkerPanic {
    pub message: String,
}

impl WorkerPanic {
    pub(crate) fn from_payload(payload: &(dyn std::any::Any + Send)) -> Self {
        let message = if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else if let Some(message) = payload.downcast_ref::<&'static str>() {
            (*message).to_owned()
        } else {
            "non-string panic payload".to_owned()
        };
        Self { message }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Storage(StorageError::Io(e))
    }
}

impl From<flashkv::Error> for Error {
    fn from(e: flashkv::Error) -> Self {
        Error::Storage(StorageError::Flashkv(e))
    }
}

pub type Result<T> = std::result::Result<T, Error>;
