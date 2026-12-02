//! Command failures with their original causes available to library callers.

use cluster::client::Code;
use std::net::{AddrParseError, SocketAddr};
use std::num::{ParseFloatError, ParseIntError};
use std::path::PathBuf;

/// The concrete parser used for a numeric command-line option.
#[derive(Debug, thiserror::Error)]
pub enum NumberParseError {
    #[error("{0}")]
    Integer(#[from] ParseIntError),
    #[error("{0}")]
    Float(#[from] ParseFloatError),
}

/// A failure returned by the public command runner.
///
/// Wrappers expose the wrapped error itself through `source()`. Combined
/// failures expose their primary cause through `source()` and retain the
/// secondary cause in a public field, including any nested combinations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Format(#[from] std::fmt::Error),
    #[error("{0}")]
    FlashKv(#[from] flashkv::Error),
    #[error("{0}")]
    Capture(#[from] pcapfast::Error),
    #[error("{0}")]
    Tsdb(#[from] tsvdb::Error),
    #[error("{0}")]
    Raft(#[from] raft::Error),
    #[error("{0}")]
    Cluster(#[from] cluster::Error),

    #[error("--{flag} needs a value")]
    MissingFlagValue { flag: String },
    #[error("unknown flag --{flag}")]
    UnknownFlag { flag: String },
    #[error("missing --{flag}")]
    MissingFlag { flag: String },
    #[error("missing {argument}")]
    MissingArgument { argument: String },
    #[error("--{flag}: invalid number {value:?}")]
    InvalidNumber {
        flag: String,
        value: String,
        #[source]
        source: NumberParseError,
    },
    #[error("--{flag}: invalid time {value:?}")]
    InvalidTime { flag: String, value: String },
    #[error("--{flag}: invalid duration {value:?}")]
    InvalidDuration { flag: String, value: String },
    #[error("{flag}: bad address {value:?}")]
    InvalidAddress {
        flag: String,
        value: String,
        #[source]
        source: AddrParseError,
    },
    #[error("{flag}: invalid node id {value:?}")]
    InvalidNodeId {
        flag: String,
        value: String,
        #[source]
        source: ParseIntError,
    },
    #[error("unknown format {format:?}")]
    UnknownCaptureFormat { format: String },
    #[error("--where expects tag=value, got {value:?}")]
    InvalidTagFilter { value: String },
    #[error("unknown aggregate {value:?}")]
    UnknownAggregate { value: String },
    #[error("unknown alignment {value:?}")]
    UnknownAlignment { value: String },
    #[error("unknown fill {value:?}")]
    UnknownFill { value: String },
    #[error("--peer expects ID=ADDR, got {value:?}")]
    InvalidPeer { value: String },
    #[error("--keep must be more than 0")]
    NonPositiveRetention,
    #[error("--hosts, --hours and --interval must be more than 0")]
    NonPositiveWorkload { hosts: u32, hours: u16, interval: i64 },
    #[error("--replicas must be between 1 and 64")]
    InvalidReplicaCount { replicas: u64 },
    #[error("--nodes must be between 1 and 7")]
    InvalidNodeCount { nodes: u64 },
    #[error("unknown client command {command:?}")]
    UnknownClientCommand { command: String },
    #[error("unknown command {command:?}\n\n{}", crate::USAGE)]
    UnknownCommand { command: String },

    #[error("no CRC32C engines available")]
    NoCrcEngines,
    #[error("{engine}: CRC32C of {size} bytes is {actual:#010x}, the portable one {expected:#010x}")]
    CrcMismatch {
        engine: &'static str,
        size: usize,
        actual: u32,
        expected: u32,
    },
    #[error("no parse timings were recorded")]
    NoParseTimings,
    #[error("no parse median was recorded")]
    NoParseMedian,
    #[error("no benchmark timings were recorded")]
    NoBenchmarkTimings,
    #[error("no benchmark median was recorded")]
    NoBenchmarkMedian,
    #[error("no benchmark runs were recorded")]
    NoBenchmarkRuns,
    #[error("{report}regression: best wall-clock {mpps:.2} Mpkt/s is below --min-mpps {minimum}")]
    ParseRegression { report: String, mpps: f64, minimum: f64 },
    /// The source chain follows the first failed seed; every other seed's
    /// original failure is retained in `additional`.
    #[error("{report}")]
    SimulationFailures {
        report: Box<str>,
        #[source]
        primary: raft::sim::Error,
        additional: Box<[raft::sim::Error]>,
    },

    #[error("no leader was elected in time")]
    LeaderElectionTimeout,
    #[error("nodes did not apply the replicated log in time")]
    ReplicationTimeout,
    #[error("replicated nodes do not hold the same data")]
    ReplicatedDataMismatch,
    #[error("no leader was elected after the failover in time")]
    FailoverElectionTimeout,
    #[error("surviving nodes did not apply the failover write in time")]
    FailoverReplicationTimeout,
    #[error("surviving nodes do not hold the same data")]
    FailoverDataMismatch,
    #[error("removing demo directory {}: {source}", .path.display())]
    DemoCleanup {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("announcing node: {source}")]
    AnnounceNode {
        #[source]
        source: Box<Error>,
    },
    #[error("cannot spawn tsdb-bench writer {writer}: {source}")]
    WriterSpawn {
        writer: usize,
        #[source]
        source: std::io::Error,
    },
    #[error("tsdb-bench writer {writer}: {source}")]
    WriterWrite {
        writer: usize,
        #[source]
        source: tsvdb::Error,
    },
    #[error("tsdb-bench writer {writer} panicked: {message}")]
    WriterPanic { writer: usize, message: String },
    #[error("{primary}; additionally: {secondary}")]
    Combined {
        #[source]
        primary: Box<Error>,
        secondary: Box<Error>,
    },

    /// A remote error is already wire-protocol data, not a local error source.
    #[error("{} {text}", .code.name())]
    RemoteReply { code: Code, text: String },
    #[error("unexpected reply: {reply}")]
    UnexpectedReply { reply: cluster::Reply },
    #[error("{address}: {source}")]
    NodeRequest {
        address: SocketAddr,
        #[source]
        source: Box<Error>,
    },
    /// `source` contains every failed node, joined with `Combined` as needed.
    #[error("{failed} of {total} nodes failed:\n{report}")]
    NodesFailed {
        failed: usize,
        total: usize,
        report: String,
        #[source]
        source: Box<Error>,
    },
    #[error("{source}")]
    InvalidRetentionReply {
        value: String,
        #[source]
        source: ParseIntError,
    },
}
