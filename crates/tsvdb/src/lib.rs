//! tsvdb: columnar time-series database on top of flashkv, inspired by
//! InfluxDB v3 (IOx).
//!
//! - Writes arrive as line protocol ([`lineproto`]), are turned into typed
//!   columns, made durable in a write-ahead log of their own, and land in an
//!   in-memory write buffer.
//! - Each measurement + tag set is a series ([`tags`]); each (series, field)
//!   is a typed column.
//! - The buffer is flushed into immutable columnar chunks ([`chunk`]:
//!   delta-of-delta timestamps, Gorilla XOR floats) keyed by hour partition
//!   ([`partition`]).
//! - [`compact`] merges partitions in the background from a snapshot with one
//!   atomic batch, so reads are never blocked, and rolls data up (downsampling).
//! - [`query`] evaluates range scans and sum/count/min/max/mean/first/last
//!   aggregates (from the statistics of whole chunks where it can), optionally per calendar-aligned time window with a fill for
//!   empty ones, the latest point of each series, and top-N (e.g. the
//!   heaviest pcap flows). [`time`] reads durations and dates.
//! - [`retain`] drops the partitions older than a time to live.

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub(crate) mod agg;
pub(crate) mod batch;
pub(crate) mod buffer;
pub mod chunk;
pub mod compact;
pub mod db;
pub mod error;
pub(crate) mod fast;
pub(crate) mod hash;
pub mod lineproto;
pub(crate) mod par;
pub mod partition;
pub mod query;
pub mod retain;
pub mod tags;
pub mod time;

pub use db::{capture_points, Db, DbOptions, DbStats};
pub use error::{Error, Result};
pub use lineproto::{FieldType, FieldValue, Point};
pub use query::{Agg, Align, Fill, Query, Row};
