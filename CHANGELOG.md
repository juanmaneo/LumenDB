# Changelog

All notable changes to LumenDB are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-12-05

- [flashkv] Skip directory fsync on Windows
- [flashkv] Build on Windows: positional reads via seek_read

## [0.2.0] - 2026-12-04

### Fixed

- Flashkv retains keys when flushing at the maximum sequence number and
  rejects sequence or file-number overflow during writes and recovery.
- Flashkv propagates filesystem metadata, directory-entry and crash-simulation
  errors rather than hiding them. Flashkv and tsvdb retain the original typed
  cause of sticky errors.
- Invalid internal state and unavailable worker resources return errors rather
  than calling production `unwrap` or `expect`.
- Retention and snapshot dumps check sticky failures before reading metadata,
  including when the database is empty.
- Tsvdb rejects exhausted WAL generations during recovery instead of panicking
  or wrapping to generation zero.

### Changed

- The `pcapfast` package is published as `lumen-pcapfast`, like the other
  crates. The code keeps the short name through `package = "lumen-pcapfast"`.
- The `tsvdb` package is published as `lumen-tsvdb`, like the other crates.
  The code keeps the short name through `package = "lumen-tsvdb"`.
- Flashkv tests now exercise public APIs from `tests/`; production code forbids
  unsafe code and denies Clippy's unwrap, expect and panic lints.
- CPU tests exercise available CRC engines through their public API against
  an independent bitwise reference. CRC constants and tables remain compile-time
  calculations. Tsvdb codec, query, retention, compaction, dump and fill checks
  are moving to public-API integration tests. Fault-injection tests cover WAL
  rollback across every column type and preservation of untouched columns.
- Low-level flashkv API changes: `WriteBatch::ops()` returns an iterator;
  `Memtable::apply()` takes a validated `SeqRange` bound to its batch;
  `Error::Background` contains `Arc<BackgroundError>` rather than a string,
  and `Db::background_error()` returns `Option<Arc<BackgroundError>>`.
  `BackgroundError` retains the original error and exposes it through `source()`.
- Libraries use `thiserror`; `anyhow` is confined to binary entry points.
  Raft storage, transport, server and simulation failures retain typed causes.
  `StateMachine` has an associated error type and fallible snapshots;
  `Server<E>` carries state-machine failures without converting them to strings.
- Line-protocol parsing and point validation return typed errors, including
  numeric parse causes. `Error::Parse` exposes `source` instead of `msg`.
- `Compactor::start`, `Compactor::stop` and `ClientServer::stop` return errors
  for worker startup or shutdown failures.

## [0.1.0] - 2026-11-10

Initial release: a pure-Rust workspace, with no dependency beyond `memmap2`
and `parking_lot`, 100% line and region test coverage, kani proofs of the
core invariants, and fault-injection tests that sweep every fault point.

### Added

- `lumen-cpu`: the portability layer. SSE4.2, PCLMULQDQ and NEON instruction
  traits with a plain-Rust fallback; CRC32C by the corsix/fast-crc32 fusion
  (16 GB/s on one Zen 3 core).
- `lumen-flashkv`: the crash-safe ordered key-value store, an LSM in the
  style of LevelDB: WAL, memtable, SSTables, leveled compaction, MVCC
  snapshots, sticky errors, torn-tail recovery.
- `lumen-raft`: Raft (pre-vote, ReadIndex, single-server membership changes),
  SWIM membership and Lamport clocks, checked by a deterministic VOPR-style
  simulation over hundreds of seeds.
- `pcapfast`: the zero-copy multithreaded pcap / pcapng parser: 36 Mpkt/s on
  16 threads, torn tails reported, not fatal.
- `tsvdb`: the columnar time-series database on flashkv: Gorilla chunks,
  line-protocol writes, `--every` windows, fills, top-N, retention, rollups,
  statistics-only answers for whole chunks. Single-writer ingestion of
  598,000 rows/s against QuestDB's 262,000 on the same machine.
- `lumen-cluster`: a tsvdb replicated by Raft, with a line-based TCP client
  that follows the leader and retries only what cannot have been applied.
- `lumen-bench`: the command line: generate, ingest, query, benchmark.

Known limits: the wire has authentication but no encryption (put a tunnel in
front of it), and the SQL of a server like QuestDB (joins, value filters) is
out of scope.
