# lumen-cluster

A [lumen-tsvdb](https://crates.io/crates/lumen-tsvdb) replicated by
[lumen-raft](https://crates.io/crates/lumen-raft), part of
[LumenDB](https://github.com/juanmaneo/LumenDB).

- Every node keeps a full copy. Writes go through the leader's Raft log;
  every node applies them to its own database. Replaying the log is
  harmless, and a write refused for its data is refused on every node.
- Linearizable queries on the leader, local queries anywhere.
- Retention is replicated as an order in the log; snapshots are compressed
  dumps, sent in chunks.
- A TCP client protocol (`ClientServer`, `Client`, `ClusterClient`) with
  optional shared-secret authentication.

Client listener/thread setup and client socket setup failures are returned as
`io::Result` errors. `ClientServer::stop()` also returns `io::Result<()>`: it
finishes cleanup before reporting unexpected background I/O, setup or cleanup
failures. `wait_shutdown()` wakes on an unexpected connection/accept-loop failure
as well as a shutdown request; call `stop()` to receive that failure. Malformed
requests, failed authentication, ordinary disconnects and timeouts close only the
connection. Dropping a server performs cleanup and logs failures, but callers
should use `stop()` when they need the result.

Errors implement `std::error::Error` with typed sources via `thiserror`:

- `Error::Rejected` contains the original `tsvdb::Error`, not a string.
- `ReplicatedDb::server()` returns `&raft::Server<tsvdb::Error>`. Server calls
  propagate through `Error::Server(raft::server::Error<tsvdb::Error>)`; direct
  Raft node/storage errors still use `Error::Raft`. Wire error codes are unchanged.
- `ReplicatedDb::shutdown()` attempts the applied note even if Raft shutdown
  fails. `Error::Shutdown { server, note }` preserves both failures when needed;
  the server error is its standard source. Drop can only log failures.
- `client::decode_token` and `Change::parse` return `client::ParseError` instead
  of `String`. Request/reply readers retain it in `io::Error::get_ref()` with
  kind `InvalidData`, including original integer, float, address and UTF-8 errors.
- `client::RuntimeError` represents deadline overflow, worker panics and multiple
  cleanup failures inside `io::Error`. For `Multiple`, both `previous` and `next`
  retain the original errors; `previous` is its standard source.

Missing or damaged `applied`/`peers` metadata still triggers replay/empty-peer
recovery. Other read failures now abort open with `Error::Io`, rather than being
treated as missing metadata.

The `bench serve` and `bench client` commands of
[lumen-bench](https://crates.io/crates/lumen-bench) run it as processes.

License: MIT.
