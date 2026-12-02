# lumen-raft

The distribution primitives of
[LumenDB](https://github.com/juanmaneo/LumenDB).

- **Raft**: elections, log replication, majority-quorum commit, membership
  changes, snapshots, leadership transfer. The `Node` is deterministic and
  transport-agnostic: drive it with `tick()` and `step(msg)`. Term, vote and
  entries are durable before any message that depends on them leaves.
- **SWIM** membership: probes, indirect probes, suspicion, piggybacked
  gossip.
- **Lamport clocks**: ordering never depends on wall clocks.
- `FileStorage` for durable state (on lumen-flashkv's `Env`), a TCP
  `Transport`, a `Server` loop that feeds a `StateMachine`, optional
  authenticated connections, and a deterministic cluster simulator (`sim`)
  in the style of TigerBeetle's VOPR.

## Errors and shutdown

`lumen_raft::Error` describes core Raft operations. Its
`Storage(StorageError)` variant retains concrete `io::Error` and
`flashkv::Error` sources, or structured corruption details. Use `source()`
to inspect the chain, or `io_error()` to recover the original I/O error's
`kind()` and `raw_os_error()`. Source-bearing errors are not `Clone` or `Eq`;
match variants instead of comparing entire results.

A state machine declares its concrete associated error:

```rust,ignore
impl StateMachine for App {
    type Error = ApplicationError;
    // apply / restore: Result<(), Self::Error>
    // snapshot: Result<Vec<u8>, Self::Error>
}
```

The running server is `Server<App::Error>`, where the application error
implements `std::error::Error + Send + Sync + 'static`. `Server::start`, `set_peer`,
`propose`, `wait_applied`, `read_barrier`, `transfer_leadership`, and
`shutdown` return `server::Result<_, App::Error>`. `server::Error<E>` wraps
core Raft errors, application `E`, startup I/O errors, transport failures,
and worker panics. There is no application variant in the core error.

`Server::failure()` returns `Option<Arc<server::Error<E>>>`. The first fatal
failure is retained; later operations and repeated shutdown calls return
`server::Error::Failed` sharing that same cause. A cleanly stopped server
instead returns `server::Error::Raft(Error::Stopped)` from operations.
Shutdown joins workers and reports failure after cleanup. Drop also shuts
down but cannot report errors, so callers needing them must call `shutdown`
explicitly. Direct mutations through `Server::node()` remain core `Node`
operations: their caller must handle errors and stop the server on a storage
failure; they do not pass through the server's failure recorder.

`Transport::bind` and `set_peer` return `io::Result`. Fatal transport worker
errors are available through `failure() -> Option<Arc<net::Error>>` and
`shutdown() -> Result<(), Arc<net::Error>>`; shutdown joins inbound readers
as well as the listener and writers. Expected connection, authentication,
and delivery failures remain lossy Raft message drops, recorded by transport
counters rather than fatal errors.

`sim::run` returns `Result<Report, sim::Error>`. A failure retains its `seed`,
`tick`, and structured `sim::Failure`, including the original core/I/O cause
where applicable. Injected I/O faults remain expected simulated crashes;
non-I/O errors are not excused by an earlier injected fault.

License: MIT.
