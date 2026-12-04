# lumen-tsvdb

The columnar time-series database of
[LumenDB](https://github.com/juanmaneo/LumenDB), on lumen-flashkv, inspired
by InfluxDB v3.

- Writes in InfluxDB line protocol. Each measurement + tag set is a series;
  each (series, field) a typed column.
- A write is durable when it returns. Flushes turn the buffer into
  compressed chunks per column and hour (delta-of-delta timestamps, Gorilla
  floats), merged in the background without blocking reads.
- Queries: time ranges, tag filters, `sum`/`count`/`min`/`max`/`mean`/
  `first`/`last` per series and time window, fills, latest point, top-N;
  downsampling (`rollup`) and retention.
- Ingests pcapfast captures: flows and a traffic timeline.

```rust
use tsvdb::{Agg, Db, DbOptions, Query};

let db = Db::open("data".as_ref(), DbOptions::default())?;
db.write_lines("cpu,host=a usage=0.5 1700000000000000000")?;
let rows = db.query(&Query::new("cpu", "usage").filter("host", "a").agg(Agg::Mean))?;
```

## Error handling

`compact::Compactor::start(db, every)` returns `Result<Compactor>` so callers
can handle thread creation failures. Call `compactor.stop()?` to join the
worker and obtain its completed pass count, or the first failed compaction
pass. Dropping the compactor requests shutdown but does not report its result.

Parallel work and compaction report worker unwinds as `Error::WorkerPanic`;
this requires an unwinding panic strategy. The workspace's release profile
uses `panic = "abort"`, which cannot recover arbitrary panics.

Failed write preparation or publication restores the live buffer and leaves
new in-memory series/schema registration unpublished; failed I/O can still
have uncertain durable effects. A failed flush retains buffered points until
publication succeeds. Storage failures remain sticky until reopen, including
retention and dumps of an empty database or an unknown measurement. If an
automatic flush fails after a write is already durable, that write still
succeeds and the failure is reported on subsequent operations; non-storage
failures use `Error::Background`. These variants must be handled by callers
that exhaustively match `Error`.

Errors derive `thiserror::Error`; storage and deferred failures retain their
typed source chains. `Error::Background` holds `Arc<error::BackgroundError>`;
its public `.0` is the original `Error`, also exposed directly by `source()`.
The same `Arc` is reused by subsequent poisoned operations. Callers constructing
this variant wrap the cause in `error::BackgroundError` before `Arc::new`.
The `Schema`, `Corrupt`, `Query`, and `Kv` payloads are unchanged.

`lineproto::parse_line` now returns `Result<Point, lineproto::ParseError>`;
`Point::validate` returns `Result<(), lineproto::ValidationError>`, rather than
string errors. Payload parsing wraps the concrete cause in
`Error::Parse { line, source }` (replacing `msg`), with 1-based physical line
numbers. Integer, unsigned, float, and timestamp parse failures retain the
standard numeric parse error as their source. Non-finite floats are distinct
semantic errors, with no synthetic numeric source. Invalid points passed to
`Db::write_points` now return `Error::Validation(ValidationError)` instead of
`Error::Schema(String)`; actual field type conflicts remain `Error::Schema`.

`query::evaluate` validates the query even for empty input and returns
`Error::Query` for invalid ranges, window widths, or option combinations.

License: MIT.
