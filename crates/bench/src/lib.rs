//! `bench`: the LumenDB command line. All logic lives here (the binary is a
//! thin wrapper) and returns the text to print, which keeps it testable.
//!
//! Every storage-backed command accepts `--fail-after N`, which makes the
//! N-th filesystem operation (and all later ones) fail through flashkv's
//! fault-injecting `Env` — a quick way to watch crash handling from a shell.
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use cluster::client::Change;
use cluster::{ClientServer, ClusterClient, ClusterOptions, ReplicatedDb, Reply, Request};
use flashkv::env::{FaultEnv, OsEnv};
use flashkv::WriteBatch;
use pcapfast::synth::{self, SynthOptions};
use pcapfast::{parse_bytes, parse_file, Format, ParseOptions};
use raft::{NetOptions, NodeId, Secret, ServerOptions, Transport};

use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tsvdb::time::{now_ns, parse_duration, parse_time};
use tsvdb::{query, Agg, Align, Db, DbOptions, Fill, Query};

mod error;
mod tsbs;

pub use error::{Error, NumberParseError};

pub type Res<T> = Result<T, Error>;

/// Keeps both failures when an operation and its cleanup (or another worker) fail.
fn combine_results<T>(primary: Res<T>, secondary: Res<()>) -> Res<T> {
    match (primary, secondary) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary_error), Err(secondary_error)) => Err(Error::Combined {
            primary: Box::new(primary_error),
            secondary: Box::new(secondary_error),
        }),
    }
}

pub const USAGE: &str = "\
usage: bench <command> [args]

commands:
  gen-pcap <out> [--packets N] [--flows N] [--seed N] [--interval-ns N] [--format pcap|pcapng]
      write a synthetic capture
  ingest <capture> --db DIR [--threads N] [--bucket-ns N] [--flush-points N]
      parse a pcap/pcapng file and store its flows (measurement `flows`)
      and traffic timeline (measurement `traffic`) in tsvdb
  write <file.lp> --db DIR
      write InfluxDB line protocol
  query --db DIR [--measurement M] [--field F] [--where tag=value]... [--start TIME]
        [--end TIME] [--agg sum|count|min|max|mean|first|last] [--every DURATION]
        [--align calendar|start] [--fill prev|linear|NUMBER] [--latest 0|1] [--top N]
      query tsvdb (default: raw `flows` bytes). A TIME is an integer (ns since
      1970), `now`, `now-1h` or `now+30s`, or a UTC date: 2024-05-01,
      2024-05-01T12:30:00Z, 2024-05-01T12:30:00.5+02:00. A DURATION is an
      integer (ns) or a number and a unit (ns us ms s m h d w): 90s, 1h, 1d.
      With --every, a window starts at a multiple of the duration since 1970
      (an hour window on the hour, a day window at midnight UTC), whatever
      --start is; --align start makes the first one start at --start. A
      window without points is left out, unless --fill makes a row for it:
      with the value of the window before (prev), a line between the windows
      around it (linear) or a constant. It needs --agg and --every, and
      covers --start to --end if both are given (else the data's range); a
      window the fill has nothing for (prev or linear at an end) stays out.
      --latest 1 gives only the newest point of each series in the range,
      with its own timestamp (no --agg, no --every); with --top N, the N
      series with the largest latest values
  retain --db DIR --keep DURATION [--measurement M]
      keep the last DURATION (1h, 7d, 4w...) of the data of M (default: of
      every measurement) and drop the rest, a whole partition (an hour) at a
      time: the partitions that end before the cutoff, which is DURATION
      before the newest point, or before now if that is earlier (so a
      database nobody writes to any more keeps its last DURATION of data, and
      a point dated in the future moves nothing). A cluster is not reached by
      this: use `client retain`
  kv-bench --db DIR [--ops N] [--value-size N] [--batch N]
      flashkv write / point-read / scan throughput
  crc-bench [--size N]... [--mb N]
      CRC32C throughput of every implementation this processor can run, the
      one LumenDB uses first: on buffers of each --size bytes (default 64,
      4096 and 1048576), over about --mb MB in all (default 256), one buffer
      after the other.
  gen-cpu <out> [--hosts N] [--hours N] [--interval DURATION] [--seed N]
      write the line protocol of a workload like TSBS's cpu-only: every host
      (default 100) reports ten CPU gauges every --interval (default 10s) for
      --hours (default 24, at most 65535), from 2016-01-01T00:00:00Z, as a
      random walk between 0 and 100. The same seed gives the same file, so
      another database can be given the data that tsdb-bench ingests
  tsdb-bench --db DIR [--hosts N] [--hours N] [--interval DURATION] [--seed N]
        [--batch N] [--runs N] [--flush-points N] [--ingest 0|1] [--threads N]
        [--only NAME] [--writers N]
      ingest that workload (in batches of --batch lines, default 5000, parsed
      and written by --writers threads, default 1, like that many clients;
      DIR should be empty; with --ingest 0, not at all: the
      queries are timed on the data that DIR holds from an earlier run with
      the same flags; --threads N limits the threads that a large write, a
      flush and a query use, default 0: one per core; --only NAME times only
      the queries whose name has NAME in it), then time queries like TSBS's
      single-groupby (the max of a gauge of one host per minute, over 1 and
      12 hours), cpu-max-all (ten gauges, one host, per hour over 8 hours),
      double-groupby (the mean per host and hour over 12 hours, of one gauge
      and of all ten), lastpoint, and the sum of everything. Each is run
      --runs times (default 5, 0: no queries): the best and the median are
      printed. There is no field predicate yet, so TSBS's high-cpu queries
      are missing
  parse-bench <capture> [--threads N] [--runs N] [--min-mpps X]
      parse a capture N times (default 5) after one warm-up pass that loads it
      into the page cache. `wall` is the whole parse_file call (open, mmap,
      parse, munmap), `parse` excludes mapping and unmapping. Fails if the
      best wall-clock rate is below X Mpkt/s
  vopr [--seeds N] [--start N] [--replicas N] [--voters N] [--ticks N] [--heal-ticks N]
      deterministic Raft cluster simulation (in the style of TigerBeetle's
      VOPR): per seed, message loss, duplication, reordering, partitions,
      crashes, power loss with torn writes, log bit flips and I/O errors,
      and an operator who adds and removes servers (--voters N: how many of
      the replicas are voters at the start, default: the seed picks), with
      the safety properties checked after every event. A failing seed
      replays exactly with `--start SEED --seeds 1`
  cluster-demo [--nodes N] [--packets N] [--flows N] [--dir DIR] [--timeout-ms N]
      a tsvdb replicated by Raft, in this process: N nodes (default 3) on
      loopback ports ingest a synthetic capture through the leader, and every
      node must end up with the same data; then the leader is stopped, and the
      others elect a new one and carry on. `--dir` keeps the nodes' files
      (default: a temporary directory, removed afterwards); `--timeout-ms` is
      how long to wait for an election, a write to be applied or the nodes to
      catch up (default 10000)
  serve --id N --dir DIR --raft ADDR --client ADDR [--voters 1,2,3] [--peer ID=ADDR]...
        [--snapshot-every N] [--snapshot-chunk BYTES] [--timeout-ms N] [--secret-file FILE]
      run one node of a replicated tsvdb cluster, in this process, until a
      client sends SHUTDOWN. Raft listens on --raft and the client protocol
      on --client (port 0 lets the system pick; the first line printed says
      which). --voters starts a cluster and is the same on every node; a node
      without it waits to be added (client add-learner, then add-voter), and a
      node that has a log goes by that. --peer says where another node's Raft
      listens (more can be told later: client peer). The addresses a node is
      told are saved in DIR/peers, so after a restart it finds the others
      again; only a node that moved has to be told. A snapshot is sent to a
      node that needs one in chunks of at most --snapshot-chunk bytes
      (default 1048576; 0: in one message). Writes and consistent queries
      wait up to --timeout-ms for the node (default 5000). With --secret-file,
      every connection, from another node or from a client, has to prove it
      knows the secret in FILE: at least 16 random bytes, for instance made
      by `head -c 32 /dev/urandom | base64 > FILE`, readable by its owner
      only. All the nodes and clients of a cluster use the same one. It
      authenticates the peer and every byte that follows, but nothing is
      encrypted, and whoever has the secret is trusted with everything
  client --nodes ADDR,ADDR,... <command> [--timeout-ms N] [--patience-ms N] [--secret-file FILE]
      talk to a cluster through the client addresses of its nodes. Commands:
        status                 every node: role, term, leader, voters, log positions
        ping                   every node: PONG, or why not; fails if any node
                               did not answer (a health check)
        write FILE             write line protocol through the leader
        query [query flags]    like `query`, on the leader (linearizable), or
                               on the first node that answers with --local 1
        add-learner ID, add-voter ID, remove-voter ID, remove-learner ID
                               change the membership, through the leader
        transfer ID            hand leadership to voter ID (to take the
                               leader out of service without an election
                               timeout); it returns once ID leads
        retain --keep DURATION [--measurement M]
                               like `retain`, on every node: the leader works
                               out the cutoff and puts it in the log
        peer ID ADDR           tell every node where node ID's Raft listens
        shutdown               stop every node
      The leader is looked for among the nodes for up to --patience-ms
      (default 10000); --timeout-ms (default 10000) limits each connection
      and each wait for a reply. --secret-file is the secret of the cluster
      (see `serve`): nodes that have one answer nothing without it. A write
      that fails with a timeout or a lost connection may or may not have been
      applied

storage options (ingest, write, query, retain, kv-bench, tsdb-bench):
  --sync 0|1        fsync every write (default 1)
  --background 0|1  flush/compact on a background thread (default 1)
  --fail-after N    inject an I/O error at the N-th filesystem operation
";

const STORAGE_FLAGS: [&str; 4] = ["db", "sync", "background", "fail-after"];

/// The flags that describe a query (`query` and `client query`).
const QUERY_FLAGS: [&str; 11] = [
    "measurement",
    "field",
    "where",
    "start",
    "end",
    "agg",
    "every",
    "align",
    "fill",
    "latest",
    "top",
];

struct Args {
    pos: Vec<String>,
    flags: Vec<(String, String)>,
}

impl Args {
    fn parse(args: &[String]) -> Res<Args> {
        let mut out = Args {
            pos: Vec::new(),
            flags: Vec::new(),
        };
        let mut it = args.iter();
        while let Some(a) = it.next() {
            match a.strip_prefix("--") {
                Some(name) => {
                    let v = it
                        .next()
                        .ok_or_else(|| Error::MissingFlagValue { flag: name.to_string() })?;
                    out.flags.push((name.to_string(), v.clone()));
                }
                None => out.pos.push(a.clone()),
            }
        }
        Ok(out)
    }

    fn check(&self, allowed_flags: &[&str]) -> Res<()> {
        let accepted_flags: Vec<&str> = allowed_flags.iter().chain(&STORAGE_FLAGS).copied().collect();
        match self.flags.iter().find(|(k, _)| !accepted_flags.contains(&k.as_str())) {
            Some((k, _)) => Err(Error::UnknownFlag { flag: k.clone() }),
            None => Ok(()),
        }
    }

    /// Last value of `--name`.
    fn get(&self, name: &str) -> Option<&str> {
        self.flags
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.flags
            .iter()
            .filter(move |(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn req(&self, name: &str) -> Res<&str> {
        self.get(name)
            .ok_or_else(|| Error::MissingFlag { flag: name.to_string() })
    }

    fn pos(&self, i: usize, what: &str) -> Res<&str> {
        self.pos
            .get(i)
            .map(String::as_str)
            .ok_or_else(|| Error::MissingArgument {
                argument: what.to_string(),
            })
    }

    fn opt<T: FromStr>(&self, name: &str) -> Res<Option<T>>
    where
        T::Err: Into<NumberParseError>,
    {
        self.get(name).map(|value| parse_number(name, value)).transpose()
    }

    fn num<T: FromStr>(&self, name: &str, default: T) -> Res<T>
    where
        T::Err: Into<NumberParseError>,
    {
        Ok(self.opt(name)?.unwrap_or(default))
    }

    /// `--name`, a time (see `parse_time`), if given.
    fn time(&self, name: &str) -> Res<Option<i64>> {
        let parse = |s: &str| {
            parse_time(s, now_ns()).ok_or_else(|| Error::InvalidTime {
                flag: name.to_string(),
                value: s.to_string(),
            })
        };
        self.get(name).map(parse).transpose()
    }

    /// `--name`, a duration (see `parse_duration`), if given.
    fn duration(&self, name: &str) -> Res<Option<i64>> {
        let parse = |s: &str| {
            parse_duration(s).ok_or_else(|| Error::InvalidDuration {
                flag: name.to_string(),
                value: s.to_string(),
            })
        };
        self.get(name).map(parse).transpose()
    }
}

fn parse_number<T: FromStr>(flag: &str, value: &str) -> Res<T>
where
    T::Err: Into<NumberParseError>,
{
    value.parse().map_err(|source: T::Err| Error::InvalidNumber {
        flag: flag.to_string(),
        value: value.to_string(),
        source: source.into(),
    })
}

/// The storage options of the command line, over `base` (flashkv's own for
/// `kv-bench`, tsvdb's for the commands that go through it).
fn kv_options(a: &Args, base: flashkv::DbOptions) -> Res<flashkv::DbOptions> {
    let mut o = flashkv::DbOptions {
        sync: a.num::<u64>("sync", 1)? != 0,
        background: a.num::<u64>("background", 1)? != 0,
        ..base
    };
    if let Some(n) = a.opt::<u64>("fail-after")? {
        let fault = FaultEnv::new(Arc::new(OsEnv));
        fault.fail_after(n);
        o.env = Arc::new(fault);
    }
    Ok(o)
}

fn secs(d: Duration) -> f64 {
    d.as_secs_f64().max(1e-9)
}

fn gen_pcap(a: &Args) -> Res<String> {
    a.check(&["packets", "flows", "seed", "interval-ns", "format"])?;
    let path = a.pos(1, "output file")?;
    let format = match a.get("format").unwrap_or("pcap") {
        "pcap" => Format::Pcap,
        "pcapng" => Format::PcapNg,
        f => return Err(Error::UnknownCaptureFormat { format: f.to_string() }),
    };
    let defaults = SynthOptions::default();
    let o = SynthOptions {
        packets: a.num("packets", 100_000)?,
        flows: a.num::<u32>("flows", 64)?,
        seed: a.num("seed", defaults.seed)?,
        interval_ns: a.num("interval-ns", defaults.interval_ns)?,
        format,
        ..defaults
    };
    let t = Instant::now();
    // `generate` flushes the writer itself.
    let bytes = synth::generate(&o, &mut BufWriter::new(File::create(path)?))?;
    Ok(format!(
        "wrote {} packets ({bytes} bytes, {format:?}) to {path} in {:.1} ms\n",
        o.packets,
        secs(t.elapsed()) * 1e3
    ))
}

/// Validated database location and options (checked before any work).
fn db_options(a: &Args) -> Res<(&str, DbOptions)> {
    // A flush at a number of points that was asked for comes when it says.
    let flush = a.opt::<usize>("flush-points")?;
    let defaults = DbOptions::default();
    let opts = DbOptions {
        kv: kv_options(a, defaults.kv.clone())?,
        flush_points: flush.unwrap_or(defaults.flush_points),
        chunk_points: flush.map_or(defaults.chunk_points, |_| 0),
        ..defaults
    };
    Ok((a.req("db")?, opts))
}

fn open_db((dir, opts): (&str, DbOptions)) -> Res<Db> {
    Ok(Db::open(Path::new(dir), opts)?)
}

fn ingest(a: &Args) -> Res<String> {
    a.check(&["threads", "bucket-ns", "flush-points"])?;
    let path = a.pos(1, "capture file")?;
    let db_opts = db_options(a)?;
    let popts = ParseOptions {
        threads: a.num("threads", 0)?,
        bucket_ns: a.num("bucket-ns", 1_000_000_000)?,
        ..Default::default()
    };
    let stats = parse_file(Path::new(path), &popts)?;
    let p = secs(stats.elapsed);
    let mut out = format!(
        "parsed {} packets, {} bytes, {} flows, {} non-IP ({:?}, {} chunks{}) in {:.1} ms: {:.2} Mpkt/s, {:.2} Gbit/s\n",
        stats.packets,
        stats.bytes,
        stats.flows.len(),
        stats.non_ip,
        stats.format,
        stats.chunks,
        if stats.torn_tail { ", torn tail ignored" } else { "" },
        p * 1e3,
        stats.packets as f64 / p / 1e6,
        stats.bytes as f64 * 8.0 / p / 1e9,
    );
    let db = open_db(db_opts)?;
    let t = Instant::now();
    let points = db.ingest_capture(&stats)?;
    db.flush()?;
    let i = secs(t.elapsed());
    let s = db.stats();
    db.close()?;
    out.push_str(&format!(
        "ingested {points} points ({} series, {} columns) in {:.1} ms: {:.0} points/s\n",
        s.series,
        s.columns,
        i * 1e3,
        points as f64 / i
    ));
    Ok(out)
}

fn write_lp(a: &Args) -> Res<String> {
    a.check(&[])?;
    let path = a.pos(1, "line protocol file")?;
    let db_opts = db_options(a)?;
    let text = std::fs::read_to_string(path)?;
    let db = open_db(db_opts)?;
    let n = db.write_lines(&text)?;
    db.close()?;
    Ok(format!("wrote {n} points\n"))
}

/// The query that the flags of `query` and `client query` describe, and the
/// number of rows to keep (`--top`).
fn query_args(a: &Args) -> Res<(Query, Option<usize>)> {
    let mut q = Query::new(
        a.get("measurement").unwrap_or("flows"),
        a.get("field").unwrap_or("bytes"),
    )
    .range(a.time("start")?.unwrap_or(i64::MIN), a.time("end")?.unwrap_or(i64::MAX));
    for w in a.all("where") {
        let (k, v) = w
            .split_once('=')
            .ok_or_else(|| Error::InvalidTagFilter { value: w.to_string() })?;
        q = q.filter(k, v);
    }
    q.agg = a
        .get("agg")
        .map(|s| Agg::parse(s).ok_or_else(|| Error::UnknownAggregate { value: s.to_string() }))
        .transpose()?;
    q.every = a.duration("every")?;
    q.align = a
        .get("align")
        .map(|s| Align::parse(s).ok_or_else(|| Error::UnknownAlignment { value: s.to_string() }))
        .transpose()?
        .unwrap_or(Align::Calendar);
    q.fill = a
        .get("fill")
        .map(|s| Fill::parse(s).ok_or_else(|| Error::UnknownFill { value: s.to_string() }))
        .transpose()?;
    q.latest = a.num::<u64>("latest", 0)? != 0;
    Ok((q, a.opt::<usize>("top")?))
}

fn run_query(a: &Args) -> Res<String> {
    a.check(&QUERY_FLAGS)?;
    let (q, top) = query_args(a)?;
    let db = open_db(db_options(a)?)?;
    let query_rows = db.query(&q)?;
    let selected_rows = match top {
        Some(n) => query::top_n(query_rows, n),
        None => query_rows,
    };
    let mut out = String::new();
    for r in &selected_rows {
        out.push_str(&format!("{}\t{}\t{}\n", r.series, r.ts, r.value));
    }
    out.push_str(&format!("{} rows\n", selected_rows.len()));
    Ok(out)
}

/// What `retain` and `client retain` keep: a measurement (all if none), and
/// for how long.
fn retain_args(a: &Args) -> Res<(Option<String>, i64)> {
    let keep = a.duration("keep")?.ok_or_else(|| Error::MissingFlag {
        flag: "keep".to_string(),
    })?;
    if keep == 0 {
        return Err(Error::NonPositiveRetention);
    }
    Ok((a.get("measurement").map(str::to_string), keep))
}

fn retain(a: &Args) -> Res<String> {
    a.check(&["keep", "measurement"])?;
    let (measurement, keep) = retain_args(a)?;
    let db = open_db(db_options(a)?)?;
    let out = match db.retain(measurement.as_deref(), keep, now_ns())? {
        None => "no data: nothing to drop\n".to_string(),
        Some((cutoff, chunks)) => format!("dropped {chunks} chunks that end before {cutoff} ns since 1970\n"),
    };
    db.close()?;
    Ok(out)
}

fn kv_bench(a: &Args) -> Res<String> {
    a.check(&["ops", "value-size", "batch"])?;
    let ops: u64 = a.num("ops", 100_000)?;
    let value = vec![0xab; a.num("value-size", 100)?];
    let batch = a.num::<u64>("batch", 1_000)?.max(1);
    let kv = flashkv::Db::open(Path::new(a.req("db")?), kv_options(a, Default::default())?)?;
    let key = |i: u64| format!("key{:016x}", i.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let write_start = Instant::now();
    let mut i = 0;
    while i < ops {
        let mut b = WriteBatch::new();
        for j in i..(i + batch).min(ops) {
            b.put(key(j).as_bytes(), &value);
        }
        kv.write(&b)?;
        i += batch;
    }
    let w = secs(write_start.elapsed());
    kv.flush()?;
    let read_start = Instant::now();
    let mut found = 0u64;
    for j in 0..ops {
        found += u64::from(kv.get(key(j).as_bytes())?.is_some());
    }
    let r = secs(read_start.elapsed());
    let scan_start = Instant::now();
    let scanned = kv.scan(b"", None)?.len();
    let s = secs(scan_start.elapsed());
    let files = kv.num_files();
    kv.close()?;
    Ok(format!(
        "write: {ops} keys in {:.1} ms ({:.0} ops/s, {:.1} MB/s)\n\
         read:  {found}/{ops} found in {:.1} ms ({:.0} ops/s)\n\
         scan:  {scanned} entries in {:.1} ms ({:.0} entries/s), {files} table files\n",
        w * 1e3,
        ops as f64 / w,
        (ops as f64 * value.len() as f64) / w / 1e6,
        r * 1e3,
        ops as f64 / r,
        s * 1e3,
        scanned as f64 / s,
    ))
}

fn crc_bench(a: &Args) -> Res<String> {
    a.check(&["size", "mb"])?;
    let mut sizes = a
        .all("size")
        .map(|s| parse_number::<usize>("size", s))
        .collect::<Result<Vec<_>, _>>()?;
    sizes.is_empty().then(|| sizes.extend([64, 4096, 1 << 20]));
    let total = a.num::<usize>("mb", 256)? << 20;
    let engines = cpu::crc32c::engines();
    let largest = sizes.iter().copied().max().unwrap_or(0);
    let data: Vec<u8> = (0..largest as u64)
        .map(|i| (i.wrapping_mul(0x9e37_79b9) >> 13) as u8)
        .collect();
    let mut out = String::new();
    for size in sizes {
        let buf = &data[..size];
        let reps = (total / size.max(1)).max(1);
        out.push_str(&format!("{size} bytes, {reps} times:\n"));
        for e in &engines {
            let t = Instant::now();
            // Each CRC goes on from the one before, so none can be skipped.
            let mut crc = 0;
            for _ in 0..reps {
                crc = (e.extend)(crc, std::hint::black_box(buf));
            }
            std::hint::black_box(crc);
            let gbps = (reps * size) as f64 / secs(t.elapsed()) / 1e9;
            out.push_str(&format!("  {gbps:7.2} GB/s  {}\n", e.name));
        }
    }
    Ok(out)
}

/// The best and the median of `times` (seconds). Callers always pass at least
/// one time; an empty list would have an infinite best.
fn best_and_median(mut times: Vec<f64>) -> (f64, f64) {
    times.sort_by(f64::total_cmp);
    let best = times.first().copied().unwrap_or(f64::INFINITY);
    let median = times.get(times.len() / 2).copied().unwrap_or(best);
    (best, median)
}

fn parse_bench(a: &Args) -> Res<String> {
    a.check(&["threads", "runs", "min-mpps"])?;
    let path = Path::new(a.pos(1, "capture file")?);
    let opts = ParseOptions {
        threads: a.num("threads", 0)?,
        ..Default::default()
    };
    let runs = a.num::<usize>("runs", 5)?.max(1);
    let min_mpps = a.opt::<f64>("min-mpps")?;
    let size = std::fs::metadata(path)?.len() as f64;
    let mut out = String::new();
    let mut packets = 0;
    // (wall, parse) seconds of each timed run.
    let mut times = Vec::with_capacity(runs);
    // Run 0 is the warm-up pass.
    for run in 0..=runs {
        let t = Instant::now();
        let s = parse_file(path, &opts)?;
        let wall = secs(t.elapsed());
        let parse = secs(s.elapsed);
        packets = s.packets;
        let line = match run {
            0 => format!(
                "{}: {:.2} GB, {packets} packets, {:?}, {} chunks",
                path.display(),
                size / 1e9,
                s.format,
                s.chunks
            ),
            _ => {
                times.push((wall, parse));
                format!("run {run}: wall {:.1} ms, parse {:.1} ms", wall * 1e3, parse * 1e3)
            }
        };
        out.push_str(&format!("{line}\n"));
    }
    let rate = |t: f64| (packets as f64 / t / 1e6, size / t / 1e9);
    let mut mpps = 0.0;
    for (what, i) in [("wall ", 0), ("parse", 1)] {
        let (best, median) = best_and_median(times.iter().map(|w| [w.0, w.1][i]).collect());
        let (m, gbs) = rate(best);
        if i == 0 {
            mpps = m;
        }
        out.push_str(&format!(
            "best {what}: {:.1} ms, {m:.2} Mpkt/s, {gbs:.2} GB/s (median {:.1} ms)\n",
            best * 1e3,
            median * 1e3
        ));
    }
    match min_mpps {
        Some(min) if mpps < min => Err(Error::ParseRegression {
            report: out,
            mpps,
            minimum: min,
        }),
        _ => Ok(out),
    }
}

fn vopr(a: &Args) -> Res<String> {
    a.check(&["seeds", "start", "replicas", "voters", "ticks", "heal-ticks"])?;
    let defaults = raft::sim::SimConfig::default();
    let cfg = raft::sim::SimConfig {
        replicas: a.num("replicas", defaults.replicas)?,
        voters: a.num("voters", defaults.voters)?,
        ticks: a.num("ticks", defaults.ticks)?,
        heal_ticks: a.num("heal-ticks", defaults.heal_ticks)?,
        ..defaults
    };
    if !(1..=64).contains(&cfg.replicas) {
        return Err(Error::InvalidReplicaCount { replicas: cfg.replicas });
    }
    let start = a.num::<u64>("start", 0)?;
    let seeds = a.num::<u64>("seeds", 100)?;
    let t = Instant::now();
    let mut failures = Vec::new();
    let mut total = raft::sim::Report::default();
    for seed in start..start.saturating_add(seeds) {
        match raft::sim::run(seed, &cfg) {
            Ok(r) => total.add(&r),
            Err(e) => failures.push(e),
        }
    }
    let mut out = format!(
        "{seeds} seeds from {start}, {} replicas, {} + {} ticks, in {:.1} s\n{}\n",
        cfg.replicas,
        cfg.ticks,
        cfg.heal_ticks,
        secs(t.elapsed()),
        total.summary()
    );
    let mut failure_iter = failures.into_iter();
    let Some(primary) = failure_iter.next() else {
        out.push_str("all safety properties held\n");
        return Ok(out);
    };
    let additional: Vec<_> = failure_iter.collect();
    for failure in std::iter::once(&primary).chain(&additional) {
        out.push_str(&format!("FAILED {failure}\n"));
    }
    out.push_str(&format!(
        "{} of {seeds} seeds failed; replay one with `bench vopr --start SEED --seeds 1 --replicas {}`",
        additional.len() + 1,
        cfg.replicas
    ));
    Err(Error::SimulationFailures {
        report: out.into_boxed_str(),
        primary,
        additional: additional.into_boxed_slice(),
    })
}

/// Polls `f` for up to `limit`.
fn wait_for<T>(limit: Duration, mut f: impl FnMut() -> Option<T>) -> Option<T> {
    let start = Instant::now();
    loop {
        match f() {
            Some(v) => return Some(v),
            None if start.elapsed() >= limit => return None,
            None => std::thread::sleep(Duration::from_millis(2)),
        }
    }
}

/// The only leader among `nodes`, once there is one.
fn sole_leader(nodes: &[ReplicatedDb], limit: Duration) -> Option<&ReplicatedDb> {
    wait_for(limit, || {
        let mut leaders = nodes.iter().filter(|n| n.is_leader());
        let first = leaders.next()?;
        leaders.next().is_none().then_some(first)
    })
}

fn cluster_demo(a: &Args) -> Res<String> {
    a.check(&["nodes", "packets", "flows", "dir", "timeout-ms"])?;
    let n = a.num::<u64>("nodes", 3)?;
    if !(1..=7).contains(&n) {
        return Err(Error::InvalidNodeCount { nodes: n });
    }
    let o = SynthOptions {
        packets: a.num("packets", 20_000)?,
        flows: a.num::<u32>("flows", 64)?,
        ..SynthOptions::default()
    };
    let limit = Duration::from_millis(a.num("timeout-ms", 10_000)?);
    let dir = match a.get("dir") {
        Some(d) => PathBuf::from(d),
        None => std::env::temp_dir().join(format!("lumendb-cluster-demo-{}", std::process::id())),
    };
    let mut capture = Vec::new();
    synth::generate(&o, &mut capture)?;
    let stats = parse_bytes(&capture, &ParseOptions::default())?;
    let points = tsvdb::capture_points(&stats);

    let ids: Vec<NodeId> = (1..=n).collect();
    let loopback: SocketAddr = ([127, 0, 0, 1], 0).into();
    let transports = ids
        .iter()
        .map(|_| Transport::bind(loopback, NetOptions::default()))
        .collect::<Result<Vec<_>, _>>()?;
    let addrs: Vec<(NodeId, SocketAddr)> = ids
        .iter()
        .zip(&transports)
        .map(|(&id, t)| (id, t.local_addr()))
        .collect();
    let opts = ClusterOptions {
        raft: ServerOptions {
            tick: Duration::from_millis(5),
            snapshot_every: 0,
            ..ServerOptions::default()
        },
        election_timeout: (20, 40),
        ..ClusterOptions::default()
    };
    let mut nodes = Vec::new();
    let opened = ids
        .iter()
        .zip(transports)
        .try_for_each(|(&id, transport)| -> cluster::Result<()> {
            nodes.push(ReplicatedDb::open_on(
                &dir.join(id.to_string()),
                id,
                transport,
                &ids,
                &addrs,
                opts.clone(),
            )?);
            Ok(())
        });
    let mut result = opened
        .map_err(Error::from)
        .and_then(|()| demo_run(&nodes, &points, limit));
    for node in &nodes {
        result = combine_results(result, node.shutdown().map_err(Into::into));
    }
    drop(nodes);
    let cleanup = if a.get("dir").is_none() {
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(Error::DemoCleanup { path: dir, source }),
        }
    } else {
        Ok(())
    };
    let report = combine_results(result, cleanup)?;
    Ok(format!(
        "{n} nodes on loopback, {} packets in {} flows: {} points to replicate\n{report}",
        stats.packets,
        stats.flows.len(),
        points.len()
    ))
}

/// The demo proper, on nodes that are up; nothing waits longer than `limit`.
fn demo_run(nodes: &[ReplicatedDb], points: &[tsvdb::Point], limit: Duration) -> Res<String> {
    let mut out = String::new();
    let leader = sole_leader(nodes, limit).ok_or(Error::LeaderElectionTimeout)?;
    out.push_str(&format!("node {} is the leader\n", leader.id()));
    let t = Instant::now();
    let batches: Vec<&[tsvdb::Point]> = points.chunks(2_000).collect();
    let written = batches
        .iter()
        .map(|batch| leader.write_points(batch, limit))
        .sum::<cluster::Result<usize>>()?;
    out.push_str(&format!(
        "wrote {written} of {} points in {} batches through node {} in {:.0} ms\n",
        points.len(),
        batches.len(),
        leader.id(),
        secs(t.elapsed()) * 1e3
    ));
    let applied = leader.stats().applied_index;
    wait_for(limit, || {
        nodes.iter().all(|n| n.stats().applied_index >= applied).then_some(())
    })
    .ok_or(Error::ReplicationTimeout)?;
    if !same_data(nodes.iter())? {
        return Err(Error::ReplicatedDataMismatch);
    }
    out.push_str(&format!(
        "every node applied the log up to entry {applied}: true; same data on all: true\n"
    ));
    for node in nodes {
        let top = query::top_flows(node.db(), i64::MIN, i64::MAX, 1)?;
        let heaviest = top.first().map(|row| (&row.series, &row.value));
        out.push_str(&format!("node {}: heaviest flow Ok({heaviest:?})\n", node.id()));
    }
    if nodes.len() < 3 {
        out.push_str("(a failover needs at least 3 nodes)\n");
        return Ok(out);
    }
    let old = leader.id();
    leader.shutdown()?;
    let survivors: Vec<&ReplicatedDb> = nodes.iter().filter(|n| n.id() != old).collect();
    let next =
        wait_for(limit, || survivors.iter().copied().find(|n| n.is_leader())).ok_or(Error::FailoverElectionTimeout)?;
    out.push_str(&format!("stopped node {old}; the new leader is Some({})\n", next.id()));
    let marker = tsvdb::Point::new("demo").field("failover", tsvdb::FieldValue::UInt(1));
    let failover_written = next.write_points(&[marker], limit)?;
    out.push_str(&format!(
        "points written after the failover: Some(Some({failover_written}))\n"
    ));
    let target = next.stats().applied_index;
    wait_for(limit, || {
        survivors
            .iter()
            .all(|n| n.stats().applied_index >= target)
            .then_some(())
    })
    .ok_or(Error::FailoverReplicationTimeout)?;
    if !same_data(survivors.iter().copied())? {
        return Err(Error::FailoverDataMismatch);
    }
    out.push_str(&format!("the {} survivors hold the same data: true\n", survivors.len()));
    Ok(out)
}

/// Whether the databases of `nodes` hold exactly the same points.
fn same_data<'a>(nodes: impl Iterator<Item = &'a ReplicatedDb>) -> Res<bool> {
    let dumps = nodes.map(|node| node.db().dump()).collect::<tsvdb::Result<Vec<_>>>()?;
    Ok(dumps.windows(2).all(|pair| pair[0] == pair[1]))
}

fn socket_addr(flag: &str, s: &str) -> Res<SocketAddr> {
    s.parse().map_err(|source| Error::InvalidAddress {
        flag: flag.to_string(),
        value: s.to_string(),
        source,
    })
}

fn node_id(flag: &str, s: &str) -> Res<NodeId> {
    s.parse().map_err(|source| Error::InvalidNodeId {
        flag: flag.to_string(),
        value: s.to_string(),
        source,
    })
}

/// The secret in the file `--secret-file` names, if there is one.
fn secret(a: &Args) -> Res<Option<Secret>> {
    Ok(a.get("secret-file")
        .map(|path| Secret::from_file(Path::new(path)))
        .transpose()?)
}

/// Runs a node until a client stops it; `announce` is given the line that
/// says where it listens, as soon as it does.
fn serve_node(a: &Args, announce: &dyn Fn(String) -> Res<()>) -> Res<String> {
    a.check(&[
        "id",
        "dir",
        "raft",
        "client",
        "voters",
        "peer",
        "snapshot-every",
        "snapshot-chunk",
        "timeout-ms",
        "secret-file",
    ])?;
    let id = node_id("--id", a.req("id")?)?;
    let dir = Path::new(a.req("dir")?);
    let raft = socket_addr("--raft", a.req("raft")?)?;
    let client = socket_addr("--client", a.req("client")?)?;
    let voters = match a.get("voters") {
        Some(list) => (list.split(','))
            .map(|v| node_id("--voters", v))
            .collect::<Res<Vec<_>>>()?,
        None => Vec::new(),
    };
    let mut peers = Vec::new();
    for p in a.all("peer") {
        let (peer, addr) = p
            .split_once('=')
            .ok_or_else(|| Error::InvalidPeer { value: p.to_string() })?;
        peers.push((node_id("--peer", peer)?, socket_addr("--peer", addr)?));
    }
    let defaults = ClusterOptions::default();
    let secret = secret(a)?;
    let mut opts = ClusterOptions {
        raft: ServerOptions {
            snapshot_every: a.num("snapshot-every", defaults.raft.snapshot_every)?,
            ..defaults.raft
        },
        snapshot_chunk: a.num("snapshot-chunk", defaults.snapshot_chunk)?,
        ..defaults
    };
    opts.raft.net.secret = secret.clone();
    let timeout = Duration::from_millis(a.num("timeout-ms", 5_000)?);
    let db = Arc::new(ReplicatedDb::open(dir, id, raft, &voters, &peers, opts)?);
    let server = ClientServer::start_with(db.clone(), client, timeout, secret)?;
    let announced = announce(format!(
        "node {id} listening: raft {}, client {}",
        db.local_addr(),
        server.local_addr()
    ))
    .map_err(|source| Error::AnnounceNode {
        source: Box::new(source),
    });
    // A failed announce is kept in `announced` and reported with the shutdown errors below.
    if announced.is_ok() {
        server.wait_shutdown();
    }
    // The node first: a request in flight is answered `stopped` at once.
    let stopped = db.shutdown().map_err(Into::into);
    let server_stopped = server.stop().map_err(Into::into);
    combine_results(combine_results(announced, stopped), server_stopped)?;
    Ok(format!("node {id} stopped\n"))
}

fn serve(a: &Args) -> Res<String> {
    serve_node(a, &|line| {
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{line}")?;
        stdout.flush()?;
        Ok(())
    })
}

/// What a reply says, as the output of `client`.
fn render(reply: Reply) -> Res<String> {
    match reply {
        Reply::Ok(text) => Ok(format!("{text}\n")),
        Reply::Rows(rows) => {
            let mut out = String::new();
            for r in &rows {
                out.push_str(&format!("{}\t{}\t{}\n", r.series, r.ts, r.value));
            }
            out.push_str(&format!("{} rows\n", rows.len()));
            Ok(out)
        }
        Reply::Err { code, text } => Err(Error::RemoteReply { code, text }),
    }
}

/// Sends `req` to every node and reports each answer. A `strict` command
/// fails when any node did not do it; `status` shows the nodes that are down.
fn each_report(c: &ClusterClient, req: &Request, strict: bool) -> Res<String> {
    let replies = c.each(req);
    let total = replies.len();
    let mut out = String::new();
    let mut failed = 0;
    let mut outcome = Ok(());
    for (addr, reply) in replies {
        let text = match &reply {
            Ok(answer) => answer.to_string(),
            Err(error) => format!("unreachable: {error}"),
        };
        out.push_str(&format!("{addr}: {text}\n"));
        let cause = match reply {
            Ok(Reply::Ok(_)) => continue,
            Ok(Reply::Err {
                code,
                text: remote_text,
            }) => Error::RemoteReply {
                code,
                text: remote_text,
            },
            Ok(unexpected) => Error::UnexpectedReply { reply: unexpected },
            Err(source) => Error::Io(source),
        };
        failed += 1;
        outcome = combine_results(
            outcome,
            Err(Error::NodeRequest {
                address: addr,
                source: Box::new(cause),
            }),
        );
    }
    // Non-strict status reports node failures as output, rather than failing.
    if strict {
        outcome.map_err(|source| Error::NodesFailed {
            failed,
            total,
            report: out.trim_end().to_string(),
            source: Box::new(source),
        })?;
    }
    Ok(out)
}

fn client(a: &Args) -> Res<String> {
    let own = ["nodes", "timeout-ms", "patience-ms", "secret-file", "local", "keep"];
    a.check(&[&own[..], &QUERY_FLAGS[..]].concat())?;
    let nodes = (a.req("nodes")?.split(','))
        .map(|n| socket_addr("--nodes", n))
        .collect::<Res<Vec<_>>>()?;
    let timeout = Duration::from_millis(a.num("timeout-ms", 10_000)?);
    let patience = Duration::from_millis(a.num("patience-ms", 10_000)?);
    let mut c = ClusterClient::new(nodes, timeout, patience);
    c.set_secret(secret(a)?);
    let command = a.pos(1, "client command")?;
    // The request, and for one that goes to every node: whether it is strict.
    let (req, every) = match command {
        "status" => (Request::Status, Some(false)),
        "ping" => (Request::Ping, Some(true)),
        "shutdown" => (Request::Shutdown, Some(true)),
        "peer" => {
            let id = node_id("peer", a.pos(2, "node id")?)?;
            let addr = socket_addr("peer", a.pos(3, "address")?)?;
            (Request::Peer(id, addr), Some(true))
        }
        "transfer" => (Request::Transfer(node_id("transfer", a.pos(2, "node id")?)?), None),
        "write" => {
            let text = std::fs::read_to_string(a.pos(2, "line protocol file")?)?;
            (Request::Write(text), None)
        }
        "retain" => {
            let (measurement, keep) = retain_args(a)?;
            (Request::Retain { measurement, keep }, None)
        }
        "query" => {
            let (query, top_n) = query_args(a)?;
            let consistent = a.num::<u64>("local", 0)? == 0;
            let top = top_n.map(|n| n as u64);
            (Request::Query { consistent, query, top }, None)
        }
        other => {
            let change = Change::ALL
                .into_iter()
                .find(|change| change.verb().eq_ignore_ascii_case(other))
                .ok_or_else(|| Error::UnknownClientCommand {
                    command: other.to_string(),
                })?;
            (Request::Member(change, node_id(other, a.pos(2, "node id")?)?), None)
        }
    };
    if let Some(strict) = every {
        return each_report(&c, &req, strict);
    }
    let out = render(c.call(&req)?)?;
    Ok(match command {
        "write" => format!("wrote {} points\n", out.trim_end()),
        "retain" if out.trim_end() == "nothing" => "no data: nothing to drop\n".to_string(),
        "retain" => {
            let cutoff = out
                .trim_end()
                .parse::<i64>()
                .map_err(|source| Error::InvalidRetentionReply {
                    value: out.trim_end().to_string(),
                    source,
                })?;
            format!("dropped what ends before {cutoff} ns since 1970, on every node\n")
        }
        _ => out,
    })
}

/// Runs the command line `args` (without the program name); returns the
/// text to print on success.
pub fn run(args: &[String]) -> Res<String> {
    let a = Args::parse(args)?;
    match a.pos.first().map(String::as_str) {
        None | Some("help") => Ok(USAGE.to_string()),
        Some("gen-pcap") => gen_pcap(&a),
        Some("ingest") => ingest(&a),
        Some("write") => write_lp(&a),
        Some("query") => run_query(&a),
        Some("retain") => retain(&a),
        Some("kv-bench") => kv_bench(&a),
        Some("gen-cpu") => tsbs::gen_cpu(&a),
        Some("tsdb-bench") => tsbs::tsdb_bench(&a),
        Some("parse-bench") => parse_bench(&a),
        Some("crc-bench") => crc_bench(&a),
        Some("vopr") => vopr(&a),
        Some("cluster-demo") => cluster_demo(&a),
        Some("serve") => serve(&a),
        Some("client") => client(&a),
        Some(other) => Err(Error::UnknownCommand {
            command: other.to_string(),
        }),
    }
}
