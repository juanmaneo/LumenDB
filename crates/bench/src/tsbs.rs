//! `tsdb-bench` and `gen-cpu`: a workload in the style of TSBS (the Time
//! Series Benchmark Suite) "cpu-only" use case. Every host reports ten CPU
//! gauges every `--interval`, as a random walk that stays between 0 and 100.
//! The generator is deterministic, so `gen-cpu` writes exactly the line
//! protocol that `tsdb-bench` ingests, and another database can be given the
//! same data to compare with.

use crate::{best_and_median, combine_results, db_options, open_db, secs, Args, Error, Res};
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tsvdb::partition::HOUR_NS;
use tsvdb::{Agg, Db, Query};

/// 2016-01-01T00:00:00Z, where TSBS starts too.
const START_NS: i64 = 1_451_606_400_000_000_000;
const MINUTE_NS: i64 = 60_000_000_000;

pub(crate) const FIELDS: [&str; 10] = [
    "usage_user",
    "usage_system",
    "usage_idle",
    "usage_nice",
    "usage_iowait",
    "usage_irq",
    "usage_softirq",
    "usage_steal",
    "usage_guest",
    "usage_guest_nice",
];

/// The flags that describe the data (`tsdb-bench` and `gen-cpu`).
pub(crate) const DATA_FLAGS: [&str; 4] = ["hosts", "hours", "interval", "seed"];

struct Workload {
    hosts: u64,
    /// Readings per host.
    steps: u64,
    interval: i64,
    seed: u64,
}

impl Workload {
    fn from_args(a: &Args) -> Res<Workload> {
        let hosts = a.num::<u32>("hosts", 100)?;
        let hours = a.num::<u16>("hours", 24)?;
        let interval = a.duration("interval")?.unwrap_or(10_000_000_000);
        if (hosts == 0) | (hours == 0) | (interval <= 0) {
            return Err(Error::NonPositiveWorkload { hosts, hours, interval });
        }
        Ok(Workload {
            hosts: u64::from(hosts),
            steps: (i64::from(hours) * HOUR_NS / interval).max(1) as u64,
            interval,
            seed: a.num("seed", 42)?,
        })
    }

    fn rows(&self) -> u64 {
        self.hosts * self.steps
    }
}

/// Line protocol for the workload, in time order and, at one time, host order.
struct Gen<'a> {
    w: &'a Workload,
    next: u64,
    rng: u64,
    /// The ten gauges of every host.
    walk: Vec<[f64; FIELDS.len()]>,
}

impl<'a> Gen<'a> {
    fn new(w: &'a Workload) -> Gen<'a> {
        Gen {
            w,
            next: 0,
            rng: w.seed | 1,
            walk: vec![[50.0; FIELDS.len()]; w.hosts as usize],
        }
    }

    fn done(&self) -> bool {
        self.next >= self.w.rows()
    }

    /// xorshift64*, as a number in [0, 1).
    fn random(&mut self) -> f64 {
        self.rng ^= self.rng >> 12;
        self.rng ^= self.rng << 25;
        self.rng ^= self.rng >> 27;
        (self.rng.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Appends up to `rows` lines to `out`.
    fn batch(&mut self, rows: usize, out: &mut String) {
        // Saturating: a batch size near the integer limit means "everything".
        let end = self.w.rows().min(self.next.saturating_add(rows as u64));
        while self.next < end {
            let (host, step) = (self.next % self.w.hosts, self.next / self.w.hosts);
            out.push_str(&format!(
                "cpu,datacenter=dc_{},hostname=host_{host},region=region_{} ",
                host % 20,
                host % 5
            ));
            for (i, name) in FIELDS.iter().enumerate() {
                let step_by = self.random() * 2.0 - 1.0;
                let gauge = &mut self.walk[host as usize][i];
                *gauge = (*gauge + step_by).clamp(0.0, 100.0);
                out.push_str(&format!("{}{name}={gauge:.4}", if i == 0 { "" } else { "," }));
            }
            out.push_str(&format!(" {}\n", START_NS + step as i64 * self.w.interval));
            self.next += 1;
        }
    }
}

pub(crate) fn gen_cpu(a: &Args) -> Res<String> {
    a.check(&DATA_FLAGS)?;
    let path = a.pos(1, "output file")?;
    let w = Workload::from_args(a)?;
    let t = Instant::now();
    let mut out = BufWriter::new(File::create(path)?);
    let (mut gen, mut text, mut bytes) = (Gen::new(&w), String::new(), 0);
    while !gen.done() {
        text.clear();
        gen.batch(5000, &mut text);
        out.write_all(text.as_bytes())?;
        bytes += text.len();
    }
    out.flush()?;
    Ok(format!(
        "wrote {} rows ({bytes} bytes) to {path} in {:.1} ms\n",
        w.rows(),
        secs(t.elapsed()) * 1e3
    ))
}

/// A named group of queries that are timed together (TSBS runs one query per
/// reading of all ten gauges, so those groups have ten).
struct Case {
    name: &'static str,
    queries: Vec<Query>,
}

fn cases(w: &Workload) -> Vec<Case> {
    let host = format!("host_{}", w.hosts / 2);
    let hours = |n: i64| (START_NS, START_NS + n * HOUR_NS);
    let one_host = |q: Query| q.filter("hostname", host.clone());
    let per_field =
        |f: &dyn Fn(Query) -> Query| -> Vec<Query> { FIELDS.iter().map(|name| f(Query::new("cpu", *name))).collect() };
    let (from, to) = hours(1);
    let (from12, to12) = hours(12);
    let (from8, to8) = hours(8);
    let max_per_minute = |q: Query| q.agg(Agg::Max).every(MINUTE_NS);
    vec![
        Case {
            name: "single-groupby-1-1-1",
            queries: vec![max_per_minute(one_host(Query::new("cpu", FIELDS[0]))).range(from, to)],
        },
        Case {
            name: "single-groupby-1-1-12",
            queries: vec![max_per_minute(one_host(Query::new("cpu", FIELDS[0]))).range(from12, to12)],
        },
        Case {
            name: "cpu-max-all-1",
            queries: per_field(&|q| one_host(q).range(from8, to8).agg(Agg::Max).every(HOUR_NS)),
        },
        Case {
            name: "double-groupby-1",
            queries: vec![Query::new("cpu", FIELDS[0])
                .range(from12, to12)
                .agg(Agg::Mean)
                .every(HOUR_NS)],
        },
        Case {
            name: "double-groupby-all",
            queries: per_field(&|q| q.range(from12, to12).agg(Agg::Mean).every(HOUR_NS)),
        },
        Case {
            name: "lastpoint",
            queries: per_field(&|q| q.latest()),
        },
        Case {
            name: "sum-everything-1",
            queries: vec![Query::new("cpu", FIELDS[0]).agg(Agg::Sum)],
        },
        Case {
            name: "sum-everything-all",
            queries: per_field(&|q| q.agg(Agg::Sum)),
        },
    ]
}

/// Runs a case `runs` times: a line with its timings, or the first error.
fn run_case(db: &Db, case: &Case, runs: usize) -> Res<String> {
    let measured = (0..runs)
        .map(|_| {
            let t = Instant::now();
            let rows = case
                .queries
                .iter()
                .map(|q| db.query(q).map(|r| r.len()))
                .sum::<tsvdb::Result<usize>>();
            rows.map(|n| (secs(t.elapsed()), n))
        })
        .collect::<tsvdb::Result<Vec<_>>>()?;
    let rows = measured.first().map_or(0, |sample| sample.1);
    let (best, median) = best_and_median(measured.into_iter().map(|sample| sample.0).collect());
    Ok(format!(
        "  {:<24} best {:>10.3} ms   median {:>10.3} ms   {rows} rows\n",
        case.name,
        best * 1e3,
        median * 1e3
    ))
}

fn writer_panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
        .to_string()
}

fn writer_outcome(writer: usize, outcome: std::thread::Result<tsvdb::Result<()>>) -> Res<()> {
    match outcome {
        Ok(written) => written.map_err(|source| Error::WriterWrite { writer, source }),
        Err(payload) => Err(Error::WriterPanic {
            writer,
            message: writer_panic_message(&*payload),
        }),
    }
}

fn write_batches<F>(batches: &[String], writers: usize, write_batch: F) -> Res<()>
where
    F: Fn(&str) -> tsvdb::Result<()> + Sync,
{
    let next = AtomicUsize::new(0);
    let write_batch_ref = &write_batch;
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        let mut result: Res<()> = Ok(());
        for writer in 0..writers {
            let spawned = std::thread::Builder::new().spawn_scoped(scope, || -> tsvdb::Result<()> {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(text) = batches.get(i) else { break };
                    write_batch_ref(text)?;
                }
                Ok(())
            });
            match spawned {
                Ok(handle) => handles.push((writer, handle)),
                Err(source) => {
                    result = Err(Error::WriterSpawn { writer, source });
                    break;
                }
            }
        }
        // Join every worker even after a failure, so scope exit cannot rethrow
        // a panic from a worker whose handle was skipped.
        for (writer, handle) in handles {
            result = combine_results(result, writer_outcome(writer, handle.join()));
        }
        result
    })
}

fn disk_bytes(dir: &str) -> std::io::Result<u64> {
    std::fs::read_dir(Path::new(dir))?
        .map(|entry| entry.and_then(|entry| entry.metadata().map(|metadata| metadata.len())))
        .sum()
}

fn finish_report(out: &str, query_report: &str, dir: &str) -> Res<String> {
    Ok(format!(
        "{out}{}\ndisk: {} bytes\n",
        query_report.trim_end(),
        disk_bytes(dir)?
    ))
}

pub(crate) fn tsdb_bench(a: &Args) -> Res<String> {
    a.check(
        &[
            &DATA_FLAGS[..],
            &["batch", "runs", "flush-points", "ingest", "threads", "only", "writers"],
        ]
        .concat(),
    )?;
    let w = Workload::from_args(a)?;
    let batch = a.num::<usize>("batch", 5000)?.max(1);
    let runs = a.num::<usize>("runs", 5)?;
    let ingest = a.num::<u64>("ingest", 1)? != 0;
    let only = a.get("only").unwrap_or("");
    let writers = a.num::<usize>("writers", 1)?.max(1);
    let (dir, mut opts) = db_options(a)?;
    opts.threads = a.num("threads", 0)?;
    let db = open_db((dir, opts))?;
    let mut gen = Gen::new(&w);
    if !ingest {
        gen.next = w.rows();
    }
    // The text is made first (it is not what is measured), then written by
    // --writers threads, each taking the next batch when it is free, like
    // that many clients of a server.
    let mut batches = Vec::new();
    while !gen.done() {
        let mut text = String::new();
        gen.batch(batch, &mut text);
        batches.push(text);
    }
    let t = Instant::now();
    let write_result = write_batches(&batches, writers, |text| db.write_lines(text).map(|_| ()));
    if let Err(error) = write_result {
        return combine_results(Err(error), db.close().map_err(Into::into));
    }
    let write = t.elapsed();
    let flush_start = Instant::now();
    db.flush()?;
    let flush = flush_start.elapsed();
    let (rows, values) = (w.rows(), w.rows() * FIELDS.len() as u64);
    let total = secs(write + flush);
    let stats = db.stats();
    let ingested = format!(
        "ingest: {:.1} ms: {:.0} rows/s, {:.2} M values/s\n\
         \x20 write_lines {:.1} ms on {writers} threads ({} of {} batches the fast way), final flush {:.1} ms; {} flushes, {} series, {} columns\n",
        total * 1e3,
        rows as f64 / total,
        values as f64 / total / 1e6,
        secs(write) * 1e3,
        stats.fast_writes,
        rows.div_ceil(batch as u64),
        secs(flush) * 1e3,
        stats.flushes,
        stats.series,
        stats.columns,
    );
    let out = format!(
        "{} hosts x {} gauges, {} readings each every {} ms: {rows} rows, {values} values, batch {batch}\n\
         {}queries (best of {runs} runs):\n",
        w.hosts,
        FIELDS.len(),
        w.steps,
        w.interval / 1_000_000,
        if ingest {
            ingested
        } else {
            "ingest: skipped\n".to_string()
        },
    );
    let queries = cases(&w)
        .iter()
        .filter(|c| (runs > 0) & c.name.contains(only))
        .map(|c| run_case(&db, c, runs))
        .collect::<Res<String>>();
    let query_report = combine_results(queries, db.close().map_err(Into::into))?;
    finish_report(&out, &query_report, dir)
}

#[cfg(test)]
#[allow(clippy::expect_used)] // Test failures are assertions.
mod tests {
    use super::*;
    use std::sync::Arc;

    fn writer_failure() -> Result<(), &'static str> {
        Err("writer failed")
    }

    fn workload(hosts: u64, steps: u64, interval: i64, seed: u64) -> Workload {
        Workload {
            hosts,
            steps,
            interval,
            seed,
        }
    }

    #[test]
    fn workload_uses_defaults_and_calculates_readings() {
        let args = Args::parse(&[]).expect("empty arguments parse");
        let default = Workload::from_args(&args).expect("defaults form a valid workload");
        assert_eq!(default.hosts, 100);
        assert_eq!(default.steps, 8_640);
        assert_eq!(default.interval, 10_000_000_000);
        assert_eq!(default.seed, 42);
        assert_eq!(default.rows(), 864_000);

        let args = Args::parse(&[
            "--hosts".into(),
            "3".into(),
            "--hours".into(),
            "1".into(),
            "--interval".into(),
            "90m".into(),
            "--seed".into(),
            "7".into(),
        ])
        .expect("arguments parse");
        let short = Workload::from_args(&args).expect("valid workload");
        assert_eq!(short.hosts, 3);
        assert_eq!(short.steps, 1, "a short workload still has one reading");
        assert_eq!(short.interval, 90 * MINUTE_NS);
        assert_eq!(short.seed, 7);
        assert_eq!(short.rows(), 3);
    }

    #[test]
    fn workload_rejects_each_nonpositive_dimension() {
        for args in [
            vec!["--hosts".into(), "0".into()],
            vec!["--hours".into(), "0".into()],
            vec!["--interval".into(), "0s".into()],
        ] {
            assert!(matches!(
                Workload::from_args(&Args::parse(&args).expect("arguments parse")),
                Err(Error::NonPositiveWorkload { .. })
            ));
        }
    }

    #[test]
    fn generator_batches_are_bounded_ordered_and_deterministic() {
        let workload = workload(2, 2, MINUTE_NS, 7);
        let mut generator = Gen::new(&workload);
        let mut text = String::new();
        generator.batch(3, &mut text);
        assert_eq!(text.lines().count(), 3);
        let lines: Vec<_> = text.lines().collect();
        assert!(lines[0].contains("hostname=host_0,"));
        assert!(lines[1].contains("hostname=host_1,"));
        assert!(lines[2].contains("hostname=host_0,"));
        assert!(lines[0].ends_with(&format!(" {START_NS}")));
        assert!(lines[1].ends_with(&format!(" {START_NS}")));
        assert!(lines[2].ends_with(&format!(" {}", START_NS + MINUTE_NS)));
        assert_eq!(
            lines[0]
                .split_once(' ')
                .expect("fields present")
                .1
                .split_once(' ')
                .expect("timestamp present")
                .0
                .split(',')
                .count(),
            FIELDS.len()
        );

        let mut repeated = Gen::new(&workload);
        let mut expected = String::new();
        repeated.batch(3, &mut expected);
        assert_eq!(text, expected);

        generator.batch(usize::MAX, &mut text);
        assert_eq!(
            text.lines().count(),
            4,
            "excess batch capacity writes only remaining rows"
        );
        assert!(generator.done());
        generator.batch(1, &mut text);
        assert_eq!(text.lines().count(), 4, "completed generators write nothing");
    }

    #[test]
    fn generator_seed_and_zero_seed_are_reproducible() {
        let workload = workload(1, 2, MINUTE_NS, 0);
        let mut a = Gen::new(&workload);
        let mut b = Gen::new(&workload);
        let (mut first, mut second) = (String::new(), String::new());
        a.batch(2, &mut first);
        b.batch(2, &mut second);
        assert_eq!(first, second);
        assert!(first.lines().all(|line| line.contains("usage_guest_nice=")));
    }

    #[test]
    fn query_cases_have_expected_shapes_and_filters() {
        let cases = cases(&workload(4, 10, MINUTE_NS, 1));
        assert_eq!(
            cases.iter().map(|case| case.name).collect::<Vec<_>>(),
            [
                "single-groupby-1-1-1",
                "single-groupby-1-1-12",
                "cpu-max-all-1",
                "double-groupby-1",
                "double-groupby-all",
                "lastpoint",
                "sum-everything-1",
                "sum-everything-all",
            ]
        );
        assert_eq!(
            cases.iter().map(|case| case.queries.len()).collect::<Vec<_>>(),
            [1, 1, 10, 1, 10, 10, 1, 10]
        );

        let one_host = &cases[0].queries[0];
        assert_eq!(one_host.measurement, "cpu");
        assert_eq!(one_host.field, FIELDS[0]);
        assert!(one_host
            .filters
            .iter()
            .any(|(key, value)| key == "hostname" && value == "host_2"));

        let latest = &cases[5].queries;
        assert!(latest.iter().all(|query| query.latest));
        assert!(latest.iter().map(|query| query.field.as_str()).eq(FIELDS));
    }

    #[test]
    fn run_case_reports_zero_runs_and_successful_queries() {
        let opts = tsvdb::DbOptions {
            kv: flashkv::DbOptions {
                env: Arc::new(flashkv::memenv::MemEnv::new()),
                background: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Db::open(Path::new("run-case-zero"), opts).expect("the database opens in memory");
        let empty = Case {
            name: "empty",
            queries: Vec::new(),
        };
        assert!(run_case(&db, &empty, 0)
            .expect("zero runs are valid")
            .contains("0 rows"));

        db.write_lines("cpu,host=a usage=1i 1\n")
            .expect("the numeric point is written");
        let populated = Case {
            name: "populated",
            queries: vec![Query::new("cpu", "usage")],
        };
        assert!(run_case(&db, &populated, 1).expect("query succeeds").contains("1 rows"));
    }

    #[test]
    fn run_case_returns_the_first_query_error() {
        let opts = tsvdb::DbOptions {
            kv: flashkv::DbOptions {
                env: Arc::new(flashkv::memenv::MemEnv::new()),
                background: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Db::open(Path::new("run-case"), opts).expect("the database opens in memory");
        let case = Case {
            name: "empty-range",
            queries: vec![Query::new("cpu", FIELDS[0]).range(1, 1)],
        };
        assert!(matches!(
            run_case(&db, &case, 1),
            Err(Error::Tsdb(tsvdb::Error::Query(_)))
        ));
    }

    #[test]
    fn disk_bytes_counts_files_and_reports_a_missing_directory() {
        let dir = std::env::temp_dir().join(format!("lumen-disk-bytes-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("test directory is created");
        let file = dir.join("payload");
        std::fs::write(&file, b"bytes").expect("test file is written");
        assert_eq!(
            disk_bytes(dir.to_str().expect("path is UTF-8")).expect("directory is readable"),
            5
        );

        assert!(finish_report("out", "query\n", dir.to_str().expect("path is UTF-8"))
            .expect("a readable directory finishes the report")
            .ends_with("disk: 5 bytes\n"));

        std::fs::remove_dir_all(&dir).expect("test directory is removed");
        let error = disk_bytes("/nonexistent-lumen-dir").expect_err("the directory is missing");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        finish_report("out", "query\n", "/nonexistent-lumen-dir")
            .expect_err("the benchmark report propagates disk-accounting failures");
    }

    #[test]
    fn writer_worker_panic_is_reported_without_rethrowing_at_scope_exit() {
        let batches = vec!["batch".to_string()];
        let writer = |_: &str| {
            writer_failure().expect("test writer deliberately panics");
            Ok(())
        };
        write_batches(&[], 1, &writer).expect("an empty batch list finishes normally");
        let error = write_batches(&batches, 1, &writer).expect_err("writer panic is returned as a benchmark error");

        assert!(
            matches!(&error, Error::WriterPanic { writer: 0, message } if message == "test writer deliberately panics: \"writer failed\""),
            "expected a writer panic error, got {error}"
        );
    }

    #[test]
    fn writer_panic_payloads_are_converted_to_errors() {
        // The payloads a panic carries, as `JoinHandle::join` hands them over.
        let borrowed: Box<dyn std::any::Any + Send> = Box::new("borrowed panic");
        let owned: Box<dyn std::any::Any + Send> = Box::new(String::from("owned panic"));
        let other: Box<dyn std::any::Any + Send> = Box::new(7_u8);
        assert_eq!(writer_panic_message(&*borrowed), "borrowed panic");
        assert_eq!(writer_panic_message(&*owned), "owned panic");
        assert_eq!(writer_panic_message(&*other), "non-string panic payload");
    }
}
