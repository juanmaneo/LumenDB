//! The `gen-cpu` and `tsdb-bench` commands, through the public runner.

#[path = "support/command.rs"]
mod command;
#[path = "support/failure.rs"]
mod failure;
#[path = "support/scratch.rs"]
mod scratch;

use command::{cmd, ok};
use failure::err;
use scratch::tmp;

#[test]
fn generator_is_deterministic_and_complete() {
    let dir = tmp("gen-cpu");
    let (a, b) = (dir.join("a.lp"), dir.join("b.lp"));
    let make = |file: &std::path::Path, seed: u32| {
        ok(&format!(
            "gen-cpu {} --hosts 3 --hours 1 --interval 10m --seed {seed}",
            file.display()
        ))
    };
    assert!(make(&a, 1).starts_with("wrote 18 rows ("));
    make(&b, 1);
    let text = std::fs::read_to_string(&a).expect("read the first file");
    let twin = std::fs::read_to_string(&b).expect("read the second file");
    assert_eq!(text, twin, "the same seed must write the same rows");
    assert_eq!(text.lines().count(), 18);
    let first = text.lines().next().expect("the first row");
    assert!(first.starts_with("cpu,datacenter=dc_0,hostname=host_0,region=region_0 usage_user="));
    assert!(first.ends_with(" 1451606400000000000"));
    // Time order, then host order; every value in [0, 100].
    let fourth = text.lines().nth(3).expect("the fourth row");
    assert!(fourth.contains("hostname=host_0,"));
    assert!(fourth.ends_with(" 1451607000000000000"));
    let points = tsvdb::lineproto::parse(&text).expect("the rows parse as line protocol");
    assert_eq!(points.len(), 18);
    for point in &points {
        assert_eq!(point.fields.len(), 10);
        for value in point.fields.values() {
            let number = value.as_f64().expect("every gauge is a float");
            assert!((0.0..=100.0).contains(&number), "gauge {number} out of range");
        }
    }
    make(&b, 2);
    let reseeded = std::fs::read_to_string(&b).expect("read the reseeded file");
    assert_ne!(text, reseeded, "a new seed must change the rows");
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}

#[test]
fn bad_arguments() {
    for (line, want) in [
        ("gen-cpu", "missing output file"),
        ("gen-cpu f --x 1", "unknown flag --x"),
        (
            "gen-cpu f --hosts 0",
            "--hosts, --hours and --interval must be more than 0",
        ),
        (
            "gen-cpu f --hours 0",
            "--hosts, --hours and --interval must be more than 0",
        ),
        (
            "gen-cpu f --interval 0s",
            "--hosts, --hours and --interval must be more than 0",
        ),
        ("gen-cpu f --hosts z", "--hosts: invalid number \"z\""),
        ("gen-cpu f --hours 99999", "--hours: invalid number \"99999\""),
        ("gen-cpu f --interval soon", "--interval: invalid duration \"soon\""),
        ("gen-cpu f --seed z", "--seed: invalid number \"z\""),
        ("tsdb-bench --x 1", "unknown flag --x"),
        ("tsdb-bench", "missing --db"),
        ("tsdb-bench --db x --batch z", "--batch: invalid number \"z\""),
        ("tsdb-bench --db x --runs z", "--runs: invalid number \"z\""),
        ("tsdb-bench --db x --ingest z", "--ingest: invalid number \"z\""),
        ("tsdb-bench --db x --threads z", "--threads: invalid number \"z\""),
        ("tsdb-bench --db x --writers z", "--writers: invalid number \"z\""),
        (
            "tsdb-bench --db x --hosts 0",
            "--hosts, --hours and --interval must be more than 0",
        ),
        (
            "tsdb-bench --db x --flush-points z",
            "--flush-points: invalid number \"z\"",
        ),
    ] {
        assert_eq!(err(line), want, "{line}");
    }
    assert!(
        err("gen-cpu /nonexistent-dir/x.lp").contains("No such file or directory"),
        "a missing directory must be reported"
    );
    // A full disk (/dev/full), when a batch is written and when the last bytes are.
    assert!(err("gen-cpu /dev/full --hosts 100 --hours 1").contains("No space left on device"));
    assert!(err("gen-cpu /dev/full --hosts 1 --hours 1 --interval 1h").contains("No space left on device"));
}

#[test]
fn benchmark_reports_every_case() {
    let root = tmp("tsdb-bench");
    let db = root.join("db");
    let out = ok(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --batch 50 --runs 2 --flush-points 400 --sync 0",
        db.display()
    ));
    assert!(out.starts_with("4 hosts x 10 gauges, 120 readings each every 60000 ms: 480 rows, 4800 values, batch 50\n"));
    for name in [
        "single-groupby-1-1-1 ",
        "single-groupby-1-1-12",
        "cpu-max-all-1",
        "double-groupby-1",
        "double-groupby-all",
        "lastpoint",
        "sum-everything-1",
        "sum-everything-all",
    ] {
        assert!(out.contains(&format!("  {name}")), "{name} in {out}");
    }
    // Per minute for the host over the 120 minutes there are: 60 rows in
    // the first hour; one row per host and hour (two hours); 10 fields.
    assert!(out.contains("   60 rows\n"), "{out}");
    assert!(out.contains("   120 rows\n"), "{out}");
    assert!(out.contains("   40 rows\n"), "{out}");
    assert!(out.contains("   8 rows\n"), "{out}");
    assert!(out.contains("\ndisk: "), "{out}");
    let again = ok(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --runs 1 --ingest 0 --sync 0",
        db.display()
    ));
    assert!(
        again.contains("\ningest: skipped\nqueries (best of 1 runs):\n"),
        "{again}"
    );
    assert!(
        again.contains("   120 rows\n") && again.contains("   40 rows\n"),
        "{again}"
    );
    // Several writers, on a fresh database.
    let parallel = ok(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --batch 50 --runs 1 --writers 3 --sync 0",
        root.join("parallel").display()
    ));
    assert!(parallel.contains(" on 3 threads ("), "{parallel}");
    assert!(parallel.contains("   120 rows\n"), "{parallel}");
    // A failure of one of several writers, at every storage operation in turn.
    for n in 0.. {
        let result = cmd(&format!(
            "tsdb-bench --db {}/w{n} --hosts 2 --hours 1 --interval 10m --batch 3 --runs 0 --writers 2 \
             --flush-points 4 --background 0 --fail-after {n}",
            root.display()
        ));
        match result {
            Ok(_) => break,
            Err(error) => assert_injected_io(&error),
        }
        assert!(n < 10_000, "fault sweep must reach a successful command");
    }
    let one = ok(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --runs 1 --ingest 0 --sync 0 --only lastpoint",
        root.join("only").display()
    ));
    assert!(one.contains("  lastpoint") && !one.contains("groupby"), "{one}");
    let no_queries = ok(&format!(
        "tsdb-bench --db {} --hosts 2 --hours 1 --interval 10m --runs 0 --sync 0",
        root.join("no-queries").display()
    ));
    assert!(
        no_queries.contains("queries (best of 0 runs):\n\ndisk: "),
        "{no_queries}"
    );
    assert!(!no_queries.contains("groupby"), "{no_queries}");
    std::fs::remove_dir_all(&root).expect("remove the scratch directory");
}

#[test]
fn storage_errors_surface() {
    let root = tmp("tsdb-bench-sweep");
    for n in 0.. {
        let result = cmd(&format!(
            "tsdb-bench --db {}/db{n} --hosts 2 --hours 1 --interval 10m --batch 5 --runs 1 \
             --flush-points 10 --background 0 --fail-after {n}",
            root.display()
        ));
        match result {
            Ok(_) => break,
            Err(error) => assert_injected_io(&error),
        }
        assert!(n < 10_000, "fault sweep must reach a successful command");
    }
    std::fs::remove_dir_all(&root).expect("remove the scratch directory");
}

fn assert_injected_io(error: &lumen_bench::Error) {
    let mut current: &(dyn std::error::Error + 'static) = error;
    loop {
        if let Some(io_error) = current.downcast_ref::<std::io::Error>() {
            assert_eq!(io_error.kind(), std::io::ErrorKind::Other, "injected I/O kind");
            assert!(io_error.to_string().starts_with("injected fault at op "), "{io_error}");
            return;
        }
        current = current
            .source()
            .expect("fault sweep must retain the original I/O cause");
    }
}
