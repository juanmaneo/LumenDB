use lumen_bench::run;

fn cmd(s: &str) -> lumen_bench::Res<String> {
    run(&s.split_whitespace().map(String::from).collect::<Vec<_>>())
}

#[test]
fn generator_is_deterministic_and_complete() {
    let d = std::env::temp_dir().join(format!("bench-{}-gen-cpu", std::process::id()));
    match std::fs::remove_dir_all(&d) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("remove stale test directory: {error}"),
    }
    std::fs::create_dir_all(&d).unwrap();
    let (a, b) = (d.join("a.lp"), d.join("b.lp"));
    let make = |f: &std::path::Path, seed: u32| {
        cmd(&format!(
            "gen-cpu {} --hosts 3 --hours 1 --interval 10m --seed {seed}",
            f.display()
        ))
        .unwrap()
    };
    assert!(make(&a, 1).starts_with("wrote 18 rows ("));
    make(&b, 1);
    let text = std::fs::read_to_string(&a).unwrap();
    assert_eq!(text, std::fs::read_to_string(&b).unwrap());
    assert_eq!(text.lines().count(), 18);
    let first = text.lines().next().unwrap();
    assert!(first.starts_with("cpu,datacenter=dc_0,hostname=host_0,region=region_0 usage_user="));
    assert!(first.ends_with(" 1451606400000000000"));
    // Time order, then host order; every value in [0, 100].
    assert!(text.lines().nth(3).unwrap().contains("hostname=host_0,"));
    assert!(text.lines().nth(3).unwrap().ends_with(" 1451607000000000000"));
    let points = tsvdb::lineproto::parse(&text).unwrap();
    assert_eq!(points.len(), 18);
    for p in &points {
        assert_eq!(p.fields.len(), 10);
        for v in p.fields.values() {
            assert!((0.0..=100.0).contains(&v.as_f64().unwrap()));
        }
    }
    make(&b, 2);
    assert_ne!(text, std::fs::read_to_string(&b).unwrap());
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn bad_arguments() {
    let err = |s: &str| cmd(s).unwrap_err().to_string();
    for (args, want) in [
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
        assert_eq!(err(args), want, "{args}");
    }
    assert!(cmd("gen-cpu /nonexistent-dir/x.lp").is_err());
    // A full disk (/dev/full), when a batch is written and when the last bytes are.
    assert!(cmd("gen-cpu /dev/full --hosts 100 --hours 1").is_err());
    assert!(cmd("gen-cpu /dev/full --hosts 1 --hours 1 --interval 1h").is_err());
}

#[test]
fn benchmark_reports_every_case() {
    let d = std::env::temp_dir().join(format!("bench-{}-tsdb-bench", std::process::id()));
    match std::fs::remove_dir_all(&d) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("remove stale test directory: {error}"),
    }
    let out = cmd(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --batch 50 --runs 2 --flush-points 400 --sync 0",
        d.display()
    ))
    .unwrap();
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
    let again = cmd(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --runs 1 --ingest 0 --sync 0",
        d.display()
    ))
    .unwrap();
    assert!(
        again.contains("\ningest: skipped\nqueries (best of 1 runs):\n"),
        "{again}"
    );
    assert!(
        again.contains("   120 rows\n") && again.contains("   40 rows\n"),
        "{again}"
    );
    std::fs::remove_dir_all(&d).unwrap();
    // Several writers, and a failure of one of them (a database that is poisoned).
    let parallel = cmd(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --batch 50 --runs 1 --writers 3 --sync 0",
        d.display()
    ))
    .unwrap();
    assert!(parallel.contains(" on 3 threads ("), "{parallel}");
    assert!(parallel.contains("   120 rows\n"), "{parallel}");
    std::fs::remove_dir_all(&d).unwrap();
    for n in 0.. {
        let r = cmd(&format!(
            "tsdb-bench --db {}/w{n} --hosts 2 --hours 1 --interval 10m --batch 3 --runs 0 --writers 2 \
             --flush-points 4 --background 0 --fail-after {n}",
            d.display()
        ));
        match r {
            Ok(_) => break,
            Err(error) => assert_injected_io(&error),
        }
        assert!(n < 10_000, "fault sweep must reach a successful command");
    }
    std::fs::remove_dir_all(&d).unwrap();
    let one = cmd(&format!(
        "tsdb-bench --db {} --hosts 4 --hours 2 --interval 1m --runs 1 --ingest 0 --sync 0 --only lastpoint",
        d.display()
    ))
    .unwrap();
    assert!(one.contains("  lastpoint") && !one.contains("groupby"), "{one}");
    let no_queries = cmd(&format!(
        "tsdb-bench --db {} --hosts 2 --hours 1 --interval 10m --runs 0 --sync 0",
        d.display()
    ))
    .unwrap();
    assert!(
        no_queries.contains("queries (best of 0 runs):\n\ndisk: "),
        "{no_queries}"
    );
    assert!(!no_queries.contains("groupby"), "{no_queries}");
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn storage_errors_surface() {
    let d = std::env::temp_dir().join(format!("bench-{}-tsdb-bench-sweep", std::process::id()));
    match std::fs::remove_dir_all(&d) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("remove stale test directory: {error}"),
    }
    for n in 0.. {
        let r = cmd(&format!(
            "tsdb-bench --db {}/db{n} --hosts 2 --hours 1 --interval 10m --batch 5 --runs 1 \
             --flush-points 10 --background 0 --fail-after {n}",
            d.display()
        ));
        match r {
            Ok(_) => break,
            Err(error) => assert_injected_io(&error),
        }
        assert!(n < 10_000, "fault sweep must reach a successful command");
    }
    std::fs::remove_dir_all(&d).unwrap();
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
