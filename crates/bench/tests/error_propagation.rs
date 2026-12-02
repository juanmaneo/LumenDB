//! Error handling exercised through the public command runner and binary.

use std::error::Error as _;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn run(args: &[&str]) -> lumen_bench::Res<String> {
    lumen_bench::run(&args.iter().map(|arg| (*arg).to_string()).collect::<Vec<_>>())
}

fn directory(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    let path = std::env::temp_dir().join(format!("bench-errors-{}-{nonce}-{name}", std::process::id()));
    std::fs::create_dir(&path).expect("create test directory");
    path
}

#[test]
fn every_writer_failure_is_returned_by_the_public_runner() {
    let dir = directory("writers");
    let db = dir.join("db");
    let db_path = db.to_str().expect("UTF-8 database path");
    let input = dir.join("schema.lp");
    std::fs::write(
        &input,
        "cpu,datacenter=dc_0,hostname=host_0,region=region_0 usage_user=\"not a gauge\" 1451606400000000000\n",
    )
    .expect("write incompatible schema");
    run(&[
        "write",
        input.to_str().expect("UTF-8 input path"),
        "--db",
        db_path,
        "--sync",
        "0",
    ])
    .expect("seed incompatible schema");

    let error = run(&[
        "tsdb-bench",
        "--db",
        db_path,
        "--hosts",
        "1",
        "--hours",
        "1",
        "--interval",
        "1m",
        "--batch",
        "1",
        "--writers",
        "3",
        "--runs",
        "0",
        "--sync",
        "0",
        "--background",
        "0",
    ])
    .expect_err("worker schema failures must reach the caller");
    let message = error.to_string();
    for writer in 0..3 {
        assert!(message.contains(&format!("tsdb-bench writer {writer}:")), "{message}");
    }
    assert!(message.contains("usage_user"), "{message}");
    let mut source = error.source();
    let mut found_schema_error = false;
    while let Some(cause) = source {
        if matches!(cause.downcast_ref::<tsvdb::Error>(), Some(tsvdb::Error::Schema(_))) {
            found_schema_error = true;
            break;
        }
        source = cause.source();
    }
    assert!(
        found_schema_error,
        "original schema error missing from source chain: {error}"
    );
    let mut pending = vec![&error];
    let mut failed_writers = Vec::new();
    while let Some(failure) = pending.pop() {
        match failure {
            lumen_bench::Error::Combined { primary, secondary } => {
                pending.push(secondary);
                pending.push(primary);
            }
            lumen_bench::Error::WriterWrite { writer, source } => {
                assert!(matches!(source, tsvdb::Error::Schema(_)), "{source}");
                failed_writers.push(*writer);
            }
            other => panic!("unexpected writer failure: {other}"),
        }
    }
    assert_eq!(failed_writers, [0, 1, 2]);
    std::fs::remove_dir_all(dir).expect("remove test directory");
}

#[test]
fn zero_query_runs_still_succeed_with_multiple_writers() {
    let dir = directory("zero-runs");
    let report = run(&[
        "tsdb-bench",
        "--db",
        dir.to_str().expect("UTF-8 database path"),
        "--hosts",
        "1",
        "--hours",
        "1",
        "--interval",
        "1h",
        "--writers",
        "3",
        "--runs",
        "0",
        "--sync",
        "0",
        "--background",
        "0",
    ])
    .expect("zero runs skips query timing");
    assert!(report.contains("queries (best of 0 runs):\n\ndisk: "), "{report}");
    std::fs::remove_dir_all(dir).expect("remove test directory");
}

fn retain_reply(text: &'static str) -> lumen_bench::Res<String> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("bind reply server");
    listener.set_nonblocking(true).expect("nonblocking listener");
    let address = listener.local_addr().expect("reply server address").to_string();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut stream = loop {
            match listener.accept() {
                Ok((connection, _)) => break connection,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("accept reply client: {error}"),
            }
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("write timeout");
        let mut request = String::new();
        BufReader::new(&mut stream)
            .read_line(&mut request)
            .expect("read retention request");
        assert_eq!(request, "RETAIN * 1\n");
        writeln!(stream, "OK {text}").expect("send retention reply");
    });
    let result = run(&[
        "client",
        "--nodes",
        &address,
        "--timeout-ms",
        "1000",
        "--patience-ms",
        "1000",
        "retain",
        "--keep",
        "1",
    ]);
    server.join().expect("reply server completed");
    result
}

#[test]
fn malformed_retention_reply_is_not_reported_as_no_data() {
    let error = retain_reply("not-a-timestamp").expect_err("invalid cutoff must fail");
    assert!(
        error
            .source()
            .expect("retention parse source")
            .is::<std::num::ParseIntError>(),
        "{error}"
    );
    assert_eq!(
        retain_reply("nothing").expect("empty retention reply"),
        "no data: nothing to drop\n"
    );
    assert_eq!(
        retain_reply("123").expect("valid cutoff"),
        "dropped what ends before 123 ns since 1970, on every node\n"
    );
}

#[cfg(unix)]
#[test]
fn invalid_utf8_argument_is_reported_without_panicking() {
    use std::os::unix::ffi::OsStringExt;

    let output = Command::new(env!("CARGO_BIN_EXE_bench"))
        .arg(std::ffi::OsString::from_vec(vec![0xff]))
        .output()
        .expect("run bench");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("error: invalid UTF-8 argument:"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}

#[cfg(target_os = "linux")]
#[test]
fn stdout_failure_is_reported_without_panicking() {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .expect("open full device");
    let output = Command::new(env!("CARGO_BIN_EXE_bench"))
        .arg("help")
        .stdout(full)
        .output()
        .expect("run bench");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("error: "), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}
