use std::ffi::OsStr;
use xtask_support::{failure, success, Sandbox};

#[test]
fn perf_builds_then_times_the_benchmark() {
    let sandbox = Sandbox::new("perf", env!("CARGO_BIN_EXE_xtask"));
    success(&sandbox.xtask(&["perf", "--runs", "3"]));
    let calls = sandbox.calls();
    assert_eq!(calls[0], "build --release -q -p lumen-bench", "build before timing");
    assert!(
        calls[1].starts_with("hyperfine --runs 3 ") && calls[1].ends_with("crc-bench"),
        "hyperfine must time crc-bench with the given runs: {calls:?}"
    );
    sandbox.write_base("calls", "");
    let bin = sandbox.base.join("bin");
    let hyperfine = OsStr::new(bin.to_str().expect("fixture path is UTF-8"));
    success(&sandbox.xtask_with(&["perf"], &[("XTASK_HYPERFINE", None), ("PATH", Some(hyperfine))]));
    assert!(sandbox.calls()[1].starts_with("hyperfine --runs 10 "), "default runs");
}

#[test]
fn perf_reports_bad_arguments_and_hyperfine_failures() {
    let sandbox = Sandbox::new("perf-errors", env!("CARGO_BIN_EXE_xtask"));
    failure(&sandbox.xtask(&["perf", "--runs"]), "needs a value");
    failure(&sandbox.xtask(&["perf", "--runs", "x"]), "invalid number");
    failure(&sandbox.xtask(&["perf", "--bogus", "1"]), "unknown perf flag");
    let broken = sandbox.xtask_with(&["perf"], &[("XTASK_TEST_HYPERFINE_EXIT", Some(OsStr::new("3")))]);
    failure(&broken, "hyperfine");
    let missing = sandbox.base.join("bin/absent");
    failure(
        &sandbox.xtask_with(&["perf"], &[("XTASK_HYPERFINE", Some(missing.as_os_str()))]),
        "cannot run",
    );
    sandbox.cargo("exit 4");
    failure(&sandbox.xtask(&["perf"]), "cargo build");
}
