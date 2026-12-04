use std::ffi::OsStr;
use std::time::{Duration, Instant};
use xtask_support::{failure, stdout, success, Sandbox};

#[test]
fn publish_uses_dependency_order_and_waits_between_crates() {
    let sandbox = Sandbox::new("publish-order", env!("CARGO_BIN_EXE_xtask"));
    let start = Instant::now();
    success(&sandbox.xtask_with(&["publish"], &[("XTASK_PUBLISH_PAUSE_MS", Some(OsStr::new("100")))]));
    assert!(
        start.elapsed() >= Duration::from_millis(600),
        "seven crates require six pauses"
    );
    assert_eq!(
        sandbox.calls(),
        [
            "lumen-cpu",
            "lumen-flashkv",
            "lumen-pcapfast",
            "lumen-raft",
            "lumen-tsvdb",
            "lumen-cluster",
            "lumen-bench"
        ]
        .map(|name| format!("publish -p {name}")),
        "publish dependencies first"
    );
}

#[test]
fn published_versions_are_skipped_and_rate_limits_are_retried() {
    let sandbox = Sandbox::new("publish-retry", env!("CARGO_BIN_EXE_xtask"));
    sandbox.cargo("case \"$3\" in\n lumen-cpu) echo 'already exists' >&2; exit 101;;\n lumen-flashkv) if [ ! -f \"$XTASK_TEST_BASE/retried\" ]; then touch \"$XTASK_TEST_BASE/retried\"; echo 'status 429' >&2; exit 101; fi;;\nesac\nexit 0");
    let output = sandbox.xtask(&["publish"]);
    success(&output);
    assert!(
        stdout(&output).contains("lumen-cpu 0.1.0: already on crates.io"),
        "skip published version"
    );
    assert_eq!(sandbox.calls().len(), 8, "retry only rate-limited crate");
}

#[test]
fn persistent_rate_limits_fail_after_fifteen_retries() {
    let sandbox = Sandbox::new("rate-limit", env!("CARGO_BIN_EXE_xtask"));
    sandbox.cargo("echo 'status 429 Too Many Requests' >&2\nexit 102");
    failure(&sandbox.xtask(&["publish"]), "after 15 retries");
    assert_eq!(sandbox.calls().len(), 16, "initial attempt plus fifteen retries");
}

#[test]
fn publish_failure_preserves_completed_progress_and_waits_for_child() {
    let sandbox = Sandbox::new("publish-error", env!("CARGO_BIN_EXE_xtask"));
    sandbox.cargo("case \"$3\" in lumen-cpu) exit 0;; esac\nprintf 'denied \\377\\n' >&2\nexec 2>&-\nsleep 0.05\nprintf joined > \"$XTASK_TEST_BASE/joined\"\nexit 17");
    let output = sandbox.xtask(&["publish"]);
    failure(&output, "lumen-cpu 0.1.0: published");
    failure(&output, "exit status: 17");
    assert_eq!(
        std::fs::read_to_string(sandbox.base.join("joined")).expect("child completion marker"),
        "joined",
        "wait despite non-UTF-8 stderr"
    );
}

#[test]
fn publish_requires_a_clean_tagged_head() {
    let sandbox = Sandbox::new("publish-preconditions", env!("CARGO_BIN_EXE_xtask"));
    sandbox.write("new-file", "dirty");
    failure(&sandbox.xtask(&["publish"]), "working tree has changes");
    sandbox.commit_all("after release");
    failure(&sandbox.xtask(&["publish"]), "HEAD is not tagged v0.1.0");
    assert!(
        sandbox.calls().is_empty(),
        "precondition failures must never invoke cargo"
    );
}
