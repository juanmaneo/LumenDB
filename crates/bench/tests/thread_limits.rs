//! Work that needs a thread the operating system refuses to start: the
//! failure is reported to the caller, not lost.

#[path = "support/child.rs"]
mod child;
#[path = "support/scratch.rs"]
mod scratch;

use scratch::tmp;

/// The text of the refusal of the operating system (EAGAIN).
const REFUSED: &str = "os error 11";

#[test]
fn a_writer_that_cannot_get_a_thread_fails_the_benchmark() {
    let case = "writer";
    if child::case().as_deref() != Some(case) {
        let out = child::without_new_threads("a_writer_that_cannot_get_a_thread_fails_the_benchmark", case);
        assert!(
            out.status.success(),
            "the child must see the refusal: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let root = tmp("thread-limits-writer");
    // No background thread: the database has to open without starting one.
    let db = root.join("db");
    let db = db.display().to_string();
    let args: Vec<String> = [
        "tsdb-bench",
        "--db",
        &db,
        "--hosts",
        "2",
        "--hours",
        "1",
        "--interval",
        "10m",
        "--batch",
        "3",
        "--runs",
        "0",
        "--writers",
        "2",
        "--background",
        "0",
        "--sync",
        "0",
    ]
    .iter()
    .map(|arg| arg.to_string())
    .collect();
    let error = lumen_bench::run(&args).expect_err("a writer needs a thread, and none can be started");
    assert!(
        error.to_string().starts_with("cannot spawn tsdb-bench writer 0: ") && error.to_string().contains(REFUSED),
        "the refusal of the thread must be reported, got {error}"
    );
    std::fs::remove_dir_all(&root).expect("remove the scratch directory");
}
