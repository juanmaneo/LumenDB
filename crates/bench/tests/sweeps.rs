//! Fault sweeps: each storage command runs with an I/O error injected at one
//! filesystem operation after another, until a run gets through. Every
//! failed run must fail with the injected error, never with anything else.

#[path = "support/command.rs"]
mod command;
#[path = "support/scratch.rs"]
mod scratch;

use std::path::Path;

use command::{cmd, ok};
use scratch::tmp;

/// Runs `make(db)` with `--fail-after` at every operation in turn, until a run
/// succeeds. `make` builds the command line, and may run setup steps first.
fn sweep(name: &str, make: impl Fn(&Path) -> String) {
    let d = tmp(name);
    for n in 0.. {
        let db = d.join(format!("db{n}"));
        let line = format!("{} --background 0 --fail-after {n}", make(&db));
        match cmd(&line) {
            Ok(_) => break,
            Err(e) => assert!(
                e.to_string().contains("injected fault"),
                "{line}: the failure should be the injected one, got: {e}"
            ),
        }
    }
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn fault_injection_sweeps() {
    let d = tmp("sweep-input");
    let cap = d.join("c.pcap");
    ok(&format!("gen-pcap {} --packets 300 --flows 5", cap.display()));
    let lp = d.join("in.lp");
    std::fs::write(&lp, "m v=1 1\n").expect("write the line protocol input");
    // An old point and a new one, so that retention has something to drop.
    let old_and_new = d.join("old.lp");
    std::fs::write(&old_and_new, "m v=1 1000000000000\nm v=2 90000000000000\n").expect("write the retention input");

    sweep("sweep-ingest", |db| {
        format!("ingest {} --db {} --flush-points 100", cap.display(), db.display())
    });
    sweep("sweep-write", |db| {
        format!("write {} --db {}", lp.display(), db.display())
    });
    sweep("sweep-query", |db| format!("query --db {}", db.display()));
    // Chunks on disk, which the retention cutoff has to read.
    sweep("sweep-retain-chunks", |db| {
        ok(&format!(
            "ingest {} --db {} --flush-points 100",
            cap.display(),
            db.display()
        ));
        format!("retain --db {} --keep 1h", db.display())
    });
    sweep("sweep-retain", |db| {
        ok(&format!("write {} --db {}", old_and_new.display(), db.display()));
        format!("retain --db {} --keep 1h", db.display())
    });
    sweep("sweep-kv", |db| {
        format!("kv-bench --db {} --ops 40 --batch 8", db.display())
    });
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}
