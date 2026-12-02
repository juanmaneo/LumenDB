//! The benchmark and simulator commands: crc-bench, parse-bench and vopr.

#[path = "support/command.rs"]
mod command;
#[path = "support/failure.rs"]
mod failure;
#[path = "support/scratch.rs"]
mod scratch;

use command::ok;
use failure::err;
use scratch::tmp;

#[test]
fn crc_bench_times_every_engine() {
    let sized = ok("crc-bench --size 0 --size 1000 --mb 1");
    assert!(sized.starts_with("0 bytes, 1048576 times:"), "{sized}");
    assert!(sized.contains("1000 bytes, 1048 times:"), "{sized}");
    assert_eq!(sized.matches("portable").count(), 2, "{sized}");
    let default_sizes = ok("crc-bench --mb 0");
    for size in ["64 bytes", "4096 bytes", "1048576 bytes"] {
        assert!(default_sizes.contains(&format!("{size}, 1 times:")), "{default_sizes}");
    }
}

#[test]
fn parse_bench_reports_runs_and_gates_on_min_rate() {
    let d = tmp("parse-bench");
    let cap = d.join("c.pcap");
    ok(&format!("gen-pcap {} --packets 3000", cap.display()));
    let timed = ok(&format!(
        "parse-bench {} --runs 3 --threads 2 --min-mpps 0",
        cap.display()
    ));
    assert!(timed.contains("3000 packets, Pcap"), "{timed}");
    assert!(timed.contains("run 3: ") && !timed.contains("run 4"), "{timed}");
    assert!(
        timed.contains("best wall : ") && timed.contains("best parse: "),
        "{timed}"
    );
    assert!(timed.contains("(median "), "{timed}");
    let no_runs = ok(&format!("parse-bench {} --runs 0", cap.display()));
    assert!(no_runs.contains("run 1: ") && !no_runs.contains("run 2"), "{no_runs}");
    let refused = err(&format!("parse-bench {} --runs 1 --min-mpps 1e12", cap.display()));
    assert!(
        refused.contains("best wall : ") && refused.contains("is below --min-mpps 1000000000000"),
        "{refused}"
    );
    let missing = err(&format!("parse-bench {}", d.join("missing").display()));
    assert!(missing.contains("No such file or directory"), "{missing}");
    std::fs::write(&cap, b"not a capture").expect("overwrite the capture");
    let garbage = err(&format!("parse-bench {}", cap.display()));
    assert!(garbage.contains("unrecognized capture magic"), "{garbage}");
    std::fs::remove_dir_all(&d).expect("remove the scratch directory");
}

#[test]
fn vopr_runs_seeds_and_reports_failures() {
    let run = ok("vopr --seeds 3 --start 10 --replicas 3 --voters 3 --ticks 300 --heal-ticks 300");
    assert!(
        run.starts_with("3 seeds from 10, 3 replicas, 300 + 300 ticks, in "),
        "{run}"
    );
    assert!(
        run.contains("\ncommitted ") && run.ends_with("all safety properties held\n"),
        "{run}"
    );
    // No seeds given: the defaults are used, and none is run (100 seeds
    // would be slow in a debug build).
    let defaults = ok("vopr --seeds 0");
    assert!(
        defaults.starts_with("0 seeds from 0, 5 replicas, 2000 + 600 ticks, in "),
        "{defaults}"
    );
    // No time to elect a leader and nothing to heal in: every seed fails.
    let failed = err("vopr --seeds 2 --start 4 --replicas 3 --ticks 5 --heal-ticks 0");
    assert!(
        failed.contains("FAILED seed 4, tick 5: no convergence after healing"),
        "{failed}"
    );
    assert!(failed.contains("FAILED seed 5, tick 5: "), "{failed}");
    assert!(
        failed.ends_with("2 of 2 seeds failed; replay one with `bench vopr --start SEED --seeds 1 --replicas 3`"),
        "{failed}"
    );
}
