//! The in-process cluster demo: replication, failover and its error paths.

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
fn the_cluster_demo_reports_preexisting_data_mismatch() {
    let dir = tmp("demo-data-mismatch");
    let db = tsvdb::Db::open(&dir.join("1").join("db"), tsvdb::DbOptions::default()).expect("open node data");
    db.write_lines("cpu,host=seed usage=1 10")
        .expect("seed divergent node data");
    db.close().expect("close seeded node data");

    let error = err(&format!("cluster-demo --packets 200 --flows 2 --dir {}", dir.display()));
    assert_eq!(error, "replicated nodes do not hold the same data");
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}

#[test]
fn the_cluster_demo_replicates_fails_over_and_reports_problems() {
    let dir = tmp("demo");
    let kept = dir.join("kept");
    let out = ok(&format!(
        "cluster-demo --packets 2000 --flows 8 --dir {}",
        kept.display()
    ));
    assert!(
        out.starts_with("3 nodes on loopback, 2000 packets in 8 flows: "),
        "{out}"
    );
    assert!(out.contains("is the leader\nwrote "), "{out}");
    assert!(out.contains("batches through node "), "{out}");
    assert!(out.contains("; same data on all: true\n"), "{out}");
    assert!(out.contains("every node applied the log up to entry "), "{out}");
    assert_eq!(out.matches("heaviest flow Ok(Some((").count(), 3, "{out}");
    assert!(out.contains("the new leader is Some("), "{out}");
    assert!(
        out.contains("points written after the failover: Some(Some(1))"),
        "{out}"
    );
    assert!(out.contains("the 2 survivors hold the same data: true\n"), "{out}");
    assert!(kept.join("1").join("raft").exists(), "--dir keeps the files");

    let single = ok("cluster-demo --nodes 1 --packets 200 --flows 2");
    assert!(single.starts_with("1 nodes on loopback"), "{single}");
    assert!(single.contains("(a failover needs at least 3 nodes)"), "{single}");
    let default_dir = std::env::temp_dir().join(format!("lumendb-cluster-demo-{}", std::process::id()));
    assert!(!default_dir.exists(), "a demo without --dir cleans up after itself");

    assert_eq!(err("cluster-demo --nodes 0"), "--nodes must be between 1 and 7");
    assert_eq!(err("cluster-demo --nodes 8"), "--nodes must be between 1 and 7");
    assert_eq!(
        err("cluster-demo --flows 99999999999"),
        "--flows: invalid number \"99999999999\""
    );
    assert!(err("cluster-demo --nodes x").contains("--nodes: invalid number"));
    assert_eq!(err("cluster-demo --x 1"), "unknown flag --x");
    for flag in ["packets", "flows", "timeout-ms"] {
        let flag_error = err(&format!("cluster-demo --{flag} x"));
        assert!(
            flag_error.contains(&format!("--{flag}: invalid number")),
            "{flag_error}"
        );
    }

    // A path below a file cannot be made into a directory.
    let note = kept.join("1").join("applied");
    assert!(note.is_file());
    let blocked = err(&format!("cluster-demo --dir {}", note.join("x").display()));
    assert!(blocked.starts_with("io: "), "{blocked}");
    assert_eq!(
        err("cluster-demo --timeout-ms 1 --packets 100"),
        "no leader was elected in time"
    );
    std::fs::remove_dir_all(&dir).expect("remove the scratch directory");
}
