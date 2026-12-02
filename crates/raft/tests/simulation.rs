use lumen_raft::sim::{run, Faults, SimConfig};

fn quick(replicas: u64) -> SimConfig {
    SimConfig {
        replicas,
        voters: 0,
        ticks: 600,
        heal_ticks: 400,
        faults: Faults {
            crash: 5_000,
            ..Faults::default()
        },
    }
}

#[test]
fn seeded_runs_preserve_properties_under_faults() {
    let mut total = lumen_raft::sim::Report::default();
    for seed in 0..12 {
        for replicas in [3, 5] {
            let report = run(seed, &quick(replicas)).expect("the seed preserves Raft safety");
            assert!(report.committed > 0, "{report}");
            total.add(&report);
        }
    }

    assert!(total.crashes > 50, "{total}");
    assert!(total.corruptions > 5, "{total}");
    assert!(total.reads_served > 100, "{total}");
    assert!(total.reads_failed > 0, "{total}");
    assert!(
        total.snapshots > 100 && total.snapshots_sent > 10 && total.restores > 10,
        "{total}"
    );
    assert!(total.recoveries > 0, "{total}");
    assert!(total.io_errors > 0, "{total}");
    assert!(total.partitions > 0, "{total}");
    assert!(total.dropped > 0, "{total}");
}

#[test]
fn a_seed_replays_the_same_run() {
    let cfg = quick(3);
    let first = run(7, &cfg).expect("the first run completes");
    let replay = run(7, &cfg).expect("the replay completes");
    let other_seed = run(8, &cfg).expect("the other seed completes");
    assert_eq!(first, replay);
    assert_ne!(first, other_seed);
    let shown = first.to_string();
    assert!(shown.starts_with("seed 7: committed "), "{shown}");
}

#[test]
fn one_replica_converges_without_faults() {
    let cfg = SimConfig {
        replicas: 1,
        voters: 0,
        ticks: 0,
        heal_ticks: 200,
        faults: Faults::default(),
    };
    let report = run(1, &cfg).expect("the single replica converges");
    assert!(report.committed > 0 && report.crashes == 0);
    assert_eq!(SimConfig::default().replicas, 5);
}
