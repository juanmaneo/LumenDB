use lumen_raft::sim::{run, Faults, Report, SimConfig};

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
fn a_run_without_time_for_an_election_reports_live_replica_diagnostics() {
    let error = run(
        42,
        &SimConfig {
            ticks: 0,
            heal_ticks: 1,
            ..SimConfig::default()
        },
    )
    .expect_err("one tick cannot elect a leader");
    let lumen_raft::sim::Failure::NoConvergence { up, leaders, state, .. } = &error.failure else {
        panic!("expected convergence failure, got {error}");
    };
    assert_eq!((*up, *leaders), (5, 0), "replicas must be live but not yet elected");
    assert_eq!(state.replicas.len(), 5, "diagnostics must describe every live replica");
    let description = error.to_string();
    assert!(
        description.contains("no convergence after healing"),
        "failure must explain convergence: {description}"
    );
    assert!(
        description.contains("replicas:"),
        "failure must include replica diagnostics: {description}"
    );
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

#[test]
fn membership_changes_can_be_disabled_or_enabled() {
    let config = |membership| SimConfig {
        replicas: 5,
        voters: 4,
        ticks: 600,
        heal_ticks: 400,
        faults: Faults {
            membership,
            ..quick(5).faults
        },
    };
    let idle = run(4, &config(0)).expect("the idle membership run converges");
    assert!(idle.committed > 0 && idle.reconfigs == 0);
    let active = run(4, &config(100_000)).expect("the membership run converges");
    assert!(active.reconfigs > 0, "{active}");
    assert!(active.to_string().contains("membership changes"), "{active}");
    let mut total = Report::default();
    total.add(&active);
    total.add(&active);
    assert_eq!(total.reconfigs, 2 * active.reconfigs);
}

#[test]
fn leadership_transfer_statistics_are_reported() {
    let config = |transfer| SimConfig {
        replicas: 5,
        voters: 5,
        ticks: 600,
        heal_ticks: 400,
        faults: Faults {
            drop: 0,
            duplicate: 0,
            partition: 0,
            crash: 0,
            io_error: 0,
            membership: 0,
            transfer,
            ..Faults::default()
        },
    };
    let disabled = run(2, &config(0)).expect("the no-transfer run converges");
    assert_eq!((disabled.transfers, disabled.handovers), (0, 0));
    let active = run(2, &config(30_000)).expect("the transfer run converges");
    assert!(
        active.transfers > 5 && active.handovers > 5 && active.handovers <= active.transfers,
        "{active}"
    );
    assert!(active.to_string().contains(" leadership transfers "), "{active}");
    let mut total = Report::default();
    total.add(&active);
    total.add(&active);
    assert_eq!(
        (total.transfers, total.handovers),
        (2 * active.transfers, 2 * active.handovers)
    );
}
