use flashkv::env::Env;
use flashkv::memenv::MemEnv;
use lumen_raft::log::LogEntry;
use lumen_raft::node::ReadState;
use lumen_raft::sim::{corrupt_log, log_matching, Checker, CorruptionError, Failure, LogView};
use lumen_raft::storage::Snapshot;
use lumen_raft::{Error, Index, Term};
use std::io;
use std::path::Path;

fn e(index: Index, term: Term) -> LogEntry {
    LogEntry::new(index, term, [index.to_le_bytes(), term.to_le_bytes()].concat())
}

fn committed() -> Checker {
    let mut checker = Checker::default();
    checker.commit(1, 2, &[e(1, 1), e(2, 2)]);
    checker.commit(2, 1, &[e(1, 1)]);
    assert!(checker.violation().is_none(), "matching commits must agree");
    checker
}

#[test]
fn leaders_must_be_unique_in_each_term() {
    let mut checker = Checker::default();
    let empty = || -> LogView { (0, Vec::new()) };
    assert!(checker.leader(1, 1, &empty), "first leader must be new");
    assert!(!checker.leader(1, 1, &empty), "repeated leader must not be new");
    assert!(!checker.leader(2, 1, &empty), "conflicting leader must be rejected");
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::TwoLeaders {
                term: 1,
                first: 1,
                second: 2
            })
        ),
        "two leaders must violate election safety"
    );
}

#[test]
fn a_new_leader_must_hold_entries_committed_in_an_earlier_term() {
    let mut checker = committed();
    checker.leader(9, 2, &|| (0, Vec::new()));
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::MissingCommitted {
                replica: 9,
                term: 2,
                index: 1
            })
        ),
        "lower observed commit term must constrain the next leader"
    );
}

#[test]
fn current_term_commits_and_snapshotted_entries_need_not_be_in_the_log() {
    let mut checker = committed();
    assert!(
        checker.leader(3, 2, &|| (0, vec![e(1, 1)])),
        "current-term entry need not have been replicated yet"
    );
    assert!(
        checker.leader(3, 4, &|| (2, vec![])),
        "snapshot may cover committed entries"
    );
    checker.commit(1, 1, &[e(3, 1)]);
    assert!(
        checker.leader(3, 6, &|| (2, vec![e(3, 1)])),
        "entries beyond snapshot must match"
    );
    assert!(checker.violation().is_none(), "complete leader logs must be accepted");
}

#[test]
fn a_snapshot_does_not_excuse_divergence_after_its_base() {
    let mut checker = committed();
    checker.commit(1, 1, &[e(3, 1)]);
    checker.leader(3, 5, &|| (2, vec![e(3, 2)]));
    assert!(
        matches!(checker.violation(), Some(Failure::MissingCommitted { index: 3, .. })),
        "entries beyond the snapshot must match the committed term"
    );
}

#[test]
fn committed_entries_cannot_change() {
    let mut checker = committed();
    checker.commit(3, 3, &[e(2, 3)]);
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::CommitMismatch { replica: 3, index: 2 })
        ),
        "a different committed term must be rejected"
    );
}

fn configured() -> Checker {
    let mut checker = Checker::new(vec![1, 2, 3]);
    checker.config(5, vec![1, 2, 3, 4]);
    checker.config(9, vec![1, 3, 4]);
    assert!(checker.violation().is_none(), "single-server changes must be accepted");
    checker
}

#[test]
fn configurations_are_checked_against_both_neighbors() {
    let mut before = configured();
    before.config(3, vec![1, 2, 3, 4, 5]);
    assert!(
        matches!(
            before.violation(),
            Some(Failure::ConfigDistance {
                other: 0,
                index: 3,
                by: 2
            })
        ),
        "two servers must not be added in one change"
    );
    before.config_at(1, 4, &[1, 2, 3]);
    assert!(
        matches!(before.into_violation(), Some(Failure::ConfigDistance { .. })),
        "rejected configuration must not replace initial voters"
    );

    let mut after = configured();
    after.config(7, vec![1, 2, 3, 4, 5]);
    assert!(
        matches!(
            after.violation(),
            Some(Failure::ConfigDistance {
                other: 9,
                index: 7,
                by: 2
            })
        ),
        "out-of-order change must also match the later configuration"
    );
}

#[test]
fn committed_configuration_entries_are_checked() {
    let mut checker = configured();
    checker.commit(1, 1, &[LogEntry::config(12, 1, &[1, 2])]);
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::ConfigDistance {
                other: 9,
                index: 12,
                by: 3
            })
        ),
        "committing a configuration must validate its distance"
    );
}

#[test]
fn configurations_follow_the_latest_committed_change() {
    let mut checker = configured();
    checker.config_at(1, 0, &[1, 2, 3]);
    checker.config_at(1, 4, &[]);
    checker.config_at(1, 6, &[1, 2, 3, 4]);
    checker.config_at(1, 20, &[1, 3, 4]);
    assert!(
        checker.into_violation().is_none(),
        "voters must match the configuration at their index"
    );
    let mut unknown = Checker::default();
    unknown.config_at(1, 6, &[]);
    assert!(
        unknown.violation().is_none(),
        "unknown initial configuration cannot constrain a node"
    );
}

#[test]
fn incorrect_or_missing_voters_after_a_change_are_rejected() {
    for voters in [vec![1, 2, 3], vec![]] {
        let mut checker = configured();
        checker.config_at(1, 6, &voters);
        assert!(
            matches!(
                checker.violation(),
                Some(Failure::ConfigMismatch {
                    replica: 1,
                    index: 6,
                    ..
                })
            ),
            "voters after a committed change must not differ or be absent"
        );
    }
}

#[test]
fn state_digests_must_agree_at_each_index() {
    let mut checker = Checker::default();
    checker.state(1, 5, 0xabc);
    checker.state(2, 5, 0xabc);
    assert!(checker.violation().is_none(), "identical state digests must agree");
    checker.state(3, 5, 0xdef);
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::StateMismatch {
                replica: 3,
                index: 5,
                digest: 0xdef,
                expected: 0xabc
            })
        ),
        "different state digest must violate state machine safety"
    );
}

#[test]
fn applying_an_entry_requires_its_committed_value_and_index() {
    let mut accepted = committed();
    accepted.apply(1, 1, &e(1, 1));
    assert!(
        accepted.violation().is_none(),
        "committed entry may be applied at its own index"
    );
    for (index, entry) in [(2, e(1, 1)), (2, e(2, 9)), (3, e(3, 3))] {
        let mut checker = committed();
        checker.apply(1, index, &entry);
        assert!(
            matches!(checker.violation(), Some(Failure::ApplyMismatch { .. })),
            "uncommitted or misordered application must fail"
        );
    }
}

#[test]
fn first_violation_is_retained() {
    let mut checker = Checker::default();
    checker.state(1, 1, 10);
    checker.state(2, 1, 11);
    checker.apply(1, 2, &e(2, 1));
    assert!(
        matches!(checker.into_violation(), Some(Failure::StateMismatch { .. })),
        "later violations must not overwrite the original cause"
    );
}

#[test]
fn snapshots_restore_the_digest_and_validate_the_configuration() {
    let mut checker = Checker::new(vec![1, 2, 3]);
    let snapshot = Snapshot {
        index: 5,
        term: 1,
        voters: vec![1, 2, 3],
        data: 42_u64.to_le_bytes().to_vec(),
    };
    assert_eq!(
        checker.restored(1, &snapshot),
        42,
        "snapshot must restore its little-endian digest"
    );
    assert!(checker.violation().is_none(), "valid snapshot must be accepted");
    let malformed = Snapshot {
        data: vec![1],
        ..snapshot
    };
    assert_eq!(
        checker.restored(2, &malformed),
        0,
        "malformed snapshot cannot supply a digest"
    );
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::SnapshotState {
                replica: 2,
                bytes: 1,
                ..
            })
        ),
        "invalid snapshot length must be recorded"
    );
}

#[test]
fn replica_errors_require_an_injected_io_fault() {
    let mut explained = Checker::default();
    assert!(
        explained.failed(1, 1, io::Error::from_raw_os_error(5).into()),
        "injected storage failure must explain a crash"
    );
    assert!(
        explained.violation().is_none(),
        "expected disk fault must not violate safety"
    );
    for (injected, error) in [(0, io::Error::from_raw_os_error(5).into()), (1, Error::NotReady)] {
        let mut checker = Checker::default();
        assert!(
            !checker.failed(2, injected, error),
            "unexplained error must not count as an injected fault"
        );
        assert!(
            matches!(
                checker.violation(),
                Some(Failure::Replica {
                    replica: 2,
                    operation: "failed",
                    ..
                })
            ),
            "unexpected replica error must be recorded"
        );
    }
}

#[test]
fn read_requests_accept_ids_and_normal_not_ready_refusals() {
    let mut checker = Checker::default();
    assert_eq!(
        checker.asked(1, Ok(7)),
        Some(7),
        "accepted read must retain its identifier"
    );
    assert_eq!(
        checker.asked(1, Err(Error::NotReady)),
        None,
        "not-ready read must be retried"
    );
    assert!(checker.violation().is_none(), "normal read results must be accepted");
    assert_eq!(
        checker.asked(1, Err(Error::NotLeader(None))),
        None,
        "unexpected read error has no identifier"
    );
    assert!(
        matches!(checker.violation(), Some(Failure::Replica { operation: "read", .. })),
        "unexpected read refusal must be recorded"
    );
}

#[test]
fn read_answers_require_a_request_and_a_current_applied_state() {
    let mut accepted = Checker::default();
    accepted.answered(1, Some(5), 6, &ReadState { id: 7, index: Some(6) });
    accepted.answered(1, Some(5), 0, &ReadState { id: 8, index: None });
    assert!(
        accepted.violation().is_none(),
        "current read or leadership-loss refusal must be accepted"
    );
    let mut unknown = Checker::default();
    unknown.answered(1, None, 6, &ReadState { id: 7, index: Some(6) });
    assert!(
        matches!(unknown.violation(), Some(Failure::UnknownRead { replica: 1, read: 7 })),
        "unsolicited read answer must be rejected"
    );
    let mut stale = Checker::default();
    stale.answered(1, Some(5), 6, &ReadState { id: 7, index: Some(4) });
    assert!(
        matches!(stale.violation(), Some(Failure::StaleRead { index: 4, floor: 5, .. })),
        "read must include everything committed when asked"
    );
    let mut unapplied = Checker::default();
    unapplied.answered(1, Some(5), 5, &ReadState { id: 7, index: Some(6) });
    assert!(
        matches!(unapplied.violation(), Some(Failure::UnappliedRead { index: 6, .. })),
        "read must not precede application"
    );
}

#[test]
fn corruption_errors_are_recorded_with_their_typed_source() {
    let mut checker = Checker::default();
    checker.corrupted(1, Ok(()));
    assert!(
        checker.violation().is_none(),
        "successful corruption injection must be accepted"
    );
    checker.corrupted(1, Err(CorruptionError::Io(io::Error::from_raw_os_error(5))));
    assert!(
        matches!(
            checker.violation(),
            Some(Failure::Corruption {
                replica: 1,
                source: CorruptionError::Io(_)
            })
        ),
        "failed injection must retain its I/O source"
    );
    let error = lumen_raft::sim::Error {
        seed: 0,
        tick: 1,
        failure: checker.into_violation().expect("corruption violation"),
    };
    assert_eq!(
        error.io_error().expect("original I/O cause").raw_os_error(),
        Some(5),
        "corruption must preserve the original OS error through every wrapper"
    );
}

#[test]
fn corrupting_a_log_reports_missing_and_empty_files() {
    let env = MemEnv::new();
    let dir = Path::new("/raft");
    assert!(
        matches!(corrupt_log(&env, dir, &mut |_| 0), Err(CorruptionError::Io(_))),
        "missing directory must report filesystem error"
    );
    env.create_dir_all(dir).expect("create directory");
    assert!(
        matches!(corrupt_log(&env, dir, &mut |_| 0), Err(CorruptionError::NoFile { .. })),
        "empty directory must have no corruption target"
    );
    env.create(&dir.join("raft-empty")).expect("create empty log");
    assert!(
        matches!(corrupt_log(&env, dir, &mut |_| 0), Err(CorruptionError::Empty { .. })),
        "empty log must have no corruptible bits"
    );
}

#[test]
fn corrupting_a_log_flips_the_selected_bit_and_propagates_io_failures() {
    let env = MemEnv::new();
    let dir = Path::new("/raft");
    let path = dir.join("raft-test");
    env.create_dir_all(dir).expect("create directory");
    let mut file = env.create(&path).expect("create log");
    file.append(&[0]).expect("write log byte");
    corrupt_log(&env, dir, &mut |_| 0).expect("flip first bit");
    assert_eq!(
        env.read_all(&path).expect("read corrupted byte"),
        [1],
        "corruption must change the selected bit"
    );
    env.fail_after(1);
    assert!(
        matches!(corrupt_log(&env, dir, &mut |_| 0), Err(CorruptionError::Io(_))),
        "failed read after listing must retain I/O error"
    );
    env.heal();
    assert!(
        matches!(
            corrupt_log(&env, dir, &mut |n| if n == 1 { 0 } else { n }),
            Err(CorruptionError::Io(_))
        ),
        "out-of-range bit selection must return filesystem error"
    );
}

#[test]
fn log_matching_catches_divergence() {
    let a = vec![e(1, 1), e(2, 1), e(3, 2)];
    let mut b = a.clone();
    b[0].data = b"other".to_vec();
    let whole = |entries: Vec<LogEntry>| -> LogView { (0, entries) };
    log_matching(&[whole(a.clone()), whole(a[..2].to_vec()), whole(vec![e(1, 1), e(2, 3)])])
        .expect("prefixes agree, and terms differ after the common prefix");
    log_matching(&[whole(a.clone()), whole(vec![])]).expect("an empty log has nothing to compare");
    let diverged = log_matching(&[whole(a.clone()), whole(b.clone())]).expect_err("entry 1 differs in term 2 logs");
    assert!(diverged.to_string().contains("term 2 at index 3"), "{diverged}");
    log_matching(&[whole(b.clone()), (1, a[1..].to_vec())]).expect("the divergence is below the base");
    log_matching(&[(2, a[2..].to_vec()), whole(b.clone())]).expect("the divergence is below the base");
    let mut c = a.clone();
    c[1].data = b"other".to_vec();
    let err = log_matching(&[whole(a.clone()), (1, c[1..].to_vec())]).expect_err("the divergence is above the base");
    assert!(err.to_string().contains("term 2 at index 3"), "{err}");
    log_matching(&[whole(vec![e(1, 1)]), (5, vec![e(6, 9)])]).expect("disjoint logs have nothing to compare");
    let mut checker = Checker::default();
    checker.logs(&[whole(a), whole(b)]);
    assert!(
        matches!(checker.violation(), Some(Failure::LogMismatch { .. })),
        "oracle must record log divergence"
    );
}
