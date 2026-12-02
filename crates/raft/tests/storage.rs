use flashkv::env::{Env, FaultEnv, OsEnv};
use flashkv::log::{frame, parse, HEADER};
use flashkv::varint::{put_len_prefixed, put_uvarint64};
use lumen_raft::{DurableState, FileStorage, LogEntry, NodeId, Snapshot, Storage};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn entry(index: u64, term: u64) -> LogEntry {
    LogEntry::new(index, term, format!("entry-{index}-{term}").into_bytes())
}

fn configuration(index: u64, term: u64, voters: &[NodeId]) -> LogEntry {
    LogEntry::config(index, term, voters)
}

fn directory(label: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the system clock is after the Unix epoch")
        .as_nanos();
    std::env::temp_dir().join(format!("lumen-raft-storage-{label}-{}-{nonce}", std::process::id()))
}

fn snapshot(index: u64, term: u64, voters: &[NodeId], data: &[u8]) -> Arc<Snapshot> {
    Arc::new(Snapshot {
        index,
        term,
        voters: voters.to_vec(),
        data: data.to_vec(),
    })
}

fn snapshot_bytes(index: u64, term: u64, voters: &[u8], data: &[u8]) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&index.to_le_bytes());
    payload.extend_from_slice(&term.to_le_bytes());
    put_len_prefixed(&mut payload, voters);
    payload.extend_from_slice(data);
    let mut bytes = Vec::new();
    frame(&mut bytes, &payload);
    bytes
}

#[test]
fn memory_storage_persists_votes_entries_repairs_and_snapshots() {
    let storage = lumen_raft::MemoryStorage::new();
    storage.save_vote(5, Some(3)).expect("save the vote");
    storage
        .append_entries(&[entry(1, 5), entry(2, 5)])
        .expect("append entries");
    let loaded = storage.load().expect("load the state");
    assert_eq!(
        (loaded.term, loaded.voted_for, loaded.log.last_index()),
        (5, Some(3), 2)
    );

    let recovering = lumen_raft::MemoryStorage::with_state(DurableState {
        recovering: true,
        ..loaded.clone()
    });
    recovering.mark_repaired().expect("mark the log repaired");
    assert_eq!(recovering.load().expect("load repaired state"), loaded);

    let installed = snapshot(1, 5, &[1, 2], b"state");
    recovering
        .install_snapshot(installed.clone())
        .expect("install a snapshot");
    let after = recovering.load().expect("load the snapshot state");
    assert_eq!((after.log.base_index(), after.log.last_index()), (1, 2));
    assert_eq!(after.log.voters(), &[1, 2]);
    assert_eq!(after.snapshot, Some(installed.clone()));
    assert!(
        recovering.install_snapshot(installed).is_err(),
        "a snapshot cannot move the base backwards"
    );
    assert_eq!(recovering.load().expect("load unchanged state"), after);
}

#[test]
fn file_storage_reopens_and_rewrites_conflicting_logs() {
    let dir = directory("rewrite");
    let storage = FileStorage::open(&dir).expect("open storage");
    assert_eq!(storage.load().expect("load initial state"), DurableState::default());
    assert_eq!(storage.generation(), 1);
    storage.save_vote(7, Some(2)).expect("save the vote");
    storage
        .append_entries(&[entry(1, 7), entry(2, 7)])
        .expect("append initial entries");
    storage
        .append_entries(&[entry(2, 7), entry(3, 7)])
        .expect("append an overlapping suffix");
    storage
        .append_entries(&[entry(1, 7)])
        .expect("an existing prefix is unchanged");
    storage.append_entries(&[]).expect("an empty append is harmless");
    assert!(storage.append_entries(&[entry(5, 7)]).is_err(), "a gap is rejected");
    drop(storage);

    let reopened = FileStorage::open(&dir).expect("reopen storage");
    let state = reopened.load().expect("load reopened state");
    assert_eq!((state.term, state.voted_for, state.recovering), (7, Some(2), false));
    assert_eq!(state.log.entries(), &[entry(1, 7), entry(2, 7), entry(3, 7)]);
    let generation = reopened.generation();
    reopened
        .append_entries(&[entry(2, 8)])
        .expect("rewrite a conflicting suffix");
    assert!(
        reopened.generation() > generation,
        "a conflict creates a new generation"
    );
    drop(reopened);

    let recovered = FileStorage::open(&dir).expect("reopen rewritten storage");
    assert_eq!(
        recovered.load().expect("load rewritten log").log.entries(),
        &[entry(1, 7), entry(2, 8)]
    );
}

#[test]
fn torn_log_tail_is_discarded_without_marking_recovery() {
    let dir = directory("tail");
    let storage = FileStorage::open(&dir).expect("open storage");
    storage
        .append_entries(&[entry(1, 1), entry(2, 1)])
        .expect("append a valid batch");
    drop(storage);

    let log = dir.join("raft-000001.log");
    let mut bytes = fs::read(&log).expect("read the log");
    bytes.extend_from_slice(&[0xde, 0xad, 0xbe]);
    fs::write(&log, bytes).expect("write a torn tail");

    let reopened = FileStorage::open(&dir).expect("recover the torn tail");
    let state = reopened.load().expect("load recovered state");
    assert!(!state.recovering, "an unacknowledged torn tail is not corruption");
    assert_eq!(state.log.entries(), &[entry(1, 1), entry(2, 1)]);
}

#[test]
fn malformed_batch_keeps_only_entries_before_the_damage() {
    let dir = directory("batch");
    let storage = FileStorage::open(&dir).expect("open storage");
    storage.append_entries(&[entry(1, 1)]).expect("append a valid entry");
    drop(storage);

    let log = dir.join("raft-000001.log");
    let mut bytes = fs::read(&log).expect("read the log");
    frame(&mut bytes, &[1, 0, 0]);
    fs::write(&log, bytes).expect("append a malformed but framed batch");

    let reopened = FileStorage::open(&dir).expect("recover the malformed batch");
    let state = reopened.load().expect("load recovered state");
    assert!(state.recovering, "a malformed batch requires recovery");
    assert_eq!(state.log.entries(), &[entry(1, 1)]);
}

#[test]
fn a_corrupt_batch_marks_recovery_until_explicitly_repaired() {
    let dir = directory("bitflip");
    {
        let storage = FileStorage::open(&dir).expect("open storage");
        storage.save_vote(3, Some(2)).expect("save the vote");
        storage.append_entries(&[entry(1, 3)]).expect("append first entry");
        storage.append_entries(&[entry(2, 3)]).expect("append second entry");
        storage.append_entries(&[entry(3, 3)]).expect("append third entry");
    }

    let log = dir.join("raft-000001.log");
    let mut bytes = fs::read(&log).expect("read the log");
    let record_len = HEADER + 1 + 8 + 8 + 1 + 1 + entry(1, 3).data.len();
    let second_record = bytes.len() - 2 * record_len + HEADER + 3;
    bytes[second_record] ^= 0x04;
    fs::write(&log, bytes).expect("damage the second record");

    let storage = FileStorage::open(&dir).expect("open damaged log for recovery");
    let initial_state = storage.load().expect("load recovering state");
    assert_eq!(
        (initial_state.term, initial_state.voted_for, initial_state.recovering),
        (3, Some(2), true)
    );
    assert_eq!(initial_state.log.entries(), &[entry(1, 3)]);
    storage.save_vote(4, None).expect("persist a new term");
    storage
        .append_entries(&[entry(2, 4)])
        .expect("append after the intact prefix");
    drop(storage);

    let reopened = FileStorage::open(&dir).expect("reopen recovering storage");
    let persisted_state = reopened.load().expect("load persisted recovery state");
    assert!(persisted_state.recovering, "ordinary writes do not clear recovery");
    assert_eq!(persisted_state.log.entries(), &[entry(1, 3), entry(2, 4)]);
    reopened.mark_repaired().expect("mark the node repaired");
    assert!(!reopened.load().expect("load repaired state").recovering);
}

#[test]
fn snapshots_survive_reopen_and_bad_snapshots_require_recovery() {
    let dir = directory("snapshot");
    let storage = FileStorage::open(&dir).expect("open storage");
    storage
        .append_entries(&[entry(1, 1), entry(2, 1), entry(3, 2), entry(4, 2)])
        .expect("append log entries");
    let installed = snapshot(3, 2, &[1, 2, 3], b"state at three");
    storage
        .install_snapshot(installed.clone())
        .expect("compact the applied prefix");
    let installed_state = storage.load().expect("load snapshot state");
    assert_eq!(
        (installed_state.log.base_index(), installed_state.log.base_term()),
        (3, 2)
    );
    assert_eq!(installed_state.log.entries(), &[entry(4, 2)]);
    assert_eq!(installed_state.snapshot, Some(installed));
    assert!(
        matches!(
            storage.install_snapshot(snapshot(3, 2, &[1, 2, 3], b"state at three")),
            Err(lumen_raft::Error::LogInconsistency(
                lumen_raft::LogError::NotAboveBase { .. }
            ))
        ),
        "a file-backed snapshot cannot move its base backwards"
    );
    assert_eq!(storage.load().expect("load unchanged snapshot state"), installed_state);
    drop(storage);

    let reopened = FileStorage::open(&dir).expect("reopen snapshot storage");
    assert_eq!(
        reopened.load().expect("load snapshot").snapshot.as_deref(),
        Some(&*snapshot(3, 2, &[1, 2, 3], b"state at three"))
    );
    drop(reopened);

    let path = dir.join("raft-snap-00000000000000000003.snap");
    let mut bytes = fs::read(&path).expect("read the snapshot");
    let last = bytes.len() - 1;
    bytes[last] ^= 0x20;
    fs::write(&path, bytes).expect("damage the snapshot checksum");

    let damaged = FileStorage::open(&dir).expect("open a damaged snapshot for recovery");
    let damaged_state = damaged.load().expect("load recovering snapshot state");
    assert!(damaged_state.recovering, "a damaged snapshot requires recovery");
    assert!(damaged_state.snapshot.is_none(), "damaged snapshot data is not exposed");
    assert!(
        damaged_state.log.is_empty(),
        "entries after a damaged snapshot are discarded"
    );
}

#[test]
fn every_injected_io_failure_preserves_acknowledged_state_after_power_loss() {
    let mut completed = false;
    for failed_operation in 0..100 {
        let dir = directory(&format!("fault-{failed_operation}"));
        let fault = FaultEnv::new(Arc::new(OsEnv));
        let env: Arc<dyn Env> = Arc::new(fault.clone());
        fault.fail_after(failed_operation);
        let mut acknowledged = DurableState::default();
        let script = (|| -> lumen_raft::Result<()> {
            let storage = FileStorage::open_with_env(env.clone(), &dir)?;
            storage.save_vote(1, Some(1))?;
            acknowledged.term = 1;
            acknowledged.voted_for = Some(1);

            let first_entries = [entry(1, 1), entry(2, 1)];
            storage.append_entries(&first_entries)?;
            acknowledged
                .log
                .append(&first_entries)
                .expect("the acknowledged first batch is contiguous");

            let third_entry = [entry(3, 1)];
            storage.append_entries(&third_entry)?;
            acknowledged
                .log
                .append(&third_entry)
                .expect("the acknowledged third entry is contiguous");

            let conflict = [entry(2, 2), configuration(3, 2, &[1, 2, 3])];
            storage.append_entries(&conflict)?;
            acknowledged
                .log
                .append(&conflict)
                .expect("the acknowledged conflict replaces the suffix");

            let first_snapshot = snapshot(2, 2, &[1, 2], b"state at two");
            storage.install_snapshot(first_snapshot.clone())?;
            acknowledged
                .log
                .install_snapshot(2, 2, vec![1, 2])
                .expect("the acknowledged snapshot advances the log base");
            acknowledged.snapshot = Some(first_snapshot);

            let fourth_entry = [configuration(4, 2, &[1, 2, 3, 4])];
            storage.append_entries(&fourth_entry)?;
            acknowledged
                .log
                .append(&fourth_entry)
                .expect("the acknowledged configuration follows the snapshot");

            let later_snapshot = snapshot(6, 3, &[1, 2, 3, 4], b"state at six");
            storage.install_snapshot(later_snapshot.clone())?;
            acknowledged
                .log
                .install_snapshot(6, 3, vec![1, 2, 3, 4])
                .expect("the later snapshot replaces the log prefix");
            acknowledged.snapshot = Some(later_snapshot);

            storage.save_vote(2, None)?;
            acknowledged.term = 2;
            acknowledged.voted_for = None;
            Ok(())
        })();

        let mut interrupted = false;
        if let Err(error) = &script {
            interrupted = true;
            let io_error = error
                .io_error()
                .expect("injected storage failures preserve their I/O cause");
            assert!(
                io_error
                    .get_ref()
                    .is_some_and(|cause| cause.is::<flashkv::env::InjectedFault>()),
                "the failed operation should be the configured I/O fault: {error}"
            );
        }

        fault.heal();
        fault.crash().expect("simulate power loss after the fault");
        let recovered = FileStorage::open(&dir)
            .expect("open storage after power loss")
            .load()
            .expect("load state after power loss");
        assert!(!recovered.recovering, "a crash is not corruption");
        assert_eq!(recovered, acknowledged, "fault at operation {failed_operation}");

        if !interrupted {
            completed = true;
            break;
        }
    }
    assert!(completed, "the fault sweep reaches an uninterrupted run");
}

#[test]
fn malformed_state_and_disagreeing_valid_copies_are_rejected() {
    let dir = directory("state-corruption");
    drop(FileStorage::open(&dir).expect("create valid state"));
    let state_path = dir.join("raft.state");
    let valid = fs::read(&state_path).expect("read valid state copies");
    let copy_len = valid.len() / 2;

    fs::write(&state_path, b"bad state size").expect("write a wrongly sized state");
    assert!(
        matches!(
            FileStorage::open(&dir),
            Err(lumen_raft::Error::Storage(lumen_raft::StorageError::StateSize { .. }))
        ),
        "the open error identifies the damaged state size"
    );

    let (records, end) = parse(&valid[..copy_len]);
    assert_eq!(end, copy_len, "the state copy is exactly one framed record");
    let mut changed_payload = records[0].to_vec();
    changed_payload[0] ^= 1;
    let mut disagreeing = Vec::new();
    frame(&mut disagreeing, &changed_payload);
    disagreeing.extend_from_slice(&valid[copy_len..]);
    fs::write(&state_path, disagreeing).expect("write two valid but disagreeing copies");
    assert!(
        matches!(
            FileStorage::open(&dir),
            Err(lumen_raft::Error::Storage(
                lumen_raft::StorageError::StateCopiesDisagree
            ))
        ),
        "the open error reports conflicting valid state copies"
    );

    let mut damaged_copies = valid;
    damaged_copies[10] ^= 1;
    damaged_copies[copy_len + 10] ^= 1;
    fs::write(&state_path, damaged_copies).expect("damage both state copies");
    assert!(
        matches!(
            FileStorage::open(&dir),
            Err(lumen_raft::Error::Storage(lumen_raft::StorageError::StateCopiesDamaged))
        ),
        "the open error rejects two damaged state copies"
    );
}

#[test]
fn missing_current_log_and_snapshot_are_reported() {
    let log_dir = directory("missing-log");
    let log_storage = FileStorage::open(&log_dir).expect("open storage");
    log_storage.append_entries(&[entry(1, 1)]).expect("append one entry");
    drop(log_storage);
    let log_path = log_dir.join("raft-000001.log");
    let moved_log = log_dir.join("moved-log");
    fs::rename(&log_path, &moved_log).expect("move the current log out of the way");
    assert!(
        matches!(
            FileStorage::open(&log_dir),
            Err(lumen_raft::Error::Storage(lumen_raft::StorageError::MissingLog {
                generation: 1
            }))
        ),
        "the open error reports the missing generation"
    );
    fs::rename(&moved_log, &log_path).expect("restore the current log");

    let snapshot_dir = directory("missing-snapshot");
    let snapshot_storage = FileStorage::open(&snapshot_dir).expect("open snapshot storage");
    snapshot_storage
        .append_entries(&[entry(1, 1)])
        .expect("append an entry for the snapshot");
    snapshot_storage
        .install_snapshot(snapshot(1, 1, &[1], b"state"))
        .expect("install a snapshot");
    drop(snapshot_storage);
    let snapshot_path = snapshot_dir.join("raft-snap-00000000000000000001.snap");
    let moved_snapshot = snapshot_dir.join("moved-snapshot");
    fs::rename(&snapshot_path, &moved_snapshot).expect("move the referenced snapshot");
    assert!(
        matches!(
            FileStorage::open(&snapshot_dir),
            Err(lumen_raft::Error::Storage(lumen_raft::StorageError::MissingSnapshot {
                index: 1
            }))
        ),
        "the open error reports the missing snapshot index"
    );
    fs::rename(&moved_snapshot, &snapshot_path).expect("restore the referenced snapshot");
}

#[test]
fn snapshot_decoder_recovers_from_trailing_short_invalid_and_mismatched_records() {
    let valid_voter = 1_u64.to_le_bytes();
    let cases = [
        ("trailing", vec![0_u8; 16], true),
        ("short", vec![0_u8], true),
        ("invalid-voters", vec![0xff], true),
        ("mismatched", Vec::new(), true),
        ("empty-voters", Vec::new(), false),
    ];

    for (label, voters, should_recover) in cases {
        let dir = directory(&format!("snapshot-decode-{label}"));
        let storage = FileStorage::open(&dir).expect("open storage");
        storage.append_entries(&[entry(1, 1)]).expect("append one entry");
        storage
            .install_snapshot(snapshot(1, 1, &[1], b"state"))
            .expect("install a baseline snapshot");
        drop(storage);

        let snapshot_path = dir.join("raft-snap-00000000000000000001.snap");
        let mut bytes = if label == "short" {
            let mut framed = Vec::new();
            frame(&mut framed, &[0]);
            framed
        } else if label == "mismatched" {
            snapshot_bytes(1, 2, &valid_voter, b"state")
        } else {
            let wire_voters: &[u8] = if label == "empty-voters" {
                &[]
            } else if label == "invalid-voters" {
                voters.as_slice()
            } else {
                &valid_voter
            };
            snapshot_bytes(1, 1, wire_voters, b"state")
        };
        if label == "trailing" {
            bytes.push(0);
        }
        fs::write(&snapshot_path, bytes).expect("write a snapshot decoding case");

        let recovered = FileStorage::open(&dir)
            .expect("damaged snapshot data is recovered from")
            .load()
            .expect("load snapshot recovery state");
        assert_eq!(
            recovered.recovering, should_recover,
            "snapshot case {label} has the expected recovery state"
        );
        if label == "empty-voters" {
            assert_eq!(
                recovered.snapshot.expect("valid empty-voter snapshot").voters,
                Vec::<NodeId>::new(),
                "empty voter encoding decodes to no voters"
            );
        }
    }
}

#[test]
fn unknown_log_entry_kind_marks_storage_for_recovery() {
    let dir = directory("unknown-entry-kind");
    let storage = FileStorage::open(&dir).expect("open storage");
    storage.append_entries(&[entry(1, 1)]).expect("append one entry");
    drop(storage);

    let mut payload = Vec::new();
    put_uvarint64(&mut payload, 1);
    payload.extend_from_slice(&1_u64.to_le_bytes());
    payload.extend_from_slice(&1_u64.to_le_bytes());
    payload.push(2);
    put_len_prefixed(&mut payload, b"unknown");
    let mut damaged_log = Vec::new();
    frame(&mut damaged_log, &payload);
    fs::write(dir.join("raft-000001.log"), damaged_log).expect("write an unknown entry kind");

    let recovered = FileStorage::open(&dir)
        .expect("recover from an unknown entry kind")
        .load()
        .expect("load recovery state");
    assert!(recovered.recovering, "an unknown entry kind requires recovery");
    assert!(recovered.log.is_empty(), "the invalid batch is not applied");
}

#[test]
fn failed_repair_keeps_recovery_flag_set() {
    let dir = directory("repair-failure");
    let storage = FileStorage::open(&dir).expect("open storage");
    storage.append_entries(&[entry(1, 1)]).expect("append one entry");
    drop(storage);

    let log_path = dir.join("raft-000001.log");
    let mut damaged_log = fs::read(&log_path).expect("read the log");
    frame(&mut damaged_log, &[1, 0, 0]);
    fs::write(&log_path, damaged_log).expect("append a malformed batch");
    drop(FileStorage::open(&dir).expect("open and mark the log recovering"));

    let fault = FaultEnv::new(Arc::new(OsEnv));
    let storage = FileStorage::open_with_env(Arc::new(fault.clone()), &dir)
        .expect("open recovering storage through the fault environment");
    fault.fail_after(0);
    assert!(
        storage.mark_repaired().is_err(),
        "failed persistence must reject repair"
    );
    assert!(storage.load().expect("load unchanged in-memory state").recovering);
}
