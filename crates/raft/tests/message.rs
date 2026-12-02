use lumen_raft::{Message, MsgType, Snapshot};
use std::sync::Arc;
#[test]
fn constructors() {
    let m = Message::request_vote(1, 2, 3, 10, 2);
    assert_eq!(m.last_log_index, 10);
    assert!(Message::request_vote_reply(2, 1, 3, true).vote_granted);
    let e = vec![lumen_raft::LogEntry::new(5, 3, vec![1])];
    let a = Message::append_entries(1, 2, 3, 4, 2, e.clone(), 4);
    assert_eq!(a.entries, e);
    assert_eq!(a.commit_index, 4);
    let r = Message::append_entries_reply(2, 1, 3, true, 5);
    assert!(r.success && r.match_index == 5);
    let p = Message::pre_vote(1, 2, 4, 10, 2);
    assert_eq!((p.msg_type, p.term, p.last_log_index), (MsgType::PreVote, 4, 10));
    let pre_vote_reply = Message::pre_vote_reply(2, 1, 4, true);
    assert_eq!(
        (pre_vote_reply.msg_type, pre_vote_reply.vote_granted),
        (MsgType::PreVoteReply, true)
    );
    let t = Message::timeout_now(1, 2, 4);
    assert_eq!((t.msg_type, t.from, t.to, t.term), (MsgType::TimeoutNow, 1, 2, 4));
    let snap = Arc::new(Snapshot {
        index: 10,
        term: 3,
        voters: vec![1, 2],
        data: vec![7],
    });
    let s = Message::install_snapshot(1, 2, 4, snap.clone(), 9);
    assert_eq!(s.msg_type, MsgType::InstallSnapshot);
    assert_eq!((s.last_log_index, s.last_log_term, s.commit_index), (10, 3, 9));
    assert_eq!(s.snapshot, Some(snap));
    assert_eq!((s.snap_offset, s.snap_total), (0, 1));
    let snapshot_reply = Message::install_snapshot_reply(2, 1, 4, true, 10);
    assert_eq!(
        (
            snapshot_reply.msg_type,
            snapshot_reply.success,
            snapshot_reply.match_index
        ),
        (MsgType::InstallSnapshotReply, true, 10)
    );
    assert_eq!((snapshot_reply.snap_offset, snapshot_reply.snap_total), (0, 0));
}

#[test]
fn snapshot_chunks_and_progress() {
    let snap = Arc::new(Snapshot {
        index: 10,
        term: 3,
        voters: vec![1, 2],
        data: b"abcdef".to_vec(),
    });
    // The whole snapshot is shared, not copied.
    let whole = Message::install_snapshot_chunk(1, 2, 4, &snap, (0, 6), 9);
    assert!(Arc::ptr_eq(whole.snapshot.as_ref().unwrap(), &snap));
    assert_eq!(whole, Message::install_snapshot(1, 2, 4, snap.clone(), 9));

    let part = Message::install_snapshot_chunk(1, 2, 4, &snap, (2, 5), 9);
    let chunk = part.snapshot.as_ref().unwrap();
    assert_eq!((chunk.index, chunk.term, &chunk.voters), (10, 3, &vec![1, 2]));
    assert_eq!(chunk.data, b"cde");
    assert_eq!((part.snap_offset, part.snap_total), (2, 6));
    assert_eq!(
        (part.msg_type, part.last_log_index, part.last_log_term),
        (MsgType::InstallSnapshot, 10, 3)
    );
    assert_eq!(part.commit_index, 9);
    // An empty snapshot is a whole one.
    let empty = Arc::new(Snapshot::default());
    let m = Message::install_snapshot_chunk(1, 2, 4, &empty, (0, 0), 0);
    assert!(Arc::ptr_eq(m.snapshot.as_ref().unwrap(), &empty));

    let p = Message::install_snapshot_progress(2, 1, 4, 10, (3, 6));
    assert_eq!(
        (p.msg_type, p.success, p.match_index),
        (MsgType::InstallSnapshotReply, true, 0)
    );
    assert_eq!((p.last_log_index, p.snap_offset, p.snap_total), (10, 3, 6));
    assert!(p.snapshot.is_none());
}
