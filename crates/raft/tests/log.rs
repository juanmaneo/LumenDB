use lumen_raft::log::{decode_voters, encode_voters};
use lumen_raft::{EntryKind, Error, Index, Log, LogEntry, LogError, NodeId, Term};

fn e(i: Index, t: Term) -> LogEntry {
    LogEntry::new(i, t, vec![u8::try_from(i).expect("fixture index fits in a byte")])
}

fn c(i: Index, t: Term, voters: &[NodeId]) -> LogEntry {
    LogEntry::config(i, t, voters)
}

/// The configuration implied by the entries, the slow way.
fn recomputed(l: &Log) -> Vec<(Index, Vec<NodeId>)> {
    l.entries()
        .iter()
        .filter_map(|x| Some((x.index, x.voters()?)))
        .collect()
}

/// The documented invariants, for any base.
fn invariants(l: &Log) -> bool {
    let b = l.base_index();
    l.entries()
        .iter()
        .enumerate()
        .all(|(i, x)| x.index == b + i as Index + 1)
        && l.entries().windows(2).all(|w| w[0].term <= w[1].term)
        && l.entries().first().is_none_or(|x| x.term >= l.base_term())
        && l.term_at(b) == Some(l.base_term())
        && (b == 0 || l.term_at(b - 1).is_none())
        && l.term_at(l.last_index() + 1).is_none()
        && l.last_index() == b + l.len() as Index
        && (b..=l.last_index()).all(|index| {
            l.voters_at(index)
                == recomputed(l)
                    .iter()
                    .rfind(|entry| entry.0 <= index)
                    .map_or(l.voters_at(b), |entry| &entry.1)
        })
        && l.voters() == recomputed(l).last().map_or(l.voters_at(b), |entry| &entry.1)
        && l.config_index() == recomputed(l).last().map_or(0, |x| x.0)
}

#[test]
fn empty_and_append() {
    let mut l = Log::new();
    assert_eq!(l.last_index(), 0);
    assert_eq!(l.last_term(), 0);
    assert_eq!(l.term(0).unwrap(), 0);
    assert!(l.term(1).is_err());
    assert!(l.is_empty());
    l.append(&[e(1, 1), e(2, 2)]).unwrap();
    assert_eq!(l.last_index(), 2);
    assert_eq!(l.term(2).unwrap(), 2);
    assert!(l.append(&[e(4, 2)]).is_err());
    assert_eq!(l.entries_after(1, 2).unwrap().len(), 1);
    assert!(l.entries_after(2, 3).is_err());
    assert!(l.entries_after(2, 2).unwrap().is_empty());
}

#[test]
fn conflict_and_truncate() {
    let mut l = Log::new();
    l.append(&[e(1, 1), e(2, 1), e(3, 1)]).unwrap();
    l.append(&[e(3, 2), e(4, 2)]).unwrap();
    assert_eq!(l.term(3).unwrap(), 2);
    l.truncate_after(1);
    assert_eq!(l.last_index(), 1);
    l.truncate_after(9);
    assert_eq!(l.last_index(), 1);
    assert_eq!(l.len(), 1);
    assert!(!l.is_empty());
    assert!(l.get(0).is_none());
    assert_eq!(l.get(1).unwrap().data, vec![1u8]);
    assert_eq!(l.entries(), &[e(1, 1)]);
}

#[test]
fn term_at_sentinel_and_bounds() {
    let mut l = Log::new();
    assert_eq!(l.term_at(0), Some(0));
    assert_eq!(l.term_at(1), None);
    l.append(&[e(1, 3)]).unwrap();
    assert_eq!(l.term_at(1), Some(3));
    assert_eq!(l.term_at(2), None);
    assert_eq!(l.term_at(u64::MAX), None);
}

#[test]
fn append_rejects_and_is_atomic() {
    let mut l = Log::new();
    l.append(&[e(1, 2), e(2, 2)]).unwrap();
    let before = l.clone();
    // index 0, gap, non-consecutive batch, decreasing terms (in batch and vs prefix)
    assert!(l.append(&[e(0, 2)]).is_err());
    assert!(l.append(&[e(4, 2)]).is_err());
    assert!(l.append(&[e(3, 2), e(5, 2)]).is_err());
    assert!(l.append(&[e(3, 3), e(4, 2)]).is_err());
    assert!(l.append(&[e(2, 1)]).is_err());
    assert!(l.append(&[e(3, 2), e(4, 2), e(4, 2)]).is_err());
    assert_eq!(l, before);
    assert!(l.check_append(&[]).is_ok());
    l.append(&[]).unwrap();
    assert_eq!(l, before);
}

#[test]
fn append_keeps_matching_suffix() {
    let mut l = Log::new();
    l.append(&[e(1, 1), e(2, 1), e(3, 1)]).unwrap();
    // stale/duplicate delivery of a prefix must not truncate later entries
    l.append(&[e(1, 1), e(2, 1)]).unwrap();
    assert_eq!(l.last_index(), 3);
    assert_eq!(l.first_conflict(&[e(1, 1), e(2, 1)]), None);
    assert_eq!(l.first_conflict(&[e(3, 1), e(4, 1)]), Some(4));
    assert_eq!(l.first_conflict(&[e(2, 2)]), Some(2));
    // conflict in the middle of the batch truncates from there
    l.append(&[e(2, 1), e(3, 2), e(4, 2)]).unwrap();
    assert_eq!(l.last_index(), 4);
    assert_eq!(l.term_at(3), Some(2));
    for i in 1..=l.last_index() {
        assert_eq!(l.get(i).unwrap().index, i);
        assert!(l.term_at(i - 1) <= l.term_at(i));
    }
}

#[test]
fn snapshots_move_the_base() {
    let mut l = Log::new();
    l.append(&[e(1, 1), e(2, 1), e(3, 2), e(4, 2)]).unwrap();
    // A snapshot the log agrees with keeps the suffix.
    let mut a = l.clone();
    a.install_snapshot(2, 1, vec![]).unwrap();
    assert_eq!((a.base_index(), a.base_term(), a.last_index(), a.len()), (2, 1, 4, 2));
    assert_eq!(
        (a.term_at(1), a.term_at(2), a.term_at(3), a.last_term()),
        (None, Some(1), Some(2), 2)
    );
    assert!(a.get(2).is_none() && a.get(0).is_none());
    assert_eq!(a.get(3).unwrap().index, 3);
    assert_eq!(a.entries(), &[e(3, 2), e(4, 2)]);
    assert!(invariants(&a));
    // One that disagrees at the base term, or lies beyond the log,
    // replaces the log.
    for (index, term, last_term) in [(2, 9, 9), (7, 2, 2)] {
        let mut b = l.clone();
        b.install_snapshot(index, term, vec![]).unwrap();
        assert_eq!(
            (b.base_index(), b.last_index(), b.last_term(), b.len()),
            (index, index, last_term, 0)
        );
        assert!(invariants(&b));
    }
    // The base must move forward.
    let before = a.clone();
    for index in [0, 1, 2] {
        let err = a.install_snapshot(index, 1, vec![]).unwrap_err();
        assert!(
            matches!(err, Error::LogInconsistency(LogError::NotAboveBase { index: actual, base: 2 }) if actual == index)
        );
        assert_eq!(a, before);
    }

    assert_eq!(a.entries_after(2, 4).unwrap(), vec![e(3, 2), e(4, 2)]);
    assert_eq!(a.entries_after(3, 4).unwrap(), vec![e(4, 2)]);
    assert!(a.entries_after(1, 4).is_err(), "below the base");
    assert!(a.entries_after(2, 5).is_err());
    assert!(a.entries_after(1, 1).unwrap().is_empty());
    a.append(&[e(3, 2), e(4, 2), e(5, 3)]).unwrap();
    assert_eq!(a.last_index(), 5);
    // The base cannot be appended to or conflicted with.
    assert!(a.append(&[e(2, 1)]).is_err());
    assert!(a.append(&[e(1, 1)]).is_err());
    // Truncation stops at the base.
    a.truncate_after(0);
    assert_eq!((a.base_index(), a.last_index()), (2, 2));
    assert_eq!(Log::with_base(5, 3, vec![]).last_term(), 3);
    assert_eq!(Log::with_base(5, 3, vec![]).term_at(5), Some(3));
    assert_eq!(Log::with_base(5, 3, vec![]).last_index(), 5);
}

#[test]
fn voter_lists_roundtrip_and_reject_garbage() {
    assert_eq!(decode_voters(&encode_voters(&[1, 5, 9])), Some(vec![1, 5, 9]));
    assert_eq!(decode_voters(&encode_voters(&[u64::MAX])), Some(vec![u64::MAX]));
    assert_eq!(decode_voters(&[]), None, "empty");
    assert_eq!(decode_voters(&[1, 0, 0, 0, 0, 0, 0]), None, "not a multiple of 8");
    assert_eq!(decode_voters(&encode_voters(&[2, 2])), None, "duplicate");
    assert_eq!(decode_voters(&encode_voters(&[3, 2])), None, "not ascending");
    assert_eq!(c(4, 1, &[1, 2]).voters(), Some(vec![1, 2]));
    assert_eq!(e(4, 1).voters(), None);
    let bad = LogEntry {
        kind: EntryKind::Config,
        ..e(2, 1)
    };
    assert_eq!(bad.voters(), None);
    let mut l = Log::new();
    let err = l.append(&[e(1, 1), bad]).unwrap_err();
    assert!(matches!(err, Error::LogInconsistency(LogError::BadConfig { index: 2 })));
    assert!(l.is_empty(), "atomic");
    assert_eq!(EntryKind::default(), EntryKind::Normal);
}

#[test]
fn the_configuration_follows_the_entries() {
    let mut l = Log::with_base(0, 0, vec![1, 2, 3]);
    assert_eq!((l.voters(), l.config_index()), (&[1, 2, 3][..], 0));
    l.append(&[e(1, 1), c(2, 1, &[1, 2, 3, 4]), e(3, 1), c(4, 2, &[1, 2, 4])])
        .unwrap();
    assert_eq!((l.voters(), l.config_index()), (&[1, 2, 4][..], 4));
    assert_eq!(l.voters_at(1), &[1, 2, 3]);
    assert_eq!(l.voters_at(2), &[1, 2, 3, 4]);
    assert_eq!(l.voters_at(3), &[1, 2, 3, 4]);
    assert_eq!(l.voters_at(9), &[1, 2, 4]);
    assert!(invariants(&l));
    // A conflicting suffix takes its configuration back to the one before.
    l.append(&[e(4, 3)]).unwrap();
    assert_eq!((l.voters(), l.config_index()), (&[1, 2, 3, 4][..], 2));

    l.append(&[c(3, 4, &[2, 3])]).unwrap();
    assert_eq!((l.voters(), l.config_index(), l.last_index()), (&[2, 3][..], 3, 3));
    l.truncate_after(1);
    assert_eq!((l.voters(), l.config_index()), (&[1, 2, 3][..], 0));
    assert!(invariants(&l));
    // A snapshot that keeps the suffix keeps its configuration entries,
    // one that replaces the log drops them; the base's voters are the
    // snapshot's.
    let mut snapshot_log = Log::with_base(0, 0, vec![1]);
    snapshot_log
        .append(&[c(1, 1, &[1, 2]), e(2, 1), c(3, 1, &[1, 2, 3])])
        .unwrap();
    let mut kept = snapshot_log.clone();
    kept.install_snapshot(2, 1, vec![1, 2]).unwrap();
    assert_eq!(
        (kept.voters(), kept.config_index(), kept.voters_at(2)),
        (&[1, 2, 3][..], 3, &[1, 2][..])
    );
    assert!(invariants(&kept));
    let mut replaced = snapshot_log.clone();
    replaced.install_snapshot(2, 9, vec![7, 8]).unwrap();
    assert_eq!((replaced.voters(), replaced.config_index()), (&[7, 8][..], 0));
    assert!(invariants(&replaced));
    let mut all = snapshot_log.clone();
    all.install_snapshot(3, 1, vec![1, 2, 3]).unwrap();
    assert_eq!((all.voters(), all.config_index()), (&[1, 2, 3][..], 0));
    assert!(invariants(&all));
}

/// An entry of either kind, fixed by its index and term.
fn mixed(i: Index, t: Term) -> LogEntry {
    if (i + t).is_multiple_of(3) {
        c(i, t, &[i + 1, i + 5])
    } else {
        e(i, t)
    }
}

/// Appending to a log with any base keeps the invariants, or fails and
/// changes nothing: every base up to 2, prefix of up to 2 entries and
/// batch of up to 3 entries over indices 0..=6 and terms 0..=2. Some of
/// the entries are configuration entries, so the voter bookkeeping is
/// checked against a recomputation too.
#[test]
fn append_with_a_base_is_exhaustively_safe() {
    let items: Vec<(Index, Term)> = (0..=6).flat_map(|i| (0..=2).map(move |t| (i, t))).collect();
    let mut batches: Vec<Vec<(Index, Term)>> = vec![vec![]];
    for &a in &items {
        batches.push(vec![a]);
        for &b in &items {
            batches.push(vec![a, b]);
            for &c in &items {
                batches.push(vec![a, b, c]);
            }
        }
    }
    let mut checked = 0;
    for base in 0..=2u64 {
        for base_term in 0..=2 {
            for prefix in [
                vec![],
                vec![0],
                vec![1],
                vec![2],
                vec![0, 1],
                vec![1, 1],
                vec![1, 2],
                vec![2, 2],
            ] {
                let mut log = Log::with_base(base, base_term, vec![9]);
                let initial: Vec<LogEntry> = prefix.iter().zip(base + 1..).map(|(&t, i)| mixed(i, t)).collect();
                if log.append(&initial).is_err() {
                    continue;
                }
                for batch_pairs in &batches {
                    let batch: Vec<LogEntry> = batch_pairs.iter().map(|&(i, t)| mixed(i, t)).collect();
                    let before = log.clone();
                    let mut after = log.clone();
                    match after.append(&batch) {
                        Err(_) => assert_eq!(after, before),
                        Ok(()) => {
                            assert!(invariants(&after), "{before:?} + {batch:?}");
                            assert!(batch.iter().all(|x| after.term_at(x.index) == Some(x.term)));
                            // Nothing at or below the base is ever touched.
                            assert_eq!((after.base_index(), after.base_term()), (base, base_term));
                        }
                    }
                    let mut cut = after.clone();
                    cut.truncate_after(base + 1);
                    assert!(invariants(&cut));
                    checked += 1;
                }
            }
        }
    }
    assert!(checked > 100_000);
}
