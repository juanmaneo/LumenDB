use proofs::{
    crc32c_known_vectors, crc_mask_roundtrip, lamport_monotonic, log_append_is_safe, log_invariants, quorums_intersect,
    varint_roundtrip,
};
use raft::{Index, Log, LogEntry, Term};

#[test]
fn varints() {
    for v in [0, 1, 127, 128, 300, u32::MAX as u64, u64::MAX - 1, u64::MAX] {
        assert!(varint_roundtrip(v), "{v}");
    }
    for s in 0..64 {
        assert!(varint_roundtrip(1 << s));
    }
}

#[test]
fn crc() {
    assert!(crc32c_known_vectors());
    for c in [0, 1, 0xa282_e8a8, 0xdead_beef, u32::MAX] {
        assert!(crc_mask_roundtrip(c));
    }
}

/// Every sequence of at most `max_len` elements of `alphabet`.
fn sequences<T: Copy>(alphabet: &[T], max_len: usize) -> Vec<Vec<T>> {
    let mut all = vec![Vec::new()];
    let mut last = vec![Vec::new()];
    for _ in 0..max_len {
        last = last
            .iter()
            .flat_map(|prefix| {
                alphabet.iter().map(move |&x| {
                    let mut sequence = prefix.clone();
                    sequence.push(x);
                    sequence
                })
            })
            .collect();
        all.extend(last.iter().cloned());
    }
    all
}

#[test]
fn sequences_enumerates_everything_once() {
    let s = sequences(&[0u8, 1], 2);
    assert_eq!(
        s,
        [vec![], vec![0], vec![1], vec![0, 0], vec![0, 1], vec![1, 0], vec![1, 1]]
    );
}

/// Property 3, proved by exhaustive enumeration: every prefix of up to 2
/// entries and every batch of up to 3 entries over indices 0..=4 and
/// terms 0..=3 (21 prefixes x 8421 batches).
#[test]
fn log_append_exhaustive() {
    let terms: Vec<Term> = (0..=3).collect();
    let singles: Vec<(Index, Term)> = (0..=4).flat_map(|i| terms.iter().map(move |&t| (i, t))).collect();
    let prefixes = sequences(&terms, 2);
    let batches = sequences(&singles, 3);
    assert_eq!((prefixes.len(), batches.len()), (21, 8421));
    for p in &prefixes {
        for b in &batches {
            assert!(log_append_is_safe(p, b), "{p:?} + {b:?}");
        }
    }
}

#[test]
fn appended_log_satisfies_invariants() {
    let mut log = Log::new();
    log.append(&[LogEntry::new(1, 1, vec![]), LogEntry::new(2, 2, vec![])])
        .expect("contiguous entries with increasing terms should append");
    assert!(log_invariants(&log), "a valid appended log must satisfy its invariants");
}

#[test]
fn quorums() {
    for n in 1..=10u32 {
        for a in 0..(1u64 << n) {
            for b in [0, a, !a, a >> 1, a.rotate_left(3), u64::MAX] {
                assert!(quorums_intersect(n, a, b));
            }
        }
    }
    assert!(quorums_intersect(0, u64::MAX, u64::MAX));
    assert!(quorums_intersect(64, u64::MAX, 1 << 63));
    assert!(quorums_intersect(99, 0, 0));
}

#[test]
fn lamport() {
    for s in [0, 1, 1000, u64::MAX - 1, u64::MAX] {
        for m in [0, 1, s, s.saturating_add(5), u64::MAX - 1, u64::MAX] {
            assert!(lamport_monotonic(s, m), "{s} {m}");
        }
    }
}
