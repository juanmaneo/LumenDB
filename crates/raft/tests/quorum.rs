use lumen_raft::{is_majority, quorum};

#[test]
fn quorum_sizes() {
    assert_eq!(quorum(0), 1);
    assert_eq!(quorum(1), 1);
    assert_eq!(quorum(2), 2);
    assert_eq!(quorum(3), 2);
    assert_eq!(quorum(5), 3);
    assert_eq!(quorum(7), 4);
}

#[test]
fn majority_check() {
    assert!(is_majority(1, 1));
    assert!(!is_majority(1, 2));
    assert!(is_majority(2, 3));
    assert!(!is_majority(2, 5));
}

#[test]
fn quorums_intersect() {
    for n in 1..=15usize {
        assert!(2 * quorum(n) > n);
        assert!(quorum(n) <= n);
        for v in 0..=n {
            assert_eq!(is_majority(v, n), v >= quorum(n));
        }
    }
}
