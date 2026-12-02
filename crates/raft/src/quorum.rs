//! Majority quorum arithmetic: quorum(n) = n/2 + 1 (Raft / CockroachDB).
//! Any two quorums intersect, which is what makes the committed prefix safe.
//!
//! Invariants (pure, total, no overflow for any `n < usize::MAX`):
//! - `quorum(n) == n / 2 + 1`;
//! - `2 * quorum(n) > n`: any two majorities of the same `n` voters share at
//!   least one voter (`quorum(n) + quorum(n) - n >= 1`);
//! - `quorum(n) <= n` for every `n >= 1`, so a full cluster can always commit;
//! - `is_majority(v, n) <=> v >= quorum(n)`, monotone in `v`.

/// Size of the smallest majority of `n` voters: `n / 2 + 1`.
pub const fn quorum(n: usize) -> usize {
    n / 2 + 1
}

/// Whether `votes` out of `n` voters form a majority (`votes >= quorum(n)`).
pub const fn is_majority(votes: usize, n: usize) -> bool {
    votes >= quorum(n)
}
