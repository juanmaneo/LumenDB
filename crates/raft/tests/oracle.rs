use lumen_raft::log::LogEntry;
use lumen_raft::sim::{log_matching, Checker, Failure, LogView};
use lumen_raft::{Index, NodeId, Term};

fn e(index: Index, term: Term) -> LogEntry {
    LogEntry::new(index, term, [index.to_le_bytes(), term.to_le_bytes()].concat())
}

fn at(c: &Checker, index: Index, voters: &[NodeId]) -> Result<(), Failure> {
    c.config_at(1, index, voters)
}

#[test]
fn a_new_leader_must_hold_entries_committed_in_an_earlier_term() {
    let mut c = Checker::default();
    c.commit(1, 2, &[e(1, 1)]).expect("first sighting commits");
    c.commit(2, 1, &[e(1, 1)]).expect("same entry, lower term");
    let empty = || -> LogView { (0, Vec::new()) };
    let lacking = c
        .leader(9, 2, &empty)
        .expect_err("term 2 leader lacks entry 1 committed in term 1");
    assert!(lacking.to_string().contains("lacks committed entry 1"), "{lacking}");
}

#[test]
fn checker_catches_violations() {
    let mut c = Checker::default();
    let empty = || -> LogView { (0, Vec::new()) };
    assert!(c.leader(1, 1, &empty).expect("first leader of term 1"));
    assert!(!c.leader(1, 1, &empty).expect("the same leader again is no news"));
    let two = c.leader(2, 1, &empty).expect_err("two leaders in term 1");
    assert!(two.to_string().contains("two leaders in term 1"), "{two}");
    c.commit(1, 2, &[e(1, 1), e(2, 2)]).expect("entries 1 and 2 commit");
    c.commit(2, 1, &[e(1, 1)]).expect("entry 1 again");
    let different = c
        .commit(3, 3, &[e(2, 3)])
        .expect_err("entry 2 differs from the committed one");
    assert!(different.to_string().contains("different entry 2"), "{different}");
    // Entry 2 was seen committed in term 2: a term-2 leader need not have it.
    assert!(c.leader(3, 2, &|| (0, vec![e(1, 1)])).expect("term 2 leader"));
    let lacking = c
        .leader(3, 3, &|| (0, vec![e(1, 1)]))
        .expect_err("term 3 leader lacks entry 2");
    assert!(lacking.to_string().contains("lacks committed entry 2"), "{lacking}");
    // A leader whose snapshot covers the entries is not asked for them
    // (the states are compared instead), but must have what follows.
    assert!(c
        .leader(3, 4, &|| (2, vec![]))
        .expect("snapshot covers entries 1 and 2"));
    c.commit(1, 1, &[e(3, 1)]).expect("entry 3 commits");
    let lacking = c
        .leader(3, 5, &|| (2, vec![e(3, 2)]))
        .expect_err("term 5 leader lacks entry 3");
    assert!(lacking.to_string().contains("lacks committed entry 3"), "{lacking}");
    assert!(c
        .leader(3, 6, &|| (2, vec![e(3, 1)]))
        .expect("term 6 leader holds entry 3"));

    // Committed configurations differ by one server, in either order.
    let mut k = Checker::new(vec![1, 2, 3]);
    k.config(5, vec![1, 2, 3, 4]).expect("one server added");
    k.config(9, vec![1, 3, 4]).expect("one server removed");
    k.config(7, vec![1, 2, 3, 4, 5])
        .expect_err("two servers differ from index 9");
    let two = k
        .config(3, vec![1, 2, 3, 4, 5])
        .expect_err("two servers differ from index 0");
    assert!(
        two.to_string()
            .contains("configurations 0 and 3 differ by 2 servers, not one"),
        "{two}"
    );
    // A rejected configuration is not recorded: index 4 still uses the initial one.
    at(&k, 4, &[1, 2, 3]).expect("the rejected configuration at 3 was not kept");
    // ... also when they come with the entries a replica reports.
    let by_three = k
        .commit(1, 1, &[LogEntry::config(12, 1, &[1, 2])])
        .expect_err("voters [1, 2] differ from index 9 by three");
    assert!(by_three.to_string().contains("differ by"), "{by_three}");
    // A node's voters must be those committed at its index; none at all
    // is fine before the first entry, for a node with no configuration.
    at(&k, 0, &[1, 2, 3]).expect("initial voters");
    at(&k, 4, &[]).expect("no configuration before the first entry");
    at(&k, 6, &[1, 2, 3, 4]).expect("voters after index 5");
    at(&k, 20, &[1, 3, 4]).expect("voters after index 9");
    let wrong = at(&k, 6, &[1, 2, 3]).expect_err("voters differ from index 5");
    assert!(
        wrong
            .to_string()
            .contains("replica 1 uses voters [1, 2, 3] at index 6, but [1, 2, 3, 4] was committed"),
        "{wrong}"
    );
    assert!(
        at(&k, 6, &[]).is_err(),
        "a node with voters must not report none after index 5"
    );

    // States must agree at every index.
    c.state(1, 5, 0xabc).expect("first state at index 5");
    c.state(2, 5, 0xabc).expect("same state");
    let diverged = c.state(3, 5, 0xdef).expect_err("a different state at index 5");
    assert!(
        diverged
            .to_string()
            .contains("replica 3 has state 0000000000000def at index 5"),
        "{diverged}"
    );

    c.apply(1, 1, &e(1, 1)).expect("entry 1 applied as entry 1");
    assert!(c.apply(1, 2, &e(1, 1)).is_err(), "entry 1 applied as entry 2");
    assert!(c.apply(1, 2, &e(2, 9)).is_err(), "a term that was not committed");
    assert!(c.apply(1, 3, &e(3, 3)).is_err(), "entry 3 with a different term");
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
    // Logs compare on the part both still have: the one that starts
    // later has dropped the divergence below its base...
    log_matching(&[whole(b.clone()), (1, a[1..].to_vec())]).expect("the divergence is below the base");
    log_matching(&[(2, a[2..].to_vec()), whole(b.clone())]).expect("the divergence is below the base");
    // ... but not one above it.
    let mut c = a.clone();
    c[1].data = b"other".to_vec();
    let err = log_matching(&[whole(a.clone()), (1, c[1..].to_vec())]).expect_err("the divergence is above the base");
    assert!(err.to_string().contains("term 2 at index 3"), "{err}");
    // A log that ends before the other starts has nothing to compare.
    log_matching(&[whole(vec![e(1, 1)]), (5, vec![e(6, 9)])]).expect("disjoint logs have nothing to compare");
}
