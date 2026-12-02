use lumen_raft::LamportClock;

#[test]
fn causality() {
    let mut a = LamportClock::new();
    let mut b = LamportClock::new();
    let t1 = a.tick();
    let t2 = a.stamp();

    let t3 = b.observe(t2);
    let t4 = b.tick();
    assert!(
        t1 < t2 && t2 < t3 && t3 < t4,
        "causally ordered events must have increasing timestamps"
    );
}

#[test]
fn concurrent_and_monotonic() {
    let mut a = LamportClock::new();
    let mut b = LamportClock::new();
    assert_eq!(a.tick(), b.tick()); // concurrent
    let t = b.observe(a.now());
    assert!(a.now() < t);
    let mut c = LamportClock::with_time(100);
    assert_eq!(c.observe(50), 101);
    assert_eq!(c.observe(200), 201);
    assert_eq!(c.now(), 201);
    assert_eq!(c.tick(), 202);
    let d = LamportClock::default();
    assert_eq!(d.now(), 0);
}

#[test]
fn saturates_instead_of_wrapping() {
    let mut c = LamportClock::with_time(u64::MAX - 1);
    assert_eq!(c.tick(), u64::MAX);
    assert_eq!(c.tick(), u64::MAX);
    assert_eq!(c.observe(3), u64::MAX);
    assert_eq!(LamportClock::new().observe(u64::MAX), u64::MAX);
}
