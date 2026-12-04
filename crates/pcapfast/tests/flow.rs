use lumen_pcapfast::flow::*;
use std::hash::BuildHasher;
use std::hash::Hasher;
use std::net::IpAddr;
use std::net::{Ipv4Addr, Ipv6Addr};

fn k(last: u8, proto: u8) -> FlowKey {
    FlowKey {
        src: IpAddr::V4(Ipv4Addr::new(10, 0, 0, last)),
        dst: IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
        src_port: 1234,
        dst_port: 80,
        proto,
    }
}

#[test]
fn hasher_is_deterministic_and_handles_partial_words() {
    let b = FxBuildHasher::default();
    assert_eq!(b.hash_one(k(1, 6)), b.hash_one(k(1, 6)));
    assert_ne!(b.hash_one(k(1, 6)), b.hash_one(k(2, 6)));
    let mut h = FxHasher::default();
    h.write(&[1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert_ne!(h.finish(), 0);
}

#[test]
fn display_all_protocols() {
    assert_eq!(k(2, 6).to_string(), "tcp 10.0.0.2:1234 -> 10.0.0.1:80");
    for (p, n) in [(1, "icmp"), (17, "udp"), (58, "icmp6"), (132, "sctp"), (47, "p47")] {
        assert!(k(2, p).to_string().starts_with(n));
    }
    let v6 = FlowKey {
        src: IpAddr::V6(Ipv6Addr::LOCALHOST),
        dst: IpAddr::V6(Ipv6Addr::LOCALHOST),
        src_port: 1,
        dst_port: 2,
        proto: 17,
    };
    assert_eq!(v6.to_string(), "udp [::1]:1 -> [::1]:2");
}

#[test]
fn record_merge_and_ordering() {
    let mut a = FlowTable::new();
    assert!(a.is_empty());
    a.record(k(1, 6), 100, 10);
    a.record(k(1, 6), 50, 20);
    a.record(k(2, 17), 70, 500);
    let mut b = FlowTable::new();
    b.record(k(1, 6), 300, 5);
    b.record(k(3, 6), 1, 35);
    a.merge(b);
    assert_eq!(a.len(), 3);
    let s = a.get(&k(1, 6)).unwrap();
    assert_eq!(
        *s,
        FlowStats {
            packets: 3,
            bytes: 35,
            first_ts_ns: 50,
            last_ts_ns: 300
        }
    );
    assert_eq!(a.iter().count(), 3);
    let top = a.top_n(2);
    assert_eq!(top[0].0, k(2, 17));
    assert_eq!(top[1].0, k(1, 6)); // tie on 35 bytes broken by key order
    let sorted = a.clone().into_sorted();
    assert_eq!(sorted.iter().map(|(k, _)| k.src).collect::<Vec<_>>().len(), 3);
    assert!(sorted.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(a.top_n(10).len(), 3);
}
