use lumen_pcapfast::packet::*;
use lumen_pcapfast::FlowKey;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

const PORTS: [u8; 4] = [0x04, 0xd2, 0x00, 0x50]; // 1234 -> 80

fn v4(proto: u8, frag: u16, l4: &[u8]) -> Vec<u8> {
    let f = frag.to_be_bytes();
    let mut p = vec![
        0x45, 0, 0, 0, 0, 0, f[0], f[1], 64, proto, 0, 0, 10, 0, 0, 1, 10, 0, 0, 2,
    ];
    p.extend_from_slice(l4);
    p
}

fn v6(next: u8, rest: &[u8]) -> Vec<u8> {
    let mut p = vec![0x60, 0, 0, 0, 0, 0, next, 64];
    p.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
    p.extend_from_slice(&Ipv6Addr::UNSPECIFIED.octets());
    p.extend_from_slice(rest);
    p
}

fn eth(tys: &[u16], payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0u8; 12];
    for (i, t) in tys.iter().enumerate() {
        f.extend_from_slice(&t.to_be_bytes());
        if i + 1 < tys.len() {
            f.extend_from_slice(&[0, 1]); // VLAN TCI
        }
    }
    f.extend_from_slice(payload);
    f
}

fn ports(key: Option<FlowKey>) -> (u16, u16, u8) {
    let decoded = key.expect("packet must contain an IP flow");
    (decoded.src_port, decoded.dst_port, decoded.proto)
}

#[test]
fn ethernet_ipv4_variants() {
    let tcp = eth(&[ETHERTYPE_IPV4], &v4(PROTO_TCP, 0, &PORTS));
    assert_eq!(ports(flow_key(LINKTYPE_ETHERNET, &tcp)), (1234, 80, 6));
    let k = flow_key(LINKTYPE_ETHERNET, &tcp).unwrap();
    assert_eq!(k.src, IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
    assert_eq!(k.dst, IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
    let udp = eth(&[ETHERTYPE_IPV4], &v4(PROTO_UDP, 0, &PORTS));
    assert_eq!(ports(flow_key(1, &udp)), (1234, 80, 17));
    let sctp = eth(&[ETHERTYPE_IPV4], &v4(PROTO_SCTP, 0, &PORTS));
    assert_eq!(ports(flow_key(1, &sctp)), (1234, 80, 132));
    let icmp = eth(&[ETHERTYPE_IPV4], &v4(PROTO_ICMP, 0, &PORTS));
    assert_eq!(ports(flow_key(1, &icmp)), (0, 0, 1));
    // first fragment (MF set, offset 0) keeps ports, later fragments don't
    let mf = eth(&[ETHERTYPE_IPV4], &v4(PROTO_TCP, 0x2000, &PORTS));
    assert_eq!(ports(flow_key(1, &mf)), (1234, 80, 6));
    let later = eth(&[ETHERTYPE_IPV4], &v4(PROTO_TCP, 0x2010, &PORTS));
    assert_eq!(ports(flow_key(1, &later)), (0, 0, 6));
    // snapped L4 / IHL past the end
    let short = eth(&[ETHERTYPE_IPV4], &v4(PROTO_TCP, 0, &[1, 2]));
    assert_eq!(ports(flow_key(1, &short)), (0, 0, 6));
    let mut long_ihl = v4(PROTO_TCP, 0, &[]);
    long_ihl[0] = 0x4f;
    assert_eq!(ports(ip(&long_ihl)), (0, 0, 6));
    let mut bad_ihl = v4(PROTO_TCP, 0, &PORTS);
    bad_ihl[0] = 0x44;
    assert_eq!(ip(&bad_ihl), None);
    assert_eq!(flow_key(1, &eth(&[ETHERTYPE_IPV4], &v6(PROTO_UDP, &PORTS))), None);
    assert_eq!(flow_key(1, &eth(&[ETHERTYPE_IPV6], &v4(PROTO_UDP, 0, &[0; 40]))), None);
}

#[test]
fn vlan_stacks_and_non_ip() {
    let p = v4(PROTO_UDP, 0, &PORTS);
    for tags in [
        vec![ETHERTYPE_VLAN, ETHERTYPE_IPV4],
        vec![ETHERTYPE_QINQ, ETHERTYPE_VLAN, ETHERTYPE_IPV4],
        vec![ETHERTYPE_VLAN_9100, ETHERTYPE_IPV4],
    ] {
        assert_eq!(ports(flow_key(1, &eth(&tags, &p))), (1234, 80, 17));
    }
    assert_eq!(flow_key(1, &eth(&[ETHERTYPE_ARP], &[0; 28])), None);
    assert_eq!(flow_key(9999, &p), None);
}

#[test]
fn ipv6_extension_headers() {
    assert_eq!(ports(ip(&v6(PROTO_UDP, &PORTS))), (1234, 80, 17));
    // hop-by-hop(0) -> routing(43, 16 bytes) -> dest-opts(60) -> tcp
    let mut ext = vec![43, 0, 0, 0, 0, 0, 0, 0];
    ext.extend_from_slice(&[60, 1]);
    ext.extend_from_slice(&[0; 14]);
    ext.extend_from_slice(&[PROTO_TCP, 0, 0, 0, 0, 0, 0, 0]);
    ext.extend_from_slice(&PORTS);
    assert_eq!(ports(ip(&v6(0, &ext))), (1234, 80, 6));
    // first fragment: ports visible; later fragment: not
    let mut first = vec![PROTO_UDP, 0, 0, 1, 0, 0, 0, 7];
    first.extend_from_slice(&PORTS);
    assert_eq!(ports(ip(&v6(44, &first))), (1234, 80, 17));
    let mut later = vec![PROTO_UDP, 0, 0, 0x10, 0, 0, 0, 7];
    later.extend_from_slice(&PORTS);
    assert_eq!(ports(ip(&v6(44, &later))), (0, 0, 17));
    assert_eq!(ports(ip(&v6(PROTO_ICMPV6, &[128, 0]))), (0, 0, 58));
    assert_eq!(ip(&[0x00; 40]), None);
}

#[test]
fn other_link_types() {
    let p = v4(PROTO_TCP, 0, &PORTS);
    for lt in [LINKTYPE_RAW, LINKTYPE_IPV4, LINKTYPE_IPV6] {
        assert!(flow_key(lt, &p).is_some());
    }
    let mut sll = vec![0u8; 14];
    sll.extend_from_slice(&ETHERTYPE_IPV4.to_be_bytes());
    sll.extend_from_slice(&p);
    assert_eq!(ports(flow_key(LINKTYPE_LINUX_SLL, &sll)), (1234, 80, 6));
    let mut null = vec![2, 0, 0, 0];
    null.extend_from_slice(&v6(PROTO_UDP, &PORTS));
    assert_eq!(ports(flow_key(LINKTYPE_NULL, &null)), (1234, 80, 17));
}

#[test]
fn every_truncation_is_safe() {
    let mut ext = vec![44, 0, 0, 0, 0, 0, 0, 0];
    ext.extend_from_slice(&[PROTO_UDP, 0, 0, 0, 0, 0, 0, 1]);
    ext.extend_from_slice(&PORTS);
    let mut sll = vec![0u8; 14];
    sll.extend_from_slice(&ETHERTYPE_IPV6.to_be_bytes());
    sll.extend_from_slice(&v6(0, &ext));
    let mut null = vec![2, 0, 0, 0];
    null.extend_from_slice(&v4(PROTO_UDP, 0, &PORTS));
    let frames = [
        (
            LINKTYPE_ETHERNET,
            eth(&[ETHERTYPE_QINQ, ETHERTYPE_VLAN, ETHERTYPE_IPV4], &v4(6, 0, &PORTS)),
        ),
        (LINKTYPE_ETHERNET, eth(&[ETHERTYPE_IPV6], &v6(0, &ext))),
        (LINKTYPE_LINUX_SLL, sll),
        (LINKTYPE_NULL, null),
        (LINKTYPE_RAW, v6(0, &ext)),
    ];
    for (lt, f) in &frames {
        assert!(flow_key(*lt, f).is_some());
        for n in 0..f.len() {
            let _ = flow_key(*lt, &f[..n]);
        }
    }
    assert_eq!(ip(&[]), None);
}
