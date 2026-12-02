//! Zero-copy L2 -> L4 decoding of a captured frame into a [`FlowKey`].
//! Every access is bounds-checked; garbage yields `None`, never a panic.
//! Frames cut short by the snap length still produce a key (ports 0).

use crate::flow::FlowKey;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Per-packet callback: `(linktype, ts_ns, orig_len, captured_bytes)`.
pub type PacketSink<'a> = dyn FnMut(u32, u64, u32, &[u8]) + 'a;

pub const LINKTYPE_NULL: u32 = 0;
pub const LINKTYPE_ETHERNET: u32 = 1;
pub const LINKTYPE_RAW: u32 = 101;
pub const LINKTYPE_LINUX_SLL: u32 = 113;
pub const LINKTYPE_IPV4: u32 = 228;
pub const LINKTYPE_IPV6: u32 = 229;

pub const ETHERTYPE_IPV4: u16 = 0x0800;
pub const ETHERTYPE_ARP: u16 = 0x0806;
pub const ETHERTYPE_IPV6: u16 = 0x86dd;
pub const ETHERTYPE_VLAN: u16 = 0x8100;
pub const ETHERTYPE_QINQ: u16 = 0x88a8;
pub const ETHERTYPE_VLAN_9100: u16 = 0x9100;

pub const PROTO_ICMP: u8 = 1;
pub const PROTO_TCP: u8 = 6;
pub const PROTO_UDP: u8 = 17;
pub const PROTO_ICMPV6: u8 = 58;
pub const PROTO_SCTP: u8 = 132;

/// Decode the flow key of a frame captured with link type `linktype`.
pub fn flow_key(linktype: u32, frame: &[u8]) -> Option<FlowKey> {
    match linktype {
        LINKTYPE_ETHERNET => ethernet(frame),
        LINKTYPE_RAW | LINKTYPE_IPV4 | LINKTYPE_IPV6 => ip(frame),
        LINKTYPE_LINUX_SLL => l3(be16(frame, 14)?, &frame[16..]),
        LINKTYPE_NULL => ip(frame.get(4..)?),
        _ => None,
    }
}

fn be16(b: &[u8], at: usize) -> Option<u16> {
    let s = b.get(at..at + 2)?;
    Some(u16::from_be_bytes([s[0], s[1]]))
}

fn ethernet(f: &[u8]) -> Option<FlowKey> {
    let mut ty = be16(f, 12)?;
    let mut off = 14;
    while matches!(ty, ETHERTYPE_VLAN | ETHERTYPE_QINQ | ETHERTYPE_VLAN_9100) {
        ty = be16(f, off + 2)?;
        off += 4;
    }
    l3(ty, &f[off..])
}

fn l3(ethertype: u16, p: &[u8]) -> Option<FlowKey> {
    match ethertype {
        ETHERTYPE_IPV4 => ipv4(p),
        ETHERTYPE_IPV6 => ipv6(p),
        _ => None,
    }
}

/// Decode a bare IP packet, dispatching on the version nibble.
pub fn ip(p: &[u8]) -> Option<FlowKey> {
    match p.first()? >> 4 {
        4 => ipv4(p),
        6 => ipv6(p),
        _ => None,
    }
}

/// Decode an IPv4 packet. Only the first fragment carries L4 ports.
pub fn ipv4(p: &[u8]) -> Option<FlowKey> {
    let h = p.get(..20)?;
    let ihl = usize::from(h[0] & 0x0f) * 4;
    if h[0] >> 4 != 4 || ihl < 20 {
        return None;
    }
    let src = IpAddr::V4(Ipv4Addr::new(h[12], h[13], h[14], h[15]));
    let dst = IpAddr::V4(Ipv4Addr::new(h[16], h[17], h[18], h[19]));
    let first_fragment = u16::from_be_bytes([h[6], h[7]]) & 0x1fff == 0;
    let l4 = if first_fragment { p.get(ihl..) } else { None };
    Some(key(src, dst, h[9], l4))
}

fn addr16(b: &[u8]) -> Ipv6Addr {
    let mut a = [0u8; 16];
    a.copy_from_slice(b);
    Ipv6Addr::from(a)
}

/// Decode an IPv6 packet, walking hop-by-hop / routing / fragment /
/// destination-options extension headers.
pub fn ipv6(p: &[u8]) -> Option<FlowKey> {
    let h = p.get(..40)?;
    if h[0] >> 4 != 6 {
        return None;
    }
    let src = IpAddr::V6(addr16(&h[8..24]));
    let dst = IpAddr::V6(addr16(&h[24..40]));
    let mut next = h[6];
    let mut off = 40;
    loop {
        match next {
            0 | 43 | 60 => {
                let e = p.get(off..off + 2)?;
                next = e[0];
                off += (usize::from(e[1]) + 1) * 8;
            }
            44 => {
                let e = p.get(off..off + 8)?;
                next = e[0];
                off += 8;
                if u16::from_be_bytes([e[2], e[3]]) >> 3 != 0 {
                    return Some(key(src, dst, next, None));
                }
            }
            _ => return Some(key(src, dst, next, p.get(off..))),
        }
    }
}

fn key(src: IpAddr, dst: IpAddr, proto: u8, l4: Option<&[u8]>) -> FlowKey {
    let (src_port, dst_port) = match (proto, l4) {
        (PROTO_TCP | PROTO_UDP | PROTO_SCTP, Some(b)) if b.len() >= 4 => {
            (u16::from_be_bytes([b[0], b[1]]), u16::from_be_bytes([b[2], b[3]]))
        }
        _ => (0, 0),
    };
    FlowKey {
        src,
        dst,
        src_port,
        dst_port,
        proto,
    }
}
