//! Flow keys (5-tuple), per-flow statistics and a mergeable flow table keyed
//! with a tiny Fx-style hasher (no SipHash on the per-packet hot path).

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasherDefault, Hasher};
use std::net::{IpAddr, SocketAddr};

const FX_K: u64 = 0x517c_c1b7_2722_0a95;

/// Fx-style multiplicative hasher (as used by rustc). Not DoS resistant,
/// which is fine for flow tables built from a capture file.
#[derive(Clone, Copy, Debug, Default)]
pub struct FxHasher {
    hash: u64,
}

impl Hasher for FxHasher {
    fn write(&mut self, bytes: &[u8]) {
        for c in bytes.chunks(8) {
            let mut w = [0u8; 8];
            w[..c.len()].copy_from_slice(c);
            self.hash = (self.hash.rotate_left(5) ^ u64::from_le_bytes(w)).wrapping_mul(FX_K);
        }
    }

    fn finish(&self) -> u64 {
        self.hash
    }
}

pub type FxBuildHasher = BuildHasherDefault<FxHasher>;

/// Human-readable IP protocol name, if well known.
pub fn proto_name(proto: u8) -> Option<&'static str> {
    match proto {
        1 => Some("icmp"),
        6 => Some("tcp"),
        17 => Some("udp"),
        58 => Some("icmp6"),
        132 => Some("sctp"),
        _ => None,
    }
}

/// Unidirectional 5-tuple. Ports are 0 for port-less protocols and for
/// non-first IP fragments.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct FlowKey {
    pub src: IpAddr,
    pub dst: IpAddr,
    pub src_port: u16,
    pub dst_port: u16,
    pub proto: u8,
}

impl fmt::Display for FlowKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match proto_name(self.proto) {
            Some(n) => n.to_string(),
            None => format!("p{}", self.proto),
        };
        let src = SocketAddr::new(self.src, self.src_port);
        let dst = SocketAddr::new(self.dst, self.dst_port);
        write!(f, "{name} {src} -> {dst}")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlowStats {
    pub packets: u64,
    /// Sum of on-the-wire (original) lengths.
    pub bytes: u64,
    pub first_ts_ns: u64,
    pub last_ts_ns: u64,
}

impl FlowStats {
    fn absorb(&mut self, o: &FlowStats) {
        self.packets += o.packets;
        self.bytes += o.bytes;
        self.first_ts_ns = self.first_ts_ns.min(o.first_ts_ns);
        self.last_ts_ns = self.last_ts_ns.max(o.last_ts_ns);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FlowTable {
    map: HashMap<FlowKey, FlowStats, FxBuildHasher>,
}

impl FlowTable {
    pub fn new() -> Self {
        Self::default()
    }

    fn add(&mut self, key: FlowKey, s: FlowStats) {
        match self.map.entry(key) {
            Entry::Occupied(mut e) => e.get_mut().absorb(&s),
            Entry::Vacant(e) => {
                e.insert(s);
            }
        }
    }

    /// Account one packet of `wire_len` bytes seen at `ts_ns`.
    pub fn record(&mut self, key: FlowKey, ts_ns: u64, wire_len: u32) {
        let s = FlowStats {
            packets: 1,
            bytes: u64::from(wire_len),
            first_ts_ns: ts_ns,
            last_ts_ns: ts_ns,
        };
        self.add(key, s);
    }

    /// Fold another table in (per-thread tables are merged this way).
    pub fn merge(&mut self, other: FlowTable) {
        for (k, s) in other.map {
            self.add(k, s);
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn get(&self, k: &FlowKey) -> Option<&FlowStats> {
        self.map.get(k)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&FlowKey, &FlowStats)> {
        self.map.iter()
    }

    /// The `n` heaviest flows by bytes (ties broken by key), deterministic.
    pub fn top_n(&self, n: usize) -> Vec<(FlowKey, FlowStats)> {
        let mut v: Vec<_> = self.map.iter().map(|(k, s)| (*k, *s)).collect();
        v.sort_unstable_by(|a, b| b.1.bytes.cmp(&a.1.bytes).then(a.0.cmp(&b.0)));
        v.truncate(n);
        v
    }

    /// All flows sorted by key.
    pub fn into_sorted(self) -> Vec<(FlowKey, FlowStats)> {
        let mut v: Vec<_> = self.map.into_iter().collect();
        v.sort_unstable_by_key(|a| a.0);
        v
    }
}
