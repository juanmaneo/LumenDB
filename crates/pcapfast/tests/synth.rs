use lumen_pcapfast::packet::flow_key;
use lumen_pcapfast::synth::*;
use lumen_pcapfast::Format;
use std::io::{self, Write};

#[test]
fn frames_decode_to_their_flow() {
    let mut protos = std::collections::BTreeSet::new();
    for flow in 0..32u32 {
        let k = flow_key(1, &frame(flow, 10, false)).unwrap();
        protos.insert((k.proto, k.src.is_ipv6()));
        assert_eq!(k, flow_key(1, &frame(flow, 900, false)).unwrap());
    }
    assert_eq!(protos.len(), 5); // tcp4, udp4, icmp4, tcp6, udp6
    assert_eq!(flow_key(1, &frame(3, 10, true)), None);
}

#[test]
fn generate_is_deterministic_and_counts_bytes() {
    for format in [Format::Pcap, Format::PcapNg] {
        for (nanos, big_endian) in [(false, false), (true, true)] {
            let o = SynthOptions {
                packets: 200,
                format,
                nanos,
                big_endian,
                ..SynthOptions::default()
            };
            let mut a = Vec::new();
            let n = generate(&o, &mut a).unwrap();
            assert_eq!(n, a.len() as u64);
            let mut b = Vec::new();
            generate(&o, &mut b).unwrap();
            assert_eq!(a, b);
        }
    }
    let zero = SynthOptions {
        packets: 3,
        flows: 0,
        ..SynthOptions::default()
    };
    assert!(generate(&zero, &mut Vec::new()).unwrap() > 24);
}

struct Fail(usize);
impl Write for Fail {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        if self.0 == 0 {
            return Err(io::Error::other("full"));
        }
        self.0 -= 1;
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        match self.0 {
            0 => Err(io::Error::other("flush")),
            _ => Ok(()),
        }
    }
}

#[test]
fn write_errors_propagate_from_every_step() {
    for format in [Format::Pcap, Format::PcapNg] {
        let o = SynthOptions {
            packets: 2,
            format,
            ..SynthOptions::default()
        };
        let total = {
            let mut v = Vec::new();
            generate(&o, &mut v).unwrap();
            let mut probe = Fail(usize::MAX);
            generate(&o, &mut probe).unwrap();
            usize::MAX - probe.0
        };
        for k in 0..=total {
            assert!(generate(&o, &mut Fail(k)).is_err());
        }
    }
    let mut f = Fail(0);
    assert!(write_ng_idb(&mut f, false, 1, 0, Some(9)).is_err());
    assert!(write_ng_spb(&mut f, false, 1, b"x").is_err());
}
