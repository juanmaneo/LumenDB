use lumen_pcapfast::synth;
use lumen_pcapfast::*;

#[test]
fn reexports_are_usable() {
    let mut v = Vec::new();
    let o = synth::SynthOptions {
        packets: 10,
        ..Default::default()
    };
    synth::generate(&o, &mut v).unwrap();
    let s = parse_bytes(&v, &ParseOptions::default()).unwrap();
    assert_eq!(s.packets, 10);
    let r: Result<FlowTable> = Ok(s.flows);
    assert!(r.is_ok());
}
