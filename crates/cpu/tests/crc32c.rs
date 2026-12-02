use lumen_cpu::crc32c::{self, Engine};

fn bitwise(crc: u32, data: &[u8]) -> u32 {
    let mut state = !crc;
    for &byte in data {
        state ^= u32::from(byte);
        for _ in 0..8 {
            state = (state >> 1) ^ (0x82f6_3b78 & (state & 1).wrapping_neg());
        }
    }
    !state
}

fn bytes(length: usize) -> Vec<u8> {
    let count = u32::try_from(length).expect("the test fixture length should fit in u32");
    (0..count)
        .map(|index| {
            u8::try_from((index.wrapping_mul(2_654_435_761) >> 13) & u32::from(u8::MAX))
                .expect("the masked fixture byte should fit in u8")
        })
        .collect()
}

fn lengths() -> impl Iterator<Item = usize> {
    (0..=2100).chain([4095, 4096, 4097, 7167, 7168, 7169, 9000, 15_461, 70_000])
}

fn verify_engine(engine: Engine) {
    let data = bytes(70_009);
    for offset in [0, 1, 7] {
        for length in lengths() {
            let part = &data[offset..offset + length];
            for initial in [0, 0xdead_beef] {
                assert_eq!(
                    (engine.extend)(initial, part),
                    bitwise(initial, part),
                    "{}: offset {offset}, length {length}, init {initial:#x}",
                    engine.name
                );
            }
        }
    }
    assert_eq!((engine.extend)(0, b"123456789"), 0xe306_9283, "{}", engine.name);
    assert_eq!((engine.extend)(0, b""), 0, "{}", engine.name);
    assert_eq!((engine.extend)(0, &[0u8; 32]), 0x8a91_36aa, "{}", engine.name);
    assert_eq!((engine.extend)(0, &[0xffu8; 32]), 0x62a8_ab43, "{}", engine.name);
    let ascending: Vec<u8> = (0..32).collect();
    assert_eq!((engine.extend)(0, &ascending), 0x46dd_794e, "{}", engine.name);
}

#[test]
fn every_available_crc32c_engine_matches_reference_vectors() {
    let engines = crc32c::engines();
    assert_eq!(
        engines.last().map(|engine| engine.name),
        Some("portable: slicing-by-8 tables"),
        "the portable fallback should be present and last"
    );
    for engine in engines {
        verify_engine(engine);
    }
    assert_eq!(crc32c::extend(0, b"123456789"), 0xe306_9283);
}

#[test]
fn crc32c_extension_is_composable() {
    let first = b"first part of the record";
    let second = b" and its second part";
    assert_eq!(
        crc32c::extend(crc32c::extend(0, first), second),
        crc32c::extend(0, &[first.as_slice(), second.as_slice()].concat()),
        "extending over two parts should match checksumming the combined data"
    );
}
