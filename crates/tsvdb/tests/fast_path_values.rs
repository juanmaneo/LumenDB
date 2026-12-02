//! Every column type reads a value the way the line protocol parser does. The
//! fast way must store exactly what the parser and `write_points` store, and
//! refuse exactly what they refuse.

#[path = "support/paired.rs"]
mod paired;
#[path = "support/scratch.rs"]
mod scratch;

use paired::Pair;

const FIXED: &[&str] = &[
    "1",
    "-1",
    "0",
    "-0",
    "+1",
    "1.5",
    "-1.5",
    "1e3",
    "1E3",
    "1.5e-3",
    "t",
    "T",
    "true",
    "True",
    "TRUE",
    "f",
    "F",
    "false",
    "False",
    "FALSE",
    "tRuE",
    "yes",
    "1i",
    "-1i",
    "+1i",
    "0i",
    "-0i",
    "1u",
    "0u",
    "-1u",
    "+1u",
    "9223372036854775807i",
    "9223372036854775808i",
    "-9223372036854775808i",
    "-9223372036854775809i",
    "18446744073709551615u",
    "18446744073709551616u",
    "999999999999999999i",
    "9999999999999999999i",
    "1ii",
    "i",
    "u",
    "-i",
    "1.5i",
    "1.i",
    ".5i",
    "1e3i",
    "1.",
    ".5",
    "-.5",
    ".",
    "-",
    "",
    "nan",
    "inf",
    "-inf",
    "1e999",
    "-1e999",
    "1e-999",
    "0x1",
    "0x10",
    "1_0",
    "1,5",
    "1 ",
    " 1",
    "1.2.3",
    "abc",
    "NaN",
    "１",
    "１i",
    "1１u",
    "1é",
    "é",
    "000000000000000000001i",
    "00000000000000000001.5",
    "123456789012345.5",
    "0.1234567890123456",
    "0.000000000000001",
    "0.0000000000000001",
    "99999999999999.9",
    "1234567890123456",
    "123456789012345",
];

/// A xorshift generator with a fixed seed, so every run tries the same texts.
struct Xorshift(u64);

impl Xorshift {
    fn word(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn digits(&mut self, count: u64) -> String {
        (0..count)
            .map(|_| char::from(b'0' + (self.word() % 10) as u8))
            .collect()
    }

    fn sign(&mut self) -> &'static str {
        ["", "-", "+"][(self.word() % 3) as usize]
    }
}

fn texts() -> Vec<String> {
    let mut texts: Vec<String> = FIXED.iter().map(|text| (*text).to_string()).collect();
    let mut rng = Xorshift(0x2545_f491_4f6c_dd1d);
    for _ in 0..1500 {
        let len = 1 + rng.word() % 19;
        let digits = rng.digits(len);
        let sign = rng.sign();
        let dot = (rng.word() % (len + 1)) as usize;
        texts.push(format!("{sign}{digits}"));
        texts.push(format!("{sign}{digits}i"));
        texts.push(format!("{sign}{digits}u"));
        texts.push(format!("{sign}{}.{}", &digits[..dot], &digits[dot..]));
    }
    texts
}

#[test]
fn every_column_type_stores_what_the_parser_stores() {
    let texts = texts();
    for (kind, sample) in [("float", "1.5"), ("int", "1i"), ("uint", "1u"), ("bool", "t")] {
        let pair = Pair::open(&format!("values-{kind}"));
        pair.write(&format!("m v={sample} 0"));
        for (i, text) in texts.iter().enumerate() {
            pair.write(&format!("m v={text} {}", i + 1));
        }
        pair.assert_same(kind);
        assert!(pair.fast.stats().fast_writes > 0, "{kind}: the fast path took no line");
    }
}
