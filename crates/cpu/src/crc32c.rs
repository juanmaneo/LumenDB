//! CRC32C (Castagnoli), the checksum of every log record, table block and
//! Raft message. [`extend`] runs the fastest implementation the processor
//! has, picked once at the first call; [`engines`] lists them all.
//!
//! # The fused algorithm
//!
//! One CRC instruction after the other runs at the instruction's latency, 8
//! bytes every 2 or 3 cycles, while the processor could start one every
//! cycle. `fused` keeps it busy (after Peter Cawley's "fusion" CRC32C,
//! <https://github.com/corsix/fast-crc32>). It cuts a block of the data into
//! `S` scalar streams, each run through the CRC instruction by its own chain,
//! followed by a vector region that `V` accumulators fold with carry-less
//! multiplication, on the vector units, at the same time:
//!
//! ```text
//! | stream 0 | stream 1 | ... | stream S-1 | vector region (V accumulators) |
//! ```
//!
//! At the end of the block, the accumulators are folded into one, and each
//! stream's register is moved to the end of the block by one carry-less
//! multiplication, `c·x^(8n) mod P`. The CRC is linear, so the XOR of all
//! of them is the CRC of the block. The constants are powers of x modulo P,
//! computed at compile time for each block size: as many blocks of 64 steps
//! as fit, then of 8 steps, then at most
//! one each of 4, 2 and 1 steps, then the rest one instruction at a time.
//!
//! The registers are bit-reflected: bit `i` of a 32-bit value is the
//! coefficient of `x^(31-i)`. For two such values zero-extended to 64 bits,
//! the carry-less product is `x^65·a·b` in the 128-bit reflected form, and its
//! low 64 bits read as a 64-bit message are `x·a·b`; the CRC instruction on
//! that word multiplies by `x^32` and reduces modulo P. Hence the shift
//! constant `x^(8n-33)` for `n` bytes, and the fold constants `x^(8d+31)` (low
//! lane) and `x^(8d-33)` (high lane) for an accumulator moved `d` bytes.

#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
use crate::{Clmul, Crc32cInstr};

/// The Castagnoli polynomial, bit-reflected, without its `x^32` term.
pub const POLY: u32 = 0x82f6_3b78;

/// Continue a finalized CRC32C over more data:
/// `extend(extend(0, a), b) == extend(0, a ++ b)`.
pub type Extend = fn(u32, &[u8]) -> u32;

/// One implementation of CRC32C.
#[derive(Clone, Copy, Debug)]
pub struct Engine {
    pub name: &'static str,
    pub extend: Extend,
}

/// Every implementation this processor can run, the fastest first. The last
/// is the portable one.
pub fn engines() -> Vec<Engine> {
    let mut all = Vec::new();
    #[cfg(all(target_arch = "x86_64", not(kani)))]
    crate::x86_64::crc32c_engines(&mut all);
    #[cfg(all(target_arch = "aarch64", not(kani)))]
    crate::aarch64::crc32c_engines(&mut all);
    all.push(Engine {
        name: "portable: slicing-by-8 tables",
        extend: crate::portable::crc32c,
    });
    all
}

/// CRC32C of `data`, continuing the finalized CRC `crc` (0 to start), by the
/// fastest implementation the processor has.
#[cfg(not(kani))]
pub fn extend(crc: u32, data: &[u8]) -> u32 {
    static BEST: std::sync::OnceLock<Extend> = std::sync::OnceLock::new();
    BEST.get_or_init(|| engines()[0].extend)(crc, data)
}

/// [`extend`] for kani proofs: the portable implementation, because kani
/// can model neither the feature detection (CPUID is inline assembly) nor
/// the instructions. The tests check that every implementation is the same
/// function.
#[cfg(kani)]
pub fn extend(crc: u32, data: &[u8]) -> u32 {
    crate::portable::crc32c(crc, data)
}

/// `x^(8n+31) mod P` at index `n`, for every `n` up to the largest fused
/// block of 64 steps (8192 bytes on x86-64). Moving a register `n` bytes
/// takes `x^(8n-33)`, the entry `n-8`; folding an accumulator `n` bytes
/// takes the entries `n` and `n-8`. A shape that outgrows the table fails to
/// compile: the indices are evaluated in `const` blocks.
#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
// Only `const` blocks index it, so it is never copied into the binary,
// which is what the lint guards against.
#[allow(clippy::large_const_arrays)]
const X_POW: [u32; 8193] = {
    let mut p = [0u32; 8193];
    // x^31, the lowest bit of a reflected register.
    p[0] = 1;
    let mut n = 1;
    while n < p.len() {
        let mut v = p[n - 1];
        let mut bit = 0;
        while bit < 8 {
            v = (v >> 1) ^ (POLY & (v & 1).wrapping_neg());
            bit += 1;
        }
        p[n] = v;
        n += 1;
    }
    p
};

/// CRC32C of `data` from the finalized `crc`, by the fused algorithm with
/// `V` vector accumulators and `S` scalar streams that take `X` words each
/// per step (`V`, `S` and `X` at least 1).
#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
#[inline(always)]
pub(crate) fn fused<I: Crc32cInstr, M: Clmul, const V: usize, const S: usize, const X: usize>(
    i: I,
    m: M,
    crc: u32,
    data: &[u8],
) -> u32 {
    let (after_64, rest_64) = blocks::<I, M, V, S, X, 64>(i, m, !crc, data);
    let (after_8, rest_8) = blocks::<I, M, V, S, X, 8>(i, m, after_64, rest_64);
    let (after_4, rest_4) = blocks::<I, M, V, S, X, 4>(i, m, after_8, rest_8);
    let (after_2, rest_2) = blocks::<I, M, V, S, X, 2>(i, m, after_4, rest_4);
    let (after_1, rest_1) = blocks::<I, M, V, S, X, 1>(i, m, after_2, rest_2);
    !single(i, after_1, rest_1)
}

/// The raw register `crc` over `data`, one instruction after the other.
#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
#[inline(always)]
pub(crate) fn single<I: Crc32cInstr>(i: I, mut crc: u32, data: &[u8]) -> u32 {
    let (words, rest) = data.as_chunks::<8>();
    for w in words {
        crc = i.crc_u64(crc, u64::from_le_bytes(*w));
    }
    for &b in rest {
        crc = i.crc_u8(crc, b);
    }
    crc
}

/// The raw register `crc` over as many blocks of `STEPS` steps as `data`
/// holds, and what is left of it.
#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
#[inline(always)]
fn blocks<I: Crc32cInstr, M: Clmul, const V: usize, const S: usize, const X: usize, const STEPS: usize>(
    i: I,
    m: M,
    mut crc: u32,
    mut data: &[u8],
) -> (u32, &[u8]) {
    let size = (S * 8 * X + V * 16) * STEPS;
    while let Some((head, rest)) = data.split_at_checked(size) {
        crc = block::<I, M, V, S, X, STEPS>(i, m, crc, head);
        data = rest;
    }
    (crc, data)
}

/// The raw register `crc` over one block of `STEPS` steps.
#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
#[inline(always)]
fn block<I: Crc32cInstr, M: Clmul, const V: usize, const S: usize, const X: usize, const STEPS: usize>(
    i: I,
    m: M,
    crc: u32,
    block: &[u8],
) -> u32 {
    let stream = 8 * X * STEPS;
    let (scalar, vector) = block.split_at(S * stream);
    let streams: [&[[[u8; 8]; X]]; S] =
        std::array::from_fn(|s| scalar[s * stream..][..stream].as_chunks().0.as_chunks().0);
    let rows: &[[[u8; 16]; V]] = vector.as_chunks().0.as_chunks().0;
    let (fold_lo, fold_hi) = const { (X_POW[16 * V] as u64, X_POW[16 * V - 8] as u64) };
    let k = m.pair(fold_lo, fold_hi);
    let mut acc: [M::V; V] = std::array::from_fn(|j| m.load(&rows[0][j]));
    let mut crcs = [0; S];
    crcs[0] = crc;
    for (step, row) in rows[1..].iter().enumerate() {
        for (a, chunk) in acc.iter_mut().zip(row) {
            *a = m.fold(*a, k, m.load(chunk));
        }
        scalar_step(i, &mut crcs, &streams, step);
    }
    scalar_step(i, &mut crcs, &streams, STEPS - 1);
    // The accumulators, 16 bytes apart, into one at the end of the block.
    let (merge_lo, merge_hi) = const { (X_POW[16] as u64, X_POW[8] as u64) };
    let k16 = m.pair(merge_lo, merge_hi);
    let mut x = acc[0];
    for &a in &acc[1..] {
        x = m.fold(x, k16, a);
    }
    // Each stream's register moved to the end of the block, as a 64-bit
    // product that the CRC instruction reduces with the last word.
    let ks: [u32; S] = const {
        let mut k = [0; S];
        let mut s = 0;
        while s < S {
            k[s] = X_POW[(S - 1 - s) * 8 * X * STEPS + 16 * V * STEPS - 8];
            s += 1;
        }
        k
    };
    let mut moved = 0;
    for (&c, shift) in crcs.iter().zip(ks) {
        moved ^= m.mul32(c, shift);
    }
    let (lo, hi) = m.lanes(x);
    i.crc_u64(i.crc_u64(0, lo), hi ^ moved)
}

/// One step of every scalar stream: `X` words each, interleaved.
#[cfg(all(not(kani), any(target_arch = "x86_64", target_arch = "aarch64")))]
#[inline(always)]
fn scalar_step<I: Crc32cInstr, const S: usize, const X: usize>(
    i: I,
    crcs: &mut [u32; S],
    streams: &[&[[[u8; 8]; X]]; S],
    step: usize,
) {
    for x in 0..X {
        for (c, stream) in crcs.iter_mut().zip(streams) {
            *c = i.crc_u64(*c, u64::from_le_bytes(stream[step][x]));
        }
    }
}
