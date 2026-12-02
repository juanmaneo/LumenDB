//! Per-table bloom filter (LevelDB `BloomFilterPolicy`): ~1% false positives
//! at 10 bits/key, so point lookups skip almost every table without I/O.
//!
//! Layout: `bitmap | k: u8`. Probes use double hashing `h + i*delta`.

/// 64-bit FNV-1a followed by a murmur3 finalizer for good bit dispersion.
pub fn hash(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h
}

/// Build a filter for the given key hashes.
pub fn build(hashes: &[u64], bits_per_key: usize) -> Vec<u8> {
    let k = ((bits_per_key as f64 * 0.69) as u8).clamp(1, 30);
    let bits = (hashes.len() * bits_per_key).max(64);
    let bytes = bits.div_ceil(8);
    let bit_count = (bytes * 8) as u64;
    let mut out = vec![0u8; bytes + 1];
    for &h in hashes {
        let delta = h.rotate_right(17) | 1;
        let mut x = h;
        for _ in 0..k {
            let bit = x % bit_count;
            out[(bit / 8) as usize] |= 1 << (bit % 8);
            x = x.wrapping_add(delta);
        }
    }
    out[bytes] = k;
    out
}

/// False means "definitely absent". Malformed filters answer true.
pub fn may_contain(filter: &[u8], h: u64) -> bool {
    let Some((&k, bitmap)) = filter.split_last() else {
        return true;
    };
    if bitmap.is_empty() || k == 0 || k > 30 {
        return true;
    }
    let bits = (bitmap.len() * 8) as u64;
    let delta = h.rotate_right(17) | 1;
    let mut x = h;
    for _ in 0..k {
        let bit = x % bits;
        if bitmap[(bit / 8) as usize] & (1 << (bit % 8)) == 0 {
            return false;
        }
        x = x.wrapping_add(delta);
    }
    true
}
