#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // Integration tests assert with unwrap/expect.

use lumen_flashkv::crc::{crc32c, crc32c_extend, mask, masked_crc, unmask};

#[test]
fn unmask_inverts_mask() {
    for v in [0u32, 1, 0xffff_ffff, 0xdead_beef] {
        assert_eq!(unmask(mask(v)), v, "unmask(mask({v:#x})) should restore the checksum");
    }
}

#[test]
fn mask_changes_the_checksum() {
    for v in [0u32, 1, 0xffff_ffff, 0xdead_beef] {
        assert_ne!(mask(v), 0, "a masked checksum of {v:#x} should not be zero");
    }
}

#[test]
fn crc32c_matches_published_vectors() {
    let increasing: Vec<u8> = (0u8..32).collect();

    assert_eq!(crc32c(b""), 0, "the CRC32C of empty input should be zero");
    assert_eq!(
        crc32c(b"123456789"),
        0xe306_9283,
        "the check string should give the standard CRC32C"
    );
    assert_eq!(
        crc32c(&[0u8; 32]),
        0x8a91_36aa,
        "32 zero bytes should match the published vector"
    );
    assert_eq!(
        crc32c(&[0xffu8; 32]),
        0x62a8_ab43,
        "32 0xff bytes should match the published vector"
    );
    assert_eq!(
        crc32c(&increasing),
        0x46dd_794e,
        "bytes 0..32 should match the published vector"
    );
}

#[test]
fn extend_matches_single_pass() {
    let data = b"the quick brown fox jumps over the lazy dog";
    for split in 0..data.len() {
        assert_eq!(
            crc32c(data),
            crc32c_extend(crc32c(&data[..split]), &data[split..]),
            "extending at byte {split} should match a single pass"
        );
    }
}

#[test]
fn masked_crc_depends_only_on_concatenated_bytes() {
    let masked = masked_crc(b"ab", b"cd");

    assert_eq!(
        masked,
        masked_crc(b"a", b"bcd"),
        "the split point should not change the checksum"
    );
    assert_eq!(
        masked,
        masked_crc(b"abcd", b""),
        "an empty payload should not change the checksum"
    );
    assert_ne!(masked, 0, "a masked checksum should not be zero");
}
