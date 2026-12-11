use proptest::prelude::*;
use varve_proto::crc32c::{crc32c, crc32c_append, crc32c_hardware, crc32c_software};

/// Test vectors from RFC 3720, appendix B.4, plus the common "check" value.
fn vectors() -> Vec<(Vec<u8>, u32)> {
    vec![
        (Vec::new(), 0x0000_0000),
        (b"123456789".to_vec(), 0xE306_9283),
        (vec![0x00; 32], 0x8A91_36AA),
        (vec![0xFF; 32], 0x62A8_AB43),
        ((0u8..32).collect(), 0x46DD_794E),
        ((0u8..32).rev().collect(), 0x113F_DB5C),
    ]
}

#[test]
fn matches_published_vectors() {
    for (input, expected) in vectors() {
        assert_eq!(crc32c(&input), expected, "input {input:02x?}");
        assert_eq!(
            crc32c_software(0, &input),
            expected,
            "software, input {input:02x?}"
        );
        if let Some(hw) = crc32c_hardware(0, &input) {
            assert_eq!(hw, expected, "hardware, input {input:02x?}");
        }
    }
}

#[test]
fn hardware_is_available_on_this_ci_host() {
    if cfg!(any(target_arch = "x86_64", target_arch = "aarch64")) {
        assert!(crc32c_hardware(0, b"x").is_some());
    }
}

proptest! {
    #[test]
    fn hardware_and_software_agree(data in proptest::collection::vec(any::<u8>(), 0..4096), seed in any::<u32>()) {
        if let Some(hw) = crc32c_hardware(seed, &data) {
            prop_assert_eq!(hw, crc32c_software(seed, &data));
        }
    }

    #[test]
    fn append_equals_one_shot(data in proptest::collection::vec(any::<u8>(), 0..2048), split in any::<prop::sample::Index>()) {
        let at = split.index(data.len() + 1);
        let (a, b) = data.split_at(at);
        prop_assert_eq!(crc32c_append(crc32c(a), b), crc32c(&data));
    }
}
