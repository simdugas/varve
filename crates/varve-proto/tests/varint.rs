use proptest::prelude::*;
use varve_proto::error::DecodeError;
use varve_proto::varint::{encoded_len_u64, read_i64, read_u64, write_i64, write_u64};

fn enc_u64(v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    write_u64(&mut out, v);
    out
}

fn enc_i64(v: i64) -> Vec<u8> {
    let mut out = Vec::new();
    write_i64(&mut out, v);
    out
}

#[test]
fn known_encodings() {
    assert_eq!(enc_u64(0), [0x00]);
    assert_eq!(enc_u64(1), [0x01]);
    assert_eq!(enc_u64(127), [0x7F]);
    assert_eq!(enc_u64(128), [0x80, 0x01]);
    assert_eq!(enc_u64(300), [0xAC, 0x02]);
    assert_eq!(enc_u64(u64::MAX).len(), 10);
    assert_eq!(enc_i64(0), [0x00]);
    assert_eq!(enc_i64(-1), [0x01]);
    assert_eq!(enc_i64(1), [0x02]);
    assert_eq!(enc_i64(-2), [0x03]);
    assert_eq!(enc_i64(i64::MIN), enc_u64(u64::MAX));
}

#[test]
fn rejects_truncated_input() {
    assert_eq!(read_u64(&[]), Err(DecodeError::Truncated));
    assert_eq!(read_u64(&[0x80, 0x80]), Err(DecodeError::Truncated));
}

#[test]
fn rejects_overflow() {
    let mut too_big = vec![0xFF; 9];
    too_big.push(0x02);
    assert_eq!(read_u64(&too_big), Err(DecodeError::VarintOverflow));
    let mut too_long = vec![0x80; 10];
    too_long.push(0x00);
    assert_eq!(read_u64(&too_long), Err(DecodeError::VarintOverflow));
}

proptest! {
    #[test]
    fn u64_round_trip(v in any::<u64>(), tail in proptest::collection::vec(any::<u8>(), 0..4)) {
        let mut buf = enc_u64(v);
        let n = buf.len();
        prop_assert_eq!(n, encoded_len_u64(v));
        buf.extend_from_slice(&tail);
        prop_assert_eq!(read_u64(&buf), Ok((v, n)));
    }

    #[test]
    fn i64_round_trip(v in any::<i64>()) {
        let buf = enc_i64(v);
        prop_assert_eq!(read_i64(&buf), Ok((v, buf.len())));
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(buf in proptest::collection::vec(any::<u8>(), 0..16)) {
        let _ = read_u64(&buf);
        let _ = read_i64(&buf);
    }
}
