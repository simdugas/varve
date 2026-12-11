use proptest::prelude::*;
use varve_proto::batch::{
    Batch, BatchBuilder, HEADER_LEN, batches, stamp, stamped_header, write_padding,
};
use varve_proto::compression::Compression;
use varve_proto::crc32c::crc32c;
use varve_proto::error::DecodeError;

#[derive(Debug, Clone, PartialEq)]
struct Rec {
    ts: i64,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
}

fn build(recs: &[Rec], codec: Compression) -> Vec<u8> {
    let mut b = BatchBuilder::new();
    for r in recs {
        b.push(r.ts, r.key.as_deref(), r.value.as_deref());
    }
    b.finish(codec)
}

fn decode(batch: &Batch<'_>) -> Vec<(u64, Rec)> {
    batch
        .records()
        .expect("records decode")
        .iter()
        .map(|r| {
            (
                r.offset,
                Rec {
                    ts: r.timestamp,
                    key: r.key.map(<[u8]>::to_vec),
                    value: r.value.map(<[u8]>::to_vec),
                },
            )
        })
        .collect()
}

fn rec_strategy() -> impl Strategy<Value = Rec> {
    (
        -1_000_000_000i64..1_000_000_000,
        proptest::option::of(proptest::collection::vec(any::<u8>(), 0..32)),
        proptest::option::of(proptest::collection::vec(any::<u8>(), 0..256)),
    )
        .prop_map(|(ts, key, value)| Rec { ts, key, value })
}

#[test]
fn golden_layout_decodes() {
    let record = [0x05, 0x0A, 0x00, 0x02, b'k', 0x01];
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&7u64.to_le_bytes());
    bytes.extend_from_slice(&((HEADER_LEN - 12 + record.len()) as u32).to_le_bytes());
    bytes.push(1);
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(&0u16.to_le_bytes());
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&1000i64.to_le_bytes());
    bytes.extend_from_slice(&1005i64.to_le_bytes());
    bytes.extend_from_slice(&42i64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(bytes.len(), HEADER_LEN);
    bytes.extend_from_slice(&record);
    let crc = crc32c(&bytes[17..]);
    bytes[13..17].copy_from_slice(&crc.to_le_bytes());

    let batch = Batch::parse(&bytes).expect("valid batch");
    let h = batch.header();
    assert_eq!(h.base_offset, 7);
    assert_eq!(h.record_count, 1);
    assert_eq!(h.first_ts, 1000);
    assert_eq!(h.max_ts, 1005);
    assert_eq!(h.append_ts, 42);
    assert_eq!(h.crc32c, crc);
    assert_eq!(batch.len(), bytes.len());
    assert_eq!(batch.next_offset(), 8);
    assert!(!batch.is_padding() && !batch.is_control());
    assert_eq!(batch.compression(), Compression::None);
    assert_eq!(
        decode(&batch),
        vec![(
            7,
            Rec {
                ts: 1005,
                key: Some(b"k".to_vec()),
                value: None
            }
        )]
    );
}

#[test]
fn builder_produces_the_documented_layout() {
    let bytes = build(
        &[Rec {
            ts: 1005,
            key: Some(b"k".to_vec()),
            value: None,
        }],
        Compression::None,
    );
    assert_eq!(&bytes[0..8], &0u64.to_le_bytes(), "base_offset unset");
    assert_eq!(
        &bytes[8..12],
        &((bytes.len() - 12) as u32).to_le_bytes(),
        "batch_len"
    );
    assert_eq!(bytes[12], 1, "magic");
    assert_eq!(&bytes[13..17], &crc32c(&bytes[17..]).to_le_bytes(), "crc");
    assert_eq!(&bytes[19..23], &1u32.to_le_bytes(), "record_count");
    assert_eq!(&bytes[23..31], &1005i64.to_le_bytes(), "first_ts");
    assert_eq!(&bytes[31..39], &1005i64.to_le_bytes(), "max_ts");
    assert_eq!(
        &bytes[39..59],
        &[0u8; 20],
        "append_ts and reserved producer fields are zero"
    );
    assert_eq!(&bytes[59..], &[0x05, 0x00, 0x00, 0x02, b'k', 0x01]);
}

#[test]
fn empty_batch_round_trips() {
    let bytes = build(&[], Compression::None);
    assert_eq!(bytes.len(), HEADER_LEN);
    let batch = Batch::parse(&bytes).unwrap();
    assert_eq!(batch.header().record_count, 0);
    assert!(decode(&batch).is_empty());
}

#[test]
fn control_batches_are_flagged() {
    let mut b = BatchBuilder::new_control();
    b.push(1, Some(b"topic/consumer"), Some(&9u64.to_le_bytes()));
    let bytes = b.finish(Compression::None);
    let batch = Batch::parse(&bytes).unwrap();
    assert!(batch.is_control());
    assert_eq!(decode(&batch).len(), 1);
}

proptest! {
    #[test]
    fn uncompressed_round_trip(recs in proptest::collection::vec(rec_strategy(), 0..20)) {
        let bytes = build(&recs, Compression::None);
        let batch = Batch::parse(&bytes).unwrap();
        prop_assert_eq!(batch.len(), bytes.len());
        prop_assert_eq!(batch.header().record_count as usize, recs.len());
        if let Some(first) = recs.first() {
            prop_assert_eq!(batch.header().first_ts, first.ts);
            prop_assert_eq!(batch.header().max_ts, recs.iter().map(|r| r.ts).max().unwrap());
        }
        let expected: Vec<_> = recs.iter().cloned().enumerate().map(|(i, r)| (i as u64, r)).collect();
        prop_assert_eq!(decode(&batch), expected);
    }

    #[test]
    fn max_record_len_bounds_what_a_push_adds(recs in proptest::collection::vec(rec_strategy(), 1..20)) {
        let mut b = BatchBuilder::new();
        for r in &recs {
            let (key, value) = (r.key.as_deref(), r.value.as_deref());
            let before = b.uncompressed_len();
            b.push(r.ts, key, value);
            prop_assert!(b.uncompressed_len() - before <= BatchBuilder::max_record_len(key, value));
        }
    }
}

fn sample() -> Vec<u8> {
    build(
        &[
            Rec {
                ts: 10,
                key: None,
                value: Some(b"a".to_vec()),
            },
            Rec {
                ts: 12,
                key: Some(b"k".to_vec()),
                value: Some(b"bb".to_vec()),
            },
        ],
        Compression::None,
    )
}

#[test]
fn stamp_sets_server_fields_and_keeps_the_batch_valid() {
    let original = sample();
    let mut bytes = original.clone();
    stamp(&mut bytes, 1_000, 77).unwrap();

    let batch = Batch::parse(&bytes).expect("CRC recomputed");
    assert_eq!(batch.header().base_offset, 1_000);
    assert_eq!(batch.header().append_ts, 77);
    assert_eq!(batch.next_offset(), 1_002);
    let offsets: Vec<u64> = decode(&batch).into_iter().map(|(o, _)| o).collect();
    assert_eq!(offsets, [1_000, 1_001]);
    for i in (8..13).chain(17..39).chain(47..bytes.len()) {
        assert_eq!(bytes[i], original[i], "byte {i} changed");
    }
}

#[test]
fn stamp_rejects_a_buffer_that_is_not_exactly_one_batch() {
    let mut bytes = sample();
    bytes.push(0);
    assert!(stamp(&mut bytes, 1, 1).is_err());
    assert!(stamp(&mut bytes[..10], 1, 1).is_err());
}

#[test]
fn stamped_header_matches_stamp_without_touching_the_batch() {
    let original = sample();
    let mut stamped = original.clone();
    stamp(&mut stamped, 1_000, 77).unwrap();
    let header = stamped_header(&original, 1_000, 77).unwrap();
    assert_eq!(header[..], stamped[..HEADER_LEN]);

    let mut longer = original.clone();
    longer.push(0);
    assert!(stamped_header(&longer, 1, 1).is_err());
    assert!(stamped_header(&original[..10], 1, 1).is_err());
}

#[test]
fn zero_batch_len_is_end_of_log() {
    assert_eq!(
        Batch::parse(&[0u8; 4096]).unwrap_err(),
        DecodeError::EndOfLog
    );
}

#[test]
fn rejects_bad_magic_reserved_bits_and_unknown_codecs() {
    let fix_crc = |b: &mut Vec<u8>| {
        let crc = crc32c(&b[17..]);
        b[13..17].copy_from_slice(&crc.to_le_bytes());
    };
    let mut b = sample();
    b[12] = 2;
    assert_eq!(Batch::parse(&b).unwrap_err(), DecodeError::UnknownMagic(2));

    let mut b = sample();
    b[17..19].copy_from_slice(&(1u16 << 5).to_le_bytes());
    fix_crc(&mut b);
    assert_eq!(
        Batch::parse(&b).unwrap_err(),
        DecodeError::ReservedAttributes(1 << 5)
    );

    let mut b = sample();
    b[17..19].copy_from_slice(&2u16.to_le_bytes());
    fix_crc(&mut b);
    assert_eq!(Batch::parse(&b).unwrap_err(), DecodeError::UnknownCodec(2));
}

#[test]
fn parse_trusted_skips_the_crc_and_checks_everything_else() {
    let good = sample();
    let mut b = good.clone();
    b[13] ^= 1;
    assert!(matches!(
        Batch::parse(&b).unwrap_err(),
        DecodeError::CrcMismatch { .. }
    ));
    let trusted = Batch::parse_trusted(&b).expect("only the CRC is wrong");
    assert_eq!(decode(&trusted), decode(&Batch::parse(&good).unwrap()));
    assert_eq!(trusted.len(), good.len());

    let mut b = good.clone();
    b[12] = 2;
    assert_eq!(
        Batch::parse_trusted(&b).unwrap_err(),
        DecodeError::UnknownMagic(2)
    );
    let mut b = good.clone();
    b[17..19].copy_from_slice(&2u16.to_le_bytes());
    assert_eq!(
        Batch::parse_trusted(&b).unwrap_err(),
        DecodeError::UnknownCodec(2)
    );
    assert_eq!(
        Batch::parse_trusted(&good[..good.len() - 1]).unwrap_err(),
        DecodeError::Truncated
    );
}

#[test]
fn record_count_must_match_the_records() {
    let mut b = sample();
    b[19..23].copy_from_slice(&3u32.to_le_bytes());
    let crc = crc32c(&b[17..]);
    b[13..17].copy_from_slice(&crc.to_le_bytes());
    let batch = Batch::parse(&b).expect("header is consistent");
    assert_eq!(
        batch.records().unwrap_err(),
        DecodeError::RecordCountMismatch
    );
}

#[test]
fn padding_frames_fill_the_gap_exactly() {
    for len in [HEADER_LEN, HEADER_LEN + 1, 512, 4096 - 123] {
        let mut buf = vec![0xAA; len];
        write_padding(&mut buf);
        let batch = Batch::parse(&buf).expect("padding frame is a valid batch");
        assert!(batch.is_padding());
        assert_eq!(batch.len(), len);
        assert_eq!(batch.header().record_count, 0);
        assert!(decode(&batch).is_empty());
    }
}

#[test]
fn sub_header_gaps_are_zero_filled() {
    for len in [0, 1, HEADER_LEN - 1] {
        let mut buf = vec![0xAA; len];
        write_padding(&mut buf);
        assert!(buf.iter().all(|&b| b == 0));
    }
}

#[test]
fn padding_with_records_is_rejected() {
    let mut buf = vec![0; 128];
    write_padding(&mut buf);
    buf[19..23].copy_from_slice(&1u32.to_le_bytes());
    let crc = crc32c(&buf[17..]);
    buf[13..17].copy_from_slice(&crc.to_le_bytes());
    assert_eq!(Batch::parse(&buf).unwrap_err(), DecodeError::InvalidPadding);
}

#[test]
fn batches_iterates_consecutive_batches() {
    let mut a = sample();
    stamp(&mut a, 0, 1).unwrap();
    let mut b = sample();
    stamp(&mut b, 2, 1).unwrap();
    let mut buf = a.clone();
    buf.extend_from_slice(&b);
    let got: Vec<u64> = batches(&buf)
        .map(|r| r.unwrap().header().base_offset)
        .collect();
    assert_eq!(got, [0, 2]);

    buf.truncate(buf.len() - 1);
    let got: Vec<_> = batches(&buf).collect();
    assert_eq!(got.len(), 2);
    assert_eq!(got[1].as_ref().unwrap_err(), &DecodeError::Truncated);
}

proptest! {
    #[test]
    fn any_single_bit_flip_is_detected(bit in 0usize..(8 * 70)) {
        let mut bytes = sample();
        let bit = bit % (8 * bytes.len());
        let byte = bit / 8;
        prop_assume!(byte >= 8);
        bytes[byte] ^= 1 << (bit % 8);
        prop_assert!(Batch::parse(&bytes).is_err());
    }
}

#[test]
fn lz4_compresses_when_it_helps() {
    let recs: Vec<Rec> = (0..50)
        .map(|i| Rec {
            ts: i,
            key: Some(b"sensor-1".to_vec()),
            value: Some(vec![b'x'; 200]),
        })
        .collect();
    let plain = build(&recs, Compression::None);
    let packed = build(&recs, Compression::Lz4);
    assert!(packed.len() < plain.len());
    let batch = Batch::parse(&packed).unwrap();
    assert_eq!(batch.compression(), Compression::Lz4);
    assert_eq!(batch.header().record_count, 50);
    let expected: Vec<_> = recs
        .into_iter()
        .enumerate()
        .map(|(i, r)| (i as u64, r))
        .collect();
    assert_eq!(decode(&batch), expected);
}

#[test]
fn lz4_falls_back_to_none_when_it_does_not_help() {
    let recs = [Rec {
        ts: 0,
        key: None,
        value: Some(vec![0x5A]),
    }];
    let batch_bytes = build(&recs, Compression::Lz4);
    let batch = Batch::parse(&batch_bytes).unwrap();
    assert_eq!(batch.compression(), Compression::None);
    assert_eq!(batch_bytes, build(&recs, Compression::None));
}

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed << 32;
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    out.truncate(len);
    out
}

fn partly_plain(plain: usize) -> Vec<Rec> {
    (0..200)
        .map(|i| {
            let mut value = vec![b'a'; plain];
            value.extend_from_slice(&noise(100 - plain, i + 1));
            Rec {
                ts: i as i64,
                key: None,
                value: Some(value),
            }
        })
        .collect()
}

#[test]
fn lz4_is_kept_only_when_it_saves_at_least_an_eighth() {
    let mut kept = Vec::new();
    for plain in [0usize, 4, 8, 12, 16, 24, 32, 64] {
        let recs = partly_plain(plain);
        let none = build(&recs, Compression::None);
        let section = &none[HEADER_LEN..];
        let packed = lz4_flex::block::compress_prepend_size(section).len();
        let worth = packed * 8 <= section.len() * 7;
        let bytes = build(&recs, Compression::Lz4);
        let batch = Batch::parse(&bytes).unwrap();
        let want = if worth {
            Compression::Lz4
        } else {
            Compression::None
        };
        assert_eq!(batch.compression(), want, "{plain} plain bytes per value");
        if !worth {
            assert_eq!(bytes, none);
        }
        assert_eq!(decode(&batch).len(), 200);
        kept.push((plain, worth, packed < section.len()));
    }
    assert!(kept.iter().any(|k| k.1), "{kept:?}");
    assert!(kept.iter().any(|k| !k.1 && k.2), "{kept:?}");
}

#[test]
fn lz4_with_a_huge_declared_size_is_rejected_without_allocating_it() {
    let mut b = build(&[], Compression::None);
    b.extend_from_slice(&u32::MAX.to_le_bytes());
    b.extend_from_slice(&[0x10, b'a']);
    let batch_len = (b.len() - 12) as u32;
    b[8..12].copy_from_slice(&batch_len.to_le_bytes());
    b[17..19].copy_from_slice(&1u16.to_le_bytes());
    b[19..23].copy_from_slice(&1u32.to_le_bytes());
    let crc = crc32c(&b[17..]);
    b[13..17].copy_from_slice(&crc.to_le_bytes());
    let batch = Batch::parse(&b).unwrap();
    assert_eq!(batch.records().unwrap_err(), DecodeError::Decompression);
}

proptest! {
    #[test]
    fn lz4_round_trip(recs in proptest::collection::vec(rec_strategy(), 0..20), repeat in 1usize..8) {
        let recs: Vec<Rec> = recs.iter().cycle().take(recs.len() * repeat).cloned().collect();
        let bytes = build(&recs, Compression::Lz4);
        let batch = Batch::parse(&bytes).unwrap();
        let expected: Vec<_> = recs.into_iter().enumerate().map(|(i, r)| (i as u64, r)).collect();
        prop_assert_eq!(decode(&batch), expected);
    }

    #[test]
    fn parsing_arbitrary_bytes_never_panics(buf in proptest::collection::vec(any::<u8>(), 0..512)) {
        for b in batches(&buf).flatten() {
            let _ = b.records().map(|r| r.iter().count());
        }
        if let Ok(b) = Batch::parse_trusted(&buf) {
            let _ = b.records().map(|r| r.iter().count());
        }
    }

    #[test]
    fn decoding_arbitrary_records_never_panics(
        body in proptest::collection::vec(any::<u8>(), 0..512),
        lz4 in any::<bool>(),
        count in 0u32..8,
    ) {
        let mut b = build(&[], Compression::None);
        b.extend_from_slice(&body);
        let batch_len = (b.len() - 12) as u32;
        b[8..12].copy_from_slice(&batch_len.to_le_bytes());
        b[17..19].copy_from_slice(&u16::from(lz4).to_le_bytes());
        b[19..23].copy_from_slice(&count.to_le_bytes());
        let crc = crc32c(&b[17..]);
        b[13..17].copy_from_slice(&crc.to_le_bytes());
        let batch = Batch::parse(&b).unwrap();
        if let Ok(records) = batch.records() {
            prop_assert_eq!(records.iter().count() as u32, count);
        }
    }
}

fn single_pass(batch: &Batch<'_>) -> (Vec<(u64, Rec)>, Result<(), DecodeError>) {
    let mut seen = Vec::new();
    let r = batch.for_each_record(|r| {
        seen.push((
            r.offset,
            Rec {
                ts: r.timestamp,
                key: r.key.map(<[u8]>::to_vec),
                value: r.value.map(<[u8]>::to_vec),
            },
        ));
    });
    (seen, r)
}

fn wrap(section: &[u8], lz4: bool, count: u32) -> Vec<u8> {
    let mut b = build(&[], Compression::None);
    b.extend_from_slice(section);
    let batch_len = (b.len() - 12) as u32;
    b[8..12].copy_from_slice(&batch_len.to_le_bytes());
    b[17..19].copy_from_slice(&u16::from(lz4).to_le_bytes());
    b[19..23].copy_from_slice(&count.to_le_bytes());
    let crc = crc32c(&b[17..]);
    b[13..17].copy_from_slice(&crc.to_le_bytes());
    b
}

proptest! {
    #[test]
    fn for_each_record_round_trips(
        recs in proptest::collection::vec(rec_strategy(), 0..20),
        repeat in 1usize..4,
        lz4 in any::<bool>(),
    ) {
        let recs: Vec<Rec> = recs.iter().cycle().take(recs.len() * repeat).cloned().collect();
        let codec = if lz4 { Compression::Lz4 } else { Compression::None };
        let bytes = build(&recs, codec);
        let batch = Batch::parse(&bytes).unwrap();
        let expected: Vec<_> = recs.into_iter().enumerate().map(|(i, r)| (i as u64, r)).collect();
        prop_assert_eq!(single_pass(&batch), (expected, Ok(())));
    }

    #[test]
    fn for_each_record_rejects_what_records_rejects(
        recs in proptest::collection::vec(rec_strategy(), 0..6),
        tail in proptest::collection::vec(any::<u8>(), 0..64),
        count_skew in -2i64..3,
        lz4 in any::<bool>(),
    ) {
        let good = build(&recs, Compression::None);
        let mut section = good[HEADER_LEN..].to_vec();
        section.extend_from_slice(&tail);
        let count = (recs.len() as i64 + count_skew).max(0) as u32;
        let section = if lz4 {
            lz4_flex::block::compress_prepend_size(&section)
        } else {
            section
        };
        let bytes = wrap(&section, lz4, count);
        let batch = Batch::parse(&bytes).unwrap();
        let (seen, r) = single_pass(&batch);
        match batch.records() {
            Ok(all) => {
                prop_assert_eq!(r, Ok(()));
                let all: Vec<u64> = all.iter().map(|r| r.offset).collect();
                let seen: Vec<u64> = seen.iter().map(|(o, _)| *o).collect();
                prop_assert_eq!(seen, all);
            }
            Err(e) => {
                prop_assert_eq!(r, Err(e));
                for (i, (o, _)) in seen.iter().enumerate() {
                    prop_assert_eq!(*o, i as u64);
                }
            }
        }
    }

    #[test]
    fn for_each_record_on_arbitrary_bytes_never_panics(
        body in proptest::collection::vec(any::<u8>(), 0..512),
        lz4 in any::<bool>(),
        count in 0u32..8,
    ) {
        let bytes = wrap(&body, lz4, count);
        let batch = Batch::parse(&bytes).unwrap();
        let (_, r) = single_pass(&batch);
        prop_assert_eq!(r.is_ok(), batch.records().is_ok());
    }
}

#[test]
fn large_records_and_batches_round_trip() {
    let big = vec![0x42u8; 1 << 20];
    let recs = vec![
        Rec {
            ts: i64::MAX,
            key: Some(vec![]),
            value: Some(big.clone()),
        },
        Rec {
            ts: i64::MIN,
            key: None,
            value: Some(vec![]),
        },
    ];
    for codec in [Compression::None, Compression::Lz4] {
        let bytes = build(&recs, codec);
        let batch = Batch::parse(&bytes).unwrap();
        assert_eq!(batch.header().max_ts, i64::MAX);
        let expected: Vec<_> = recs
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, r)| (i as u64, r))
            .collect();
        assert_eq!(decode(&batch), expected);
    }
}
