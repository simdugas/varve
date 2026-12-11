#![no_main]

use libfuzzer_sys::fuzz_target;
use varve_proto::batch::{Batch, BatchHeader, HEADER_LEN, LEN_PREFIX, MAGIC, batches, stamp};

const FIX_LEN: u8 = 1;
const FIX_MAGIC: u8 = 2;
const FIX_CRC: u8 = 4;

const BATCH_LEN_AT: usize = 8;
const MAGIC_AT: usize = 12;

fuzz_target!(|data: &[u8]| {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let mut buf = rest.to_vec();
    if buf.len() >= HEADER_LEN {
        if mode & FIX_LEN != 0 {
            let len = (buf.len() - LEN_PREFIX) as u32;
            buf[BATCH_LEN_AT..BATCH_LEN_AT + 4].copy_from_slice(&len.to_le_bytes());
        }
        if mode & FIX_MAGIC != 0 {
            buf[MAGIC_AT] = MAGIC;
        }
        if mode & FIX_CRC != 0 {
            let h = BatchHeader::read(&buf).expect("buffer holds a header");
            if let Some(batch) = buf.get_mut(..h.total_len()) {
                let _ = stamp(batch, h.base_offset, h.append_ts);
            }
        }
    }
    check(&buf);
});

fn check(buf: &[u8]) {
    let _ = BatchHeader::read(buf);
    for batch in batches(buf) {
        let Ok(batch) = batch else { break };
        let header = *batch.header();
        assert_eq!(batch.len(), header.total_len());
        assert!(batch.len() >= HEADER_LEN);
        let records = batch.records();
        if let Ok(records) = &records {
            let mut n = 0u64;
            for r in records.iter() {
                assert_eq!(r.offset, header.base_offset.wrapping_add(n));
                n += 1;
            }
            assert_eq!(n, u64::from(header.record_count));
        }
        let mut n = 0u64;
        let single = batch.for_each_record(|r| {
            assert_eq!(r.offset, header.base_offset.wrapping_add(n));
            n += 1;
        });
        assert_eq!(single, records.as_ref().map(|_| ()).map_err(|e| *e));
        let mut copy = batch.as_bytes().to_vec();
        stamp(&mut copy, 7, 9).expect("a parsed batch can be stamped");
        let stamped = Batch::parse(&copy).expect("a stamped batch parses");
        assert_eq!(stamped.header().base_offset, 7);
        assert_eq!(stamped.header().append_ts, 9);
    }
}
