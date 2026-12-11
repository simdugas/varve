use varve_proto::batch::{Batch, BatchHeader, HEADER_LEN, MAGIC, MIN_BATCH_LEN, write_padding};

use super::StorageError;
use super::backend::BackendFile;
use super::buf::AlignedBuf;
use super::index::Index;
use super::segment::{Reader, align_down, align_up, scan};

const ZERO_CHUNK: u64 = 1 << 20;

pub(crate) struct Recovered {
    pub(crate) flushed: u64,
    pub(crate) next_offset: u64,
    pub(crate) index: Index,
    pub(crate) last_append_ts: i64,
    pub(crate) truncated: u64,
}

pub(crate) struct Params<'a> {
    pub(crate) name: &'a str,
    pub(crate) base: u64,
    pub(crate) block: u64,
    pub(crate) capacity: u64,
    pub(crate) index_interval: u32,
    pub(crate) force_truncate: bool,
}

pub(crate) async fn recover<F: BackendFile>(
    file: &F,
    p: Params<'_>,
) -> Result<Recovered, StorageError> {
    let block = p.block;
    let cap = p.capacity;
    let mut r = Reader::direct(file, block, cap);
    let scan = scan(&mut r, p.base, p.index_interval).await?;
    let (stop, expected) = (scan.stop, scan.next_offset);

    let zero_block = if scan.clean_end {
        None
    } else {
        first_zero_block_of(&mut r, stop, expected, block, cap).await?
    };
    let mut later: Option<(u64, u64)> = None;
    let mut nonzero = Vec::new();
    let mut q = align_up(stop, block);
    while q < cap {
        let is_nonzero = r.get(q, block as usize).await?.iter().any(|&b| b != 0);
        if is_nonzero {
            nonzero.push(q);
            if later.is_none() && q > stop {
                later = valid_batch_at(&mut r, q, expected, cap)
                    .await?
                    .map(|base| (q, base));
            }
        }
        q += block;
    }
    let torn =
        scan.clean_end || lost_block_precedes_valid_batch(zero_block, later.map(|(at, _)| at));
    if let Some((_, resumes_at)) = later
        && !torn
        && !p.force_truncate
    {
        return Err(StorageError::MidLogCorruption {
            segment: p.name.to_owned(),
            position: stop,
            offset: expected,
            resumes_at,
        });
    }

    let mut wrote = false;
    let mut cut_end = stop;
    if stop % block != 0 {
        let start = align_down(stop, block);
        let old = r.get(start, block as usize).await?;
        let mut blk = AlignedBuf::from_slice(old, block as usize);
        write_padding(&mut blk.as_mut_slice()[(stop - start) as usize..]);
        if blk.as_slice() != old {
            let (res, _) = file.write_all_at(blk, start).await;
            res?;
            wrote = true;
            cut_end = start + block;
        }
    }
    if let Some(&last) = nonzero.last() {
        cut_end = last + block;
    }
    for run in runs(&nonzero, block) {
        let mut at = run.start;
        while at < run.end {
            let n = (run.end - at).min(ZERO_CHUNK);
            let zeros = AlignedBuf::zeroed(n as usize, block as usize);
            let (res, _) = file.write_all_at(zeros, at).await;
            res?;
            at += n;
            wrote = true;
        }
    }
    if wrote {
        file.sync_data().await?;
    }

    Ok(Recovered {
        flushed: align_up(stop, block),
        next_offset: expected,
        index: scan.index,
        last_append_ts: scan.last_append_ts,
        truncated: cut_end - stop,
    })
}

fn lost_block_precedes_valid_batch(lost_block: Option<u64>, valid_batch: Option<u64>) -> bool {
    lost_block.is_some_and(|lost| valid_batch.is_none_or(|valid| lost < valid))
}

async fn first_zero_block_of<F: BackendFile>(
    r: &mut Reader<'_, F>,
    stop: u64,
    expected: u64,
    block: u64,
    cap: u64,
) -> std::io::Result<Option<u64>> {
    if cap - stop < HEADER_LEN as u64 {
        return Ok(None);
    }
    let Ok(h) = BatchHeader::read(r.get(stop, HEADER_LEN).await?) else {
        return Ok(None);
    };
    let end = stop + h.total_len() as u64;
    if h.magic != MAGIC || h.base_offset != expected || h.batch_len < MIN_BATCH_LEN || end > cap {
        return Ok(None);
    }
    let mut q = align_down(stop, block) + block;
    while q < end {
        if r.get(q, block as usize).await?.iter().all(|&b| b == 0) {
            return Ok(Some(q));
        }
        q += block;
    }
    Ok(None)
}

async fn valid_batch_at<F: BackendFile>(
    r: &mut Reader<'_, F>,
    q: u64,
    expected: u64,
    cap: u64,
) -> std::io::Result<Option<u64>> {
    if cap - q < HEADER_LEN as u64 {
        return Ok(None);
    }
    let Ok(h) = BatchHeader::read(r.get(q, HEADER_LEN).await?) else {
        return Ok(None);
    };
    let len = h.total_len() as u64;
    if h.batch_len < MIN_BATCH_LEN || len > cap - q {
        return Ok(None);
    }
    Ok(match Batch::parse(r.get(q, len as usize).await?) {
        Ok(b) if !b.is_padding() && b.header().base_offset >= expected => {
            Some(b.header().base_offset)
        }
        _ => None,
    })
}

fn runs(blocks: &[u64], block: u64) -> Vec<std::ops::Range<u64>> {
    let mut out: Vec<std::ops::Range<u64>> = Vec::new();
    for &b in blocks {
        match out.last_mut() {
            Some(last) if last.end == b => last.end = b + block,
            _ => out.push(b..b + block),
        }
    }
    out
}
