const MAGIC: &[u8; 4] = b"BIDX";
const HEAD: usize = 8;
const ENTRY: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Index {
    interval: u32,
    entries: Vec<(u32, u32)>,
}

impl Index {
    pub(crate) fn new(interval: u32) -> Self {
        Index {
            interval: interval.max(1),
            entries: Vec::new(),
        }
    }

    pub(crate) fn note(&mut self, rel: u32, pos: u32) {
        let last = self.entries.last().map_or(0, |e| e.1);
        if pos >= last.saturating_add(self.interval) {
            self.entries.push((rel, pos));
        }
    }

    pub(crate) fn lookup(&self, rel: u64) -> (u64, u64) {
        let i = self.entries.partition_point(|e| u64::from(e.0) <= rel);
        match i {
            0 => (0, 0),
            _ => {
                let (r, p) = self.entries[i - 1];
                (u64::from(r), u64::from(p))
            }
        }
    }

    pub(crate) fn encode(&self, block: usize) -> Vec<u8> {
        let len = HEAD + self.entries.len() * ENTRY;
        let mut out = Vec::with_capacity(len.next_multiple_of(block));
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for &(r, p) in &self.entries {
            out.extend_from_slice(&r.to_le_bytes());
            out.extend_from_slice(&p.to_le_bytes());
        }
        out.resize(len.next_multiple_of(block), 0);
        out
    }

    pub(crate) fn decode(
        bytes: &[u8],
        interval: u32,
        seg_len: u64,
        rel_limit: u64,
    ) -> Option<Self> {
        if bytes.get(..4)? != MAGIC {
            return None;
        }
        let count = u32::from_le_bytes(bytes.get(4..8)?.try_into().ok()?) as usize;
        let body = bytes.get(HEAD..HEAD.checked_add(count.checked_mul(ENTRY)?)?)?;
        let mut idx = Index::new(interval);
        for e in body.as_chunks::<ENTRY>().0 {
            let r = u32::from_le_bytes(e[..4].try_into().ok()?);
            let p = u32::from_le_bytes(e[4..].try_into().ok()?);
            if u64::from(r) >= rel_limit || u64::from(p) >= seg_len {
                return None;
            }
            if let Some(&(lr, lp)) = idx.entries.last()
                && (r <= lr || p <= lp)
            {
                return None;
            }
            idx.entries.push((r, p));
        }
        Some(idx)
    }
}
