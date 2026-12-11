use std::cell::Cell;

const FSYNC_BOUNDS_US: [u64; 12] = [
    50,
    100,
    250,
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    u64::MAX,
];

#[derive(Debug, Default)]
pub(crate) struct Histogram {
    counts: [Cell<u64>; FSYNC_BOUNDS_US.len()],
    sum: Cell<u64>,
}

impl Histogram {
    pub(crate) fn record(&self, value: u64) {
        let i = FSYNC_BOUNDS_US.partition_point(|&b| b < value);
        add(&self.counts[i], 1);
        self.sum.set(self.sum.get().saturating_add(value));
    }

    pub(crate) fn sum(&self) -> u64 {
        self.sum.get()
    }

    pub(crate) fn buckets(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        FSYNC_BOUNDS_US
            .iter()
            .zip(&self.counts)
            .map(|(&b, c)| (b, c.get()))
    }
}

pub(crate) fn add(c: &Cell<u64>, n: u64) {
    c.set(c.get().wrapping_add(n));
}

#[derive(Debug, Default)]
pub(crate) struct TopicStats {
    pub(crate) produce_requests: Cell<u64>,
    pub(crate) produce_batches: Cell<u64>,
    pub(crate) produce_records: Cell<u64>,
    pub(crate) produce_bytes: Cell<u64>,
    pub(crate) fetch_requests: Cell<u64>,
    pub(crate) fetch_batches: Cell<u64>,
    pub(crate) fetch_records: Cell<u64>,
    pub(crate) fetch_bytes: Cell<u64>,
    pub(crate) fsyncs: Cell<u64>,
    pub(crate) fsync_latency_us: Histogram,
    pub(crate) retention_segments_deleted: Cell<u64>,
    pub(crate) retention_bytes_reclaimed: Cell<u64>,
    pub(crate) retention_age_rolls: Cell<u64>,
    pub(crate) flush_padding_bytes: Cell<u64>,
    pub(crate) recovery_truncated_bytes: Cell<u64>,
}

impl TopicStats {
    pub(crate) fn counters(&self) -> [(&'static str, u64); 14] {
        [
            ("produce_requests", self.produce_requests.get()),
            ("produce_batches", self.produce_batches.get()),
            ("produce_records", self.produce_records.get()),
            ("produce_bytes", self.produce_bytes.get()),
            ("fetch_requests", self.fetch_requests.get()),
            ("fetch_batches", self.fetch_batches.get()),
            ("fetch_records", self.fetch_records.get()),
            ("fetch_bytes", self.fetch_bytes.get()),
            ("fsyncs", self.fsyncs.get()),
            (
                "retention_segments_deleted",
                self.retention_segments_deleted.get(),
            ),
            (
                "retention_bytes_reclaimed",
                self.retention_bytes_reclaimed.get(),
            ),
            ("retention_age_rolls", self.retention_age_rolls.get()),
            ("flush_padding_bytes", self.flush_padding_bytes.get()),
            (
                "recovery_truncated_bytes",
                self.recovery_truncated_bytes.get(),
            ),
        ]
    }
}

#[derive(Debug, Default)]
pub(crate) struct CoreStats {
    pub(crate) backpressure_waits: Cell<u64>,
    pub(crate) connections: Cell<u64>,
}
