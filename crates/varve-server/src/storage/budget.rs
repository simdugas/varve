use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct SegmentBudget {
    max: u64,
    used: AtomicU64,
}

impl fmt::Debug for SegmentBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentBudget")
            .field("max", &self.max)
            .field("used", &self.used())
            .finish()
    }
}

impl SegmentBudget {
    pub fn new(max: u64) -> Self {
        SegmentBudget {
            max,
            used: AtomicU64::new(0),
        }
    }

    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) fn try_reserve(self: &Arc<Self>, bytes: u64) -> Option<Reservation> {
        // A CAS loop rather than `fetch_update`, which newer toolchains
        // deprecate and the MSRV lacks a replacement for.
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            let next = used.checked_add(bytes).filter(|&n| n <= self.max)?;
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(now) => used = now,
            }
        }
        Some(Reservation {
            budget: self.clone(),
            bytes,
        })
    }

    pub(crate) fn force_reserve(self: &Arc<Self>, bytes: u64) -> Reservation {
        self.used.fetch_add(bytes, Ordering::AcqRel);
        Reservation {
            budget: self.clone(),
            bytes,
        }
    }
}

#[derive(Debug)]
pub struct Reservation {
    budget: Arc<SegmentBudget>,
    bytes: u64,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
