//! CRC32C (Castagnoli) with runtime-selected hardware acceleration
//! (SSE4.2 on x86_64, ARMv8 CRC on aarch64) and a table-driven fallback
//! (ADR 0002, ADR 0006).
//!
//! All functions take and return the *finalized* CRC value, so
//! `crc32c_append(crc32c(a), b) == crc32c(a ++ b)`.

const POLY: u32 = 0x82F6_3B78;

static TABLES: [[u32; 256]; 8] = build_tables();

const fn build_tables() -> [[u32; 256]; 8] {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            bit += 1;
        }
        t[0][i] = crc;
        i += 1;
    }
    let mut k = 1;
    while k < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = t[k - 1][i];
            t[k][i] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
            i += 1;
        }
        k += 1;
    }
    t
}

/// CRC32C of `data`.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_append(0, data)
}

/// Extends a finalized CRC32C `crc` with `data`. Uses hardware instructions
/// when the CPU supports them (detected at runtime), software otherwise.
#[inline]
pub fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    match crc32c_hardware(crc, data) {
        Some(c) => c,
        None => crc32c_software(crc, data),
    }
}

/// Table-driven (slice-by-8) implementation. Always available.
pub fn crc32c_software(crc: u32, data: &[u8]) -> u32 {
    let mut crc = !crc;
    let (chunks, rest) = data.as_chunks::<8>();
    for c in chunks {
        let lo = u32::from_le_bytes([c[0], c[1], c[2], c[3]]) ^ crc;
        let hi = u32::from_le_bytes([c[4], c[5], c[6], c[7]]);
        crc = TABLES[7][(lo & 0xFF) as usize]
            ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ TABLES[4][(lo >> 24) as usize]
            ^ TABLES[3][(hi & 0xFF) as usize]
            ^ TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ TABLES[0][(hi >> 24) as usize];
    }
    for &b in rest {
        crc = (crc >> 8) ^ TABLES[0][((crc ^ b as u32) & 0xFF) as usize];
    }
    !crc
}

/// Hardware implementation, or `None` if this CPU (or target) lacks the
/// CRC32C instructions.
#[inline]
pub fn crc32c_hardware(crc: u32, data: &[u8]) -> Option<u32> {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: SSE4.2 support was just checked at runtime.
            return Some(unsafe { x86::crc32c(crc, data) });
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: the ARMv8 CRC extension was just checked at runtime.
            return Some(unsafe { arm::crc32c(crc, data) });
        }
    }
    let _ = (crc, data);
    None
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};

    /// # Safety
    /// The CPU must support SSE4.2.
    #[target_feature(enable = "sse4.2")]
    pub(super) unsafe fn crc32c(crc: u32, data: &[u8]) -> u32 {
        let mut crc = !crc as u64;
        let (chunks, rest) = data.as_chunks::<8>();
        for c in chunks {
            let word = u64::from_le_bytes(*c);
            crc = _mm_crc32_u64(crc, word);
        }
        let mut crc = crc as u32;
        for &b in rest {
            crc = _mm_crc32_u8(crc, b);
        }
        !crc
    }
}

#[cfg(target_arch = "aarch64")]
mod arm {
    use std::arch::aarch64::{__crc32cb, __crc32cd};

    /// # Safety
    /// The CPU must support the ARMv8 CRC extension.
    #[target_feature(enable = "crc")]
    pub(super) unsafe fn crc32c(crc: u32, data: &[u8]) -> u32 {
        let mut crc = !crc;
        let (chunks, rest) = data.as_chunks::<8>();
        for c in chunks {
            let word = u64::from_le_bytes(*c);
            crc = __crc32cd(crc, word);
        }
        for &b in rest {
            crc = __crc32cb(crc, b);
        }
        !crc
    }
}
