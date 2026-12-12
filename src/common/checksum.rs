//! CRC32C (Castagnoli) checksum utilities for persisted `RASTER*` artifacts.
//!
//! Pure safe Rust slicing-by-4 table implementation with zero external
//! dependencies so offline `--locked` and Miri builds stay self-contained.

const POLY: u32 = 0x82F6_3B78;

const TABLES: [[u32; 256]; 4] = {
    let mut tables = [[0u32; 256]; 4];
    let mut i = 0usize;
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
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1usize;
    while t < 4 {
        let mut i = 0usize;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
};

/// Streaming CRC32C (Castagnoli) hasher.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Crc32c {
    state: u32,
}

impl Default for Crc32c {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc32c {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self { state: !0u32 }
    }

    #[inline]
    pub(crate) fn update(&mut self, bytes: &[u8]) {
        let mut crc = self.state;
        let (chunks, tail) = bytes.as_chunks::<4>();
        for &chunk in chunks {
            crc ^= u32::from_le_bytes(chunk);
            crc = TABLES[3][(crc & 0xFF) as usize]
                ^ TABLES[2][((crc >> 8) & 0xFF) as usize]
                ^ TABLES[1][((crc >> 16) & 0xFF) as usize]
                ^ TABLES[0][((crc >> 24) & 0xFF) as usize];
        }
        for &b in tail {
            crc = (crc >> 8) ^ TABLES[0][((crc ^ b as u32) & 0xFF) as usize];
        }
        self.state = crc;
    }

    #[inline]
    pub(crate) const fn finalize(self) -> u32 {
        !self.state
    }
}

/// Computes the CRC32C checksum of `bytes`.
#[inline]
pub(crate) fn crc32c(bytes: &[u8]) -> u32 {
    let mut h = Crc32c::new();
    h.update(bytes);
    h.finalize()
}

/// Packs a CRC32C and its bitwise complement into an 8-byte trailer word so
/// all-zero or all-one corruption is rejected immediately.
#[inline]
pub(crate) const fn checksum_word(crc: u32) -> u64 {
    (crc as u64) | ((!crc as u64) << 32)
}

/// Combines per-partition CRC32C values in canonical partition order `0..parts`.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn combine_part_crcs(parts: &[u32]) -> u32 {
    let mut h = Crc32c::new();
    for &crc in parts {
        h.update(&crc.to_le_bytes());
    }
    h.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_rfc3720_test_vector_and_streaming() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);

        let payload = b"RasterKV persistent CRC32C streaming verification payload 0123456789";
        let one_shot = crc32c(payload);
        let mut streamed = Crc32c::default();
        for chunk in payload.chunks(7) {
            streamed.update(chunk);
        }
        assert_eq!(streamed.finalize(), one_shot);
    }

    #[test]
    fn checksum_word_rejects_zero_and_all_ones() {
        let zero = checksum_word(0);
        assert_ne!(zero, 0);
        assert_ne!(zero, u64::MAX);
        assert_ne!(combine_part_crcs(&[0]), combine_part_crcs(&[0, 0]));
    }
}
