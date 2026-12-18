//! Canonical C++ FASTER 320-byte `ColdIndex` chunk record wire constants
//! (`cc/src/index/cold_index.h`, `ADR-0009` §3).
//!
//! Centralizing the 320-byte chunk geometry (`8B RecordInfo + 16B ChunkKey +
//! 40B zero pad + 256B alignas(64) [u64; 32]`) and 3-bit slot-tag bit manipulation
//! in `codec` keeps `store` and `tier` aligned without cross-layer coupling.

/// Total byte size of a `Record<ChunkKey, Chunk>` in the `ColdIndex` hybrid log.
pub(crate) const CHUNK_RECORD_BYTES: usize = 320;
/// Byte offset where the 32-slot `[u64; 32]` payload begins inside a 320-byte chunk record.
pub(crate) const CHUNK_SLOTS_OFFSET: usize = 64;
/// Number of 64-bit slots per `ColdIndex` chunk (`HashIndexChunkEntry<4>`).
pub(crate) const CHUNK_SLOTS: usize = 32;
/// Number of outer tag bits stored in `ChunkKey::tag` and `ColdLogIndexHashBucket` entries.
pub(crate) const OUTER_TAG_BITS: u32 = 3;
/// Exclusive upper bound (`8`) on a valid 3-bit `ChunkKey::tag`.
pub(crate) const OUTER_TAG_LIMIT: u16 = 1 << OUTER_TAG_BITS;

/// Encodes `pos.tag = (slot & 7)` into bits `48..50` of a 64-bit chunk slot word.
#[inline]
pub(crate) const fn pos_tag_bits(slot: usize) -> u64 {
    ((slot as u64) & 0x7) << 48
}

/// Toggles `pos.tag = (slot & 7)` in bits `16..18` of the upper 32-bit half of a chunk slot word.
#[inline]
pub(crate) const fn toggle_slot_tag_high(slot: usize, high: u32) -> u32 {
    high ^ (((slot as u32) & 0x7) << 16)
}
