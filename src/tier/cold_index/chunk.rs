//! Fixed-size hash-chunk entries and internal `FasterKv` request contexts for
//! [`ColdIndex`](super::ColdIndex), 100% binary-compatible on disk with C++
//! FASTER (`cc/src/index/cold_index.h`, `cc/src/index/cold_index_contexts.h`):
//!
//! - `ChunkKey` (`HashIndexChunkKey`): 16 bytes (`{ key: u64, tag: u16, _pad: [u8; 6] }`).
//! - `Chunk` (`HashIndexChunkEntry<4>`): 256 bytes aligned to 64 bytes (`#[repr(C, align(64))]`),
//!   producing an exact 320-byte `Record<ChunkKey, Chunk>` (`8B RecordInfo + 16B key + 40B pad + 256B chunk`).
//! - Each 64-bit slot in `Chunk` stores `address:48 | pos_tag:3 | 0:13`, where
//!   `pos_tag = (slot & 0x7) as u64` (`bits [51..53]` of the user key hash).

use crate::log::FIRST_VALID_OFFSET;
use crate::store::Status;
use crate::types::address::Address;
use crate::types::kv::{Key, KeyContext, ReadContext, RmwContext, Value, ValueSlot};
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) const SLOTS: usize = 32;
pub(super) const OUTER_TAG_BITS: u32 = 3;
pub(super) const SLOT_SHIFT: u32 = Address::ADDRESS_BITS + OUTER_TAG_BITS; // 51
const ADDRESS_MASK_48: u64 = (1u64 << 48) - 1;

#[inline]
pub(super) const fn slot_for_hash(hash: u64) -> usize {
    ((hash >> SLOT_SHIFT) as usize) & (SLOTS - 1)
}

#[inline]
const fn pos_tag_bits(slot: usize) -> u64 {
    ((slot as u64) & 0x7) << 48
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdIndexEntry {
    Empty,
    Reserved,
    Published(Address),
}

impl ColdIndexEntry {
    pub(super) fn word_for_slot(self, slot: usize) -> Result<u64, Status> {
        let tag_bits = pos_tag_bits(slot);
        match self {
            Self::Empty => Ok(0),
            Self::Reserved => Ok(Address::INVALID.control() | tag_bits),
            Self::Published(address)
                if address >= Address::new(0, FIRST_VALID_OFFSET)
                    && address <= Address::MAX
                    && address.offset().is_multiple_of(8) =>
            {
                Ok(address.control() | tag_bits)
            }
            Self::Published(_) => Err(Status::InvalidArgument),
        }
    }

    #[inline]
    pub(super) fn decode_for_slot(word: u64, slot: usize) -> Result<Self, Status> {
        if word == 0 {
            return Ok(Self::Empty);
        }
        // Validate `pos.tag` in bits 48..50 and zero `reserved`/`tentative` in bits 51..63.
        if (word & !ADDRESS_MASK_48) != pos_tag_bits(slot) {
            return Err(Status::Corruption);
        }
        let raw_addr = word & ADDRESS_MASK_48;
        if raw_addr == Address::INVALID.control() {
            return Ok(Self::Reserved);
        }
        let entry = Self::Published(Address::from_control(raw_addr));
        if entry.word_for_slot(slot) == Ok(word) {
            Ok(entry)
        } else {
            Err(Status::Corruption)
        }
    }
}

/// An update to one slot. `Set` is the unconditional update used by replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdIndexUpdate {
    Reserve,
    CompareExchange {
        expected: ColdIndexEntry,
        address: Address,
    },
    Set(Address),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdIndexOutcome {
    Entry(ColdIndexEntry),
    Conflict(ColdIndexEntry),
}

pub type ColdIndexResult = Result<ColdIndexOutcome, Status>;

/// Binary-identical to C++ `FASTER::index::HashIndexChunkKey` (`sizeof == 16, alignof == 8`).
#[derive(Clone, Copy, Debug, Default)]
#[repr(C)]
pub(super) struct ChunkKey {
    pub(super) key: u64,
    pub(super) tag: u16,
    pub(super) _pad: [u8; 6],
}

impl ChunkKey {
    pub(super) fn from_hash(hash: u64, mask: u64) -> Self {
        Self {
            key: hash & mask,
            tag: ((hash >> Address::ADDRESS_BITS) & ((1 << OUTER_TAG_BITS) - 1)) as u16,
            _pad: [0; 6],
        }
    }
}

impl PartialEq for ChunkKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        // Ignore `_pad` because C++ `HashIndexChunkKey` leaves trailing struct
        // padding uninitialized when writing chunk records to disk.
        self.key == other.key && (self.tag & 0x7) == (other.tag & 0x7)
    }
}
impl Eq for ChunkKey {}

// SAFETY: Fixed-width 16-byte POD struct owns no resources and accepts every bit pattern.
unsafe impl Key for ChunkKey {
    #[inline(always)]
    fn hash(&self) -> u64 {
        self.key | (u64::from(self.tag & 0x7) << Address::ADDRESS_BITS)
    }
}

/// Binary-identical to C++ `FASTER::index::HashIndexChunkEntry<4>` (`sizeof == 256, alignof == 64`).
#[repr(C, align(64))]
pub(super) struct Chunk([AtomicU64; SLOTS]);

const _: () = {
    assert!(std::mem::size_of::<ChunkKey>() == 16);
    assert!(std::mem::align_of::<ChunkKey>() == 8);
    assert!(std::mem::size_of::<Chunk>() == 256);
    assert!(std::mem::align_of::<Chunk>() == 64);
    assert!(crate::types::record::Layout::<ChunkKey, Chunk>::size(16, 256) == 320);
};

// SAFETY: The inline array has no padding or owned resources and every word
// pattern is valid. The engine relocates stabilized records bytewise.
unsafe impl Value for Chunk {
    fn initialize_empty(slot: ValueSlot<'_, Self>) {
        slot.write(Self(std::array::from_fn(|_| AtomicU64::new(0))));
    }
}

#[derive(Clone, Copy)]
pub(super) enum Change {
    Read,
    Reserve,
    CompareExchange { expected: u64, desired: u64 },
    Set(u64),
}

#[derive(Clone)]
pub(super) struct Request<F> {
    key: ChunkKey,
    slot: usize,
    change: Change,
    observed: u64,
    conflict: bool,
    complete: Option<F>,
}

impl<F: FnOnce(ColdIndexResult)> Request<F> {
    pub(super) fn new(hash: u64, mask: u64, change: Change, complete: F) -> Self {
        Self {
            key: ChunkKey::from_hash(hash, mask),
            slot: slot_for_hash(hash),
            change,
            observed: 0,
            conflict: false,
            complete: Some(complete),
        }
    }

    #[inline]
    pub(super) fn read_result(&self) -> ColdIndexResult {
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::decode_for_slot(
            self.observed,
            self.slot,
        )?))
    }

    pub(super) fn result(&self, status: Status) -> ColdIndexResult {
        match status {
            Status::Ok if self.conflict => Ok(ColdIndexOutcome::Conflict(
                ColdIndexEntry::decode_for_slot(self.observed, self.slot)?,
            )),
            Status::Ok => self.read_result(),
            Status::NotFound if matches!(self.change, Change::CompareExchange { .. }) => {
                Ok(ColdIndexOutcome::Conflict(ColdIndexEntry::Empty))
            }
            Status::NotFound => Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Empty)),
            status => Err(status),
        }
    }

    fn finish(&mut self, status: Status) {
        if let Some(complete) = self.complete.take() {
            complete(self.result(status));
        }
    }

    fn apply(&mut self, chunk: &Chunk) {
        let slot = &chunk.0[self.slot];
        let reserved_word = Address::INVALID.control() | pos_tag_bits(self.slot);
        self.conflict = false;
        self.observed = match self.change {
            Change::Reserve => slot
                .compare_exchange(0, reserved_word, Ordering::AcqRel, Ordering::Acquire)
                .map_or_else(|entry| entry, |_| reserved_word),
            Change::CompareExchange { expected, desired } => {
                match slot.compare_exchange(expected, desired, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => desired,
                    Err(entry) => {
                        self.conflict = true;
                        entry
                    }
                }
            }
            Change::Set(entry) => {
                slot.store(entry, Ordering::Release);
                entry
            }
            Change::Read => unreachable!("read requests do not update chunks"),
        };
    }
}

// SAFETY: The key is a complete immutable POD struct copied with the request.
unsafe impl<F> KeyContext<ChunkKey> for Request<F> {
    fn key(&self) -> &ChunkKey {
        &self.key
    }
}

impl<F: FnOnce(ColdIndexResult)> ReadContext<ChunkKey, Chunk> for Request<F> {
    fn get(&mut self, chunk: &Chunk) {
        self.observed = chunk.0[self.slot].load(Ordering::Acquire);
    }

    fn on_complete(&mut self, status: Status) {
        self.finish(status);
    }
}

// SAFETY: Both allocation paths initialize all slots. Shared updates only
// modify one atomic word and preserve the allocation size.
unsafe impl<F: FnOnce(ColdIndexResult)> RmwContext<ChunkKey, Chunk> for Request<F> {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, Chunk>) {
        let chunk = Chunk(std::array::from_fn(|_| AtomicU64::new(0)));
        self.apply(&chunk);
        slot.write(chunk);
    }

    fn rmw_copy(&mut self, old: &Chunk, slot: ValueSlot<'_, Chunk>) {
        let chunk = Chunk(std::array::from_fn(|i| {
            AtomicU64::new(old.0[i].load(Ordering::Acquire))
        }));
        self.apply(&chunk);
        slot.write(chunk);
    }

    fn rmw_atomic(&mut self, chunk: &Chunk) -> bool {
        self.apply(chunk);
        true
    }

    fn on_complete(&mut self, status: Status) {
        self.finish(status);
    }
}
