//! Hash-index checkpoint persistence 100% binary-compatible with C++ FASTER:
//! - Headerless `ht.dat` (`buckets * 64` bytes: either 7-entry + `FixedPageAddress`
//!   `HotLogIndexHashBucket` or 8-entry overflowless `ColdLogIndexHashBucket`).
//! - Single `ofb.dat` with slot `0` zeroed (`FixedPageAddress::kInvalidAddress`)
//!   and logical file size sparse-extended to `num_levels * 64 MiB` matching
//!   C++ `MallocFixedPageSize<HashBucket>::Checkpoint` / `Recover`.

#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub(crate) mod async_uring;
pub(crate) mod stream;
#[cfg(test)]
mod tests;

use crate::codec::invalid;
use crate::common::observe;
use crate::device::aligned_buf::{AlignedBuf, UninitAlignedBuf};
use crate::device::piece_io::apply_linux_direct_flag;
use crate::device::segment_cache::{parent_dir, read_exact_at, sync_dir, write_all_at};
use crate::index::bucket::{Bucket, ENTRIES, Entry, RESERVED_BIT, Resolve, TENTATIVE, resolved};
use crate::index::table::Table;
use crate::types::address::Address;
use crate::types::record::FIRST_VALID_OFFSET;
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::Ordering;

/// Number of 64-byte `HashBucket` items per `MallocFixedPageSize` slab (`2^20`).
pub(crate) const OFB_SLAB_ITEMS: u64 = 1 << 20;
/// Byte size of one `MallocFixedPageSize` slab (`2^20 * 64 == 64 MiB`).
pub(crate) const OFB_SLAB_BYTES: u64 = OFB_SLAB_ITEMS * 64;
/// Low 48-bit `FixedPageAddress` mask inside `HashBucketOverflowEntry`
/// (stripping transient high-16-bit C++ `pin` / `kLocked` flags).
pub(crate) const FIXED_PAGE_ADDRESS_MASK: u64 = (1u64 << 48) - 1;

fn open_overflow_file(path: &Path) -> io::Result<(File, u64)> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    if len < 64 || !len.is_multiple_of(64) {
        return Err(invalid(
            "overflow bucket file length is < 64 or not 64-byte aligned",
        ));
    }
    let mut null_slot = [0u8; 64];
    read_exact_at(&file, &mut null_slot, 0)?;
    if null_slot != [0; 64] {
        return Err(invalid("ofb.dat null slot 0 must be all zeroes"));
    }
    Ok((file, len))
}

/// On-disk bucket encoding for `ht.dat`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum IndexBucketFormat {
    /// Standard `HotLogIndexHashBucket`: 7 × `HashBucketEntry` (14-bit tag) + 1 × `FixedPageAddress`.
    #[default]
    Hot7PlusOverflow,
    /// `ColdIndex::store_` `ColdLogIndexHashBucket`: 8 × `ColdLogIndexHashBucketEntry` (3-bit tag), no overflow pointer.
    Cold8NoOverflow,
}

/// Result of writing a hash-index checkpoint (populated directly into C++ `IndexMetadata`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IndexCheckpointSummary {
    pub num_ht_bytes: u64,
    pub num_ofb_bytes: u64,
    /// `FixedPageAddress` high-water slot count (`1 + real_overflow_buckets >= 1`).
    pub ofb_count: u64,
}

/// Verification parameters enforced when loading an index checkpoint during recovery.
pub(crate) struct CheckpointVerify<'a> {
    pub expected_table_size: u64,
    pub expected_num_ht_bytes: u64,
    pub expected_num_ofb_bytes: u64,
    pub expected_ofb_count: u64,
    pub final_address: Address,
    pub valid_record_boundary: &'a dyn Fn(Address) -> bool,
}

#[inline(always)]
pub(crate) fn validate_loaded_entry(
    raw: u64,
    verify: Option<&CheckpointVerify<'_>>,
) -> io::Result<u64> {
    let entry = Entry(raw);
    if entry.unused() || entry.tentative() {
        return Ok(0);
    }
    // Upstream C++ `HotLogIndexBucketEntryDef(address_, tag_, tentative_, readcache_)`
    // (`cc/src/index/hash_bucket.h:167-173`) omits bitfield `reserved: 1` (bit 62) from
    // its member initializer list, so GCC `-O2`/`-O3` on Linux leaves bit 62 uninitialized
    // (`0` or `1`) in `ht.dat` / `ofb.dat`. Strip `RESERVED_BIT` on load so Rust's
    // in-memory `Entry` preserves its canonical `RESERVED_BIT == 0` invariant.
    let raw = raw & !RESERVED_BIT;
    let entry = Entry(raw);
    let addr = entry.address();
    if addr.in_read_cache() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt index entry points into read cache",
        ));
    }
    if addr != Address::INVALID && addr < Address::new(0, FIRST_VALID_OFFSET) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt index entry address below FIRST_VALID_OFFSET",
        ));
    }
    if let Some(v) = verify
        && addr != Address::INVALID
        && (!(v.valid_record_boundary)(addr) || addr >= v.final_address)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt index entry address out of bounds or unaligned",
        ));
    }
    Ok(raw)
}

/// Validates one 64-bit `ColdLogIndexHashBucketEntry` (`address:48 | tag:3 | reserved:12 | tentative:1`).
#[inline(always)]
pub(crate) fn validate_cold8_entry(
    raw: u64,
    verify: Option<&CheckpointVerify<'_>>,
) -> io::Result<u64> {
    if raw == 0 || (raw & TENTATIVE) != 0 {
        return Ok(0);
    }
    // Bits 51..62 are `reserved:12` in C++ `ColdLogIndexBucketEntryDef` and must be 0.
    if (raw >> 51) & 0xFFF != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt cold-index bucket entry reserved bits",
        ));
    }
    let addr = Address::from_control(raw);
    if addr.in_read_cache() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt cold-index bucket entry points into read cache",
        ));
    }
    if let Some(v) = verify
        && addr != Address::INVALID
        && (addr < Address::new(0, FIRST_VALID_OFFSET)
            || !(v.valid_record_boundary)(addr)
            || addr >= v.final_address)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt cold-index entry address out of bounds or unaligned",
        ));
    }
    let tag3 = (raw >> 48) & 0x7;
    Ok(Entry::new(addr, tag3, false).0)
}

#[inline(always)]
fn sanitize_entry_for_disk(raw: u64) -> u64 {
    if Entry(raw).tentative() { 0 } else { raw }
}

pub(super) fn finalize_sparse_ofb(file: &File, ofb_slots: u64) -> io::Result<()> {
    debug_assert!(ofb_slots >= 1);
    let num_levels = (ofb_slots >> 20) + u64::from((ofb_slots & 0xFFFFF) != 0);
    file.set_len(num_levels * OFB_SLAB_BYTES)?;
    file.sync_all()
}

#[cfg(all(target_os = "linux", not(miri)))]
pub(super) fn open_direct_ht(ht: &Path) -> io::Result<Option<File>> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    apply_linux_direct_flag(&mut opts, true);
    match opts.open(ht) {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(not(all(target_os = "linux", not(miri))))]
#[allow(dead_code)]
pub(super) fn open_direct_ht(_ht: &Path) -> io::Result<Option<File>> {
    let _ = apply_linux_direct_flag;
    Ok(None)
}

#[cfg(all(target_os = "linux", not(miri)))]
fn open_direct_ht_read(ht: &Path) -> io::Result<Option<File>> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    apply_linux_direct_flag(&mut opts, true);
    match opts.open(ht) {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(not(all(target_os = "linux", not(miri))))]
fn open_direct_ht_read(_ht: &Path) -> io::Result<Option<File>> {
    Ok(None)
}

pub(super) fn sync_parent_dirs(ht: &Path, ofb: &Path) -> io::Result<()> {
    let ht_dir = parent_dir(ht);
    sync_dir(ht_dir)?;
    let ofb_dir = parent_dir(ofb);
    if ofb_dir != ht_dir {
        sync_dir(ofb_dir)?;
    }
    Ok(())
}

impl Table {
    pub fn buckets(&self) -> u64 {
        self.mask + 1
    }

    pub(crate) fn write_checkpoint_with_format(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
        direct: bool,
        bucket_format: IndexBucketFormat,
    ) -> io::Result<IndexCheckpointSummary> {
        let summary = match bucket_format {
            IndexBucketFormat::Cold8NoOverflow => self.write_checkpoint_cold8(ht, ofb, resolve)?,
            IndexBucketFormat::Hot7PlusOverflow => {
                if direct
                    && cfg!(all(target_os = "linux", not(miri)))
                    && self.buckets.len() >= 64
                    && let Some(ht_file) = open_direct_ht(ht)?
                {
                    match self.write_checkpoint_direct(&ht_file, ofb, resolve) {
                        Ok(s) => s,
                        Err(err) if err.kind() == io::ErrorKind::InvalidInput => {
                            observe::trace_warn!(
                                path = ?ht,
                                "O_DIRECT index checkpoint rejected; falling back to buffered write"
                            );
                            self.write_checkpoint_buffered(ht, ofb, resolve)?
                        }
                        Err(err) => return Err(err),
                    }
                } else {
                    self.write_checkpoint_buffered(ht, ofb, resolve)?
                }
            }
        };
        sync_parent_dirs(ht, ofb)?;
        Ok(summary)
    }

    fn write_checkpoint_cold8(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        const CHUNK_BUCKETS: usize = 1 << 14;
        let mut ht_out = io::BufWriter::with_capacity(1 << 20, File::create(ht)?);
        let mut words = Vec::with_capacity(CHUNK_BUCKETS * 8);
        for chunk in self.buckets.chunks(CHUNK_BUCKETS) {
            words.clear();
            for primary in chunk {
                let mut out = [0u64; 8];
                let mut filled = 0usize;
                let mut seen_tags = 0u8;
                let mut cur = Some(primary);
                while let Some(b) = cur {
                    for atomic in &b.entries {
                        let raw = atomic.load(Ordering::Acquire);
                        let entry = if let Some(res) = resolve {
                            resolved(Entry(raw), res)
                        } else {
                            Entry(raw)
                        };
                        if entry.unused() || entry.tentative() {
                            continue;
                        }
                        let tag3 = (entry.tag() & 0x7) as u8;
                        if seen_tags & (1u8 << tag3) != 0 {
                            continue;
                        }
                        seen_tags |= 1u8 << tag3;
                        if filled < 8 {
                            out[filled] = Entry::new(entry.address(), u64::from(tag3), false).0;
                            filled += 1;
                        }
                    }
                    cur = Self::next(b);
                }
                words.extend_from_slice(&out);
            }
            ht_out.write_all(&words_as_bytes(&words))?;
        }
        let ht_file = ht_out.into_inner().map_err(|e| e.into_error())?;
        ht_file.sync_all()?;

        let mut ofb_file = File::create(ofb)?;
        ofb_file.write_all(&[0u8; 64])?;
        finalize_sparse_ofb(&ofb_file, 1)?;

        Ok(IndexCheckpointSummary {
            num_ht_bytes: self.buckets() * 64,
            num_ofb_bytes: 64,
            ofb_count: 1,
        })
    }

    fn write_checkpoint_direct(
        &self,
        ht: &File,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
        const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;
        let buf_bytes = (self.buckets.len().min(DIRECT_CHUNK_BUCKETS) * 64).max(4096);

        let mut bufs = [
            UninitAlignedBuf::new_direct(buf_bytes),
            UninitAlignedBuf::new_direct(buf_bytes),
        ];

        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        let mut async_writer = {
            use std::os::fd::AsRawFd;
            match crate::device::io_uring::DirectWriter::new(ht.as_raw_fd()) {
                Ok(writer) => Some(writer),
                Err(err) => {
                    observe::trace_warn!(
                        error = %err,
                        "io_uring DirectWriter unavailable for index checkpoint; falling back to pwrite"
                    );
                    None
                }
            }
        };

        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        let mut pending: [Option<(u64, usize)>; 2] = [None, None];
        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        let mut next_slot = 0usize;

        let mut ofb_out = File::create(ofb)?;
        ofb_out.write_all(&[0u8; 64])?;
        let mut overflow = Vec::new();
        let mut allocated = 0u64;
        let mut index = 0usize;

        for chunk in self.buckets.chunks(DIRECT_CHUNK_BUCKETS) {
            let byte_len = chunk.len() * 64;
            let offset = index as u64 * 64;

            #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
            if let Some(writer) = async_writer.as_mut() {
                let slot = next_slot;
                while pending[slot].is_some() {
                    let (done_id, written) = writer.wait_one()?;
                    if written == 0 {
                        return Err(io::Error::from(io::ErrorKind::WriteZero));
                    }
                    let done_slot = done_id as usize;
                    if let Some((done_off, done_len)) = pending[done_slot].take() {
                        if written > done_len {
                            return Err(io::Error::other(
                                "io_uring direct index write exceeded requested length",
                            ));
                        }
                        if written < done_len {
                            // SAFETY: `encode_chunk_direct` initialized `0..done_len`.
                            let slice = unsafe { bufs[done_slot].as_slice_init(done_len) };
                            write_all_at(ht, &slice[written..], done_off + written as u64)?;
                        }
                    }
                }
                Self::encode_chunk_direct(
                    chunk,
                    &mut bufs[slot],
                    resolve,
                    &mut allocated,
                    &mut overflow,
                );
                // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                let slice = unsafe { bufs[slot].as_slice_init(byte_len) };
                let ptr = slice.as_ptr();
                // SAFETY: `bufs` outlives `async_writer`, and we wait for `slot` before
                // mutating `bufs[slot]` again; `DirectWriter::drop` drains on early error.
                unsafe {
                    writer.submit_write(offset, ptr, byte_len, slot as u64)?;
                }
                pending[slot] = Some((offset, byte_len));
                next_slot ^= 1;
            } else {
                Self::encode_chunk_direct(
                    chunk,
                    &mut bufs[0],
                    resolve,
                    &mut allocated,
                    &mut overflow,
                );
                // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                let slice = unsafe { bufs[0].as_slice_init(byte_len) };
                write_all_at(ht, slice, offset)?;
            }

            #[cfg(not(all(target_os = "linux", feature = "io_uring", not(miri))))]
            {
                Self::encode_chunk_direct(
                    chunk,
                    &mut bufs[0],
                    resolve,
                    &mut allocated,
                    &mut overflow,
                );
                // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                let slice = unsafe { bufs[0].as_slice_init(byte_len) };
                write_all_at(ht, slice, offset)?;
            }

            index += chunk.len();
            if overflow.len() >= OFB_FLUSH_WORDS {
                ofb_out.write_all(&words_as_bytes(&overflow))?;
                overflow.clear();
            }
        }

        if !overflow.is_empty() {
            ofb_out.write_all(&words_as_bytes(&overflow))?;
        }

        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        if let Some(writer) = async_writer.as_mut() {
            while writer.in_flight() > 0 {
                let (done_id, written) = writer.wait_one()?;
                if written == 0 {
                    return Err(io::Error::from(io::ErrorKind::WriteZero));
                }
                let done_slot = done_id as usize;
                if let Some((done_off, done_len)) = pending[done_slot].take() {
                    if written > done_len {
                        return Err(io::Error::other(
                            "io_uring direct index write exceeded requested length",
                        ));
                    }
                    if written < done_len {
                        // SAFETY: `encode_chunk_direct` initialized `0..done_len`.
                        let slice = unsafe { bufs[done_slot].as_slice_init(done_len) };
                        write_all_at(ht, &slice[written..], done_off + written as u64)?;
                    }
                }
            }
        }
        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        drop(async_writer);

        let ofb_slots = 1 + allocated;
        finalize_sparse_ofb(&ofb_out, ofb_slots)?;
        ht.sync_all()?;
        Ok(IndexCheckpointSummary {
            num_ht_bytes: self.buckets() * 64,
            num_ofb_bytes: ofb_slots * 64,
            ofb_count: ofb_slots,
        })
    }

    fn write_checkpoint_buffered(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        const BUFFERED_CHUNK_BUCKETS: usize = 1 << 14;
        const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;

        let ht_file = File::create(ht)?;
        let mut ofb_out = File::create(ofb)?;
        // Slot 0 in `ofb.dat` is reserved as `FixedPageAddress(0)` (null pointer).
        ofb_out.write_all(&[0u8; 64])?;

        let mut main = Vec::with_capacity(BUFFERED_CHUNK_BUCKETS * 8);
        let mut overflow = Vec::new();
        let mut allocated = 0u64;
        let mut index = 0usize;

        for chunk in self.buckets.chunks(BUFFERED_CHUNK_BUCKETS) {
            main.clear();
            for bucket in chunk {
                let words =
                    Self::collect_bucket_chain(bucket, resolve, &mut allocated, &mut overflow);
                main.extend_from_slice(&words);
            }
            write_all_at(&ht_file, &words_as_bytes(&main), index as u64 * 64)?;
            index += chunk.len();
            if overflow.len() >= OFB_FLUSH_WORDS {
                ofb_out.write_all(&words_as_bytes(&overflow))?;
                overflow.clear();
            }
        }
        if !overflow.is_empty() {
            ofb_out.write_all(&words_as_bytes(&overflow))?;
        }
        let ofb_slots = 1 + allocated;
        finalize_sparse_ofb(&ofb_out, ofb_slots)?;
        ht_file.sync_all()?;
        Ok(IndexCheckpointSummary {
            num_ht_bytes: self.buckets() * 64,
            num_ofb_bytes: ofb_slots * 64,
            ofb_count: ofb_slots,
        })
    }

    #[cfg(test)]
    pub(crate) fn checkpoint_parts(&self) -> usize {
        (self.buckets.len() >> 16).clamp(1, 8)
    }

    #[inline(always)]
    fn encode_bucket(
        bucket: &Bucket,
        resolve: Option<Resolve<'_>>,
        has_next: bool,
        allocated: &mut u64,
    ) -> [u64; ENTRIES + 1] {
        let mut words = [0u64; ENTRIES + 1];
        if let Some(resolve) = resolve {
            for (word, atomic) in words[..ENTRIES].iter_mut().zip(&bucket.entries) {
                let raw = resolved(Entry(atomic.load(Ordering::Acquire)), resolve).0;
                *word = sanitize_entry_for_disk(raw);
            }
        } else {
            for (word, atomic) in words[..ENTRIES].iter_mut().zip(&bucket.entries) {
                *word = sanitize_entry_for_disk(atomic.load(Ordering::Relaxed));
            }
        }
        if has_next {
            *allocated += 1;
            words[ENTRIES] = *allocated;
        }
        words
    }

    #[inline(always)]
    fn collect_bucket_chain(
        bucket: &Bucket,
        resolve: Option<Resolve<'_>>,
        allocated: &mut u64,
        overflow: &mut Vec<u64>,
    ) -> [u64; ENTRIES + 1] {
        let mut next = Self::next(bucket);
        let primary = Self::encode_bucket(bucket, resolve, next.is_some(), allocated);
        while let Some(ov) = next {
            next = Self::next(ov);
            let words = Self::encode_bucket(ov, resolve, next.is_some(), allocated);
            overflow.extend_from_slice(&words);
        }
        primary
    }

    pub(super) fn encode_chunk_direct(
        chunk: &[Bucket],
        buf: &mut UninitAlignedBuf,
        resolve: Option<Resolve<'_>>,
        allocated: &mut u64,
        overflow: &mut Vec<u64>,
    ) {
        #[cfg(target_endian = "little")]
        {
            const BUCKET_WORDS: usize = ENTRIES + 1;
            let dst = buf.as_mut_uninit_u64_slice(chunk.len() * BUCKET_WORDS);
            if let Some(resolve) = resolve {
                for (slot, bucket) in dst.as_chunks_mut::<BUCKET_WORDS>().0.iter_mut().zip(chunk) {
                    let words =
                        Self::collect_bucket_chain(bucket, Some(resolve), allocated, overflow);
                    for (dst_w, word) in slot.iter_mut().zip(words) {
                        dst_w.write(word);
                    }
                }
            } else {
                for (slot, bucket) in dst.as_chunks_mut::<BUCKET_WORDS>().0.iter_mut().zip(chunk) {
                    for (dst_w, atomic) in slot[..ENTRIES].iter_mut().zip(&bucket.entries) {
                        dst_w.write(sanitize_entry_for_disk(atomic.load(Ordering::Relaxed)));
                    }
                    let mut next = Self::next(bucket);
                    if next.is_some() {
                        *allocated += 1;
                        slot[ENTRIES].write(*allocated);
                        while let Some(ov) = next {
                            next = Self::next(ov);
                            let words = Self::encode_bucket(ov, None, next.is_some(), allocated);
                            overflow.extend_from_slice(&words);
                        }
                    } else {
                        slot[ENTRIES].write(0);
                    }
                }
            }
        }
        #[cfg(not(target_endian = "little"))]
        {
            let bytes = buf.as_mut_uninit_slice(chunk.len() * 64);
            for (slot, bucket) in bytes.as_chunks_mut::<64>().0.iter_mut().zip(chunk) {
                let words = Self::collect_bucket_chain(bucket, resolve, allocated, overflow);
                for (dst, word) in slot.as_chunks_mut::<8>().0.iter_mut().zip(words) {
                    for (dst_b, byte) in dst.iter_mut().zip(word.to_le_bytes()) {
                        dst_b.write(byte);
                    }
                }
            }
        }
    }

    pub(crate) fn read_checkpoint_with_verify<'a>(
        &'a self,
        ht: &Path,
        ofb: &Path,
        verify: Option<&CheckpointVerify<'_>>,
        bucket_format: IndexBucketFormat,
    ) -> io::Result<()> {
        let mut ht_file = File::open(ht)?;
        let actual_len = ht_file.metadata()?.len();
        let expected_ht_len = self.buckets() * 64;
        if actual_len < expected_ht_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated index ht.dat checkpoint",
            ));
        }
        if actual_len > expected_ht_len {
            return Err(invalid("index ht.dat checkpoint has trailing bytes"));
        }
        if let Some(v) = verify
            && v.expected_num_ht_bytes != expected_ht_len
        {
            return Err(invalid("index checkpoint num_ht_bytes mismatch"));
        }

        let (ofb_file, ofb_len) = open_overflow_file(ofb)?;
        if let Some(v) = verify
            && (v.expected_num_ofb_bytes < 64
                || !v.expected_num_ofb_bytes.is_multiple_of(64)
                || ofb_len < v.expected_num_ofb_bytes
                || v.expected_ofb_count < v.expected_num_ofb_bytes / 64)
        {
            return Err(invalid("overflow bucket metadata / file size mismatch"));
        }
        let max_ofb_slots = match verify {
            Some(v) => (ofb_len / 64).min(v.expected_ofb_count),
            None => ofb_len / 64,
        };

        if bucket_format == IndexBucketFormat::Cold8NoOverflow {
            return self.read_checkpoint_cold8(&mut ht_file, verify);
        }

        let word = |bytes: &[u8], i: usize| {
            u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
        };
        let load_bytes = |bucket: &Bucket, bytes: &[u8]| -> io::Result<u64> {
            for (i, atomic) in bucket.entries.iter().enumerate() {
                let validated = validate_loaded_entry(word(bytes, i), verify)?;
                atomic.store(validated, Ordering::Relaxed);
            }
            Ok(word(bytes, ENTRIES) & FIXED_PAGE_ADDRESS_MASK)
        };

        let mut overflow = [0u8; 64];
        let mut visited: Option<HashSet<u64>> = None;

        let mut follow_chain = |mut current: &'a Bucket, mut next_addr: u64| -> io::Result<()> {
            while next_addr != 0 {
                if next_addr >= max_ofb_slots {
                    return Err(invalid("overflow FixedPageAddress exceeds ofb.dat bounds"));
                }
                let set = visited.get_or_insert_with(HashSet::new);
                if !set.insert(next_addr) {
                    return Err(invalid(
                        "cycle or shared link in overflow FixedPageAddress chain",
                    ));
                }
                read_exact_at(&ofb_file, &mut overflow, next_addr * 64)?;
                current = self
                    .append_bucket(current)
                    .expect("checkpoint recovery runs without concurrent GC");
                next_addr = load_bytes(current, &overflow)?;
            }
            Ok(())
        };

        // On Linux, read sector-aligned `ht.dat` using `O_DIRECT` in 4 MiB chunks
        // when `buckets >= 64` (`buckets * 64` is a multiple of 4096).
        if cfg!(all(target_os = "linux", not(miri)))
            && self.buckets.len() >= 64
            && let Some(direct_ht) = open_direct_ht_read(ht)?
        {
            const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
            let buf_bytes = (self.buckets.len().min(DIRECT_CHUNK_BUCKETS) * 64).max(4096);
            let mut direct_buf = AlignedBuf::new_direct(buf_bytes);
            let mut direct_failed = false;
            let mut offset = 0u64;
            for buckets in self.buckets.chunks(DIRECT_CHUNK_BUCKETS) {
                let byte_len = buckets.len() * 64;
                let slice = direct_buf.as_mut_prefix(byte_len);
                match read_exact_at(&direct_ht, slice, offset) {
                    Ok(()) => {}
                    Err(err) if offset == 0 && err.kind() == io::ErrorKind::InvalidInput => {
                        observe::trace_warn!(
                            path = ?ht,
                            error = %err,
                            "O_DIRECT index checkpoint read rejected; falling back to buffered read"
                        );
                        direct_failed = true;
                        break;
                    }
                    Err(err) => return Err(err),
                }
                offset += byte_len as u64;
                for (bucket, bytes) in buckets.iter().zip(slice.as_chunks::<64>().0) {
                    let next_addr = load_bytes(bucket, bytes)?;
                    follow_chain(bucket, next_addr)?;
                }
            }
            if !direct_failed {
                return Ok(());
            }
        }

        const CHUNK_BUCKETS: usize = 1 << 14;
        let mut chunk = vec![0u8; CHUNK_BUCKETS * 64];
        for buckets in self.buckets.chunks(CHUNK_BUCKETS) {
            let bytes = &mut chunk[..buckets.len() * 64];
            ht_file.read_exact(bytes)?;
            for (bucket, bytes) in buckets.iter().zip(bytes.as_chunks::<64>().0) {
                let next_addr = load_bytes(bucket, bytes)?;
                follow_chain(bucket, next_addr)?;
            }
        }
        Ok(())
    }

    fn read_checkpoint_cold8(
        &self,
        ht_file: &mut File,
        verify: Option<&CheckpointVerify<'_>>,
    ) -> io::Result<()> {
        const CHUNK_BUCKETS: usize = 1 << 14;
        let word = |bytes: &[u8], i: usize| {
            u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
        };
        let mut chunk = vec![0u8; CHUNK_BUCKETS * 64];
        for buckets in self.buckets.chunks(CHUNK_BUCKETS) {
            let bytes = &mut chunk[..buckets.len() * 64];
            ht_file.read_exact(bytes)?;
            for (bucket, b_bytes) in buckets.iter().zip(bytes.as_chunks::<64>().0) {
                let mut valid_entries = [0u64; 8];
                let mut count = 0usize;
                for i in 0..8 {
                    let validated = validate_cold8_entry(word(b_bytes, i), verify)?;
                    if validated != 0 {
                        valid_entries[count] = validated;
                        count += 1;
                    }
                }
                for (i, atomic) in bucket.entries.iter().enumerate() {
                    let val = if i < count { valid_entries[i] } else { 0 };
                    atomic.store(val, Ordering::Relaxed);
                }
                if count == 8 {
                    let ov = self
                        .append_bucket(bucket)
                        .expect("checkpoint recovery runs without concurrent GC");
                    ov.entries[0].store(valid_entries[7], Ordering::Relaxed);
                }
            }
        }
        Ok(())
    }
}

/// The little-endian byte image of `words`, without copying on little-endian targets.
#[cfg(target_endian = "little")]
pub(super) fn words_as_bytes(words: &[u64]) -> std::borrow::Cow<'_, [u8]> {
    // SAFETY: u64 has no padding, any byte pattern is a valid u8, and the
    // slice covers exactly the words' memory.
    std::borrow::Cow::Borrowed(unsafe {
        std::slice::from_raw_parts(words.as_ptr().cast::<u8>(), std::mem::size_of_val(words))
    })
}

#[cfg(not(target_endian = "little"))]
pub(super) fn words_as_bytes(words: &[u64]) -> std::borrow::Cow<'_, [u8]> {
    std::borrow::Cow::Owned(words.iter().flat_map(|w| w.to_le_bytes()).collect())
}
