//! Hash-index checkpoint persistence (`RASTERHT` v1 buffered and `RASTERH2` v2
//! 4 KiB sector-aligned `O_DIRECT` formats) and shared header decoding.

#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub(crate) mod async_uring;
pub(crate) mod stream;

use crate::common::checksum::{Crc32c, combine_part_crcs};
use crate::common::observe;
use crate::device::aligned_buf::{AlignedBuf, UninitAlignedBuf};
use crate::device::piece_io::apply_linux_direct_flag;
use crate::device::segment_cache::{parent_dir, read_exact_at, sync_dir, write_all_at};
use crate::index::bucket::{Bucket, ENTRIES, Entry, RESERVED_BIT, Resolve, resolved};
use crate::index::table::Table;
use crate::types::address::Address;
use crate::types::record::FIRST_VALID_OFFSET;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::Ordering;

pub(crate) const CHECKPOINT_MAGIC: u64 = 0x5241_5354_4552_4854; // "RASTERHT"
pub(crate) const CHECKPOINT_MAGIC_V2: u64 = 0x5241_5354_4552_4832; // "RASTERH2"
pub(crate) const HEADER_SIZE_V2: usize = 4096;

/// Validated `ht.dat` header decoded identically by live recovery, `HashIndex`
/// table resizing, and offline streaming inspection (`verify_ht_stream`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HtHeader {
    pub(crate) magic: u64,
    pub(crate) format: &'static str,
    pub(crate) header_size: u64,
    pub(crate) buckets: u64,
    pub(crate) parts: usize,
}

impl HtHeader {
    /// Decodes and validates a `RASTERHT` (v1) or `RASTERH2` (v2) header from
    /// `reader`, checking magic, zero v2 padding, bucket/part geometry, and exact
    /// file length against `actual_len`.
    pub(crate) fn decode<R: Read>(reader: &mut R, actual_len: u64) -> io::Result<Self> {
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        let mut header = [0u8; 24];
        reader.read_exact(&mut header)?;
        let word = |bytes: &[u8], i: usize| {
            u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
        };
        let magic = word(&header, 0);
        let (format, header_size) = if magic == CHECKPOINT_MAGIC_V2 {
            let mut pad = [0u8; HEADER_SIZE_V2 - 24];
            reader.read_exact(&mut pad)?;
            if pad.iter().any(|&b| b != 0) {
                return Err(invalid("non-zero v2 index checkpoint header padding"));
            }
            ("v2 (RASTERH2)", HEADER_SIZE_V2 as u64)
        } else if magic == CHECKPOINT_MAGIC {
            ("v1 (RASTERHT)", 24u64)
        } else {
            return Err(invalid("not an index checkpoint"));
        };
        let buckets = word(&header, 1);
        if buckets == 0 || !buckets.is_power_of_two() {
            return Err(invalid("invalid index checkpoint bucket count"));
        }
        let parts = usize::try_from(word(&header, 2))
            .map_err(|_| invalid("invalid index checkpoint part count"))?;
        if parts == 0 || (parts as u64) > buckets {
            return Err(invalid("invalid index checkpoint part count"));
        }
        let expected_len = buckets
            .checked_mul(64)
            .and_then(|n| n.checked_add(header_size))
            .ok_or_else(|| invalid("index checkpoint size overflow"))?;
        if actual_len < expected_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated index checkpoint",
            ));
        }
        if actual_len > expected_len {
            return Err(invalid("index checkpoint has trailing bytes"));
        }
        if buckets > i32::MAX as u64 {
            return Err(invalid("invalid index checkpoint bucket count"));
        }
        Ok(Self {
            magic,
            format,
            header_size,
            buckets,
            parts,
        })
    }
}

pub(crate) fn part_bucket_range(buckets: u64, part: usize, parts: usize) -> std::ops::Range<u64> {
    let len = buckets as u128;
    let parts = parts as u128;
    let start = (len * part as u128 / parts) as u64;
    let end = (len * (part as u128 + 1) / parts) as u64;
    start..end
}

/// Result of writing a hash-index checkpoint: total overflow buckets written
/// plus combined per-part CRC32C digests for `ht.dat` (body) and `ofb.<p>.dat`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IndexCheckpointSummary {
    pub ofb_count: u64,
    pub ht_crc: u32,
    pub ofb_crc: u32,
}

/// Verification parameters enforced when loading an index checkpoint during
/// recovery.
pub(crate) struct CheckpointVerify<'a> {
    pub expected_table_size: u64,
    pub expected_ofb_count: u64,
    pub expected_ht_crc: u32,
    pub expected_ofb_crc: u32,
    pub final_address: Address,
    pub valid_record_boundary: &'a dyn Fn(Address) -> bool,
}

#[inline(always)]
fn validate_loaded_entry(raw: u64, verify: Option<&CheckpointVerify<'_>>) -> io::Result<u64> {
    let entry = Entry(raw);
    if entry.unused() || entry.tentative() {
        return Ok(0);
    }
    if let Some(v) = verify {
        if raw & RESERVED_BIT != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt index entry reserved bit",
            ));
        }
        let addr = entry.address();
        if addr.in_read_cache() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt index entry points into read cache",
            ));
        }
        if addr != Address::INVALID
            && (addr < Address::new(0, FIRST_VALID_OFFSET)
                || !(v.valid_record_boundary)(addr)
                || addr >= v.final_address)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt index entry address out of bounds or unaligned",
            ));
        }
    }
    Ok(raw)
}

pub(crate) fn fill_v2_header(buf: &mut [u8], buckets: u64, parts: usize) {
    buf[..HEADER_SIZE_V2].fill(0);
    for (i, word) in [CHECKPOINT_MAGIC_V2, buckets, parts as u64]
        .into_iter()
        .enumerate()
    {
        buf[i * 8..i * 8 + 8].copy_from_slice(&word.to_le_bytes());
    }
}

#[cfg(all(target_os = "linux", not(miri)))]
fn open_direct_ht(ht: &Path) -> io::Result<Option<File>> {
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
fn open_direct_ht(_ht: &Path) -> io::Result<Option<File>> {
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

    /// Writes a fuzzy checkpoint of the table, attempting `O_DIRECT` v2 sector-aligned
    /// writes on Linux when `direct` is enabled and `buckets >= 64`, falling back
    /// cleanly to buffered v1 on `EINVAL` or unsupported platforms.
    pub(crate) fn write_checkpoint_with_direct(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
        direct: bool,
    ) -> io::Result<IndexCheckpointSummary> {
        let parts = self.checkpoint_parts();
        let summary =
            if direct && cfg!(all(target_os = "linux", not(miri))) && self.buckets.len() >= 64 {
                if let Some(ht_file) = self.try_open_direct_v2(ht, parts)? {
                    self.write_checkpoint_v2_parts(&ht_file, ofb, parts, resolve)?
                } else {
                    observe::trace_warn!(
                        path = ?ht,
                        "O_DIRECT v2 index checkpoint unavailable; falling back to buffered v1"
                    );
                    self.write_checkpoint_v1(ht, ofb, parts, resolve)?
                }
            } else {
                self.write_checkpoint_v1(ht, ofb, parts, resolve)?
            };
        sync_parent_dirs(ht, ofb)?;
        Ok(summary)
    }

    pub(super) fn try_open_direct_v2(&self, ht: &Path, parts: usize) -> io::Result<Option<File>> {
        let Some(file) = open_direct_ht(ht)? else {
            return Ok(None);
        };
        let mut header = AlignedBuf::new_direct(HEADER_SIZE_V2);
        let bytes = header.as_mut_prefix(HEADER_SIZE_V2);
        fill_v2_header(bytes, self.buckets(), parts);
        match write_all_at(&file, bytes, 0) {
            Ok(()) => Ok(Some(file)),
            Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub(crate) fn write_checkpoint_v2_parts(
        &self,
        ht: &File,
        ofb: &Path,
        parts: usize,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
        const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;
        let part_len = self.buckets.len() / parts;
        let buf_bytes = (part_len.min(DIRECT_CHUNK_BUCKETS) * 64).max(HEADER_SIZE_V2);

        // Declare `bufs` strictly before any async `DirectWriter` so `DirectWriter::drop`
        // drains all in-flight kernel writes before `bufs` are deallocated.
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

        let mut total = 0u64;
        let mut ht_part_crcs = Vec::with_capacity(parts);
        let mut ofb_part_crcs = Vec::with_capacity(parts);
        for part in 0..parts {
            let mut ofb_out = File::create(Self::overflow_path(ofb, part))?;
            let range = self.part_range(part, parts);
            let mut overflow = Vec::new();
            let mut count = 0u64;
            let mut index = range.start;
            let mut part_ht_crc = Crc32c::new();
            let mut part_ofb_crc = Crc32c::new();

            for chunk in self.buckets[range].chunks(DIRECT_CHUNK_BUCKETS) {
                let byte_len = chunk.len() * 64;
                let offset = HEADER_SIZE_V2 as u64 + index as u64 * 64;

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
                        &mut count,
                        &mut overflow,
                    );
                    // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                    let slice = unsafe { bufs[slot].as_slice_init(byte_len) };
                    part_ht_crc.update(slice);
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
                        &mut count,
                        &mut overflow,
                    );
                    // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                    let slice = unsafe { bufs[0].as_slice_init(byte_len) };
                    part_ht_crc.update(slice);
                    write_all_at(ht, slice, offset)?;
                }

                #[cfg(not(all(target_os = "linux", feature = "io_uring", not(miri))))]
                {
                    Self::encode_chunk_direct(
                        chunk,
                        &mut bufs[0],
                        resolve,
                        &mut count,
                        &mut overflow,
                    );
                    // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                    let slice = unsafe { bufs[0].as_slice_init(byte_len) };
                    part_ht_crc.update(slice);
                    write_all_at(ht, slice, offset)?;
                }

                index += chunk.len();
                if overflow.len() >= OFB_FLUSH_WORDS {
                    let ofb_bytes = words_as_bytes(&overflow);
                    part_ofb_crc.update(&ofb_bytes);
                    ofb_out.write_all(&ofb_bytes)?;
                    overflow.clear();
                }
            }

            if !overflow.is_empty() {
                let ofb_bytes = words_as_bytes(&overflow);
                part_ofb_crc.update(&ofb_bytes);
                ofb_out.write_all(&ofb_bytes)?;
            }
            ofb_out.sync_all()?;
            ht_part_crcs.push(part_ht_crc.finalize());
            ofb_part_crcs.push(part_ofb_crc.finalize());
            total += count;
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

        ht.sync_all()?;
        Ok(IndexCheckpointSummary {
            ofb_count: total,
            ht_crc: combine_part_crcs(&ht_part_crcs),
            ofb_crc: combine_part_crcs(&ofb_part_crcs),
        })
    }

    fn write_checkpoint_v1(
        &self,
        ht: &Path,
        ofb: &Path,
        parts: usize,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        let ht_file = File::create(ht)?;
        let mut header = Vec::with_capacity(24);
        for word in [CHECKPOINT_MAGIC, self.buckets(), parts as u64] {
            header.extend_from_slice(&word.to_le_bytes());
        }
        write_all_at(&ht_file, &header, 0)?;
        let mut total = 0u64;
        let mut ht_part_crcs = Vec::with_capacity(parts);
        let mut ofb_part_crcs = Vec::with_capacity(parts);
        for part in 0..parts {
            let (count, ht_crc, ofb_crc) = self.write_part_v1(
                &ht_file,
                &Self::overflow_path(ofb, part),
                part,
                parts,
                resolve,
            )?;
            total += count;
            ht_part_crcs.push(ht_crc);
            ofb_part_crcs.push(ofb_crc);
        }
        ht_file.sync_all()?;
        Ok(IndexCheckpointSummary {
            ofb_count: total,
            ht_crc: combine_part_crcs(&ht_part_crcs),
            ofb_crc: combine_part_crcs(&ofb_part_crcs),
        })
    }

    pub(crate) fn checkpoint_parts(&self) -> usize {
        (self.buckets.len() >> 16).clamp(1, 8)
    }

    pub(super) fn part_range(&self, part: usize, parts: usize) -> std::ops::Range<usize> {
        let len = self.buckets.len() as u128;
        let parts = parts as u128;
        let start = (len * part as u128 / parts) as usize;
        let end = (len * (part as u128 + 1) / parts) as usize;
        start..end
    }

    pub(super) fn overflow_path(ofb: &Path, part: usize) -> std::path::PathBuf {
        let stem = ofb.file_stem().and_then(|s| s.to_str()).unwrap_or("ofb");
        ofb.with_file_name(format!("{stem}.{part}.dat"))
    }

    #[inline(always)]
    fn encode_bucket(
        bucket: &Bucket,
        resolve: Option<Resolve<'_>>,
        has_next: bool,
        count: &mut u64,
    ) -> [u64; ENTRIES + 1] {
        let mut words = [0u64; ENTRIES + 1];
        if let Some(resolve) = resolve {
            for (word, atomic) in words[..ENTRIES].iter_mut().zip(&bucket.entries) {
                *word = resolved(Entry(atomic.load(Ordering::Acquire)), resolve).0;
            }
        } else {
            for (word, atomic) in words[..ENTRIES].iter_mut().zip(&bucket.entries) {
                *word = atomic.load(Ordering::Relaxed);
            }
        }
        if has_next {
            *count += 1;
            words[ENTRIES] = *count;
        }
        words
    }

    #[inline(always)]
    fn collect_bucket_chain(
        bucket: &Bucket,
        resolve: Option<Resolve<'_>>,
        count: &mut u64,
        overflow: &mut Vec<u64>,
    ) -> [u64; ENTRIES + 1] {
        let mut next = Self::next(bucket);
        let primary = Self::encode_bucket(bucket, resolve, next.is_some(), count);
        while let Some(ov) = next {
            next = Self::next(ov);
            let words = Self::encode_bucket(ov, resolve, next.is_some(), count);
            overflow.extend_from_slice(&words);
        }
        primary
    }

    pub(super) fn encode_chunk_direct(
        chunk: &[Bucket],
        buf: &mut UninitAlignedBuf,
        resolve: Option<Resolve<'_>>,
        count: &mut u64,
        overflow: &mut Vec<u64>,
    ) {
        #[cfg(target_endian = "little")]
        {
            const BUCKET_WORDS: usize = ENTRIES + 1;
            let dst = buf.as_mut_uninit_u64_slice(chunk.len() * BUCKET_WORDS);
            if let Some(resolve) = resolve {
                for (slot, bucket) in dst.as_chunks_mut::<BUCKET_WORDS>().0.iter_mut().zip(chunk) {
                    let words = Self::collect_bucket_chain(bucket, Some(resolve), count, overflow);
                    for (dst_w, word) in slot.iter_mut().zip(words) {
                        dst_w.write(word);
                    }
                }
            } else {
                for (slot, bucket) in dst.as_chunks_mut::<BUCKET_WORDS>().0.iter_mut().zip(chunk) {
                    for (dst_w, atomic) in slot[..ENTRIES].iter_mut().zip(&bucket.entries) {
                        dst_w.write(atomic.load(Ordering::Relaxed));
                    }
                    let mut next = Self::next(bucket);
                    if next.is_some() {
                        *count += 1;
                        slot[ENTRIES].write(*count);
                        while let Some(ov) = next {
                            next = Self::next(ov);
                            let words = Self::encode_bucket(ov, None, next.is_some(), count);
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
                let words = Self::collect_bucket_chain(bucket, resolve, count, overflow);
                for (dst, word) in slot.as_chunks_mut::<8>().0.iter_mut().zip(words) {
                    for (dst_b, byte) in dst.iter_mut().zip(word.to_le_bytes()) {
                        dst_b.write(byte);
                    }
                }
            }
        }
    }

    fn write_part_v1(
        &self,
        ht: &File,
        ofb: &Path,
        part: usize,
        parts: usize,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<(u64, u32, u32)> {
        const BUFFERED_CHUNK_BUCKETS: usize = 1 << 14;
        const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;

        let mut ofb_out = File::create(ofb)?;
        let range = self.part_range(part, parts);
        let mut main = Vec::with_capacity(BUFFERED_CHUNK_BUCKETS * 8);
        let mut overflow = Vec::new();
        let mut count = 0u64;
        let mut index = range.start;
        let mut part_ht_crc = Crc32c::new();
        let mut part_ofb_crc = Crc32c::new();
        for chunk in self.buckets[range].chunks(BUFFERED_CHUNK_BUCKETS) {
            main.clear();
            for bucket in chunk {
                let words = Self::collect_bucket_chain(bucket, resolve, &mut count, &mut overflow);
                main.extend_from_slice(&words);
            }
            let main_bytes = words_as_bytes(&main);
            part_ht_crc.update(&main_bytes);
            write_all_at(ht, &main_bytes, 24 + index as u64 * 64)?;
            index += chunk.len();
            if overflow.len() >= OFB_FLUSH_WORDS {
                let ofb_bytes = words_as_bytes(&overflow);
                part_ofb_crc.update(&ofb_bytes);
                ofb_out.write_all(&ofb_bytes)?;
                overflow.clear();
            }
        }
        if !overflow.is_empty() {
            let ofb_bytes = words_as_bytes(&overflow);
            part_ofb_crc.update(&ofb_bytes);
            ofb_out.write_all(&ofb_bytes)?;
        }
        ofb_out.sync_all()?;
        Ok((count, part_ht_crc.finalize(), part_ofb_crc.finalize()))
    }

    pub(crate) fn read_checkpoint_with_verify(
        &self,
        ht: &Path,
        ofb: &Path,
        verify: Option<&CheckpointVerify<'_>>,
    ) -> io::Result<()> {
        use std::io::Read;
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        let ht_path = ht;
        let mut ht = File::open(ht_path)?;
        let actual_len = ht.metadata()?.len();
        let hdr = HtHeader::decode(&mut ht, actual_len)?;
        if hdr.buckets != self.buckets() {
            return Err(invalid("index checkpoint has a different bucket count"));
        }
        let magic = hdr.magic;
        let parts = hdr.parts;
        let word = |bytes: &[u8], i: usize| {
            u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
        };
        let load_bytes = |bucket: &Bucket, bytes: &[u8]| -> io::Result<bool> {
            for (i, atomic) in bucket.entries.iter().enumerate() {
                let validated = validate_loaded_entry(word(bytes, i), verify)?;
                atomic.store(validated, Ordering::Relaxed);
            }
            Ok(word(bytes, ENTRIES) != 0)
        };
        let open_ofb = |part: usize| -> io::Result<Option<io::BufReader<File>>> {
            let file = File::open(Self::overflow_path(ofb, part))?;
            if file.metadata()?.len() == 0 {
                Ok(None)
            } else {
                Ok(Some(io::BufReader::with_capacity(1 << 20, file)))
            }
        };
        let mut overflow = [0u8; 64];
        let mut ht_combined_crc = Crc32c::new();
        let mut ofb_combined_crc = Crc32c::new();
        let mut ofb_total = 0u64;

        // On Linux, read v2 sector-aligned `ht.dat` using `O_DIRECT` in 4 MiB chunks
        // to avoid cold page-cache misses and double copies after direct checkpoints.
        if magic == CHECKPOINT_MAGIC_V2
            && cfg!(all(target_os = "linux", not(miri)))
            && self.buckets.len() >= 64
            && self.buckets.len().is_multiple_of(parts)
            && (self.buckets.len() / parts).is_multiple_of(64)
            && let Some(direct_ht) = open_direct_ht_read(ht_path)?
        {
            const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
            let part_len = self.buckets.len() / parts;
            let buf_bytes = (part_len.min(DIRECT_CHUNK_BUCKETS) * 64).max(HEADER_SIZE_V2);
            let mut direct_buf = AlignedBuf::new_direct(buf_bytes);
            let mut direct_failed = false;
            let mut offset = HEADER_SIZE_V2 as u64;
            'parts: for part in 0..parts {
                let mut ofb_reader = open_ofb(part)?;
                let mut part_ht_crc = Crc32c::new();
                let mut part_ofb_crc = Crc32c::new();
                for buckets in
                    self.buckets[self.part_range(part, parts)].chunks(DIRECT_CHUNK_BUCKETS)
                {
                    let byte_len = buckets.len() * 64;
                    let slice = direct_buf.as_mut_prefix(byte_len);
                    match read_exact_at(&direct_ht, slice, offset) {
                        Ok(()) => {}
                        Err(err)
                            if offset == HEADER_SIZE_V2 as u64
                                && err.kind() == io::ErrorKind::InvalidInput =>
                        {
                            observe::trace_warn!(
                                path = ?ht_path,
                                error = %err,
                                "O_DIRECT index checkpoint read rejected; falling back to buffered read"
                            );
                            direct_failed = true;
                            break 'parts;
                        }
                        Err(err) => return Err(err),
                    }
                    part_ht_crc.update(slice);
                    offset += byte_len as u64;
                    #[cfg(target_endian = "little")]
                    {
                        const BUCKET_WORDS: usize = ENTRIES + 1;
                        let words = direct_buf.as_u64_slice(buckets.len() * BUCKET_WORDS);
                        for (bucket, w) in buckets.iter().zip(words.as_chunks::<BUCKET_WORDS>().0) {
                            for (i, atomic) in bucket.entries.iter().enumerate() {
                                let validated = validate_loaded_entry(w[i], verify)?;
                                atomic.store(validated, Ordering::Relaxed);
                            }
                            let mut current = bucket;
                            let mut has_next = w[ENTRIES] != 0;
                            while has_next {
                                let Some(reader) = ofb_reader.as_mut() else {
                                    return Err(invalid("missing overflow bucket"));
                                };
                                reader
                                    .read_exact(&mut overflow)
                                    .map_err(|_| invalid("missing overflow bucket"))?;
                                part_ofb_crc.update(&overflow);
                                ofb_total += 1;
                                current = self
                                    .append_bucket(current)
                                    .expect("checkpoint recovery runs without concurrent GC");
                                has_next = load_bytes(current, &overflow)?;
                            }
                        }
                    }
                    #[cfg(not(target_endian = "little"))]
                    {
                        for (bucket, bytes) in buckets.iter().zip(slice.as_chunks::<64>().0) {
                            let mut current = bucket;
                            let mut has_next = load_bytes(current, bytes)?;
                            while has_next {
                                let Some(reader) = ofb_reader.as_mut() else {
                                    return Err(invalid("missing overflow bucket"));
                                };
                                reader
                                    .read_exact(&mut overflow)
                                    .map_err(|_| invalid("missing overflow bucket"))?;
                                part_ofb_crc.update(&overflow);
                                ofb_total += 1;
                                current = self
                                    .append_bucket(current)
                                    .expect("checkpoint recovery runs without concurrent GC");
                                has_next = load_bytes(current, &overflow)?;
                            }
                        }
                    }
                }
                if let Some(reader) = ofb_reader.as_mut() {
                    let mut extra = [0u8; 1];
                    if reader.read(&mut extra)? != 0 {
                        return Err(invalid("trailing bytes in overflow bucket file"));
                    }
                }
                ht_combined_crc.update(&part_ht_crc.finalize().to_le_bytes());
                ofb_combined_crc.update(&part_ofb_crc.finalize().to_le_bytes());
            }
            if !direct_failed {
                return Self::check_checkpoint_verify(
                    verify,
                    ofb_total,
                    ht_combined_crc.finalize(),
                    ofb_combined_crc.finalize(),
                );
            }
            ht_combined_crc = Crc32c::new();
            ofb_combined_crc = Crc32c::new();
            ofb_total = 0;
        }

        const CHUNK_BUCKETS: usize = 1 << 14;
        let mut chunk = vec![0u8; CHUNK_BUCKETS * 64];
        for part in 0..parts {
            let mut ofb_reader = open_ofb(part)?;
            let mut part_ht_crc = Crc32c::new();
            let mut part_ofb_crc = Crc32c::new();
            for buckets in self.buckets[self.part_range(part, parts)].chunks(CHUNK_BUCKETS) {
                let bytes = &mut chunk[..buckets.len() * 64];
                ht.read_exact(bytes)?;
                part_ht_crc.update(bytes);
                for (bucket, bytes) in buckets.iter().zip(bytes.as_chunks::<64>().0) {
                    let mut current = bucket;
                    let mut has_next = load_bytes(current, bytes)?;
                    while has_next {
                        let Some(reader) = ofb_reader.as_mut() else {
                            return Err(invalid("missing overflow bucket"));
                        };
                        reader
                            .read_exact(&mut overflow)
                            .map_err(|_| invalid("missing overflow bucket"))?;
                        part_ofb_crc.update(&overflow);
                        ofb_total += 1;
                        current = self
                            .append_bucket(current)
                            .expect("checkpoint recovery runs without concurrent GC");
                        has_next = load_bytes(current, &overflow)?;
                    }
                }
            }
            if let Some(reader) = ofb_reader.as_mut() {
                let mut extra = [0u8; 1];
                if reader.read(&mut extra)? != 0 {
                    return Err(invalid("trailing bytes in overflow bucket file"));
                }
            }
            ht_combined_crc.update(&part_ht_crc.finalize().to_le_bytes());
            ofb_combined_crc.update(&part_ofb_crc.finalize().to_le_bytes());
        }
        Self::check_checkpoint_verify(
            verify,
            ofb_total,
            ht_combined_crc.finalize(),
            ofb_combined_crc.finalize(),
        )
    }

    fn check_checkpoint_verify(
        verify: Option<&CheckpointVerify<'_>>,
        ofb_total: u64,
        ht_crc: u32,
        ofb_crc: u32,
    ) -> io::Result<()> {
        let Some(v) = verify else {
            return Ok(());
        };
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        if ofb_total != v.expected_ofb_count {
            return Err(invalid("overflow bucket count mismatch"));
        }
        if ht_crc != v.expected_ht_crc {
            return Err(invalid("index ht.dat checksum mismatch"));
        }
        if ofb_crc != v.expected_ofb_crc {
            return Err(invalid("index ofb checksum mismatch"));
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
