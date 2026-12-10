//! Cooperative asynchronous `O_DIRECT` + `io_uring` hash-index checkpointing
//! (`AsyncDirectIndexCheckpoint`).

use super::{HEADER_SIZE_V2, IndexCheckpointSummary, sync_parent_dirs, words_as_bytes};
use crate::common::checksum::{Crc32c, combine_part_crcs};
use crate::device::aligned_buf::UninitAlignedBuf;
use crate::device::io_uring::DirectWriter;
use crate::index::bucket::Resolve;
use crate::index::table::Table;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

/// Incremental, zero-thread asynchronous `O_DIRECT` + `io_uring` index
/// checkpoint state polled cooperatively from `FasterKvCore::index_checkpoint_complete`.
///
/// Keeps worker threads serving user operations during `Phase::IndexCheckpoint`
/// instead of blocking one worker for the full duration of `ht.dat` writes and `fsync`.
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub(crate) struct AsyncDirectIndexCheckpoint {
    // Declared FIRST so `DirectWriter::drop` drains all in-flight kernel SQEs/CQEs
    // before `bufs` and `ht_file` are dropped.
    writer: DirectWriter,
    bufs: [UninitAlignedBuf; 2],
    pending: [Option<(u64, usize)>; 2],
    ht_file: File,
    ht_path: std::path::PathBuf,
    ofb_path: std::path::PathBuf,
    parts: usize,
    part: usize,
    part_end: usize,
    next_bucket: usize,
    ofb_file: Option<File>,
    ofb_count: u64,
    ofb_total: u64,
    overflow: Vec<u64>,
    part_ht_crc: Crc32c,
    part_ofb_crc: Crc32c,
    ht_part_crcs: Vec<u32>,
    ofb_part_crcs: Vec<u32>,
    fsync_submitted: bool,
}

#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
impl AsyncDirectIndexCheckpoint {
    const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
    const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;
    const FSYNC_SLOT_ID: u64 = u64::MAX;

    pub(crate) fn start(
        table: &Table,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<Option<Self>> {
        use std::os::fd::AsRawFd;
        if table.buckets.len() < 64 {
            return Ok(None);
        }
        let parts = table.checkpoint_parts();
        let Some(ht_file) = table.try_open_direct_v2(ht, parts)? else {
            return Ok(None);
        };
        let Ok(writer) = DirectWriter::new(ht_file.as_raw_fd()) else {
            return Ok(None);
        };
        let part_len = table.buckets.len() / parts;
        let buf_bytes = (part_len.min(Self::DIRECT_CHUNK_BUCKETS) * 64).max(HEADER_SIZE_V2);
        let bufs = [
            UninitAlignedBuf::new_direct(buf_bytes),
            UninitAlignedBuf::new_direct(buf_bytes),
        ];
        let mut state = Self {
            writer,
            bufs,
            pending: [None; 2],
            ht_file,
            ht_path: ht.to_path_buf(),
            ofb_path: ofb.to_path_buf(),
            parts,
            part: 0,
            part_end: 0,
            next_bucket: 0,
            ofb_file: None,
            ofb_count: 0,
            ofb_total: 0,
            overflow: Vec::new(),
            part_ht_crc: Crc32c::new(),
            part_ofb_crc: Crc32c::new(),
            ht_part_crcs: Vec::with_capacity(parts),
            ofb_part_crcs: Vec::with_capacity(parts),
            fsync_submitted: false,
        };
        state.fill_slots(table, resolve)?;
        Ok(Some(state))
    }

    pub(crate) fn poll_step(
        &mut self,
        table: &Table,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<Option<IndexCheckpointSummary>> {
        use std::os::unix::fs::FileExt;
        while let Some((done_id, res)) = self.writer.try_complete_one()? {
            if done_id == Self::FSYNC_SLOT_ID {
                sync_parent_dirs(&self.ht_path, &self.ofb_path)?;
                return Ok(Some(IndexCheckpointSummary {
                    ofb_count: self.ofb_total,
                    ht_crc: combine_part_crcs(&self.ht_part_crcs),
                    ofb_crc: combine_part_crcs(&self.ofb_part_crcs),
                }));
            }
            if res == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero));
            }
            let done_slot = done_id as usize;
            if let Some((done_off, done_len)) = self.pending[done_slot].take() {
                if res > done_len {
                    return Err(io::Error::other(
                        "io_uring direct index write exceeded requested length",
                    ));
                }
                if res < done_len {
                    // SAFETY: `encode_chunk_direct` initialized `0..done_len` before submission.
                    let slice = unsafe { self.bufs[done_slot].as_slice_init(done_len) };
                    self.ht_file
                        .write_all_at(&slice[res..], done_off + res as u64)?;
                }
            }
        }
        if !self.fsync_submitted {
            self.fill_slots(table, resolve)?;
            if self.part >= self.parts && self.writer.in_flight() == 0 {
                self.writer.submit_fsync(Self::FSYNC_SLOT_ID)?;
                self.fsync_submitted = true;
            }
        }
        Ok(None)
    }

    fn fill_slots(&mut self, table: &Table, resolve: Option<Resolve<'_>>) -> io::Result<()> {
        while self.part < self.parts {
            let Some(slot) = self.pending.iter().position(Option::is_none) else {
                break;
            };
            if self.ofb_file.is_none() {
                let ofb_out = File::create(Table::overflow_path(&self.ofb_path, self.part))?;
                let range = table.part_range(self.part, self.parts);
                self.next_bucket = range.start;
                self.part_end = range.end;
                self.ofb_count = 0;
                self.overflow.clear();
                self.part_ht_crc = Crc32c::new();
                self.part_ofb_crc = Crc32c::new();
                self.ofb_file = Some(ofb_out);
            }
            let chunk_end = (self.next_bucket + Self::DIRECT_CHUNK_BUCKETS).min(self.part_end);
            let chunk = &table.buckets[self.next_bucket..chunk_end];
            let byte_len = chunk.len() * 64;
            let offset = HEADER_SIZE_V2 as u64 + self.next_bucket as u64 * 64;
            Table::encode_chunk_direct(
                chunk,
                &mut self.bufs[slot],
                resolve,
                &mut self.ofb_count,
                &mut self.overflow,
            );
            // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
            let slice = unsafe { self.bufs[slot].as_slice_init(byte_len) };
            self.part_ht_crc.update(slice);
            let ptr = slice.as_ptr();
            // SAFETY: `self.writer` is declared before `self.bufs` so drop drains
            // all in-flight writes before `self.bufs` is freed; `self.pending[slot]`
            // prevents reusing `self.bufs[slot]` until the matching CQE arrives.
            unsafe {
                self.writer
                    .submit_write(offset, ptr, byte_len, slot as u64)?;
            }
            self.pending[slot] = Some((offset, byte_len));
            self.next_bucket = chunk_end;

            if self.overflow.len() >= Self::OFB_FLUSH_WORDS
                && let Some(ofb_out) = self.ofb_file.as_mut()
            {
                let ofb_bytes = words_as_bytes(&self.overflow);
                self.part_ofb_crc.update(&ofb_bytes);
                ofb_out.write_all(&ofb_bytes)?;
                self.overflow.clear();
            }
            if self.next_bucket >= self.part_end {
                if let Some(mut ofb_out) = self.ofb_file.take() {
                    if !self.overflow.is_empty() {
                        let ofb_bytes = words_as_bytes(&self.overflow);
                        self.part_ofb_crc.update(&ofb_bytes);
                        ofb_out.write_all(&ofb_bytes)?;
                        self.overflow.clear();
                    }
                    ofb_out.sync_all()?;
                }
                self.ht_part_crcs.push(self.part_ht_crc.finalize());
                self.ofb_part_crcs.push(self.part_ofb_crc.finalize());
                self.ofb_total += self.ofb_count;
                self.part += 1;
            }
        }
        Ok(())
    }
}
