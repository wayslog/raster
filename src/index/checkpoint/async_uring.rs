//! Cooperative asynchronous `O_DIRECT` + `io_uring` hash-index checkpointing
//! (`AsyncDirectIndexCheckpoint`) writing C++ FASTER-compatible headerless
//! `ht.dat` and single sparse 64 MiB-slab `ofb.dat`.

use super::{
    IndexCheckpointSummary, finalize_sparse_ofb, open_direct_ht, sync_parent_dirs, words_as_bytes,
};
use crate::device::aligned_buf::UninitAlignedBuf;
use crate::device::io_uring::DirectWriter;
use crate::index::bucket::Resolve;
use crate::index::table::Table;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

/// Incremental, zero-thread asynchronous `O_DIRECT` + `io_uring` index
/// checkpoint state polled cooperatively from `FasterKvCore::index_checkpoint_complete`.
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
    total_buckets: usize,
    next_bucket: usize,
    ofb_file: File,
    /// `MallocFixedPageSize` slot counter: starts at `1` because slot `0` is the null pointer.
    ofb_slots: u64,
    overflow: Vec<u64>,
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
        // Require 4 KiB multiple (`64 * 64 == 4096`) for `O_DIRECT` writes.
        if table.buckets.len() < 64 {
            return Ok(None);
        }
        let Some(ht_file) = open_direct_ht(ht)? else {
            return Ok(None);
        };
        let Ok(writer) = DirectWriter::new(ht_file.as_raw_fd()) else {
            return Ok(None);
        };
        let mut ofb_file = File::create(ofb)?;
        // Slot 0 in `ofb.dat` is reserved as the null `FixedPageAddress(0)`.
        ofb_file.write_all(&[0u8; 64])?;

        let buf_bytes = (table.buckets.len().min(Self::DIRECT_CHUNK_BUCKETS) * 64).max(4096);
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
            total_buckets: table.buckets.len(),
            next_bucket: 0,
            ofb_file,
            ofb_slots: 1,
            overflow: Vec::new(),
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
                    num_ht_bytes: (self.total_buckets as u64) * 64,
                    num_ofb_bytes: self.ofb_slots * 64,
                    ofb_count: self.ofb_slots,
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
            if self.next_bucket >= self.total_buckets && self.writer.in_flight() == 0 {
                if !self.overflow.is_empty() {
                    let ofb_bytes = words_as_bytes(&self.overflow);
                    self.ofb_file.write_all(&ofb_bytes)?;
                    self.overflow.clear();
                }
                finalize_sparse_ofb(&self.ofb_file, self.ofb_slots)?;
                self.writer.submit_fsync(Self::FSYNC_SLOT_ID)?;
                self.fsync_submitted = true;
            }
        }
        Ok(None)
    }

    fn fill_slots(&mut self, table: &Table, resolve: Option<Resolve<'_>>) -> io::Result<()> {
        while self.next_bucket < self.total_buckets {
            let Some(slot) = self.pending.iter().position(Option::is_none) else {
                break;
            };
            let chunk_end = (self.next_bucket + Self::DIRECT_CHUNK_BUCKETS).min(self.total_buckets);
            let chunk = &table.buckets[self.next_bucket..chunk_end];
            let byte_len = chunk.len() * 64;
            let offset = self.next_bucket as u64 * 64;
            let mut allocated = self.ofb_slots - 1;
            Table::encode_chunk_direct(
                chunk,
                &mut self.bufs[slot],
                resolve,
                &mut allocated,
                &mut self.overflow,
            );
            self.ofb_slots = allocated + 1;
            // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
            let slice = unsafe { self.bufs[slot].as_slice_init(byte_len) };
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

            if self.overflow.len() >= Self::OFB_FLUSH_WORDS {
                let ofb_bytes = words_as_bytes(&self.overflow);
                self.ofb_file.write_all(&ofb_bytes)?;
                self.overflow.clear();
            }
        }
        Ok(())
    }
}
