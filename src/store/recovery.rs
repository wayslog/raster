//! Recovery from a CPR checkpoint (FASTER `Recover`, `RecoverFromPage`,
//! `RestoreHybridLog`, `ContinueSession`).
use super::session::Session;
use super::state::{Action, Phase, SystemState, is_next_record_version};
use super::{FasterKv, FasterKvCore};
use crate::codec::{IndexMetadata, LogMetadata, SessionRecord};
use crate::device::SECTOR;
use crate::device::aligned_buf::AlignedBuf;
use crate::index::CheckpointVerify;
use crate::log::FIRST_VALID_OFFSET;
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::kv::{Key, Value};
use crate::types::record::Layout;
use crate::types::record::page_frame::{RawFrameStep, decode_raw_frame};
use crate::types::status::Status;
use std::sync::mpsc;

/// What a successful recovery restored.
#[derive(Clone, Debug)]
pub struct RecoveryInfo {
    /// Version of the recovered checkpoint; the store continues at `version + 1`.
    pub version: u32,
    /// Sessions that can resume with `continue_session`.
    pub sessions: Vec<Guid>,
}

type ReplayUpdate<'a> = dyn FnMut(u64, Address) -> Result<(), Status> + 'a;

impl<K: Key, V: Value> FasterKv<K, V> {
    /// Restores a freshly created store, built on the same log device, from
    /// an index checkpoint and a hybrid-log checkpoint with the same version.
    /// Recovery requires exclusive access, including exclusion of scanners.
    ///
    /// ```compile_fail
    /// use raster::{FasterKv, Guid, StoreConfig};
    /// let mut store = FasterKv::<u64, u64>::new(StoreConfig::default());
    /// let session = store.start_session();
    /// let _ = store.recover(Guid::new(), Guid::new());
    /// drop(session);
    /// ```
    ///
    /// ```compile_fail
    /// use raster::{FasterKv, Guid, StoreConfig};
    /// let mut store = FasterKv::<u64, u64>::new(StoreConfig::default());
    /// let scanner = store.scan(store.begin_address(), store.tail_address());
    /// let _ = store.recover(Guid::new(), Guid::new());
    /// drop(scanner);
    /// ```
    /// Returns Aborted for a used log or storage still retained by deferred
    /// work. A failure once index loading starts leaves the store unavailable:
    /// new sessions and recovery retries are rejected. Use a fresh store.
    pub fn recover(&mut self, index_token: Guid, log_token: Guid) -> Result<RecoveryInfo, Status> {
        self.recover_with_index(index_token, log_token, None)
    }

    pub(crate) fn recover_with_index(
        &mut self,
        index_token: Guid,
        log_token: Guid,
        replay: Option<&mut ReplayUpdate<'_>>,
    ) -> Result<RecoveryInfo, Status> {
        let was_running = self.stop_background_compaction();
        let result = self
            .core_mut()
            .recover_with_index(index_token, log_token, replay);
        if was_running && (result.is_ok() || self.inner.state.load().action != Action::Recover) {
            self.start_background_compaction();
        }
        result
    }

    /// Resumes a recovered session and returns it with its persisted serial
    /// number: every operation up to that serial survived the checkpoint.
    ///
    /// Matches C++ FASTER single-store semantics: recovered tokens remain
    /// available until resumed on this instance, and subsequent single-store
    /// checkpoints persist only active participating sessions (use `F2Kv`
    /// if un-resumed sessions must carry forward across joint checkpoints).
    pub fn continue_session(&self, guid: Guid) -> Option<(Session<'_, K, V>, u64)> {
        self.inner.continue_session(guid)
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    pub(crate) fn recover_with_index(
        &mut self,
        index_token: Guid,
        log_token: Guid,
        mut replay: Option<&mut ReplayUpdate<'_>>,
    ) -> Result<RecoveryInfo, Status> {
        let dirs = self.dirs.as_ref().ok_or(Status::IoError)?;
        let index_dir = dirs.index(index_token);
        let log_dir = dirs.log(log_token);
        if !self.hlog.recovery_ready() {
            return Err(Status::Aborted);
        }
        let rest = self.state.load();
        let recovering = rest.start(Action::Recover);
        if rest.phase != Phase::Rest
            || rest.action != Action::None
            || !self.state.compare_exchange(rest, recovering)
        {
            return Err(Status::Aborted);
        }
        let mut index_load_started = false;
        let result = self.recover_inner(index_dir, log_dir, &mut index_load_started, &mut replay);
        let version = result
            .as_ref()
            .map_or(rest.version, |info| info.version.wrapping_add(1));
        // Keeping Action::Recover after a possibly partial index load poisons
        // this store through the existing session and action admission checks.
        if result.is_ok() || !index_load_started {
            self.state.store(SystemState::rest(version));
        }
        result
    }

    fn recover_inner(
        &mut self,
        index_dir: std::path::PathBuf,
        log_dir: std::path::PathBuf,
        index_load_started: &mut bool,
        replay: &mut Option<&mut ReplayUpdate<'_>>,
    ) -> Result<RecoveryInfo, Status> {
        let meta_err = |err: std::io::Error| {
            if err.kind() == std::io::ErrorKind::InvalidData {
                Status::Corruption
            } else {
                Status::IoError
            }
        };
        let index_meta = IndexMetadata::read(&index_dir).map_err(meta_err)?;
        let log_meta = LogMetadata::read(&log_dir).map_err(meta_err)?;
        if index_meta.version != log_meta.version {
            return Err(Status::Corruption);
        }
        if log_meta.use_snapshot_file
            && (log_meta.flushed_address > log_meta.final_address
                || !self.hlog.valid_address(log_meta.flushed_address))
        {
            return Err(Status::Corruption);
        }
        let begin = index_meta.log_begin_address;
        let start = index_meta.checkpoint_start_address;
        let end = log_meta.final_address;
        if ![begin, start, end]
            .into_iter()
            .all(|address| self.hlog.valid_record_boundary(address))
            || begin < Address::new(0, FIRST_VALID_OFFSET)
            || begin > start
            || start > end
        {
            return Err(Status::Corruption);
        }
        let artifact_err = |err: std::io::Error| match err.kind() {
            std::io::ErrorKind::InvalidData
            | std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::NotFound => Status::Corruption,
            _ => Status::IoError,
        };
        let snapshot_source = if log_meta.use_snapshot_file {
            let file = std::fs::File::open(log_dir.join("snapshot.dat")).map_err(artifact_err)?;
            Some((file, log_meta.flushed_address.page()))
        } else {
            None
        };
        let mut tokens = std::collections::HashMap::new();
        for &guid in &log_meta.sessions {
            let record = SessionRecord::read(&log_dir, guid).map_err(artifact_err)?;
            if record.version != log_meta.version {
                return Err(Status::Corruption);
            }
            tokens.insert(guid, record.serial);
        }
        if tokens.len() != log_meta.sessions.len() {
            return Err(Status::Corruption);
        }
        *index_load_started = true;
        if replay.is_none() {
            if index_meta.num_ht_bytes == 0
                || index_meta.num_ht_bytes != index_meta.table_size.saturating_mul(64)
            {
                return Err(Status::Corruption);
            }
            let valid_boundary = |address| self.hlog.valid_record_boundary(address);
            let verify = CheckpointVerify {
                expected_table_size: index_meta.table_size,
                expected_num_ht_bytes: index_meta.num_ht_bytes,
                expected_num_ofb_bytes: index_meta.num_ofb_bytes,
                expected_ofb_count: index_meta.ofb_count,
                final_address: end,
                valid_record_boundary: &valid_boundary,
            };
            self.index
                .read_checkpoint_verified(
                    &index_dir.join("ht.dat"),
                    &index_dir.join("ofb.dat"),
                    &verify,
                )
                .map_err(artifact_err)?;
        }
        // An empty replay interval has no records to read, even when its
        // address has a nonzero offset in a page that was never written.
        if start < end {
            let mut page = start.page();
            let mut invalidated = false;
            while page <= end.page() && Address::new(page, 0) < end {
                invalidated |= self.recover_page_from(
                    page,
                    start,
                    end,
                    log_meta.version,
                    snapshot_source.as_ref(),
                    replay,
                )?;
                if page == Address::MAX_PAGE {
                    break;
                }
                page += 1;
            }
            if invalidated && snapshot_source.is_none() {
                self.hlog.sync_device().map_err(|_| Status::IoError)?;
            }
        }
        self.restore_hybrid_log_from(index_meta.log_begin_address, end, snapshot_source.as_ref())?;
        self.cpr_start_tail.store(end);
        *self
            .continue_tokens
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = tokens;
        Ok(RecoveryInfo {
            version: log_meta.version,
            sessions: log_meta.sessions,
        })
    }

    /// Reads `[page start, min(page end, end))` from `snapshot.dat` (when
    /// `snapshot` covers `page >= start_page`) or from the backing HLog device.
    fn read_page_prefix_from(
        &self,
        page: u64,
        end: Address,
        snapshot: Option<&(std::fs::File, u64)>,
    ) -> Result<Vec<u8>, Status> {
        let page_start = Address::new(page, 0);
        let limit = if end.page() == page {
            end.offset()
        } else {
            self.hlog.page_size()
        };
        if let Some((file, snap_start_page)) = snapshot
            && page >= *snap_start_page
        {
            let file_offset = (page - *snap_start_page) * self.hlog.page_size();
            let mut buf = vec![0u8; limit as usize];
            crate::device::segment_cache::read_exact_at(file, &mut buf, file_offset).map_err(
                |err| {
                    if err.kind() == std::io::ErrorKind::UnexpectedEof {
                        Status::Corruption
                    } else {
                        Status::IoError
                    }
                },
            )?;
            return Ok(buf);
        }
        let (tx, rx) = mpsc::channel();
        self.hlog.read_async(
            page_start,
            limit as usize,
            Box::new(move |r| drop(tx.send(r))),
        );
        let bytes = rx
            .recv()
            .map_err(|_| Status::IoError)?
            .map_err(|_| Status::IoError)?;
        if bytes.len() != limit as usize {
            return Err(Status::IoError);
        }
        Ok(bytes)
    }

    /// Replays the records of `page` within `[start, end)` into the index and
    /// invalidates records newer than `version` (FASTER `RecoverFromPage`).
    fn recover_page_from(
        &self,
        page: u64,
        start: Address,
        end: Address,
        version: u32,
        snapshot: Option<&(std::fs::File, u64)>,
        replay: &mut Option<&mut ReplayUpdate<'_>>,
    ) -> Result<bool, Status> {
        let mut input = self.read_page_prefix_from(page, end, snapshot)?;
        let align = Layout::<K, V>::RECORD_ALIGN;
        let mut aligned = None;
        let bytes = if input.as_ptr().align_offset(align) == 0 {
            input.as_mut_slice()
        } else {
            let buffer = aligned.insert(AlignedBuf::new_direct(
                input.len().next_multiple_of(SECTOR as usize),
            ));
            buffer.as_mut_slice()[..input.len()].copy_from_slice(&input);
            &mut buffer.as_mut_slice()[..input.len()]
        };
        let mut offset = if start.page() == page {
            start.offset() as usize
        } else {
            0
        };
        if !offset.is_multiple_of(align) {
            return Err(Status::Corruption);
        }
        let mut changed = false;
        let len = bytes.len();
        let base_ptr = bytes.as_mut_ptr();
        loop {
            // SAFETY: `base_ptr` is aligned to `RECORD_ALIGN` over `len` initialized bytes.
            match unsafe { decode_raw_frame::<K, V>(base_ptr, len, &mut offset) } {
                RawFrameStep::Skip { .. } => continue,
                RawFrameStep::EndOfPage { .. } => break,
                RawFrameStep::Corruption => return Err(Status::Corruption),
                RawFrameStep::Record {
                    offset: rec_off,
                    info,
                    record,
                    ..
                } => {
                    let address = Address::new(page, rec_off as u64);
                    if !self.valid_previous(info.previous(), address) {
                        return Err(Status::Corruption);
                    }
                    if !info.invalid() {
                        if !is_next_record_version(info.version(), version)
                            && !info.tombstone()
                            // SAFETY: complete aligned value lies within `bytes`.
                            && !unsafe { V::validate_persisted_ptr(record.value_ptr()) }
                        {
                            return Err(Status::Corruption);
                        }
                        // SAFETY: the complete inline key is available in aligned memory.
                        let hash = unsafe { K::hash_ptr(record.key_ptr()) };
                        if !is_next_record_version(info.version(), version) {
                            if let Some(replay) = replay.as_deref_mut() {
                                replay(hash, address)?;
                            } else {
                                self.index.find_or_create(hash).store(address);
                            }
                        } else {
                            record.set_invalid();
                            changed = true;
                            if info.previous() < start {
                                if let Some(replay) = replay.as_deref_mut() {
                                    replay(hash, info.previous())?;
                                } else if info.previous() == Address::INVALID {
                                    // Clear any existing entry pointing into the invalidated
                                    // v+1 chain without creating a zombie `Address::INVALID` slot.
                                    if let Some(slot) = self.index.find(hash) {
                                        let _ = slot.try_clear();
                                    }
                                } else {
                                    self.index.find_or_create(hash).store(info.previous());
                                }
                            }
                        }
                    }
                }
            }
        }
        if changed && snapshot.is_none() {
            self.write_page_prefix(page, bytes)?;
        }
        Ok(changed)
    }

    fn write_page_prefix(&self, page: u64, bytes: &[u8]) -> Result<(), Status> {
        let mut aligned = AlignedBuf::new_direct(bytes.len().next_multiple_of(SECTOR as usize));
        aligned.as_mut_slice()[..bytes.len()].copy_from_slice(bytes);
        let (tx, rx) = mpsc::channel();
        let data = aligned.as_ptr();
        let len = aligned.len();
        let offset = self.hlog.device_offset(Address::new(page, 0));
        // SAFETY: `aligned` stays alive in the callback until the write ends.
        unsafe {
            self.hlog.write_async(
                offset,
                data,
                len,
                Box::new(move |r| {
                    drop(aligned);
                    drop(tx.send(r));
                }),
            )
        };
        rx.recv()
            .map_err(|_| Status::IoError)?
            .map_err(|_| Status::IoError)
    }

    /// Validates every record header, payload length, `previous` pointer, and
    /// trailing zero padding in a resident page slice before loading it into
    /// the hybrid log. Takes `&mut [u8]` to preserve mutable provenance for
    /// interior-mutable `Value` types (e.g. `AtomicU64`) under Stacked Borrows.
    fn validate_page_bytes(
        &self,
        page: u64,
        start_offset: usize,
        input: &mut [u8],
    ) -> Result<(), Status> {
        validate_page_bytes_raw::<K, V>(page, start_offset, input, |prev, addr| {
            self.valid_previous(prev, addr)
        })
    }

    #[cfg(test)]
    fn restore_hybrid_log(&mut self, begin: Address, tail: Address) -> Result<(), Status> {
        self.restore_hybrid_log_from(begin, tail, None)
    }

    /// Loads the last pages into memory and resets the log boundaries.
    fn restore_hybrid_log_from(
        &mut self,
        begin: Address,
        tail: Address,
        snapshot: Option<&(std::fs::File, u64)>,
    ) -> Result<(), Status> {
        if begin > tail || !self.hlog.valid_address(begin) || !self.hlog.valid_address(tail) {
            return Err(Status::Corruption);
        }
        if begin == tail {
            self.hlog.recovery_reset(begin, begin, tail);
            return Ok(());
        }
        let end_page = tail.page() + (tail.offset() > 0) as u64;
        // GC may have deleted every segment before begin. Only the retained
        // window can be read, even when it is smaller than the memory window.
        let start_page = end_page
            .saturating_sub(self.hlog.frames().saturating_sub(4).max(1))
            .max(begin.page());
        for page in start_page..end_page {
            let mut bytes = self.read_page_prefix_from(page, tail, snapshot)?;
            let page_floor = if page == 0 { FIRST_VALID_OFFSET } else { 0 };
            let start_offset = if page == begin.page() {
                begin.offset().max(page_floor) as usize
            } else {
                page_floor as usize
            };
            self.validate_page_bytes(page, start_offset, &mut bytes)?;
            self.hlog.load_page(page, &bytes);
        }
        let head = if start_page == 0 {
            Address::new(0, FIRST_VALID_OFFSET)
        } else {
            Address::new(start_page, 0)
        };
        self.hlog.recovery_reset(begin, head.max(begin), tail);
        Ok(())
    }

    /// Resumes a recovered session and returns it with its persisted serial
    /// number: every operation up to that serial survived the checkpoint.
    pub(crate) fn continue_session(&self, guid: Guid) -> Option<(Session<'_, K, V>, u64)> {
        let mut tokens = self
            .continue_tokens
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let serial = *tokens.get(&guid)?;
        let session = Session::try_new(self, guid, serial)?;
        tokens.remove(&guid);
        Some((session, serial))
    }
}

/// Stateless page validator shared by recovery and in-memory fuzzing.
///
/// Validates every record header, payload length, `previous` pointer, and
/// trailing zero padding in `input`. Takes `&mut [u8]` to preserve mutable
/// provenance for interior-mutable `Value` types under Stacked Borrows.
pub(crate) fn validate_page_bytes_raw<K: Key, V: Value>(
    page: u64,
    start_offset: usize,
    input: &mut [u8],
    valid_previous: impl Fn(Address, Address) -> bool,
) -> Result<(), Status> {
    let align = Layout::<K, V>::RECORD_ALIGN;
    if !start_offset.is_multiple_of(align) {
        return Err(Status::Corruption);
    }
    if input.is_empty() {
        return if start_offset == 0 {
            Ok(())
        } else {
            Err(Status::Corruption)
        };
    }
    let mut aligned = None;
    let bytes: &mut [u8] = if input.as_ptr().align_offset(align) == 0 {
        input
    } else {
        let buffer = aligned.insert(AlignedBuf::new_direct(
            input.len().next_multiple_of(SECTOR as usize),
        ));
        buffer.as_mut_slice()[..input.len()].copy_from_slice(input);
        &mut buffer.as_mut_slice()[..input.len()]
    };
    let mut offset = start_offset;
    let len = bytes.len();
    let base_ptr = bytes.as_mut_ptr();
    loop {
        // SAFETY: `base_ptr` is aligned to `RECORD_ALIGN` over `len` initialized bytes.
        match unsafe { decode_raw_frame::<K, V>(base_ptr, len, &mut offset) } {
            RawFrameStep::Skip { .. } => continue,
            RawFrameStep::EndOfPage {
                null_sentinel,
                trailing_sub_word,
            } => {
                if !null_sentinel && trailing_sub_word != 0 {
                    return Err(Status::Corruption);
                }
                return Ok(());
            }
            RawFrameStep::Corruption => return Err(Status::Corruption),
            RawFrameStep::Record {
                offset: rec_off,
                info,
                record,
                ..
            } => {
                let address = Address::new(page, rec_off as u64);
                if !valid_previous(info.previous(), address) {
                    return Err(Status::Corruption);
                }
                if !info.invalid()
                    && !info.tombstone()
                    // SAFETY: complete aligned value lies within `bytes`.
                    && !unsafe { V::validate_persisted_ptr(record.value_ptr()) }
                {
                    return Err(Status::Corruption);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::codec::{IndexMetadata, LogMetadata};
    use crate::device::{Device, DeviceOptions, FileDevice, ReadCallback, WriteCallback};
    use crate::index::HashIndex;
    use crate::log::{Allocation, FIRST_VALID_OFFSET, LogConfig, NewPageResult};
    use crate::store::checkpoint_dirs::CheckpointDirs;
    use crate::store::state::{Action, Phase, SystemState};
    use crate::store::{FasterKv, StoreConfig};
    use crate::types::address::Address;
    use crate::types::guid::Guid;
    use crate::types::kv::{KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot};
    use crate::types::status::Status;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct NoReads(AtomicU64);

    impl Device for NoReads {
        unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
            done(Ok(()));
        }

        fn read_async(&self, _: u64, _: usize, done: ReadCallback) {
            self.0.fetch_add(1, Ordering::Relaxed);
            done(Err(std::io::Error::other("segment was truncated")));
        }
    }

    #[test]
    fn empty_recovery_window_never_reads_a_truncated_segment() {
        let device = Arc::new(NoReads::default());
        let mut store = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 16,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            device.clone(),
        );
        for tail in [Address::new(32, 0), Address::new(32, 72)] {
            assert_eq!(store.core_mut().restore_hybrid_log(tail, tail), Ok(()));
            assert_eq!(store.inner.hlog.begin.load(), tail);
            assert_eq!(store.inner.hlog.head.load(), tail);
            assert_eq!(store.inner.hlog.tail(), tail);
        }
        assert_eq!(device.0.load(Ordering::Relaxed), 0);
        assert_eq!(
            store
                .core_mut()
                .restore_hybrid_log(Address::new(33, 0), Address::new(32, 0)),
            Err(Status::Corruption)
        );
        for boundary in [Address::new(0, 4097), Address::new(1, 0).to_read_cache()] {
            assert_eq!(
                store.core_mut().restore_hybrid_log(boundary, boundary),
                Err(Status::Corruption)
            );
        }
    }

    #[test]
    fn recovery_excludes_other_actions_and_new_sessions() {
        let dir = std::env::temp_dir().join(format!("raster-recover-excl-{}", std::process::id()));
        let mut store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 64,
            checkpoint_dir: Some(dir),
            ..StoreConfig::default()
        });
        // An action that has started but not yet left REST.
        store
            .inner
            .state
            .store(SystemState::rest(1).start(Action::Gc));
        assert_eq!(
            store.recover(Guid::new(), Guid::new()).err(),
            Some(Status::Aborted)
        );
        // Recovery itself stays in REST while it loads the log.
        store
            .inner
            .state
            .store(SystemState::rest(1).start(Action::Recover));
        assert!(store.try_start_session().is_none());
        store.inner.state.store(SystemState::rest(1));
        assert!(store.try_start_session().is_some());
    }

    #[test]
    fn recovery_rejects_used_and_partially_restored_logs() {
        let dir = std::env::temp_dir().join(format!("raster-recover-fresh-{}", Guid::new()));
        let config = StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            checkpoint_dir: Some(dir),
            ..Default::default()
        };
        let mut store = FasterKv::<u64, u64>::new(config.clone());
        // Metadata errors before a page load still allow a corrected retry.
        for _ in 0..2 {
            assert_eq!(
                store.recover(Guid::new(), Guid::new()).err(),
                Some(Status::IoError)
            );
        }
        let _ = store.inner.hlog.allocate(8);
        assert_eq!(
            store.recover(Guid::new(), Guid::new()).err(),
            Some(Status::Aborted)
        );

        for reset in [false, true] {
            let mut store = FasterKv::<u64, u64>::new(config.clone());
            let start = store.inner.hlog.tail();
            if reset {
                store.core_mut().hlog.recovery_reset(start, start, start);
            } else {
                store.core_mut().hlog.load_page(0, &[0; 64]);
            }
            assert_eq!(store.inner.hlog.tail(), start);
            assert_eq!(
                store.recover(Guid::new(), Guid::new()).err(),
                Some(Status::Aborted)
            );
        }
    }

    #[test]
    fn recovery_rejects_unaligned_metadata_before_reading_pages() {
        let root = std::env::temp_dir().join(format!("raster-recover-alignment-{}", Guid::new()));
        let dirs = CheckpointDirs { root: root.clone() };
        let token = Guid::new();
        dirs.create(token).unwrap();
        let summary = HashIndex::new(16)
            .write_checkpoint_with_direct(
                &dirs.index(token).join("ht.dat"),
                &dirs.index(token).join("ofb.dat"),
                Some(&|address| address),
                false,
            )
            .unwrap();
        let device = Arc::new(NoReads::default());
        for [begin, start, end] in [[64, 65, 96], [65, 72, 96], [64, 64, 89]] {
            IndexMetadata {
                version: 1,
                table_size: 16,
                num_ht_bytes: summary.num_ht_bytes,
                num_ofb_bytes: summary.num_ofb_bytes,
                ofb_count: summary.ofb_count,
                log_begin_address: Address::new(0, begin),
                checkpoint_start_address: Address::new(0, start),
            }
            .write(&dirs.index(token))
            .unwrap();
            LogMetadata {
                version: 1,
                flushed_address: Address::new(0, begin),
                final_address: Address::new(0, end),
                ..Default::default()
            }
            .write(&dirs.log(token))
            .unwrap();
            let mut store = FasterKv::<u64, u64>::with_device(
                StoreConfig {
                    index_buckets: 16,
                    checkpoint_dir: Some(root.clone()),
                    log: LogConfig {
                        page_bits: 12,
                        memory_pages: 4,
                        mutable_fraction: 0.5,
                    },
                    ..Default::default()
                },
                device.clone(),
            );
            assert_eq!(store.recover(token, token).err(), Some(Status::Corruption));
            assert_eq!(device.0.load(Ordering::Relaxed), 0);
            assert_eq!(store.inner.hlog.tail(), Address::new(0, 64));
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn recovery_page_read_failure_poisoned_after_index_load() {
        let root = std::env::temp_dir().join(format!("raster-recover-poison-{}", Guid::new()));
        let dirs = CheckpointDirs { root: root.clone() };
        let token = Guid::new();
        dirs.create(token).unwrap();
        let index = HashIndex::new(16);
        let begin = Address::new(0, 64);
        let end = Address::new(0, 88);
        assert!(index.find_or_create(1).try_update(begin));
        let summary = index
            .write_checkpoint_with_direct(
                &dirs.index(token).join("ht.dat"),
                &dirs.index(token).join("ofb.dat"),
                Some(&|address| address),
                false,
            )
            .unwrap();
        for start in [begin, end] {
            IndexMetadata {
                version: 1,
                table_size: 16,
                num_ht_bytes: summary.num_ht_bytes,
                num_ofb_bytes: summary.num_ofb_bytes,
                ofb_count: summary.ofb_count,
                log_begin_address: begin,
                checkpoint_start_address: start,
            }
            .write(&dirs.index(token))
            .unwrap();
            LogMetadata {
                version: 1,
                flushed_address: end,
                final_address: end,
                ..Default::default()
            }
            .write(&dirs.log(token))
            .unwrap();
            let device = Arc::new(NoReads::default());
            let mut store = FasterKv::<u64, u64>::with_device(
                StoreConfig {
                    index_buckets: 16,
                    checkpoint_dir: Some(root.clone()),
                    log: LogConfig {
                        page_bits: 12,
                        memory_pages: 4,
                        mutable_fraction: 0.5,
                    },
                    ..Default::default()
                },
                device.clone(),
            );
            assert_eq!(store.recover(token, token).err(), Some(Status::IoError));
            assert_eq!(device.0.load(Ordering::Relaxed), 1);
            assert_eq!(store.inner.index.find(1).unwrap().entry.address(), begin);
            assert!(store.try_start_session().is_none());
            assert_eq!(store.recover(token, token).err(), Some(Status::Aborted));
            assert_eq!(device.0.load(Ordering::Relaxed), 1);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_and_recovery_work_across_4096_8191_and_u32_max_versions() {
        use std::cell::Cell;
        use std::rc::Rc;

        #[derive(Clone)]
        struct PutGet {
            key: u64,
            value: u64,
            out: Rc<Cell<Option<(Status, u64)>>>,
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for PutGet {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, AtomicU64> for PutGet {
            fn get(&mut self, value: &AtomicU64) {
                self.value = value.load(Ordering::Relaxed);
            }
            fn on_complete(&mut self, status: Status) {
                self.out.set(Some((status, self.value)));
            }
        }
        // SAFETY: fixed-size AtomicU64 value with atomic in-place store.
        unsafe impl UpsertContext<u64, AtomicU64> for PutGet {
            fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(self.value));
            }
            fn put_atomic(&mut self, value: &AtomicU64) -> bool {
                value.store(self.value, Ordering::Relaxed);
                true
            }
        }

        for start_version in [4095u32, 4096, 4097, 4098, 8191, 8192, 8193, u32::MAX] {
            let root = std::env::temp_dir().join(format!(
                "raster-recover-wrap-{start_version}-{}",
                Guid::new()
            ));
            let log_dir = root.join("log");
            let ckpt_dir = root.join("checkpoints");
            let cfg = || StoreConfig {
                index_buckets: 64,
                filepath: Some(log_dir.clone()),
                checkpoint_dir: Some(ckpt_dir.clone()),
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..StoreConfig::default()
            };

            let token = {
                let store = FasterKv::<u64, AtomicU64>::open(cfg()).unwrap();
                // Insert an ancient v=1 record on page 0 before jumping versions.
                {
                    let mut s = store.start_session();
                    let mut op = PutGet {
                        key: 1,
                        value: 100,
                        out: Rc::default(),
                    };
                    assert_eq!(s.upsert(&mut op, 1), Status::Ok);
                }
                // Advance the store's version to `start_version` as if thousands of
                // prior checkpoints completed.
                store.inner.state.store(SystemState::rest(start_version));
                let mut s1 = store.start_session();
                let mut s2 = store.start_session();
                let mut op_v = PutGet {
                    key: 2,
                    value: 200,
                    out: Rc::default(),
                };
                assert_eq!(s1.upsert(&mut op_v, 1), Status::Ok);

                let token = store.checkpoint(None, None).unwrap();
                // Drive the checkpoint from IndexCheckpoint through Prepare into InProgress.
                while store.system_state().phase != Phase::InProgress {
                    s1.refresh();
                    s2.refresh();
                }
                // Advance s1 itself into InProgress (v+1) while s2 keeps the barrier open.
                s1.refresh();
                // Write a v+1 record for key 2 (must NOT survive recovery of `start_version`).
                let mut op_v_next = PutGet {
                    key: 2,
                    value: 999,
                    out: Rc::default(),
                };
                assert_eq!(s1.upsert(&mut op_v_next, 2), Status::Ok);
                // Also update the ancient key 1 in v+1 (must ForceRcu, NOT overwrite v=1 in-place).
                let mut op_ancient_next = PutGet {
                    key: 1,
                    value: 777,
                    out: Rc::default(),
                };
                assert_eq!(s1.upsert(&mut op_ancient_next, 3), Status::Ok);

                while store.system_state().phase != Phase::Rest {
                    s1.complete_pending(false);
                    s2.complete_pending(false);
                }
                assert_eq!(store.system_state().version, start_version.wrapping_add(1));
                token
            };

            let mut recovered = FasterKv::<u64, AtomicU64>::open(cfg()).unwrap();
            let info = recovered.recover(token, token).unwrap();
            assert_eq!(info.version, start_version);
            assert_eq!(
                recovered.system_state().version,
                start_version.wrapping_add(1)
            );
            let mut session = recovered.start_session();
            for (k, expected) in [(1u64, 100u64), (2u64, 200u64)] {
                let mut op = PutGet {
                    key: k,
                    value: 0,
                    out: Rc::default(),
                };
                let status = session.read(&mut op, k);
                let val = if status == Status::Pending {
                    assert!(session.complete_pending(true));
                    let (st, v) = op.out.get().unwrap();
                    assert_eq!(st, Status::Ok);
                    v
                } else {
                    assert_eq!(status, Status::Ok);
                    op.value
                };
                assert_eq!(
                    val, expected,
                    "start_version={start_version} key={k} must keep pre-checkpoint value"
                );
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn disk_pending_rmw_and_multi_checkpoint_across_4095_4098_and_8191_8194() {
        use std::cell::Cell;
        use std::rc::Rc;

        #[derive(Clone)]
        struct RmwOp {
            key: u64,
            delta: u64,
            out: Rc<Cell<Option<(Status, u64)>>>,
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for RmwOp {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, AtomicU64> for RmwOp {
            fn get(&mut self, value: &AtomicU64) {
                self.delta = value.load(Ordering::Relaxed);
            }
            fn on_complete(&mut self, status: Status) {
                self.out.set(Some((status, self.delta)));
            }
        }
        // SAFETY: fixed-size AtomicU64 value.
        unsafe impl UpsertContext<u64, AtomicU64> for RmwOp {
            fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(self.delta));
            }
            fn put_atomic(&mut self, value: &AtomicU64) -> bool {
                value.store(self.delta, Ordering::Relaxed);
                true
            }
        }
        // SAFETY: fixed-size AtomicU64 value with atomic fetch_add.
        unsafe impl RmwContext<u64, AtomicU64> for RmwOp {
            fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(self.delta));
            }
            fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.delta));
            }
            fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
                value.fetch_add(self.delta, Ordering::Relaxed);
                true
            }
            fn on_complete(&mut self, status: Status) {
                self.out.set(Some((status, self.delta)));
            }
        }

        for base_version in [4095u32, 8191u32] {
            let root = std::env::temp_dir().join(format!(
                "raster-disk-rmw-wrap-{base_version}-{}",
                Guid::new()
            ));
            let log_dir = root.join("log");
            let ckpt_dir = root.join("checkpoints");
            let cfg = || StoreConfig {
                index_buckets: 128,
                filepath: Some(log_dir.clone()),
                checkpoint_dir: Some(ckpt_dir.clone()),
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..StoreConfig::default()
            };

            let store = FasterKv::<u64, AtomicU64>::open(cfg()).unwrap();
            // Insert enough keys to page early keys (e.g. key 1..=8) onto disk.
            {
                let mut s = store.start_session();
                for k in 1..=1000u64 {
                    let mut op = RmwOp {
                        key: k,
                        delta: 10,
                        out: Rc::default(),
                    };
                    assert_eq!(s.upsert(&mut op, k), Status::Ok);
                    if k % 64 == 0 {
                        s.refresh();
                    }
                }
                s.complete_pending(true);
            }
            assert!(
                store.inner.hlog.head.load() > Address::new(0, FIRST_VALID_OFFSET),
                "early keys must be paged to disk"
            );

            // Jump to `base_version` and execute 3 consecutive checkpoints:
            // 4095 -> 4096 -> 4097 -> 4098 and 8191 -> 8192 -> 8193 -> 8194.
            store.inner.state.store(SystemState::rest(base_version));
            let mut expected_vals = [10u64; 4];
            let mut last_token = Guid(0);
            for step in 0..3u32 {
                let target_key = (step + 1) as u64;
                // Ensure `target_key` is on disk before starting this checkpoint.
                let mut s_old = store.start_session();
                let mut s_new = store.start_session();
                let token = store.checkpoint(None, None).unwrap();
                while store.system_state().phase != Phase::Prepare {
                    s_old.refresh();
                    s_new.refresh();
                }
                // Issue a disk-backed RMW in Prepare (v) so it acquires old_lock and goes Pending.
                let mut op_old = RmwOp {
                    key: target_key,
                    delta: 5,
                    out: Rc::default(),
                };
                let st_old = s_old.rmw(&mut op_old, 1);
                assert!(
                    matches!(st_old, Status::Ok | Status::Pending),
                    "unexpected status {st_old:?}"
                );
                // Advance s_old and s_new to InProgress (v+1); s_new races RMW on the SAME key.
                while store.system_state().phase != Phase::InProgress {
                    s_old.refresh();
                    s_new.refresh();
                }
                s_new.refresh();
                let mut op_new = RmwOp {
                    key: target_key,
                    delta: 100,
                    out: Rc::default(),
                };
                let st_new = s_new.rmw(&mut op_new, 1);
                assert!(
                    matches!(st_new, Status::Ok | Status::Pending),
                    "unexpected v+1 status {st_new:?}"
                );
                while store.system_state().phase != Phase::Rest {
                    s_old.complete_pending(false);
                    s_new.complete_pending(false);
                }
                s_old.complete_pending(true);
                s_new.complete_pending(true);
                drop(s_old);
                drop(s_new);

                assert_eq!(
                    store.system_state().version,
                    base_version.wrapping_add(step + 1)
                );
                // Recover `token` in a fresh store and verify `op_old` (+5) survived while
                // `op_new` (+100, v+1) was rolled back.
                let mut recovered = FasterKv::<u64, AtomicU64>::open(cfg()).unwrap();
                let info = recovered.recover(token, token).unwrap();
                assert_eq!(info.version, base_version.wrapping_add(step));
                let mut rs = recovered.start_session();
                let mut r = RmwOp {
                    key: target_key,
                    delta: 0,
                    out: Rc::default(),
                };
                let st = rs.read(&mut r, 1);
                let got = if st == Status::Pending {
                    assert!(rs.complete_pending(true));
                    let (cst, val) = r.out.get().unwrap();
                    assert_eq!(cst, Status::Ok);
                    val
                } else {
                    assert_eq!(st, Status::Ok);
                    r.delta
                };
                assert_eq!(
                    got,
                    expected_vals[step as usize] + 5,
                    "base={base_version} step={step}: v RMW must survive and v+1 RMW must not"
                );
                // Both +5 and +100 are present in the live store for subsequent checkpoints.
                expected_vals[step as usize] += 105;
                last_token = token;
            }
            assert_ne!(last_token, Guid(0));
            drop(store);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn lazy_recovery_at_exact_page_boundary_tail_offset_zero() {
        #[derive(Clone)]
        struct KvOp {
            key: u64,
            value: u64,
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for KvOp {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, AtomicU64> for KvOp {
            fn get(&mut self, value: &AtomicU64) {
                self.value = value.load(Ordering::Relaxed);
            }
        }
        // SAFETY: fixed-size AtomicU64 value.
        unsafe impl UpsertContext<u64, AtomicU64> for KvOp {
            fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(self.value));
            }
            fn put_atomic(&mut self, value: &AtomicU64) -> bool {
                value.store(self.value, Ordering::Relaxed);
                true
            }
        }

        let root = std::env::temp_dir().join(format!("raster-lazy-exact-boundary-{}", Guid::new()));
        let log_dir = root.join("log");
        let cp_dir = root.join("checkpoints");
        let log_cfg = LogConfig {
            page_bits: 12,
            memory_pages: 16,
            mutable_fraction: 0.5,
        };
        let token = {
            let device = Arc::new(FileDevice::open_with(&log_dir, 20, 2, false).unwrap());
            let store = FasterKv::<u64, AtomicU64>::with_device(
                StoreConfig {
                    index_buckets: 256,
                    device: DeviceOptions {
                        pre_allocate: false,
                        ..Default::default()
                    },
                    log: log_cfg,
                    checkpoint_dir: Some(cp_dir.clone()),
                    ..Default::default()
                },
                device,
            );
            let mut session = store.start_session();
            let mut key = 0u64;
            while store.tail_address().page() < 4 {
                let mut op = KvOp {
                    key,
                    value: key + 500,
                };
                assert_eq!(session.upsert(&mut op, key + 1), Status::Ok);
                key += 1;
            }
            let current_page = store.tail_address().page();
            let remaining = store.log_page_size() - store.tail_address().offset();
            assert!(matches!(
                store.inner.hlog.allocate(remaining),
                Allocation::Ok(_)
            ));
            assert_eq!(
                store.inner.hlog.new_page(current_page),
                NewPageResult::Opened
            );
            assert_eq!(store.tail_address(), Address::new(current_page + 1, 0));

            let token = store.checkpoint(None, None).unwrap();
            assert!(session.complete_pending(true));
            token
        };

        let device = Arc::new(FileDevice::open_with(&log_dir, 20, 2, false).unwrap());
        let mut recovered = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 256,
                device: DeviceOptions {
                    pre_allocate: false,
                    ..Default::default()
                },
                log: log_cfg,
                checkpoint_dir: Some(cp_dir),
                ..Default::default()
            },
            device,
        );
        recovered.recover(token, token).unwrap();
        assert_eq!(recovered.tail_address().offset(), 0);
        assert!(recovered.tail_address().page() >= 5);
        assert!(recovered.log_allocated_frames() < recovered.log_frames());

        let mut session = recovered.start_session();
        let mut op = KvOp {
            key: 99_999,
            value: 4242,
        };
        assert_eq!(session.upsert(&mut op, 1), Status::Ok);
        let mut read = KvOp {
            key: 99_999,
            value: 0,
        };
        assert_eq!(session.read(&mut read, 2), Status::Ok);
        assert_eq!(read.value, 4242);

        drop(session);
        drop(recovered);
        std::fs::remove_dir_all(root).unwrap();
    }
}
