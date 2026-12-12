//! Explicit and background F2 log compaction coordination.

use super::checkpoint::F2CheckpointPhase;
use super::migrate::{
    copy_pages_cold, copy_pages_cold_single, copy_pages_hot, copy_pages_hot_single,
};
use super::{F2Kv, F2KvCore};
use crate::store::Status;
use crate::store::auto_compact::{AutoCompaction, AutoCompactionConfig, ScheduledGuard};
use crate::store::compact::CompactionResult;
use crate::store::maintenance::CompactionWork;
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::kv::{Key, Value};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

/// Options for [`F2Kv::compact_hot_with_options`] and [`F2Kv::compact_cold_with_options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct F2CompactionOptions {
    /// Advance the source log's `begin` address and reclaim index entries /
    /// disk segments after copying. When `false`, live records are copied
    /// without advancing `begin` (matching C++ `shift_begin_address = false`).
    pub shift_begin: bool,
    /// Number of compaction worker threads (clamped to `>= 1`).
    pub threads: usize,
}

impl Default for F2CompactionOptions {
    fn default() -> Self {
        Self {
            shift_begin: true,
            threads: 4,
        }
    }
}

impl<K: Key, V: Value> F2Kv<K, V> {
    /// The end of the disk-evicted hot prefix eligible for migration (`safe_head`).
    pub fn hot_compaction_limit(&self) -> Address {
        self.inner.hot.safe_head_address()
    }

    /// The end of the disk-evicted cold prefix eligible for compaction (`safe_head`).
    pub fn cold_compaction_limit(&self) -> Address {
        self.inner.cold.data_store().safe_head_address()
    }

    /// The end of the immutable hot prefix eligible for migration (`safe_read_only`),
    /// including in-memory read-only pages.
    pub fn hot_read_only_compaction_limit(&self) -> Address {
        self.inner.hot.safe_read_only_address()
    }

    /// The end of the immutable cold prefix eligible for compaction (`safe_read_only`),
    /// including in-memory read-only pages.
    pub fn cold_read_only_compaction_limit(&self) -> Address {
        self.inner.cold.data_store().safe_read_only_address()
    }

    /// Copies the live hot prefix to cold storage (including tombstones) and
    /// shifts `hot.hlog.begin` to the compacted cutoff.
    pub fn compact_hot(&self, until: Address, threads: usize) -> Result<CompactionResult, Status> {
        self.compact_hot_with_options(
            until,
            F2CompactionOptions {
                shift_begin: true,
                threads,
            },
        )
    }

    /// Copies the live hot prefix to cold storage (including tombstones) with
    /// explicit `shift_begin` and worker-thread options.
    pub fn compact_hot_with_options(
        &self,
        until: Address,
        options: F2CompactionOptions,
    ) -> Result<CompactionResult, Status> {
        self.inner.compact_prefix(until, true, options)
    }

    /// Rewrites the live records in the cold prefix to its tail and shifts
    /// `cold.data.hlog.begin` to the compacted cutoff.
    pub fn compact_cold(&self, until: Address, threads: usize) -> Result<CompactionResult, Status> {
        self.compact_cold_with_options(
            until,
            F2CompactionOptions {
                shift_begin: true,
                threads,
            },
        )
    }

    /// Rewrites the live records in the cold prefix to its tail with explicit
    /// `shift_begin` and worker-thread options.
    pub fn compact_cold_with_options(
        &self,
        until: Address,
        options: F2CompactionOptions,
    ) -> Result<CompactionResult, Status> {
        self.inner.compact_prefix(until, false, options)
    }

    /// Compacts each configured layer when it crosses its log budget.
    /// At least one layer must be configured. Stops any store-owned background
    /// compaction worker first so there are never duplicate compaction threads.
    ///
    /// Must not be called while holding an active un-refreshed session on the
    /// current thread if a store-owned background compaction worker is active.
    pub fn spawn_auto_compaction(
        self: &Arc<Self>,
        hot: Option<AutoCompactionConfig>,
        cold: Option<AutoCompactionConfig>,
    ) -> AutoCompaction {
        for config in hot.iter().chain(cold.iter()) {
            config
                .validate()
                .expect("invalid auto compaction configuration");
        }
        let interval = hot
            .iter()
            .chain(cold.iter())
            .map(|config| config.check_interval)
            .min()
            .expect("F2 auto compaction needs at least one log budget");
        self.stop_background_compaction();
        if let Some(cfg) = hot {
            self.inner
                .hot_budget
                .fetch_max(cfg.log_size_budget, Ordering::Relaxed);
        }
        if let Some(cfg) = cold {
            self.inner
                .cold_budget
                .fetch_max(cfg.log_size_budget, Ordering::Relaxed);
        }
        let store = self.clone();
        let now = std::time::Instant::now();
        let mut hot_due = now;
        let mut cold_due = now;
        AutoCompaction::spawn(interval, move || {
            let now = std::time::Instant::now();
            if let Some(config) = hot
                && now >= hot_due
            {
                store.inner.auto_compact_layer(&config, true);
                hot_due = now + config.check_interval;
            }
            if let Some(config) = cold
                && now >= cold_due
            {
                store.inner.auto_compact_layer(&config, false);
                cold_due = now + config.check_interval;
            }
        })
    }
}

impl<K: Key, V: Value> F2KvCore<K, V> {
    pub(super) fn auto_compact_layer(&self, config: &AutoCompactionConfig, hot_source: bool) {
        let source = if hot_source {
            &self.hot
        } else {
            self.cold.data_store()
        };
        let limit = if hot_source && self.hot_memory_only {
            source.safe_read_only_address()
        } else {
            source.safe_head_address()
        };
        if let Some(until) = config.cutoff_with_limit(source.core(), limit) {
            let _scheduled = ScheduledGuard::enter(&self.compaction_scheduled);
            let _ = self.compact_prefix(
                until,
                hot_source,
                F2CompactionOptions {
                    shift_begin: true,
                    threads: config.threads,
                },
            );
        }
    }

    pub(super) fn compact_prefix(
        &self,
        until: Address,
        hot_source: bool,
        options: F2CompactionOptions,
    ) -> Result<CompactionResult, Status> {
        if !self.ready {
            return Err(Status::Aborted);
        }
        let _maintenance = match self.maintenance.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::Poisoned(err)) => err.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Err(Status::Aborted),
        };
        if hot_source && self.checkpoint.phase() == F2CheckpointPhase::HotStoreCheckpoint {
            return Err(Status::Aborted);
        }
        let source = if hot_source {
            &self.hot
        } else {
            self.cold.data_store()
        };
        let begin = source.begin_address();
        let mut until = until.min(source.safe_read_only_address());
        let mut clamped_by_checkpoint = false;
        if hot_source
            && let Some(ceiling) = self.checkpoint.hot_compaction_ceiling()
            && until > ceiling
        {
            until = ceiling;
            clamped_by_checkpoint = true;
        }
        let mut until = until.max(begin);
        if until == begin {
            return Ok(CompactionResult {
                until,
                begin_address: begin,
                checkpoint: None,
            });
        }
        let threads = options.threads.max(1);
        crate::common::observe::trace_info!(
            hot_source = hot_source,
            begin = ?begin,
            until = ?until,
            threads = threads,
            "f2 compaction started"
        );
        let run_result: Result<(), Status> = (|| {
            if hot_source {
                let mut session = self
                    .start_session_inner(Guid::new(), 0, false)
                    .ok_or(Status::OutOfMemory)?;
                let valid = {
                    let _epoch = session.hot().epoch_scope();
                    session.hot().validate_compaction_boundary(until)
                };
                if let Err(status) = valid {
                    if clamped_by_checkpoint && status == Status::InvalidArgument {
                        until = Address::new(until.page(), 0).max(begin);
                        if until == begin {
                            return Ok(());
                        }
                    } else {
                        return Err(status);
                    }
                }
                if threads == 1 {
                    copy_pages_hot_single(&mut session, source, begin, until)?;
                } else {
                    let work = CompactionWork::new(begin, until);
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = (1..threads)
                            .map(|_| {
                                let work = &work;
                                scope.spawn(move || {
                                    if let Some(mut session) =
                                        self.start_session_inner(Guid::new(), 0, false)
                                        && let Err(status) =
                                            copy_pages_hot(&mut session, source, work)
                                    {
                                        work.fail(status);
                                    }
                                })
                            })
                            .collect();
                        if let Err(status) = copy_pages_hot(&mut session, source, &work) {
                            work.fail(status);
                        }
                        for handle in handles {
                            if handle.join().is_err() {
                                work.fail(Status::Aborted);
                            }
                        }
                    });
                    if let Some(status) =
                        *work.failure.lock().unwrap_or_else(PoisonError::into_inner)
                    {
                        return Err(status);
                    }
                }

                // Compact the cold index prefix before shifting the source boundary so
                // an index compaction failure leaves the source boundary intact.
                session.cold_mut().compact_index_prefix(threads)?;

                if options.shift_begin {
                    let retired = {
                        let _cut = self.hot_cut.write().unwrap_or_else(PoisonError::into_inner);
                        source.advance_begin_and_collect_index(until, |collect| {
                            session.with_hot(|_| collect());
                        })
                    };
                    source.retire_index_buckets(retired);
                    self.try_truncate_logs();
                }
            } else {
                // Cold compaction opens ONLY `ColdStoreSession` (no hot epoch slot)
                // so it never participates in or blocks `HotStoreCheckpoint`.
                let mut session = self.cold.try_start_session().ok_or(Status::OutOfMemory)?;
                {
                    let _epoch = session.data_session().epoch_scope();
                    session.data_session().validate_compaction_boundary(until)?;
                }
                if threads == 1 {
                    copy_pages_cold_single(&mut session, source, begin, until)?;
                } else {
                    let work = CompactionWork::new(begin, until);
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = (1..threads)
                            .map(|_| {
                                let work = &work;
                                scope.spawn(move || {
                                    if let Some(mut session) = self.cold.try_start_session()
                                        && let Err(status) =
                                            copy_pages_cold(&mut session, source, work)
                                    {
                                        work.fail(status);
                                    }
                                })
                            })
                            .collect();
                        if let Err(status) = copy_pages_cold(&mut session, source, &work) {
                            work.fail(status);
                        }
                        for handle in handles {
                            if handle.join().is_err() {
                                work.fail(Status::Aborted);
                            }
                        }
                    });
                    if let Some(status) =
                        *work.failure.lock().unwrap_or_else(PoisonError::into_inner)
                    {
                        return Err(status);
                    }
                }

                session.compact_index_prefix(threads)?;

                if options.shift_begin {
                    source.advance_begin_monotonic(until);
                    self.try_truncate_logs();
                }
            }
            Ok(())
        })();

        if let Err(status) = run_result {
            #[cfg(feature = "stats")]
            if self.hot.stats_collection_enabled() {
                self.maintenance_stats.record_compaction_finish(false, 0);
            }
            crate::common::observe::trace_warn!(
                hot_source = hot_source,
                begin = ?begin,
                until = ?until,
                status = ?status,
                "f2 compaction failed"
            );
            return Err(status);
        }
        if until == begin {
            return Ok(CompactionResult {
                until,
                begin_address: begin,
                checkpoint: None,
            });
        }

        self.checkpoint.notify_compaction_done();
        let begin_after = source.begin_address();
        let reclaimed_bytes = source
            .log_device_offset(begin_after)
            .saturating_sub(source.log_device_offset(begin));
        #[cfg(feature = "stats")]
        if self.hot.stats_collection_enabled() {
            self.maintenance_stats
                .record_compaction_finish(true, reclaimed_bytes);
        }
        crate::common::observe::trace_info!(
            hot_source = hot_source,
            begin_before = ?begin,
            begin_after = ?begin_after,
            reclaimed_bytes = reclaimed_bytes,
            "f2 compaction completed"
        );
        Ok(CompactionResult {
            until,
            begin_address: begin_after,
            checkpoint: None,
        })
    }
}
