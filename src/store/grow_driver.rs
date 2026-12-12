//! Hash index growth (FASTER `GrowIndex`, `GrowState`, Action::GrowIndex).
//!
//! Growth stops the world cooperatively: after every session acknowledges
//! GROW_PREPARE it performs no index operation until growth ends, and in
//! GROW_IN_PROGRESS the sessions split the old table into one twice its size
//! chunk by chunk. The old table is freed once every session has refreshed.
use super::state::{Action, Phase, SystemState};
use super::{FasterKv, FasterKvCore};
use crate::common::observe::trace_info;
use crate::index::{Growth, Route, Table};
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
use crate::types::record::Record;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};

/// Receives the new number of buckets.
pub type GrowCallback = Box<dyn FnOnce(u64) + Send>;

#[derive(Default)]
pub(super) struct GrowTask {
    next_chunk: AtomicU64,
    active_workers: AtomicUsize,
}

#[derive(Default)]
pub(super) struct GrowRun {
    pub growth: Option<Growth>,
    pub task: Option<Arc<GrowTask>>,
    pub callback: Option<GrowCallback>,
}

struct GrowthPtr(Growth);
// SAFETY: the old table is only freed by this epoch action, after every
// session has moved past the growth.
unsafe impl Send for GrowthPtr {}
impl GrowthPtr {
    /// # Safety
    /// No session may still reference the old table.
    unsafe fn retire(self) {
        // SAFETY: guaranteed by the caller.
        unsafe { self.0.retire_old() }
    }
}

impl<K: Key, V: Value> FasterKv<K, V> {
    /// Doubles the hash index. Returns false if another state-machine action
    /// is running. Sessions must keep refreshing for growth to finish.
    pub fn grow_index(&self, callback: Option<GrowCallback>) -> bool {
        self.inner.grow_index(callback)
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    pub(crate) fn grow_index(&self, callback: Option<GrowCallback>) -> bool {
        let rest = self.state.load();
        if rest.phase != Phase::Rest || rest.action != Action::None {
            return false;
        }
        // Allocate the 2x table BEFORE transitioning `SystemState` so an OOM or
        // bucket-limit failure leaves the store cleanly in `Phase::Rest`.
        let Some(new_table) = self.index.try_allocate_grown_table() else {
            return false;
        };
        let started = rest.start(Action::GrowIndex);
        if !self.state.compare_exchange(rest, started) {
            return false;
        }
        let growth = match self.index.attach_growth(new_table) {
            Ok(growth) => growth,
            Err(_) => {
                // Current table size changed across a rare generation wrap; roll back cleanly.
                self.state.store(rest);
                self.notify_admission_waiters();
                return false;
            }
        };
        self.epoch.reset_phase_finished();
        *self.grow.lock().unwrap_or_else(PoisonError::into_inner) = GrowRun {
            growth: Some(growth),
            task: Some(Arc::new(GrowTask {
                next_chunk: AtomicU64::new(0),
                active_workers: AtomicUsize::new(0),
            })),
            callback,
        };
        let new_buckets = self.index.buckets().saturating_mul(2);
        trace_info!(new_buckets = new_buckets, "hash index growth started");
        self.state.store(started.next());
        true
    }

    /// Splits chunks until none are left.
    pub(super) fn grow_split_all(&self) {
        self.grow_split_all_for(None);
    }

    /// Generation-checked variant used by demoted unwind helpers so they never
    /// race with `Rest` or steal chunks from a subsequent growth generation.
    pub(super) fn grow_split_all_for(&self, expected: Option<SystemState>) {
        let (task, old, new) = {
            let run = self.grow.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(exp) = expected
                && self.state.load() != exp
            {
                return;
            }
            let Some(task) = run.task.clone() else {
                return;
            };
            let Some(growth) = run.growth.as_ref() else {
                return;
            };
            task.active_workers.fetch_add(1, Ordering::AcqRel);
            (
                task,
                growth.old() as *const Table,
                growth.grown() as *const Table,
            )
        };
        struct WorkerGuard<'a>(&'a AtomicUsize);
        impl Drop for WorkerGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let _worker = WorkerGuard(&task.active_workers);
        // SAFETY: `grow_retire_and_take_callback` waits for `task.active_workers == 0`
        // before taking `run.growth`, retiring `old`, or publishing `Phase::Rest`.
        let (old, new) = unsafe { (&*old, &*new) };
        let old_len = old.buckets();
        let route = |address: Address| self.grow_route(address, old_len);
        loop {
            let chunk = task.next_chunk.fetch_add(1, Ordering::AcqRel);
            if chunk >= old.chunks() {
                return;
            }
            old.split_chunk(new, chunk, &route, &|entry| self.skip_read_cache(entry));
        }
    }

    /// Decides which new bucket a chain head belongs to, and where the chain
    /// continues for the other bucket (FASTER `TraceBackForOtherChainStart`).
    fn grow_route(&self, address: Address, old_len: u64) -> Route {
        let head = self.hlog.head.load();
        if address < head {
            return Route::Both;
        }
        let upper_of = |record: Record<K, V>| {
            // SAFETY: published, in-memory record under epoch protection.
            unsafe { K::hash_ptr(record.key_ptr()) & old_len != 0 }
        };
        let record = self.record(address);
        let upper = upper_of(record);
        let Some(mut previous) = self.prev_in_chain(record, address) else {
            return Route::Side { upper, other: None };
        };
        while previous >= head {
            let record = self.record(previous);
            if upper_of(record) != upper {
                return Route::Side {
                    upper,
                    other: Some(previous),
                };
            }
            let Some(next_prev) = self.prev_in_chain(record, previous) else {
                return Route::Side { upper, other: None };
            };
            previous = next_prev;
        }
        let other = (previous >= self.hlog.begin.load()).then_some(previous);
        Route::Side { upper, other }
    }

    /// Global work on returning to REST: wait for any active split workers,
    /// retire the old table, and extract the callback.
    pub(super) fn grow_retire_and_take_callback(&self) -> (u64, Option<GrowCallback>) {
        let task = self
            .grow
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .task
            .take();
        if let Some(task) = task {
            while task.active_workers.load(Ordering::Acquire) != 0 {
                std::thread::yield_now();
            }
        }
        let (growth, callback) = {
            let mut run = self.grow.lock().unwrap_or_else(PoisonError::into_inner);
            (run.growth.take(), run.callback.take())
        };
        let buckets = self.index.buckets();
        if let Some(growth) = growth {
            let growth = GrowthPtr(growth);
            // SAFETY: no session can reference the old table once every
            // session has moved past this epoch.
            self.epoch
                .bump_with_action(move || unsafe { growth.retire() });
        }
        (buckets, callback)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::StoreConfig;

    #[test]
    fn table_try_new_rejects_excessive_bucket_counts() {
        assert!(Table::try_new(1u64 << 31).is_none());
        assert!(Table::try_new(u64::MAX).is_none());
    }

    #[test]
    fn grow_index_failure_preserves_rest_phase() {
        let store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 64,
            ..StoreConfig::default()
        });
        // Simulate a table already at the maximum supported bucket count so doubling fails.
        store.inner.index.set_buckets_for_test(1u64 << 30);
        assert!(!store.grow_index(None));
        let st = store.inner.state.load();
        assert_eq!(st.phase, Phase::Rest);
        assert_eq!(st.action, Action::None);
    }
}
