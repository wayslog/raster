//! Log truncation and index garbage collection (FASTER `ShiftBeginAddress`,
//! `GcState`, Action::GC).
//!
//! The new begin address is published at once, so reads below it return
//! NotFound. Sessions then drain I/O issued before the shift (GC_IO_PENDING),
//! the device drops whole segments below the new begin, and sessions clear
//! index entries that point below it chunk by chunk (GC_IN_PROGRESS).
use super::address::Address;
use super::kv::{Key, Value};
use super::state::{Action, Phase, SystemState};
use super::store::{FasterKv, FasterKvCore};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

pub type TruncateCallback = Box<dyn FnOnce(u64) + Send>;
pub type GcCompleteCallback = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(crate) struct GcTask {
    begin: Address,
    next_chunk: AtomicU64,
    active_workers: AtomicUsize,
}

#[derive(Default)]
pub(crate) struct GcRun {
    pub begin: Address,
    pub task: Option<Arc<GcTask>>,
    pub truncate_callback: Option<TruncateCallback>,
    pub complete_callback: Option<GcCompleteCallback>,
}

impl<K: Key, V: Value> FasterKv<K, V> {
    /// Truncates the log below `address`, which must lie between the current
    /// begin address and the safe read-only address. `truncated` receives the
    /// device offset storage was released up to; `complete` runs once no
    /// index entry points below `address`. Returns false if another
    /// state-machine action is running, `address` is out of range, or its
    /// page geometry or eight-byte alignment is invalid.
    /// Sessions must keep refreshing for the truncation to finish.
    pub fn shift_begin_address(
        &self,
        address: Address,
        truncated: Option<TruncateCallback>,
        complete: Option<GcCompleteCallback>,
    ) -> bool {
        self.inner.shift_begin_address(address, truncated, complete)
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    pub(crate) fn shift_begin_address(
        &self,
        address: Address,
        truncated: Option<TruncateCallback>,
        complete: Option<GcCompleteCallback>,
    ) -> bool {
        let rest = self.state.load();
        if rest.phase != Phase::Rest || rest.action != Action::None {
            return false;
        }
        if !self.hlog.valid_record_boundary(address)
            || address < self.hlog.begin.load()
            || address > self.hlog.safe_read_only()
        {
            return false;
        }
        let started = rest.start(Action::Gc);
        if !self.state.compare_exchange(rest, started) {
            return false;
        }
        self.hlog.begin.monotonic_update(address);
        self.truncations.fetch_add(1, Ordering::AcqRel);
        self.epoch.reset_phase_finished();
        *self.gc.lock().unwrap_or_else(|e| e.into_inner()) = GcRun {
            begin: address,
            task: Some(Arc::new(GcTask {
                begin: address,
                next_chunk: AtomicU64::new(0),
                active_workers: AtomicUsize::new(0),
            })),
            truncate_callback: truncated,
            complete_callback: complete,
        };
        self.state.store(started.next());
        true
    }

    /// Global work on entering GC_IN_PROGRESS: no I/O below the new begin
    /// address is in flight any more, so release that storage.
    pub(crate) fn gc_truncate(&self) {
        let (begin, callback) = {
            let mut run = self.gc.lock().unwrap_or_else(|e| e.into_inner());
            (run.begin, run.truncate_callback.take())
        };
        self.hlog.truncate(
            begin,
            Box::new(move |offset| {
                if let Some(callback) = callback {
                    callback(offset);
                }
            }),
        );
    }

    /// Clears index chunks until none are left (FASTER `GarbageCollect`) and
    /// schedules epoch-safe reclamation of any emptied overflow buckets.
    pub(crate) fn gc_collect_all(&self) {
        self.gc_collect_all_for(None);
    }

    /// Generation-checked variant used by demoted unwind helpers so they never
    /// steal chunks from a subsequent GC generation or outlive teardown to `Rest`.
    pub(crate) fn gc_collect_all_for(&self, expected: Option<SystemState>) {
        let task = {
            let run = self.gc.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(exp) = expected
                && self.state.load() != exp
            {
                return;
            }
            let Some(task) = run.task.clone() else {
                return;
            };
            task.active_workers.fetch_add(1, Ordering::AcqRel);
            task
        };
        struct WorkerGuard<'a>(&'a AtomicUsize);
        impl Drop for WorkerGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let worker = WorkerGuard(&task.active_workers);
        let chunks = self.index.chunks();
        let mut retired = super::index::RetiredBuckets::default();
        loop {
            let chunk = task.next_chunk.fetch_add(1, Ordering::AcqRel);
            if chunk >= chunks {
                break;
            }
            self.index.garbage_collect_chunk(
                chunk,
                task.begin,
                &|entry| self.skip_read_cache(entry),
                &mut retired,
            );
        }
        drop(worker);
        self.index.retire_buckets(&self.epoch, retired);
    }

    pub(crate) fn take_gc_complete_callback(&self) -> Option<GcCompleteCallback> {
        let (task, callback) = {
            let mut run = self.gc.lock().unwrap_or_else(|e| e.into_inner());
            (run.task.take(), run.complete_callback.take())
        };
        if let Some(task) = task {
            while task.active_workers.load(Ordering::Acquire) != 0 {
                std::thread::yield_now();
            }
        }
        callback
    }
}
