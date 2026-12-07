//! Background log compaction (FASTER `AutoCompactHlog`, `HlogCompactionConfig`).
//!
//! A thread checks the log size every `check_interval`; once it reaches
//! `trigger_fraction` of the budget, it compacts the oldest `compact_fraction`
//! of the log (at most `max_compacted_bytes`, and never past the in-memory
//! head) and truncates it. Unlike FASTER the budget must be given and the
//! compaction point is rounded down to a page boundary.
use super::address::Address;
use super::kv::{Key, Value};
use super::store::{FasterKv, FasterKvCore};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AutoCompactionConfig {
    /// Log size, in bytes, the store aims to stay under.
    pub log_size_budget: u64,
    pub check_interval: Duration,
    pub trigger_fraction: f64,
    pub compact_fraction: f64,
    pub max_compacted_bytes: u64,
    pub threads: usize,
}

impl AutoCompactionConfig {
    /// FASTER's defaults with the given budget.
    pub fn with_budget(log_size_budget: u64) -> Self {
        Self {
            log_size_budget,
            check_interval: Duration::from_millis(250),
            trigger_fraction: 0.8,
            compact_fraction: 0.2,
            max_compacted_bytes: 512 << 20,
            threads: 4,
        }
    }

    /// C++ FASTER `DEFAULT_F2_COMPACTION_CONFIG.hot_store`:
    /// check every 250ms, trigger at 80% of 1 GiB, compact min(20%, 256 MiB), 4 threads.
    pub fn default_f2_hot() -> Self {
        Self {
            log_size_budget: 1 << 30,
            check_interval: Duration::from_millis(250),
            trigger_fraction: 0.8,
            compact_fraction: 0.2,
            max_compacted_bytes: 256 << 20,
            threads: 4,
        }
    }

    /// C++ FASTER `DEFAULT_F2_COMPACTION_CONFIG.cold_store`:
    /// check every 250ms, trigger at 90% of 8 GiB, compact min(10%, 1 GiB), 4 threads.
    pub fn default_f2_cold() -> Self {
        Self {
            log_size_budget: 8 << 30,
            check_interval: Duration::from_millis(250),
            trigger_fraction: 0.9,
            compact_fraction: 0.1,
            max_compacted_bytes: 1 << 30,
            threads: 4,
        }
    }

    pub(crate) fn validate(&self) -> io::Result<()> {
        if self.log_size_budget == 0
            || self.max_compacted_bytes == 0
            || self.check_interval.is_zero()
            || self.threads == 0
            || !self.trigger_fraction.is_finite()
            || self.trigger_fraction <= 0.0
            || self.trigger_fraction > 1.0
            || !self.compact_fraction.is_finite()
            || self.compact_fraction <= 0.0
            || self.compact_fraction > 1.0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "auto compaction requires positive budget, max_compacted_bytes, check_interval, threads >= 1, and fractions in (0, 1]",
            ));
        }
        Ok(())
    }

    pub(crate) fn cutoff<K: Key, V: Value>(&self, store: &FasterKvCore<K, V>) -> Option<Address> {
        self.cutoff_with_limit(store, store.hlog.safe_head())
    }

    pub(crate) fn cutoff_with_limit<K: Key, V: Value>(
        &self,
        store: &FasterKvCore<K, V>,
        limit: Address,
    ) -> Option<Address> {
        let size = store.log_size();
        if (size as f64) < self.log_size_budget as f64 * self.trigger_fraction {
            return None;
        }
        let amount = ((size as f64 * self.compact_fraction) as u64).min(self.max_compacted_bytes);
        let begin = store.hlog.begin.load();
        let target = store.hlog.device_offset(begin).saturating_add(amount);
        let page_bits = store.hlog.page_size().trailing_zeros();
        let target_page = (target >> page_bits).min(Address::MAX_PAGE);
        let page_aligned = Address::new(target_page, 0);
        let until = if page_aligned > begin {
            page_aligned.min(limit)
        } else if begin.page() < Address::MAX_PAGE {
            Address::new(begin.page() + 1, 0).min(limit)
        } else {
            limit
        };
        (until > begin).then_some(until)
    }
}

pub(crate) struct ScheduledGuard<'a>(&'a AtomicUsize);
impl<'a> ScheduledGuard<'a> {
    pub(crate) fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}
impl Drop for ScheduledGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Stops the background compaction thread when dropped.
pub struct AutoCompaction {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl AutoCompaction {
    pub(crate) fn spawn(interval: Duration, mut poll: impl FnMut() + Send + 'static) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                std::thread::park_timeout(interval);
                if stopped.load(Ordering::Acquire) {
                    break;
                }
                poll();
            }
        });
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for AutoCompaction {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    /// Log size in bytes between the begin address and the tail.
    pub(crate) fn log_size(&self) -> u64 {
        self.hlog
            .device_offset(self.hlog.tail())
            .saturating_sub(self.hlog.device_offset(self.hlog.begin.load()))
    }

    pub(crate) fn auto_compaction_scheduled(&self) -> bool {
        self.compaction_scheduled.load(Ordering::Acquire) > 0
    }

    pub(crate) fn complete_pending_compactions(&self) {
        while self.auto_compaction_scheduled() {
            std::thread::yield_now();
        }
    }

    pub(crate) fn auto_compact_once(&self, config: &AutoCompactionConfig) -> bool {
        let Some(until) = config.cutoff(self) else {
            return false;
        };
        let _scheduled = ScheduledGuard::enter(&self.compaction_scheduled);
        let Some(mut session) = self.try_start_session() else {
            return false;
        };
        session.compact(until, true, config.threads, false).is_ok()
    }
}

impl<K: Key, V: Value> FasterKv<K, V> {
    /// Log size in bytes between the begin address and the tail.
    pub fn log_size(&self) -> u64 {
        self.inner.log_size()
    }

    /// True when a log size budget is configured (via `log_size_budget` or
    /// `auto_compaction`) and `log_size()` has reached or exceeded it.
    pub fn hlog_max_size_reached(&self) -> bool {
        let budget = self
            .inner
            .maintenance
            .budget
            .max(self.auto_compaction_config.map_or(0, |c| c.log_size_budget))
            .max(self.inner.auto_compaction_budget.load(Ordering::Relaxed));
        budget > 0 && self.log_size() >= budget
    }

    /// True while an automatic background compaction cycle is currently running.
    pub fn auto_compaction_scheduled(&self) -> bool {
        self.inner.auto_compaction_scheduled()
    }

    /// Waits until any in-progress automatic background compaction finishes.
    ///
    /// Callers holding an active `Session` on the current thread should call
    /// `Session::complete_pending_compactions()` instead so epoch/GC barriers advance.
    pub fn complete_pending_compactions(&self) {
        self.inner.complete_pending_compactions();
    }

    /// Starts caller-owned background compaction; it stops when the handle is dropped.
    /// Stops any store-owned background compaction worker first so there are never
    /// duplicate compaction threads.
    ///
    /// Must not be called while holding an active un-refreshed `Session` on the
    /// current thread if a store-owned background compaction worker is active.
    pub fn spawn_auto_compaction(self: &Arc<Self>, config: AutoCompactionConfig) -> AutoCompaction {
        config
            .validate()
            .expect("invalid auto compaction configuration");
        self.stop_background_compaction();
        self.inner
            .auto_compaction_budget
            .fetch_max(config.log_size_budget, Ordering::Relaxed);
        let store = self.clone();
        AutoCompaction::spawn(config.check_interval, move || {
            store.auto_compact_once(&config);
        })
    }

    /// Compacts once if the log exceeds the trigger size; returns whether it did.
    /// Returns `false` if `config` is invalid.
    pub fn auto_compact_once(&self, config: &AutoCompactionConfig) -> bool {
        if config.validate().is_err() {
            return false;
        }
        self.inner.auto_compact_once(config)
    }
}
