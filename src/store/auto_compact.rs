//! Background log compaction (FASTER `AutoCompactHlog`, `HlogCompactionConfig`).
//!
//! A thread checks the log size every `check_interval`; once it reaches
//! `trigger_fraction` of the budget, it compacts the oldest `compact_fraction`
//! of the log (at most `max_compacted_bytes`, and never past the in-memory
//! head) and truncates it. Unlike FASTER the budget must be given and the
//! compaction point is rounded down to a page boundary.
use super::{FasterKv, FasterKvCore};
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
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

    /// Pure cutoff calculation: given `log_size` in bytes, current `begin`,
    /// upper `limit`, and log `page_bits`, returns the page-aligned compaction
    /// target clamped to `limit`, or `None` if below trigger threshold or no
    /// progress past `begin` is possible.
    pub(crate) fn compute_cutoff(
        &self,
        log_size: u64,
        begin: Address,
        limit: Address,
        page_bits: u32,
    ) -> Option<Address> {
        if (log_size as f64) < self.log_size_budget as f64 * self.trigger_fraction {
            return None;
        }
        let amount =
            ((log_size as f64 * self.compact_fraction) as u64).min(self.max_compacted_bytes);
        let page_size = 1u64.checked_shl(page_bits).unwrap_or(u64::MAX);
        let begin_offset = begin
            .page()
            .saturating_mul(page_size)
            .saturating_add(begin.offset());
        let target = begin_offset.saturating_add(amount);
        let target_page = if page_bits < 64 {
            (target >> page_bits).min(Address::MAX_PAGE)
        } else {
            0
        };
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

    pub(crate) fn cutoff<K: Key, V: Value>(&self, store: &FasterKvCore<K, V>) -> Option<Address> {
        self.cutoff_with_limit(store, store.hlog.safe_head())
    }

    pub(crate) fn cutoff_with_limit<K: Key, V: Value>(
        &self,
        store: &FasterKvCore<K, V>,
        limit: Address,
    ) -> Option<Address> {
        self.compute_cutoff(
            store.log_size(),
            store.hlog.begin.load(),
            limit,
            store.hlog.page_size().trailing_zeros(),
        )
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_every_invalid_field() {
        let base = AutoCompactionConfig::with_budget(1 << 20);
        assert!(base.validate().is_ok());

        let invalid_cases = [
            AutoCompactionConfig {
                log_size_budget: 0,
                ..base
            },
            AutoCompactionConfig {
                max_compacted_bytes: 0,
                ..base
            },
            AutoCompactionConfig {
                check_interval: Duration::ZERO,
                ..base
            },
            AutoCompactionConfig { threads: 0, ..base },
            AutoCompactionConfig {
                trigger_fraction: 0.0,
                ..base
            },
            AutoCompactionConfig {
                trigger_fraction: 1.1,
                ..base
            },
            AutoCompactionConfig {
                trigger_fraction: f64::NAN,
                ..base
            },
            AutoCompactionConfig {
                compact_fraction: 0.0,
                ..base
            },
            AutoCompactionConfig {
                compact_fraction: -0.1,
                ..base
            },
            AutoCompactionConfig {
                compact_fraction: f64::INFINITY,
                ..base
            },
        ];
        let store = FasterKv::<u64, u64>::new(crate::store::StoreConfig {
            index_buckets: 16,
            log: crate::log::LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        for cfg in invalid_cases {
            assert_eq!(
                cfg.validate().unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert!(!store.auto_compact_once(&cfg));
            assert!(!store.auto_compaction_scheduled());
        }
    }

    #[test]
    fn compute_cutoff_covers_threshold_capping_subpage_and_max_page_saturation() {
        let cfg = AutoCompactionConfig {
            log_size_budget: 10 * 4096,
            check_interval: Duration::from_millis(10),
            trigger_fraction: 0.8,
            compact_fraction: 0.25,
            max_compacted_bytes: 3 * 4096,
            threads: 2,
        };
        let page_bits = 12; // 4096 bytes/page

        // Below trigger threshold (7 pages < 8 pages).
        assert_eq!(
            cfg.compute_cutoff(7 * 4096, Address::new(0, 64), Address::new(6, 0), page_bits),
            None
        );

        // Above trigger (8 pages): 25% = 2 pages -> target page 2, clamped to limit 6.
        assert_eq!(
            cfg.compute_cutoff(8 * 4096, Address::new(0, 64), Address::new(6, 0), page_bits),
            Some(Address::new(2, 0))
        );

        // Capped by max_compacted_bytes (3 pages) when 25% of 20 pages = 5 pages.
        assert_eq!(
            cfg.compute_cutoff(
                20 * 4096,
                Address::new(1, 0),
                Address::new(15, 0),
                page_bits
            ),
            Some(Address::new(4, 0))
        );

        // Clamped by `limit`.
        assert_eq!(
            cfg.compute_cutoff(
                20 * 4096,
                Address::new(1, 0),
                Address::new(2, 128),
                page_bits
            ),
            Some(Address::new(2, 128))
        );

        // Sub-page compact amount rounds up to `begin.page() + 1` when page_aligned <= begin.
        let tiny = AutoCompactionConfig {
            compact_fraction: 0.01,
            ..cfg
        };
        assert_eq!(
            tiny.compute_cutoff(
                8 * 4096,
                Address::new(3, 128),
                Address::new(6, 0),
                page_bits
            ),
            Some(Address::new(4, 0))
        );

        // Already at limit: no progress possible.
        assert_eq!(
            cfg.compute_cutoff(10 * 4096, Address::new(4, 0), Address::new(4, 0), page_bits),
            None
        );

        // `Address::MAX_PAGE` saturation: never overflows page number.
        let max_begin = Address::new(Address::MAX_PAGE, 64);
        let max_limit = Address::new(Address::MAX_PAGE, 512);
        assert_eq!(
            cfg.compute_cutoff(20 * 4096, max_begin, max_limit, page_bits),
            Some(max_limit)
        );
        assert_eq!(
            cfg.compute_cutoff(20 * 4096, max_limit, max_limit, page_bits),
            None
        );
    }
}
