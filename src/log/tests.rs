#[cfg(test)]
mod unit_tests {
    use crate::log::*;

    #[test]
    fn default_and_full_mutable_fractions_allow_bounded_rollover() {
        for frames in [4, 8, 16] {
            for fraction in [LogConfig::default().mutable_fraction, 1.0] {
                let epoch = Arc::new(LightEpoch::new());
                let log = HybridLog::new(
                    LogConfig {
                        page_bits: 12,
                        memory_pages: frames,
                        mutable_fraction: fraction,
                    },
                    epoch.clone(),
                    Arc::new(crate::device::NullDevice),
                );
                let slot = epoch.reserve().unwrap();
                epoch.protect(&slot);
                for _ in 0..frames * 4 {
                    let mut allocated = false;
                    for _ in 0..100 {
                        match log.allocate(log.page_size()) {
                            Allocation::Ok(_) => {
                                allocated = true;
                                break;
                            }
                            Allocation::PageFull(page) | Allocation::Retry(page) => {
                                log.new_page(page);
                                epoch.protect_and_drain(&slot);
                            }
                        }
                    }
                    assert!(
                        allocated,
                        "rollover stalled: {frames} frames, {fraction} mutable"
                    );
                }
                assert!(log.safe_head().page() > frames);
                epoch.release(slot);
            }
        }
    }

    #[test]
    fn deferred_work_does_not_keep_the_epoch_alive() {
        let epoch = Arc::new(LightEpoch::new());
        let log = HybridLog::new(
            LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            epoch.clone(),
            Arc::new(crate::device::NullDevice),
        );
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let storage = Arc::downgrade(&log.storage);
        let _ = log.allocate(448);
        log.shift_read_only_to(log.tail());
        drop(log);
        assert!(storage.upgrade().is_some(), "queued work owns its frames");
        let observer = Arc::downgrade(&epoch);
        drop(epoch);
        assert!(observer.upgrade().is_none(), "no epoch ownership cycle");
        assert!(
            storage.upgrade().is_none(),
            "discarded work releases its frames"
        );
    }

    fn small_log() -> (Arc<LightEpoch>, HybridLog) {
        let epoch = Arc::new(LightEpoch::new());
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let log = HybridLog::new(config, epoch.clone(), Arc::new(crate::device::NullDevice));
        (epoch, log)
    }

    #[test]
    fn recovery_mutation_rejects_deferred_and_inflight_flushes() {
        use crate::device::{ReadCallback, WriteCallback};
        use std::sync::Mutex;

        #[derive(Default)]
        struct DeferredWrite(Mutex<Option<WriteCallback>>);

        impl Device for DeferredWrite {
            unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
                assert!(self.0.lock().unwrap().replace(done).is_none());
            }

            fn read_async(&self, _: u64, _: usize, _: ReadCallback) {
                panic!("unexpected read");
            }
        }

        let epoch = Arc::new(LightEpoch::new());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let device = Arc::new(DeferredWrite::default());
        let mut log = HybridLog::new(
            LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            epoch.clone(),
            device.clone(),
        );
        let begin = log.begin.load();
        let _ = log.allocate(448);
        let tail = log.tail();
        log.shift_read_only_to(tail);
        assert!(device.0.lock().unwrap().is_none());
        for _ in 0..2 {
            let overwritten = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                log.load_page(0, &[7; 512]);
            }));
            assert!(overwritten.is_err());
            let reset = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                log.recovery_reset(begin, begin, begin);
            }));
            assert!(reset.is_err());
            assert_eq!(log.tail(), tail);
            assert_eq!(log.read_only.load(), tail);
            assert_eq!(log.flushed_until(), begin);
            // SAFETY: the page is resident and initialized; neither rejected
            // recovery operation may modify it while the flush owns it.
            assert_eq!(unsafe { *log.get(begin) }, 0);
            epoch.protect_and_drain(&slot);
            assert!(device.0.lock().unwrap().is_some());
        }
        device.0.lock().unwrap().take().unwrap()(Ok(()));
        assert_eq!(log.flushed_until(), tail);
        epoch.release(slot);
        // Once both the action and callback have released their references,
        // the internal helper can access the exclusively owned storage.
        log.load_page(0, &[7; 512]);
    }

    #[test]
    fn allocations_fill_pages_and_advance() {
        let (epoch, log) = small_log();
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let mut last = Address::default();
        for _ in 0..2000 {
            loop {
                match log.allocate(64) {
                    Allocation::Ok(address) => {
                        assert!(address > last && address.offset() + 64 <= 4096);
                        last = address;
                        break;
                    }
                    Allocation::PageFull(page) => {
                        while log.new_page(page) != NewPageResult::Opened {
                            epoch.protect_and_drain(&slot);
                        }
                    }
                    Allocation::Retry(_) => {
                        epoch.protect_and_drain(&slot);
                    }
                }
            }
        }
        epoch.protect_and_drain(&slot);
        assert!(last.page() > 20);
        assert!(log.head.load().page() + 4 > last.page());
        assert!(log.read_only.load() <= log.tail());
        epoch.release(slot);
    }

    #[test]
    fn blocked_large_allocations_do_not_advance_or_wrap_tail() {
        let (_, log) = small_log();
        for offset in [log.page_size + 8, (1 << TAIL_OFFSET_BITS) - 8] {
            let tail = (3 << TAIL_OFFSET_BITS) | offset;
            log.tail.0.store(tail, Ordering::Release);
            for _ in 0..100 {
                assert!(matches!(log.allocate(log.page_size), Allocation::Retry(3)));
                assert_eq!(
                    log.tail.0.load(Ordering::Acquire),
                    tail,
                    "waiting for a frame must not consume offset bits"
                );
            }
        }
    }

    #[test]
    fn all_session_slots_and_public_cas_keep_the_tail_offset_bounded() {
        use crate::core::epoch::MAX_SLOTS;
        let (epoch, log) = small_log();
        log.tail
            .0
            .store((3 << TAIL_OFFSET_BITS) | log.page_size, Ordering::Release);
        let ready = std::sync::Barrier::new(MAX_SLOTS + 1);
        let crossed = std::sync::Barrier::new(MAX_SLOTS + 1);
        std::thread::scope(|scope| {
            for _ in 0..MAX_SLOTS {
                scope.spawn(|| {
                    let slot = epoch.reserve().unwrap();
                    ready.wait();
                    crossed.wait();
                    // SAFETY: each reserved slot performs exactly one call;
                    // no failed reservation is retried on the closed page.
                    let result = unsafe { log.reserve_for_session(log.page_size) };
                    epoch.release(slot);
                    assert!(matches!(result, Allocation::Retry(3)));
                });
            }
            ready.wait();
            assert!(matches!(
                log.allocate(log.page_size),
                Allocation::PageFull(3)
            ));
            crossed.wait();
        });
        let expected = (3 << TAIL_OFFSET_BITS) | (2 * log.page_size);
        assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
        for _ in 0..100 {
            assert!(matches!(log.allocate(log.page_size), Allocation::Retry(3)));
            assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
        }
    }

    #[test]
    fn cancelling_rejected_reservation_preserves_new_page_tail() {
        let (_, log) = small_log();
        let expected = (4 << TAIL_OFFSET_BITS) | 24;
        log.tail.0.store(expected, Ordering::Release);
        log.cancel_rejected_reservation(3, log.page_size);
        assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
    }

    #[test]
    fn released_slots_do_not_accumulate_rejected_reservations() {
        let (epoch, log) = small_log();
        let expected = (3 << TAIL_OFFSET_BITS) | (2 * log.page_size);
        log.tail.0.store(expected, Ordering::Release);
        for _ in 0..1000 {
            let slot = epoch.reserve().unwrap();
            // SAFETY: this slot owns only this reservation. Rejected internal
            // reservations must be cancelled before control leaves the method.
            let result = unsafe { log.reserve_for_session(log.page_size) };
            epoch.release(slot);
            assert!(matches!(result, Allocation::Retry(3)));
            assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
        }
    }

    #[test]
    fn panicking_page_wait_cancels_reservation_before_slot_reuse() {
        use crate::core::epoch::MAX_SLOTS;
        use crate::core::store::{FasterKv, StoreConfig};

        let store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(crate::device::NullDevice),
        );
        let occupied: Vec<_> = (0..MAX_SLOTS - 1)
            .map(|_| store.inner.epoch.reserve().unwrap())
            .collect();
        let slot = store.inner.epoch.reserve().unwrap();
        store.inner.epoch.protect(&slot);
        let page_size = store.inner.hlog.page_size();
        let closed = (3 << TAIL_OFFSET_BITS) | (2 * page_size);
        store.inner.hlog.tail.0.store(closed, Ordering::Release);
        // The old protection keeps this action queued until block_allocate
        // refreshes while waiting for the closed page's frame to become free.
        store
            .inner
            .epoch
            .bump_with_action(|| panic!("injected page wait failure"));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.inner.block_allocate(&slot, page_size)
        }));
        store.inner.epoch.release(slot);
        assert!(result.is_err());
        assert_eq!(store.inner.hlog.tail.0.load(Ordering::Acquire), closed);

        // Every other slot is still occupied, so this must reuse the slot
        // released after unwinding. No rejected size may survive its reuse.
        let reused = store.inner.epoch.reserve().unwrap();
        // SAFETY: this exclusively owned slot makes only one reservation.
        let allocation = unsafe { store.inner.hlog.reserve_for_session(page_size) };
        store.inner.epoch.release(reused);
        for slot in occupied {
            store.inner.epoch.release(slot);
        }
        assert!(matches!(allocation, Allocation::Retry(3)));
        assert_eq!(store.inner.hlog.tail.0.load(Ordering::Acquire), closed);
    }

    #[test]
    fn blocked_store_reservations_remain_bounded_until_a_new_page_opens() {
        use crate::core::store::{FasterKv, StoreConfig};
        use std::time::{Duration, Instant};

        const WRITERS: usize = 4;
        let store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(crate::device::NullDevice),
        );
        let pin = store.inner.epoch.reserve().unwrap();
        store.inner.epoch.protect_and_drain(&pin);
        let page_size = store.inner.hlog.page_size();
        for page in 0..4 {
            let tail = store.inner.hlog.tail();
            assert_eq!(tail.page(), page);
            assert!(matches!(
                store.inner.hlog.allocate(page_size - tail.offset()),
                Allocation::Ok(_)
            ));
            if page < 3 {
                assert_eq!(store.inner.hlog.new_page(page), NewPageResult::Opened);
            }
        }
        let ready = std::sync::Barrier::new(WRITERS + 1);
        let minimum = (3 << TAIL_OFFSET_BITS) | (2 * page_size);
        let maximum = (3 << TAIL_OFFSET_BITS) | ((WRITERS as u64 + 1) * page_size);
        let (observed, public_retries, pages) = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for _ in 0..WRITERS {
                workers.push(scope.spawn(|| {
                    let slot = store.inner.epoch.reserve().unwrap();
                    store.inner.epoch.protect_and_drain(&slot);
                    ready.wait();
                    let address = store.inner.block_allocate(&slot, page_size).unwrap();
                    store.inner.epoch.release(slot);
                    assert_eq!(address.offset(), 0);
                    address.page()
                }));
            }
            ready.wait();
            let deadline = Instant::now() + Duration::from_secs(5);
            while store.inner.hlog.tail.0.load(Ordering::Acquire) < minimum
                && Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            // Later arrivals can temporarily reserve before cancelling. The
            // invariant is the participant bound, not a constant closed offset.
            let mut observed = Vec::with_capacity(1002);
            observed.push(store.inner.hlog.tail.0.load(Ordering::Acquire));
            for _ in 0..1000 {
                observed.push(store.inner.hlog.tail.0.load(Ordering::Acquire));
                std::thread::yield_now();
            }
            let mut public_retries = true;
            for _ in 0..100 {
                public_retries &=
                    matches!(store.inner.hlog.allocate(page_size), Allocation::Retry(3));
            }
            observed.push(store.inner.hlog.tail.0.load(Ordering::Acquire));
            // Always release the old reader before checking the verdict, so
            // even a red run can drain the allocation threads and retain output.
            store.inner.epoch.release(pin);
            let pages: std::collections::BTreeSet<_> = workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect();
            (observed, public_retries, pages)
        });
        assert!(public_retries);
        assert!(
            observed
                .iter()
                .all(|word| (minimum..=maximum).contains(word)),
            "blocked reservations exceeded bounds {minimum}..={maximum}: observed {:?}..={:?}",
            observed.iter().min(),
            observed.iter().max()
        );
        assert_eq!(pages.len(), WRITERS);
        assert!(pages.iter().all(|page| *page >= 4));
    }

    #[test]
    fn lazy_recovery_reset_and_load_page_allocate_only_needed_frames() {
        let epoch = Arc::new(LightEpoch::new());
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 16,
            mutable_fraction: 0.5,
        };
        // Case 1: load_page on page 5, tail at exact page boundary (6, 0).
        let mut log = HybridLog::with_pre_allocate(
            config,
            false,
            epoch.clone(),
            Arc::new(crate::device::NullDevice),
        );
        assert_eq!(log.allocated_frames(), 2);
        log.load_page(5, &[0xAB; 128]);
        assert_eq!(log.allocated_frames(), 3); // frames {0, 1, 5}
        log.recovery_reset(Address::new(5, 0), Address::new(5, 0), Address::new(6, 0));
        // frames {0, 1, 5, 6, 7}
        assert_eq!(log.allocated_frames(), 5);
        // SAFETY: page 5 was loaded above; bytes [0..128) match and [128..4096) are zeroed.
        unsafe {
            assert_eq!(*log.get(Address::new(5, 0)), 0xAB);
            assert_eq!(*log.get(Address::new(5, 127)), 0xAB);
            assert_eq!(*log.get(Address::new(5, 128)), 0);
        }
        // Allocation at exact boundary page 6 succeeds immediately without null deref.
        let addr = match log.allocate(64) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected allocation on page 6"),
        };
        assert_eq!(addr, Address::new(6, 0));
        // SAFETY: freshly allocated range on page 6.
        unsafe {
            assert_eq!(*log.get(addr), 0);
            *log.get(addr) = 0x55;
            assert_eq!(*log.get(addr), 0x55);
        }

        // Case 2: empty-window recovery on arbitrary page 5 (begin == head == tail).
        let mut empty = HybridLog::with_pre_allocate(
            config,
            false,
            epoch.clone(),
            Arc::new(crate::device::NullDevice),
        );
        let target = Address::new(5, 64);
        empty.recovery_reset(target, target, target);
        // {0, 1} U {5, 6} = 4 frames.
        assert_eq!(empty.allocated_frames(), 4);
        let addr = match empty.allocate(64) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected allocation on page 5"),
        };
        assert_eq!(addr, target);
        // SAFETY: freshly allocated zeroed range on page 5.
        unsafe { assert_eq!(*empty.get(addr), 0) };

        // Case 3: synthetic recovery_reset with head < tail across unallocated intermediate pages.
        let mut gap =
            HybridLog::with_pre_allocate(config, false, epoch, Arc::new(crate::device::NullDevice));
        gap.recovery_reset(Address::new(4, 0), Address::new(4, 0), Address::new(6, 64));
        // {0, 1} U {4, 5, 6, 7} = 6 frames.
        assert_eq!(gap.allocated_frames(), 6);
        for page in 4..=7 {
            // SAFETY: all pages in [4, 7] were allocated and zeroed above.
            unsafe { assert_eq!(*gap.get(Address::new(page, 0)), 0) };
        }
    }
}

#[cfg(test)]
mod flush_tests {
    use crate::device::FileDevice;
    use crate::device::SECTOR;
    use crate::log::*;

    #[test]
    fn read_only_shift_to_unaligned_address_flushes_exact_prefix() {
        let dir = std::env::temp_dir().join(format!("raster-hlog-flush-{}", std::process::id()));
        let device = Arc::new(FileDevice::open_with(&dir, 20, 2, true).unwrap());
        let epoch = Arc::new(LightEpoch::new());
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        };
        let log = HybridLog::new(config, epoch.clone(), device.clone());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        // Fill ~2.5 pages with recognizable bytes.
        let mut last = Address::default();
        for i in 0..400u64 {
            let address = loop {
                match log.allocate(24) {
                    Allocation::Ok(address) => break address,
                    Allocation::PageFull(page) => {
                        while log.new_page(page) != NewPageResult::Opened {
                            epoch.protect_and_drain(&slot);
                        }
                    }
                    Allocation::Retry(_) => {}
                }
            };
            // SAFETY: freshly allocated, exclusive, in memory.
            unsafe { std::ptr::write_bytes(log.get(address), (i % 251) as u8 + 1, 24) };
            last = address;
        }
        let target = Address::new(last.page(), last.offset() - 24 * 7 + 12);
        assert_ne!(target.offset() % SECTOR, 0);
        log.shift_read_only_to(target);
        let started = std::time::Instant::now();
        while log.flushed_until() < target {
            epoch.protect_and_drain(&slot);
            assert!(started.elapsed().as_secs() < 10, "flush did not complete");
        }
        assert_eq!(log.flushed_until(), target);
        let begin = Address::new(0, FIRST_VALID_OFFSET);
        let len = (log.device_offset(target) - log.device_offset(begin)) as usize;
        let (tx, rx) = std::sync::mpsc::channel();
        log.read_async(begin, len, Box::new(move |r| tx.send(r).unwrap()));
        let disk = rx.recv().unwrap().unwrap();
        let mut memory = Vec::with_capacity(len);
        let mut at = begin;
        while at < target {
            let page_end = Address::new(at.page() + 1, 0).min(target);
            let n = (log.device_offset(page_end) - log.device_offset(at)) as usize;
            // SAFETY: resident, read-only bytes.
            memory.extend_from_slice(unsafe { std::slice::from_raw_parts(log.get(at), n) });
            at = page_end;
        }
        assert_eq!(disk, memory);
        epoch.release(slot);
        drop(log);
        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[derive(Default)]
    struct DeferredWrites {
        pending: std::sync::Mutex<Vec<crate::device::WriteCallback>>,
        writes: std::sync::atomic::AtomicUsize,
    }

    impl Device for DeferredWrites {
        unsafe fn write_async(
            &self,
            _: u64,
            _: *const u8,
            _: usize,
            done: crate::device::WriteCallback,
        ) {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.pending.lock().unwrap().push(done);
        }

        fn read_async(&self, _: u64, _: usize, done: crate::device::ReadCallback) {
            done(Err(std::io::Error::other("write-only test device")));
        }
    }

    impl DeferredWrites {
        fn complete_with(&self, result: impl Fn() -> std::io::Result<()>) {
            let pending = std::mem::take(&mut *self.pending.lock().unwrap());
            for done in pending {
                done(result());
            }
        }
    }

    fn small_log_config() -> LogConfig {
        LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        }
    }

    #[test]
    fn deferred_epoch_action_survives_dropped_log_handle() {
        let epoch = Arc::new(LightEpoch::new());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let log = Box::new(HybridLog::new(
            small_log_config(),
            epoch.clone(),
            Arc::new(crate::device::NullDevice),
        ));
        let _ = log.allocate(24);
        log.shift_read_only_to(log.tail());
        drop(log);
        epoch.protect_and_drain(&slot);
        epoch.release(slot);
    }

    #[test]
    fn pending_flush_survives_moving_the_log_handle() {
        fn begin_flush(device: Arc<DeferredWrites>) -> HybridLog {
            let log = HybridLog::new(small_log_config(), Arc::new(LightEpoch::new()), device);
            let _ = log.allocate(448);
            log.shift_read_only_to(log.tail());
            log
        }
        let device = Arc::new(DeferredWrites::default());
        let log = Box::new(begin_flush(device.clone()));
        assert_eq!(device.writes.load(Ordering::Relaxed), 1);
        device.complete_with(|| Ok(()));
        assert_eq!(log.flushed_until(), Address::new(0, 512));
    }

    #[test]
    fn asynchronous_flush_failure_releases_pending_writes() {
        let device = Arc::new(DeferredWrites::default());
        let log = HybridLog::new(
            small_log_config(),
            Arc::new(LightEpoch::new()),
            device.clone(),
        );
        let _ = log.allocate(448);
        log.shift_read_only_to(log.tail());
        let _ = log.allocate(512);
        log.shift_read_only_to(log.tail());
        assert_eq!(device.writes.load(Ordering::Relaxed), 2);
        assert!(!log.flush_failed());
        std::thread::scope(|scope| {
            scope.spawn(|| {
                device.complete_with(|| Err(std::io::Error::other("injected async write failure")));
            });
        });
        assert!(log.flush_failed());
        assert_eq!(log.flushed_until(), Address::new(0, 64));
        drop(log);
    }

    #[test]
    fn out_of_page_pointer_is_safe_to_compute_without_dereferencing() {
        let log = HybridLog::new(
            small_log_config(),
            Arc::new(LightEpoch::new()),
            Arc::new(crate::device::NullDevice),
        );
        let base = log.get(Address::new(0, 0));
        assert_eq!(log.get(Address::new(0, 8192)), base.wrapping_add(8192));
    }

    #[test]
    fn invalid_read_only_boundaries_are_rejected_before_publication() {
        let epoch = Arc::new(LightEpoch::new());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let device = Arc::new(DeferredWrites::default());
        let log = HybridLog::new(small_log_config(), epoch.clone(), device.clone());
        let _ = log.allocate(4096 - 64);
        assert_eq!(log.new_page(0), NewPageResult::Opened);
        let _ = log.allocate(512);
        let tail = log.tail();
        assert_eq!(tail, Address::new(1, 512));
        let before = (
            log.read_only.load(),
            log.safe_read_only(),
            log.flushed_until(),
        );
        let before_epoch = epoch.current_epoch();
        for address in [
            Address::new(0, 4097),
            Address::new(0, 4096),
            Address::new(1, 520),
            Address::new(2, 0),
            tail.to_read_cache(),
        ] {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                log.shift_read_only_to(address);
            }));
            assert!(
                result.is_err(),
                "invalid read-only boundary was accepted: {address:?}"
            );
            assert_eq!(
                (
                    log.read_only.load(),
                    log.safe_read_only(),
                    log.flushed_until()
                ),
                before
            );
            assert_eq!(epoch.current_epoch(), before_epoch);
            assert_eq!(log.tail(), tail);
            assert_eq!(device.writes.load(Ordering::Relaxed), 0);
        }
        epoch.release(slot);
    }

    #[test]
    fn progressive_page_rollover_allocates_k_plus_two_and_wraps_cleanly() {
        let epoch = Arc::new(LightEpoch::new());
        let log = HybridLog::with_pre_allocate(
            LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            false,
            epoch.clone(),
            Arc::new(crate::device::NullDevice),
        );
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);

        assert_eq!(log.allocated_frames(), 2);
        let first = match log.allocate(log.page_size() - FIRST_VALID_OFFSET) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected page 0 allocation"),
        };
        assert_eq!(first, Address::new(0, FIRST_VALID_OFFSET));
        assert_eq!(log.allocated_frames(), 2);

        for page in 0..20u64 {
            match log.allocate(64) {
                Allocation::PageFull(full) => {
                    assert_eq!(full, page);
                    while log.new_page(full) != NewPageResult::Opened {
                        epoch.protect_and_drain(&slot);
                    }
                }
                _ => panic!("expected page {page} to be full"),
            }
            let expected_frames = (page + 3).min(log.frames());
            assert_eq!(log.allocated_frames(), expected_frames);

            let addr = match log.allocate(log.page_size()) {
                Allocation::Ok(addr) => addr,
                _ => panic!("expected full-page allocation on page {}", page + 1),
            };
            assert_eq!(addr, Address::new(page + 1, 0));
            // SAFETY: `addr` is freshly allocated and exclusively owned by this test.
            unsafe {
                let slice = std::slice::from_raw_parts_mut(log.get(addr), log.page_size() as usize);
                assert!(slice.iter().all(|&b| b == 0));
                slice.fill(((page + 1) % 251) as u8 + 1);
            }
            epoch.protect_and_drain(&slot);
        }

        assert_eq!(log.allocated_frames(), 8);
        assert!(log.safe_head().page() >= 12);
        epoch.release(slot);
    }

    #[test]
    fn hybrid_log_partial_sector_pooled_flush_adr0003_safety() {
        struct MemDevice {
            storage: Arc<std::sync::Mutex<Vec<u8>>>,
            defer: std::sync::atomic::AtomicBool,
            pending: std::sync::Mutex<Vec<Box<dyn FnOnce() + Send>>>,
        }
        impl MemDevice {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    storage: Arc::new(std::sync::Mutex::new(Vec::new())),
                    defer: std::sync::atomic::AtomicBool::new(false),
                    pending: std::sync::Mutex::new(Vec::new()),
                })
            }
            fn complete_all(&self) {
                let jobs = std::mem::take(&mut *self.pending.lock().unwrap());
                for job in jobs {
                    job();
                }
            }
        }
        impl Device for MemDevice {
            unsafe fn write_async(
                &self,
                offset: u64,
                data: *const u8,
                len: usize,
                done: crate::device::WriteCallback,
            ) {
                let off = offset as usize;
                if self.defer.load(Ordering::Acquire) {
                    struct RawPtr(*const u8);
                    // SAFETY: Caller guarantees `data..data+len` remains valid until `done` runs.
                    unsafe impl Send for RawPtr {}
                    impl RawPtr {
                        fn get(&self) -> *const u8 {
                            self.0
                        }
                    }
                    let ptr = RawPtr(data);
                    let storage = self.storage.clone();
                    self.pending.lock().unwrap().push(Box::new(move || {
                        // SAFETY: `ptr.get()..ptr.get()+len` stays valid until `done` runs.
                        let slice = unsafe { std::slice::from_raw_parts(ptr.get(), len) };
                        let mut guard = storage.lock().unwrap();
                        if guard.len() < off + len {
                            guard.resize(off + len, 0);
                        }
                        guard[off..off + len].copy_from_slice(slice);
                        done(Ok(()));
                    }));
                } else {
                    // SAFETY: Caller guarantees `data..data+len` is valid for this write.
                    let slice = unsafe { std::slice::from_raw_parts(data, len) };
                    let mut guard = self.storage.lock().unwrap();
                    if guard.len() < off + len {
                        guard.resize(off + len, 0);
                    }
                    guard[off..off + len].copy_from_slice(slice);
                    done(Ok(()));
                }
            }
            fn read_async(&self, _: u64, _: usize, done: crate::device::ReadCallback) {
                done(Err(std::io::Error::other("write-only")));
            }
        }

        let device = MemDevice::new();
        let epoch = Arc::new(LightEpoch::new());
        let log = HybridLog::new(small_log_config(), epoch.clone(), device.clone());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);

        let Allocation::Ok(addr) = log.allocate(128) else {
            panic!("expected allocation on page 0");
        };
        // SAFETY: freshly allocated 128 bytes on page 0.
        unsafe { std::ptr::write_bytes(log.get(addr), 0xAB, 128) };
        log.shift_read_only_to(log.tail());
        epoch.protect_and_drain(&slot);
        assert!(log.flushed_until() >= log.tail());

        device.defer.store(true, Ordering::Release);
        let dev_completer = device.clone();
        let completer = std::thread::spawn(move || {
            while dev_completer.pending.lock().unwrap().is_empty() {
                std::thread::yield_now();
            }
            dev_completer.complete_all();
        });

        let Allocation::Ok(addr2) = log.allocate(64) else {
            panic!("expected second allocation on page 0");
        };
        // SAFETY: freshly allocated 64 bytes on page 0.
        unsafe { std::ptr::write_bytes(log.get(addr2), 0x55, 64) };
        let tail2 = log.tail();
        log.shift_read_only_to(tail2);
        epoch.protect_and_drain(&slot);
        completer.join().unwrap();
        assert!(log.flushed_until() >= tail2);

        let storage = device.storage.lock().unwrap();
        let tail_offset = tail2.offset() as usize;
        assert!(
            storage[tail_offset..SECTOR as usize]
                .iter()
                .all(|&b| b == 0)
        );

        epoch.release(slot);
        drop(log);
    }

    #[test]
    fn max_page_exhaustion_returns_out_of_memory_without_panicking_or_corrupting_tail() {
        use crate::core::store::{FasterKv, Status, StoreConfig};
        use crate::types::kv::{
            DeleteContext, KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot,
        };

        #[derive(Clone)]
        struct Op {
            key: u64,
            value: u64,
            out: Option<u64>,
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for Op {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, u64> for Op {
            fn get(&mut self, v: &u64) {
                self.out = Some(*v);
            }
        }
        // SAFETY: writes a complete u64 value.
        unsafe impl UpsertContext<u64, u64> for Op {
            fn put(&mut self, slot: ValueSlot<'_, u64>) {
                slot.write(self.value);
            }
            fn put_atomic(&mut self, _: &u64) -> bool {
                false
            }
        }
        // SAFETY: writes a complete u64 value.
        unsafe impl RmwContext<u64, u64> for Op {
            fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
                slot.write(self.value);
            }
            fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
                slot.write(old + self.value);
            }
            fn rmw_atomic(&mut self, _: &u64) -> bool {
                false
            }
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl DeleteContext<u64> for Op {}

        let store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 256,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        store.inner.hlog.set_tail_page_for_test(Address::MAX_PAGE);

        let mut session = store.start_session();
        let mut saw_oom = false;
        let mut last_ok = 0u64;
        for k in 1..=500u64 {
            let mut op = Op {
                key: k,
                value: k * 10,
                out: None,
            };
            match session.upsert(&mut op, k) {
                Status::Ok => last_ok = k,
                Status::OutOfMemory => {
                    saw_oom = true;
                    break;
                }
                other => panic!("unexpected status at key {k}: {other:?}"),
            }
        }
        assert!(saw_oom, "expected OutOfMemory once Address::MAX_PAGE fills");
        assert!(last_ok > 0);

        // `tail()` must stay valid <= Address::MAX with bit 47 clear (`!in_read_cache`).
        let tail = store.tail_address();
        assert_eq!(tail.page(), Address::MAX_PAGE);
        assert!(!tail.in_read_cache());
        assert!(tail <= Address::MAX);
        assert_eq!(tail.offset(), store.inner.hlog.page_size() - 8);

        // Subsequent RMW and tombstone delete return OutOfMemory cleanly (no panic).
        let mut rmw_op = Op {
            key: 99_999,
            value: 1,
            out: None,
        };
        assert_eq!(session.rmw(&mut rmw_op, 1000), Status::OutOfMemory);

        // Flushing up to `tail` on `Address::MAX_PAGE` must not panic or overflow.
        store.shift_read_only_to(tail);
        session.refresh();
        assert!(store.inner.hlog.flushed_until() >= tail);

        // Deleting an existing read-only key requires a tombstone -> OutOfMemory cleanly.
        let del_op = Op {
            key: 1,
            value: 0,
            out: None,
        };
        assert_eq!(session.delete(&del_op, 1001), Status::OutOfMemory);

        // Previously written resident keys remain readable!
        let mut read_op = Op {
            key: last_ok,
            value: 0,
            out: None,
        };
        assert_eq!(session.read(&mut read_op, 1002), Status::Ok);
        assert_eq!(read_op.out, Some(last_ok * 10));
    }
}
