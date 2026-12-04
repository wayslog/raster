//! Safe public `FasterKv` log boundary and scan views, also exercised under Miri.
use raster::core::device::{Device, NullDevice, ReadCallback, WriteCallback};
use raster::core::{
    Address, FIRST_VALID_OFFSET, FasterKv, Guid, KeyContext, LogConfig, ReadContext, Status,
    StoreConfig, UpsertContext, ValueSlot,
};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn store_config() -> StoreConfig {
    StoreConfig {
        index_buckets: 16,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    }
}

#[derive(Clone)]
struct PutGet {
    key: u64,
    value: u64,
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

#[derive(Default)]
struct DeferredWrites {
    pending: Mutex<Vec<WriteCallback>>,
    writes: AtomicUsize,
}

impl Device for DeferredWrites {
    unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.pending.lock().unwrap().push(done);
    }

    fn read_async(&self, _: u64, _: usize, done: ReadCallback) {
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

#[test]
fn pending_flush_survives_moving_the_store_handle() {
    fn begin_flush(device: Arc<DeferredWrites>) -> FasterKv<u64, AtomicU64> {
        let store = FasterKv::with_device(store_config(), device);
        {
            let mut session = store.start_session_with_guid(Guid(1));
            // 64 + 40 * 24 = 1024 (exact 512B sector boundary => async flush).
            for k in 0..40u64 {
                let mut op = PutGet {
                    key: k,
                    value: k + 1,
                };
                assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
            }
        }
        assert_eq!(store.tail_address(), Address::new(0, 1024));
        store.shift_read_only_to(store.tail_address());
        store
    }
    let device = Arc::new(DeferredWrites::default());
    let store = Box::new(begin_flush(device.clone()));
    let target = store.tail_address();
    assert_eq!(device.writes.load(Ordering::Relaxed), 1);
    device.complete_with(|| Ok(()));
    assert_eq!(store.flushed_until_address(), target);
}

#[test]
fn asynchronous_flush_failure_releases_pending_writes_on_drop() {
    let device = Arc::new(DeferredWrites::default());
    let store = FasterKv::<u64, AtomicU64>::with_device(store_config(), device.clone());
    {
        let mut session = store.start_session_with_guid(Guid(1));
        // First sector-aligned batch: 64 + 40 * 24 = 1024.
        for k in 0..40u64 {
            let mut op = PutGet {
                key: k,
                value: k + 10,
            };
            assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
        }
    }
    assert_eq!(store.tail_address(), Address::new(0, 1024));
    store.shift_read_only_to(store.tail_address());
    {
        let mut session = store.start_session_with_guid(Guid(1));
        // Second sector-aligned batch: 1024 + 64 * 24 = 2560.
        for k in 40..104u64 {
            let mut op = PutGet {
                key: k,
                value: k + 10,
            };
            assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
        }
    }
    assert_eq!(store.tail_address(), Address::new(0, 2560));
    store.shift_read_only_to(store.tail_address());
    assert_eq!(device.writes.load(Ordering::Relaxed), 2);
    assert!(!store.flush_failed());
    std::thread::scope(|scope| {
        scope.spawn(|| {
            device.complete_with(|| Err(std::io::Error::other("injected async write failure")));
        });
    });
    assert!(store.flush_failed());
    assert_eq!(
        store.flushed_until_address(),
        Address::new(0, FIRST_VALID_OFFSET)
    );
    drop(store);
}

#[test]
fn invalid_read_only_boundaries_are_rejected_without_side_effects() {
    let device = Arc::new(DeferredWrites::default());
    let store = FasterKv::<u64, AtomicU64>::with_device(store_config(), device.clone());
    let mut session = store.start_session_with_guid(Guid(1));
    let mut k = 0u64;
    while store.tail_address().page() == 0 {
        let mut op = PutGet {
            key: k,
            value: k * 2,
        };
        assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
        k += 1;
    }
    let tail = store.tail_address();
    assert!(tail.page() >= 1);
    let before = (
        store.read_only_address(),
        store.safe_read_only_address(),
        store.flushed_until_address(),
    );
    for address in [
        Address::new(0, 4097),
        Address::new(0, 4096),
        tail.add(8),
        Address::new(tail.page() + 1, 0),
        tail.to_read_cache(),
    ] {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.shift_read_only_to(address);
        }));
        assert!(
            result.is_err(),
            "invalid read-only boundary was accepted: {address:?}"
        );
        assert_eq!(
            (
                store.read_only_address(),
                store.safe_read_only_address(),
                store.flushed_until_address()
            ),
            before
        );
        assert_eq!(store.tail_address(), tail);
        assert_eq!(device.writes.load(Ordering::Relaxed), 0);
    }
    drop(session);
}

#[test]
fn read_only_accessors_and_scan_work_safely_under_miri() {
    let store = FasterKv::<u64, AtomicU64>::with_device(store_config(), Arc::new(NullDevice));
    assert_eq!(store.begin_address(), Address::new(0, FIRST_VALID_OFFSET));
    assert_eq!(store.head_address(), Address::new(0, FIRST_VALID_OFFSET));
    assert_eq!(
        store.safe_head_address(),
        Address::new(0, FIRST_VALID_OFFSET)
    );
    assert_eq!(store.log_page_size(), 4096);
    assert_eq!(store.log_frames(), 4);
    assert_eq!(store.log_allocated_frames(), 2);

    {
        let mut session = store.start_session_with_guid(Guid(1));
        for k in 1..=10u64 {
            let mut op = PutGet {
                key: k,
                value: k * 100,
            };
            assert_eq!(session.upsert(&mut op, k), Status::Ok);
        }
    }
    let end = store.tail_address();
    store.shift_read_only_to(end);
    assert_eq!(store.safe_read_only_address(), end);

    let mut scanner = store.scan(store.begin_address(), end);
    let mut seen = Vec::new();
    while let Some(mut page) = scanner.next_page().unwrap() {
        for rec in page.records() {
            seen.push((*rec.key, rec.value.unwrap().load(Ordering::Relaxed)));
        }
        assert!(page.error().is_none());
    }
    assert_eq!(seen.len(), 10);
    for (idx, (k, v)) in seen.into_iter().enumerate() {
        let expected = (idx + 1) as u64;
        assert_eq!((k, v), (expected, expected * 100));
    }
}
