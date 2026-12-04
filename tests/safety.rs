//! Safe public `FasterKv` log boundary and scan views, also exercised under Miri.
use raster::core::device::{Device, NullDevice, ReadCallback, WriteCallback};
use raster::core::{
    Address, AtomicSpanByte, BytesRead, BytesRmw, BytesUpsert, FIRST_VALID_OFFSET, FasterKv, Guid,
    KeyContext, LogConfig, ReadCacheConfig, ReadContext, SpanByte, SpanByteKey, Status,
    StoreConfig, UpsertContext, Value, ValueSlot,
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

#[derive(Default)]
struct InMemDevice {
    bytes: std::sync::Mutex<Vec<u8>>,
}

impl Device for InMemDevice {
    fn read_async(&self, offset: u64, len: usize, callback: ReadCallback) {
        let buf = self.bytes.lock().unwrap();
        let mut out = vec![0u8; len];
        let start = offset as usize;
        if start < buf.len() {
            let copy_len = (buf.len() - start).min(len);
            out[..copy_len].copy_from_slice(&buf[start..start + copy_len]);
        }
        callback(Ok(out));
    }

    unsafe fn write_async(
        &self,
        offset: u64,
        data: *const u8,
        len: usize,
        callback: WriteCallback,
    ) {
        // SAFETY: caller guarantees `data` is readable for `len` bytes.
        let slice = unsafe { std::slice::from_raw_parts(data, len) };
        let mut buf = self.bytes.lock().unwrap();
        let start = offset as usize;
        let end = start + len;
        if buf.len() < end {
            buf.resize(end, 0);
        }
        buf[start..end].copy_from_slice(slice);
        callback(Ok(()));
    }
}

#[test]
fn span_byte_and_atomic_span_byte_sound_under_miri() {
    let rc_cfg = ReadCacheConfig {
        pre_allocate: false,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
    };

    // 1. SpanByteKey + SpanByte: sync, disk pending, ReadCache, RMW, scan, compaction.
    {
        let dev = Arc::new(InMemDevice::default());
        let store = FasterKv::<SpanByteKey, SpanByte>::with_read_cache(store_config(), dev, rc_cfg);
        let mut s = store.start_session_with_guid(Guid(10));
        for i in 0..80u32 {
            let k = format!("k{i:03}").into_bytes();
            let v = vec![b'a' + (i % 26) as u8; 256];
            let mut up = BytesUpsert::<SpanByte>::new(k, v);
            assert_eq!(s.upsert(&mut up, (i + 1) as u64), Status::Ok);
        }
        s.refresh();
        assert!(store.head_address() > store.begin_address());

        let mut rd0 = BytesRead::<SpanByte>::new(b"k000");
        assert_eq!(s.read(&mut rd0, 100), Status::Pending);
        s.complete_pending(true);
        assert_eq!(rd0.result(), Some((Status::Ok, Some(vec![b'a'; 256]))));

        let mut rd0_rc = BytesRead::<SpanByte>::new(b"k000");
        assert_eq!(s.read(&mut rd0_rc, 101), Status::Ok);
        assert_eq!(rd0_rc.bytes(), Some(vec![b'a'; 256].as_slice()));

        let mut rmw1 = BytesRmw::<SpanByte>::new(b"k001", b"x", |cur| {
            let mut next = cur.to_vec();
            next.push(b'!');
            next
        });
        assert_eq!(s.rmw(&mut rmw1, 102), Status::Pending);
        s.complete_pending(true);
        assert_eq!(rmw1.status(), Some(Status::Ok));

        let mut scanner = store.scan(store.begin_address(), store.safe_read_only_address());
        let mut seen = 0usize;
        while let Some(mut page) = scanner.next_page().unwrap() {
            for rec in page.records() {
                let _ = (rec.key_bytes(), rec.value_bytes());
                seen += 1;
            }
            assert!(page.error().is_none());
        }
        assert!(seen > 0);
        let until = store.safe_head_address();
        assert!(s.compact(until, true, 1, false).is_ok());
    }

    // 2. SpanByteKey + AtomicSpanByte: in-place, growth, RMW, unwind, scan.
    {
        let store = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(
            store_config(),
            Arc::new(InMemDevice::default()),
        );
        let mut s = store.start_session_with_guid(Guid(11));
        let mut up = BytesUpsert::<AtomicSpanByte>::new(b"a", b"v1").with_min_capacity(16);
        assert_eq!(s.upsert(&mut up, 1), Status::Ok);
        let mut up2 = BytesUpsert::<AtomicSpanByte>::new(b"a", b"v2-fit");
        assert_eq!(s.upsert(&mut up2, 2), Status::Ok);
        let mut rmw = BytesRmw::<AtomicSpanByte>::new(b"a", b"x", |cur| {
            let mut next = cur.to_vec();
            next.extend_from_slice(b"+grow-beyond-16-bytes");
            next
        });
        assert_eq!(s.rmw(&mut rmw, 3), Status::Ok);

        let mut rd = BytesRead::<AtomicSpanByte>::new(b"a");
        assert_eq!(s.read(&mut rd, 4), Status::Ok);
        assert_eq!(rd.bytes(), Some(b"v2-fit+grow-beyond-16-bytes".as_slice()));

        drop(s);
        let end = store.tail_address();
        store.shift_read_only_to(end);
        let mut scanner = store.scan(store.begin_address(), end);
        let mut snapshots = 0usize;
        while let Some(mut page) = scanner.next_page().unwrap() {
            for rec in page.records() {
                assert_eq!(rec.key_bytes(), b"a");
                assert!(rec.value_snapshot().is_some());
                snapshots += 1;
            }
        }
        assert_eq!(snapshots, 2);
    }
}

#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MiriAlign64([u64; 8]);

// SAFETY: 64-byte aligned integer array; accepts every bit pattern.
unsafe impl Value for MiriAlign64 {
    fn initialize_empty(slot: ValueSlot<'_, Self>) {
        slot.write(Self::default());
    }
}

#[derive(Clone)]
struct U128Align64Op {
    key: u128,
    val: MiriAlign64,
}

// SAFETY: owns fixed-size `u128` key inline.
unsafe impl KeyContext<u128> for U128Align64Op {
    fn key(&self) -> &u128 {
        &self.key
    }
}

impl ReadContext<u128, MiriAlign64> for U128Align64Op {
    fn get(&mut self, value: &MiriAlign64) {
        self.val = *value;
    }
}

// SAFETY: `put` writes the complete 64-byte value.
unsafe impl UpsertContext<u128, MiriAlign64> for U128Align64Op {
    fn put(&mut self, slot: ValueSlot<'_, MiriAlign64>) {
        slot.write(self.val);
    }
    fn put_atomic(&mut self, _: &MiriAlign64) -> bool {
        false
    }
}

#[test]
fn u128_and_align64_sound_under_miri() {
    let dev = Arc::new(InMemDevice::default());
    let rc_cfg = ReadCacheConfig {
        pre_allocate: false,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
    };
    let store = FasterKv::<u128, MiriAlign64>::with_read_cache(store_config(), dev, rc_cfg);
    let mut s = store.start_session_with_guid(Guid(12));
    for i in 0..160u128 {
        let mut op = U128Align64Op {
            key: i,
            val: MiriAlign64([i as u64; 8]),
        };
        assert_eq!(s.upsert(&mut op, (i + 1) as u64), Status::Ok);
    }
    s.refresh();
    assert!(store.head_address() > store.begin_address());

    let mut rd = U128Align64Op {
        key: 0,
        val: MiriAlign64::default(),
    };
    assert_eq!(s.read(&mut rd, 100), Status::Pending);
    s.complete_pending(true);

    let mut rd_rc = U128Align64Op {
        key: 0,
        val: MiriAlign64::default(),
    };
    assert_eq!(s.read(&mut rd_rc, 101), Status::Ok);
    assert_eq!(rd_rc.val, MiriAlign64([0; 8]));

    let until = store.safe_head_address();
    assert!(s.compact(until, true, 1, false).is_ok());
}

#[test]
fn atomic_span_byte_disk_and_compaction_sound_under_miri() {
    let dev = Arc::new(InMemDevice::default());
    let store = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(store_config(), dev);
    let mut s = store.start_session_with_guid(Guid(20));
    for i in 0..80u32 {
        let k = format!("ak{i:03}").into_bytes();
        let v = vec![b'z'; 180];
        let mut up = BytesUpsert::<AtomicSpanByte>::new(k, v).with_min_capacity(200);
        assert_eq!(s.upsert(&mut up, (i + 1) as u64), Status::Ok);
    }
    s.refresh();
    assert!(store.head_address() > store.begin_address());
    let until = store.safe_head_address();
    assert!(s.compact(until, true, 1, false).is_ok());
    let mut rd = BytesRead::<AtomicSpanByte>::new(b"ak000");
    assert_eq!(s.read(&mut rd, 200), Status::Ok);
    assert_eq!(rd.bytes(), Some(vec![b'z'; 180].as_slice()));
}
