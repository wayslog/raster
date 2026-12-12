//! Log scans over disk and memory, after FASTER `cc/test/*scan*`.
use rasterkv::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn log_bytes_physical_records_and_live_keys_follow_different_updates() {
    let store = FasterKv::<SpanByteKey, SpanByte>::new(StoreConfig {
        index_buckets: 16,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..Default::default()
    });
    let mut session = store.start_session();
    for (serial, key, value) in [(1, b"a", b"old"), (2, b"b", b"two"), (3, b"a", b"new")] {
        let mut put = BytesUpsert::<SpanByte>::new(key, value);
        assert_eq!(session.upsert(&mut put, serial), Status::Ok);
    }
    store.shift_read_only_to(store.tail_address());
    session.refresh();
    assert_eq!(session.delete(&BytesDelete::new(b"b"), 4), Status::Ok);
    store.shift_read_only_to(store.tail_address());
    session.refresh();

    let mut scan = store.scan_records(
        store.begin_address(),
        store.tail_address(),
        LogBuffering::SinglePage,
    );
    let mut bytes = 0;
    let mut records = Vec::new();
    let mut live = std::collections::BTreeMap::new();
    while let Some(record) = scan.next_record().unwrap() {
        bytes += record.size() as u64;
        let key = record.key_bytes()[0];
        let value = record.value_bytes().map(<[u8]>::to_vec);
        if let Some(value) = &value {
            live.insert(key, value.clone());
        } else {
            live.remove(&key);
        }
        records.push((key, value));
    }
    assert_eq!(store.log_size(), bytes);
    assert_eq!(
        records,
        [
            (b'a', Some(b"old".to_vec())),
            (b'b', Some(b"two".to_vec())),
            (b'a', Some(b"new".to_vec())),
            (b'b', None),
        ]
    );
    assert_eq!(live.len(), 1);
    for (serial, key, expected) in [(5, b'a', Status::Ok), (6, b'b', Status::NotFound)] {
        let mut request = BytesRead::new([key]);
        assert_eq!(session.read(&mut request, serial), expected);
        assert_eq!(request.bytes(), live.get(&key).map(Vec::as_slice));
    }
}

#[test]
fn scan_rejects_out_of_page_ranges_before_reading_memory_or_disk() {
    use rasterkv::device::{Device, ReadCallback, WriteCallback};

    #[derive(Default)]
    struct ReadCounter(AtomicU64);

    impl Device for ReadCounter {
        unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
            done(Ok(()));
        }

        fn read_async(&self, _: u64, _: usize, done: ReadCallback) {
            self.0.fetch_add(1, Ordering::Relaxed);
            done(Err(std::io::Error::other("unexpected scan read")));
        }
    }

    let device = Arc::new(ReadCounter::default());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        device.clone(),
    );
    let mut next_key = 0u64;
    {
        let mut session = store.start_session();
        // Fill past page 0 so `safe_read_only >= Address::new(1, 0)` and
        // out-of-page offsets like `(0, 4097)` are not clamped away.
        while store.tail_address().page() < 1 {
            assert_eq!(
                session.upsert(&mut Put { key: next_key }, next_key + 1),
                Status::Ok
            );
            next_key += 1;
        }
    }
    store.shift_read_only_to(store.tail_address());
    for on_disk in [false, true] {
        if on_disk {
            let mut session = store.start_session();
            while store.head_address().page() == 0 {
                assert_eq!(
                    session.upsert(&mut Put { key: next_key }, next_key + 1),
                    Status::Ok
                );
                next_key += 1;
            }
            assert!(store.head_address().page() > 0);
        }
        for (begin, until) in [
            (Address::new(0, 64), Address::new(0, 4097)),
            (Address::new(0, 64), Address::new(0, 4096)),
            (Address::new(0, 4096), Address::new(1, 0)),
            (Address::new(0, 8192), Address::new(1, 0)),
        ] {
            let mut scanner = store.scan(begin, until);
            for _ in 0..2 {
                assert!(
                    matches!(scanner.next_page(), Err(Status::InvalidArgument)),
                    "invalid scan range accepted: {begin:?}..{until:?}, on_disk={on_disk}"
                );
            }
        }
        assert_eq!(device.0.load(Ordering::Relaxed), 0);
    }
}

#[derive(Clone)]
struct Put {
    key: u64,
}
// SAFETY: The context owns a fixed-size integer key with stable bytes;
// default hashing, equality and copying use that complete field.
unsafe impl KeyContext<u64> for Put {
    fn key(&self) -> &u64 {
        &self.key
    }
}
// SAFETY: New values are fully initialized in their fixed-size slots;
// in-place updates use atomics or decline mutation of shared values.
unsafe impl UpsertContext<u64, AtomicU64> for Put {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.key * 3));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.key * 3, Ordering::Relaxed);
        true
    }
}

#[test]
fn scan_returns_every_immutable_record_in_address_order() {
    let dir = std::env::temp_dir().join(format!("raster-scan-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let device = Arc::new(FileDevice::open(&dir, 20, 2).unwrap());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 1 << 14,
            filepath: None,
            device: rasterkv::DeviceOptions {
                pre_allocate: true,
                ..Default::default()
            },
            read_cache: None,
            auto_compaction: None,
            log_size_budget: 0,
            checkpoint_dir: None,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device,
    );
    const KEYS: u64 = 50_000;
    {
        let mut session = store.start_session();
        for key in 0..KEYS {
            assert_eq!(session.upsert(&mut Put { key }, key), Status::Ok);
        }
    }
    let head = store.head_address();
    let mut scanner = store.scan(Address::new(0, 0), Address::MAX);
    let until = scanner.until();
    assert!(until > head, "scan covers memory as well as disk");
    let (mut expected, mut last, mut disk, mut memory) = (0u64, Address::default(), 0, 0);
    while let Some(mut page) = scanner.next_page().unwrap() {
        for record in page.records() {
            assert!(record.address > last && record.address < until);
            last = record.address;
            assert!(!record.info.invalid() && !record.info.tombstone());
            assert_eq!(*record.key, expected);
            assert_eq!(record.value.unwrap().load(Ordering::Relaxed), expected * 3);
            if record.address < head {
                disk += 1;
            } else {
                memory += 1;
            }
            expected += 1;
        }
    }
    assert!(disk > 0 && memory > 0, "disk={disk} memory={memory}");
    assert!(expected > KEYS / 2, "scanned {expected} records");
    drop(scanner);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

mod common;
use common::varlen::{self as variable, TestDirectory};

#[test]
fn scan_variable_records_and_tombstones_in_address_order() {
    let dir = TestDirectory::new("scan");
    let store = variable::store(&dir, false, false);
    let mut session = store.start_session();
    for id in 0..600 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 1 + id as usize % 999), id),
            Status::Ok
        );
    }
    for id in (0..600).step_by(3) {
        assert_eq!(
            session.delete(&variable::request(id, id as usize % 37), 600 + id),
            Status::Ok
        );
    }
    let end = store.tail_address();
    store.shift_read_only_to(end);
    while store.safe_read_only_address() < end {
        session.refresh();
    }
    let mut scanner = store.scan(store.begin_address(), end);
    let (mut records, mut tombstones, mut last) = (0, 0, Address::INVALID);
    while let Some(mut page) = scanner.next_page().unwrap() {
        for record in page.records() {
            assert!(record.address > last);
            last = record.address;
            let key = record.key.bytes();
            let id = u64::from_le_bytes(key[..8].try_into().unwrap());
            assert_eq!(key, variable::request(id, 0).key_bytes);
            if record.info.tombstone() {
                tombstones += 1;
                assert!(record.value.is_none());
            } else if !record.info.invalid() {
                assert_eq!(
                    record.value.unwrap().snapshot(),
                    vec![88; 1 + id as usize % 999]
                );
            }
            records += 1;
        }
    }
    assert!(records >= 600);
    assert_eq!(tombstones, 200);
}
