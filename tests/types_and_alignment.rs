//! Integration tests for built-in safe variable-length byte types
//! (`SpanByteKey`, `SpanByte`, `AtomicSpanByte`, `Bytes*` contexts),
//! built-in scalar and `[u8; N]` `Key`/`Value` impls, and `> 8`-byte
//! record alignment (`u128`, `i128`, 32-byte and 64-byte aligned structs)
//! across both `FasterKv` and `F2Kv`.

use rasterkv::*;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "raster_types_align_{name}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_checkpoint<K: Key, V: Value>(
    store: &FasterKv<K, V>,
    session: &mut Session<'_, K, V>,
) -> Guid {
    let idx_done = Arc::new(Mutex::new(None));
    let log_done = Arc::new(Mutex::new(None));
    let idx_cb = Arc::clone(&idx_done);
    let log_cb = Arc::clone(&log_done);
    let token = store
        .checkpoint(
            Some(Box::new(move |st| {
                *idx_cb.lock().unwrap() = Some(st);
            })),
            Some(Arc::new(move |st, _| {
                *log_cb.lock().unwrap() = Some(st);
            })),
        )
        .expect("start checkpoint");
    while idx_done.lock().unwrap().is_none() || log_done.lock().unwrap().is_none() {
        session.refresh();
        session.complete_pending(false);
        std::thread::yield_now();
    }
    assert_eq!(*idx_done.lock().unwrap(), Some(Status::Ok));
    assert_eq!(*log_done.lock().unwrap(), Some(Status::Ok));
    token
}

// ---------------------------------------------------------------------------
// 1. Safe SpanByteKey + SpanByte (zero user `unsafe`)
// ---------------------------------------------------------------------------

fn small_store_config() -> StoreConfig {
    StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12, // 4 KiB pages
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..Default::default()
    }
}

fn small_read_cache_config() -> ReadCacheConfig {
    ReadCacheConfig {
        pre_allocate: false,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
    }
}

#[test]
fn span_byte_sync_disk_pending_empty_read_cache_scan_compact_and_recovery() {
    let dir = TempDir::new("span_byte_full");
    let log_dir = dir.path().join("log");
    let ckpt_dir = dir.path().join("ckpt");

    let config = StoreConfig {
        checkpoint_dir: Some(ckpt_dir.clone()),
        ..small_store_config()
    };

    let tok = {
        let device = Arc::new(FileDevice::open(&log_dir, 20, 2).unwrap());
        let store = FasterKv::<SpanByteKey, SpanByte>::with_read_cache(
            config.clone(),
            device,
            small_read_cache_config(),
        );
        let mut s = store.start_session();

        // Empty key and empty value (`b""`) must be distinguishable from `NotFound`.
        let mut empty_val = BytesUpsert::<SpanByte>::new(b"empty-val", b"");
        assert_eq!(s.upsert(&mut empty_val, 1), Status::Ok);
        let mut empty_key = BytesUpsert::<SpanByte>::new(b"", b"empty-key-payload");
        assert_eq!(s.upsert(&mut empty_key, 2), Status::Ok);

        let mut read_empty = BytesRead::<SpanByte>::new(b"empty-val");
        assert_eq!(s.read(&mut read_empty, 3), Status::Ok);
        assert_eq!(read_empty.bytes(), Some(b"".as_slice()));
        assert_eq!(read_empty.result(), None); // sync read does not populate async result

        let mut read_missing = BytesRead::<SpanByte>::new(b"does-not-exist");
        assert_eq!(s.read(&mut read_missing, 4), Status::NotFound);
        assert_eq!(read_missing.bytes(), None);

        // Write enough records to spill older pages to disk.
        let mut serial = 10u64;
        for i in 0..80u32 {
            let key = format!("k-{i:04}").into_bytes();
            let val = format!("val-{i:04}-{}", "x".repeat(180)).into_bytes();
            let mut up = BytesUpsert::<SpanByte>::new(key, val);
            assert_eq!(s.upsert(&mut up, serial), Status::Ok);
            serial += 1;
        }
        assert!(store.head_address() > store.begin_address());

        // Async disk read on an evicted key + empty-value key (also tests ReadCache insertion).
        let mut pending_read = BytesRead::<SpanByte>::new(b"k-0000");
        let st = s.read(&mut pending_read, serial);
        serial += 1;
        assert_eq!(st, Status::Pending);
        s.complete_pending(true);
        let expected_0 = format!("val-0000-{}", "x".repeat(180)).into_bytes();
        assert_eq!(
            pending_read.result(),
            Some((Status::Ok, Some(expected_0.clone())))
        );

        // Second read hits ReadCache synchronously.
        assert_eq!(s.read(&mut pending_read, serial), Status::Ok);
        serial += 1;
        assert_eq!(pending_read.bytes(), Some(expected_0.as_slice()));
        assert_eq!(pending_read.result(), None);

        // Pending disk read on empty-value key distinguishes `Some(vec![])` from `None`.
        let st = s.read(&mut read_empty, serial);
        serial += 1;
        if st == Status::Pending {
            assert_eq!(read_empty.bytes(), None);
            s.complete_pending(true);
            assert_eq!(read_empty.result(), Some((Status::Ok, Some(Vec::new()))));
        } else {
            assert_eq!(st, Status::Ok);
            assert_eq!(read_empty.bytes(), Some(b"".as_slice()));
        }

        // Pending disk RMW on an evicted key.
        let mut rmw_evicted = BytesRmw::<SpanByte>::new(b"k-0001", b"init", |cur| {
            let mut out = cur.to_vec();
            out.extend_from_slice(b"-updated");
            out
        });
        let st = s.rmw(&mut rmw_evicted, serial);
        serial += 1;
        if st == Status::Pending {
            s.complete_pending(true);
            assert_eq!(rmw_evicted.status(), Some(Status::Ok));
        } else {
            assert_eq!(st, Status::Ok);
        }
        let mut read_k1 = BytesRead::<SpanByte>::new(b"k-0001");
        assert_eq!(s.read(&mut read_k1, serial), Status::Ok);
        serial += 1;
        let expected_1 = format!("val-0001-{}-updated", "x".repeat(180)).into_bytes();
        assert_eq!(read_k1.bytes(), Some(expected_1.as_slice()));

        // Delete an existing key and verify NotFound.
        let del = BytesDelete::new(b"k-0002");
        assert_eq!(s.delete(&del, serial), Status::Ok);
        serial += 1;
        let mut read_k2 = BytesRead::<SpanByte>::new(b"k-0002");
        assert_eq!(s.read(&mut read_k2, serial), Status::NotFound);
        serial += 1;

        // Scan immutable prefix with LogScanner, LogRecordIterator, and ConcurrentLogPageIterator.
        let sro = store.safe_read_only_address();
        let mut scanned_count = 0usize;
        let mut scanner = store.scan(store.begin_address(), sro);
        while let Some(mut page) = scanner.next_page().unwrap() {
            for rec in page.records() {
                let key = rec.key_bytes();
                assert_eq!(rec.key.len(), key.len());
                assert_eq!(rec.key.is_empty(), key.is_empty());
                assert_eq!(
                    rec.key.size() as usize,
                    SpanByteKey::HEADER_SIZE + key.len()
                );
                if key.is_empty() {
                    assert_eq!(rec.key.hash(), faster_hash(b""));
                    assert_eq!(rec.key, empty_key.key());
                    assert_eq!(rec.value_bytes(), Some(b"empty-key-payload".as_slice()));
                }
                if let Some(value) = rec.value {
                    let bytes = rec.value_bytes().unwrap();
                    assert_eq!(value.len(), bytes.len());
                    assert_eq!(value.is_empty(), bytes.is_empty());
                    assert_eq!(value.size() as usize, SpanByte::HEADER_SIZE + bytes.len());
                } else {
                    assert_eq!(rec.value_bytes(), None);
                }
                scanned_count += 1;
            }
            assert!(page.error().is_none());
        }
        assert!(scanned_count > 0);

        let mut iter_count = 0usize;
        let mut iter = store.scan_records(store.begin_address(), sro, LogBuffering::SinglePage);
        while let Some(rec) = iter.next_record().unwrap() {
            let _ = (rec.key_bytes(), rec.value_bytes());
            iter_count += 1;
        }
        assert_eq!(iter_count, scanned_count);

        let conc = store.scan_concurrent(Address::default(), Address::MAX);
        assert_eq!(conc.until(), sro);
        let mut conc_count = 0usize;
        let mut worker = conc.worker().unwrap();
        while let Some(page) = worker.next_page().unwrap() {
            assert_eq!(
                page.base(),
                Address::new(page.page_id(), 0).max(store.begin_address())
            );
            for rec in page.records() {
                let _ = (rec.key_bytes(), rec.value_bytes());
                conc_count += 1;
            }
        }
        assert_eq!(conc_count, scanned_count);

        // Compact prefix and advance begin address.
        let until = store.safe_head_address();
        let compact_res = s.compact(until, true, 2, false).unwrap();
        assert!(compact_res.begin_address >= until);

        // Full checkpoint.
        let tok = run_checkpoint(&store, &mut s);
        drop(s);
        let _ = serial;
        tok
    };

    // Recover from disk and verify surviving keys.
    let device = Arc::new(FileDevice::open(&log_dir, 20, 2).unwrap());
    let mut recovered = FasterKv::<SpanByteKey, SpanByte>::with_device(config, device);
    let info = recovered.recover(tok, tok).unwrap();
    assert_eq!(info.version, 1);

    let mut s = recovered.start_session();
    let mut r0 = BytesRead::<SpanByte>::new(b"k-0000");
    if s.read(&mut r0, 1) == Status::Pending {
        s.complete_pending(true);
        assert_eq!(
            r0.result().unwrap().1.as_deref(),
            Some(format!("val-0000-{}", "x".repeat(180)).as_bytes())
        );
    } else {
        assert_eq!(
            r0.bytes(),
            Some(format!("val-0000-{}", "x".repeat(180)).as_bytes())
        );
    }
    let mut r1 = BytesRead::<SpanByte>::new(b"k-0001");
    let expected_1 = format!("val-0001-{}-updated", "x".repeat(180)).into_bytes();
    if s.read(&mut r1, 2) == Status::Pending {
        s.complete_pending(true);
        assert_eq!(r1.result(), Some((Status::Ok, Some(expected_1))));
    } else {
        assert_eq!(r1.bytes(), Some(expected_1.as_slice()));
    }
    let mut r2 = BytesRead::<SpanByte>::new(b"k-0002");
    let st2 = s.read(&mut r2, 3);
    if st2 == Status::Pending {
        s.complete_pending(true);
        assert_eq!(r2.result(), Some((Status::NotFound, None)));
    } else {
        assert_eq!(st2, Status::NotFound);
    }
    let mut r_empty = BytesRead::<SpanByte>::new(b"empty-val");
    if s.read(&mut r_empty, 4) == Status::Pending {
        s.complete_pending(true);
        assert_eq!(r_empty.result(), Some((Status::Ok, Some(Vec::new()))));
    } else {
        assert_eq!(r_empty.bytes(), Some(b"".as_slice()));
    }
}

// ---------------------------------------------------------------------------
// 2. Safe SpanByteKey + AtomicSpanByte (in-place, growth, concurrency, unwind)
// ---------------------------------------------------------------------------

#[test]
fn atomic_span_byte_in_place_growth_concurrency_and_unwind_safety() {
    let store = Arc::new(FasterKv::<SpanByteKey, AtomicSpanByte>::new(StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 14,
            memory_pages: 4,
            mutable_fraction: 0.75,
        },
        ..Default::default()
    }));

    // In-place updates within `with_min_capacity` do not advance tail.
    {
        let mut s = store.start_session();
        let mut put = BytesUpsert::<AtomicSpanByte>::new(b"inplace", b"a").with_min_capacity(64);
        assert_eq!(s.upsert(&mut put, 1), Status::Ok);
        let tail_after_insert = store.tail_address();

        let mut up = BytesUpsert::<AtomicSpanByte>::new(b"inplace", b"hello-in-place");
        assert_eq!(s.upsert(&mut up, 2), Status::Ok);
        assert_eq!(store.tail_address(), tail_after_insert);

        let mut rmw_fit = BytesRmw::<AtomicSpanByte>::new(b"inplace", b"", |cur| {
            let mut next = cur.to_vec();
            next.extend_from_slice(b"+rmw");
            next
        });
        assert_eq!(s.rmw(&mut rmw_fit, 3), Status::Ok);
        assert_eq!(store.tail_address(), tail_after_insert);

        // Unwind safety: a panicking RMW closure releases `LOCKED` cleanly.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut bad_rmw = BytesRmw::<AtomicSpanByte>::new(b"inplace", b"", |_| {
                panic!("boom inside AtomicSpanByte RMW");
            });
            let _ = s.rmw(&mut bad_rmw, 4);
        }));
        assert!(panicked.is_err());

        // Subsequent reads and writes must not deadlock!
        let mut read = BytesRead::<AtomicSpanByte>::new(b"inplace");
        assert_eq!(s.read(&mut read, 5), Status::Ok);
        assert_eq!(read.bytes(), Some(b"hello-in-place+rmw".as_slice()));

        // Growth past 64-byte capacity sets REPLACED and appends a new record.
        let big = vec![b'Z'; 128];
        let mut grow = BytesUpsert::<AtomicSpanByte>::new(b"inplace", big.clone());
        assert_eq!(s.upsert(&mut grow, 6), Status::Ok);
        assert!(store.tail_address() > tail_after_insert);

        let mut read_big = BytesRead::<AtomicSpanByte>::new(b"inplace");
        assert_eq!(s.read(&mut read_big, 7), Status::Ok);
        assert_eq!(read_big.bytes(), Some(big.as_slice()));
    }

    // Multi-threaded concurrent RMW + readers on shared AtomicSpanByte keys.
    {
        let mut s = store.start_session();
        let mut init = BytesUpsert::<AtomicSpanByte>::new(b"counter", 0u64.to_le_bytes().to_vec())
            .with_min_capacity(16);
        assert_eq!(s.upsert(&mut init, 1), Status::Ok);
    }

    let threads = 4usize;
    let iters = 250usize;
    std::thread::scope(|scope| {
        for _ in 0..threads {
            let store = Arc::clone(&store);
            scope.spawn(move || {
                let mut s = store.start_session();
                for i in 1..=iters as u64 {
                    let mut inc = BytesRmw::<AtomicSpanByte>::new(
                        b"counter",
                        1u64.to_le_bytes().to_vec(),
                        |cur| {
                            let n = u64::from_le_bytes(cur.try_into().expect("8-byte counter"));
                            (n + 1).to_le_bytes().to_vec()
                        },
                    )
                    .with_min_capacity(16);
                    assert_eq!(s.rmw(&mut inc, i * 2), Status::Ok);

                    let mut rd = BytesRead::<AtomicSpanByte>::new(b"counter");
                    assert_eq!(s.read(&mut rd, i * 2 + 1), Status::Ok);
                    let bytes = rd.bytes().expect("counter exists");
                    assert_eq!(bytes.len(), 8);
                    let val = u64::from_le_bytes(bytes.try_into().unwrap());
                    assert!((1..=(threads * iters) as u64).contains(&val));
                }
            });
        }
    });

    let mut s = store.start_session();
    let mut rd = BytesRead::<AtomicSpanByte>::new(b"counter");
    assert_eq!(s.read(&mut rd, 1), Status::Ok);
    let final_val = u64::from_le_bytes(rd.bytes().unwrap().try_into().unwrap());
    assert_eq!(final_val, (threads * iters) as u64);

    // Scan immutable region using `ScannedRecord::value_snapshot`.
    let tail = store.tail_address();
    drop(s);
    store.shift_read_only_to(tail);
    let mut scanner = store.scan(store.begin_address(), tail);
    let mut found_counter = false;
    while let Some(mut page) = scanner.next_page().unwrap() {
        for rec in page.records() {
            if rec.key_bytes() == b"counter" && !rec.info.invalid() {
                let snap = rec.value_snapshot().unwrap();
                assert_eq!(
                    u64::from_le_bytes(snap.try_into().unwrap()),
                    (threads * iters) as u64
                );
                found_counter = true;
            }
        }
    }
    assert!(found_counter);
}

// ---------------------------------------------------------------------------
// 3. F2Kv with SpanByteKey + SpanByte and AtomicSpanByte
// ---------------------------------------------------------------------------

fn f2_config_with_rc(root: &std::path::Path) -> F2Config {
    let mut cfg = F2Config::new(root);
    cfg.hot_index_buckets = 64;
    cfg.hot_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.hot_read_cache = Some(small_read_cache_config());
    cfg.cold_index_buckets = 64;
    cfg.cold_index_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.cold_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg
}

#[test]
fn f2_span_byte_and_atomic_span_byte_migration_rmw_and_recovery() {
    let dir = TempDir::new("f2_span_byte");
    let cfg = f2_config_with_rc(dir.path());

    let ckpt_tok = {
        let mut f2 = F2Kv::<SpanByteKey, AtomicSpanByte>::open(cfg.clone()).unwrap();
        {
            let mut s = f2.start_session();
            for i in 0..120u32 {
                let k = format!("f2-key-{i:03}").into_bytes();
                let v = format!("f2-val-{i:03}-{}", "a".repeat(160)).into_bytes();
                let mut up = BytesUpsert::<AtomicSpanByte>::new(k, v).with_min_capacity(200);
                assert_eq!(s.upsert(&mut up, (i + 1) as u64), Status::Ok);
            }
            s.refresh();
        }

        // Migrate hot prefix to cold store.
        let limit = f2.hot_compaction_limit();
        assert!(limit > Address::new(0, FIRST_VALID_OFFSET));
        let res = f2.compact_hot(limit, 1).unwrap();
        assert!(res.begin_address >= limit);

        {
            let mut s = f2.start_session();
            // Cold read populates hot read cache; second read hits cache.
            let expected0 = format!("f2-val-000-{}", "a".repeat(160)).into_bytes();
            let mut r0 = BytesRead::<AtomicSpanByte>::new(b"f2-key-000");
            if s.read(&mut r0, 1) == Status::Pending {
                s.complete_pending(true);
                assert_eq!(r0.result(), Some((Status::Ok, Some(expected0.clone()))));
            } else {
                assert_eq!(r0.bytes(), Some(expected0.as_slice()));
            }
            assert_eq!(s.read(&mut r0, 2), Status::Ok);
            assert_eq!(r0.bytes(), Some(expected0.as_slice()));
            assert_eq!(r0.result(), None);

            // Cross-layer RMW promotes cold value into hot.
            let mut rmw1 = BytesRmw::<AtomicSpanByte>::new(b"f2-key-001", b"init", |cur| {
                let mut next = cur.to_vec();
                next.extend_from_slice(b"-promoted");
                next
            });
            if s.rmw(&mut rmw1, 3) == Status::Pending {
                s.complete_pending(true);
                assert_eq!(rmw1.status(), Some(Status::Ok));
            }
            let mut r1 = BytesRead::<AtomicSpanByte>::new(b"f2-key-001");
            assert_eq!(s.read(&mut r1, 4), Status::Ok);
            let expected1 = format!("f2-val-001-{}-promoted", "a".repeat(160)).into_bytes();
            assert_eq!(r1.bytes(), Some(expected1.as_slice()));

            // Delete masks cold key with hot tombstone.
            let del2 = BytesDelete::new(b"f2-key-002");
            assert_eq!(s.delete(&del2, 5), Status::Ok);
            let mut r2 = BytesRead::<AtomicSpanByte>::new(b"f2-key-002");
            assert_eq!(s.read(&mut r2, 6), Status::NotFound);
        }

        f2.checkpoint().unwrap()
    };

    // Recover and verify hot + cold + deleted keys.
    let mut recovered = F2Kv::<SpanByteKey, AtomicSpanByte>::open(cfg).unwrap();
    recovered.recover(ckpt_tok).unwrap();
    let mut s = recovered.start_session();
    let expected0 = format!("f2-val-000-{}", "a".repeat(160)).into_bytes();
    let mut r0 = BytesRead::<AtomicSpanByte>::new(b"f2-key-000");
    if s.read(&mut r0, 1) == Status::Pending {
        s.complete_pending(true);
        assert_eq!(r0.result(), Some((Status::Ok, Some(expected0))));
    } else {
        assert_eq!(r0.bytes(), Some(expected0.as_slice()));
    }
    let expected1 = format!("f2-val-001-{}-promoted", "a".repeat(160)).into_bytes();
    let mut r1 = BytesRead::<AtomicSpanByte>::new(b"f2-key-001");
    assert_eq!(s.read(&mut r1, 2), Status::Ok);
    assert_eq!(r1.bytes(), Some(expected1.as_slice()));
    let mut r2 = BytesRead::<AtomicSpanByte>::new(b"f2-key-002");
    assert_eq!(s.read(&mut r2, 3), Status::NotFound);
}

// ---------------------------------------------------------------------------
// 4. Built-in scalar & `[u8; N]` Key/Value impls
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct SimpleOp<K, V> {
    key: K,
    value: V,
    result: Arc<Mutex<Option<(Status, V)>>>,
}

impl<K, V: Default> SimpleOp<K, V> {
    fn new(key: K, value: V) -> Self {
        Self {
            key,
            value,
            result: Arc::new(Mutex::new(None)),
        }
    }
}

// SAFETY: `K` is a fixed-size scalar/array key owned inline by `SimpleOp`.
unsafe impl<K: Key, V> KeyContext<K> for SimpleOp<K, V> {
    fn key(&self) -> &K {
        &self.key
    }
}

impl<K: Key, V: Value + Copy> ReadContext<K, V> for SimpleOp<K, V> {
    fn get(&mut self, value: &V) {
        self.value = *value;
    }
    fn on_complete(&mut self, status: Status) {
        *self.result.lock().unwrap() = Some((status, self.value));
    }
}

// SAFETY: `V` is a fixed-size `Copy` value; `put` initializes the full slot.
unsafe impl<K: Key, V: Value + Copy> UpsertContext<K, V> for SimpleOp<K, V> {
    fn put(&mut self, slot: ValueSlot<'_, V>) {
        assert_eq!(slot.len() as usize, size_of::<V>());
        assert_eq!(slot.is_empty(), size_of::<V>() == 0);
        slot.write(self.value);
    }
    fn put_atomic(&mut self, _: &V) -> bool {
        false
    }
    fn on_complete(&mut self, status: Status) {
        *self.result.lock().unwrap() = Some((status, self.value));
    }
}

// SAFETY: `V` is a fixed-size `Copy` value; initial/copy initialize the full slot.
unsafe impl<K: Key, V: Value + Copy> RmwContext<K, V> for SimpleOp<K, V> {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, V>) {
        slot.write(self.value);
    }
    fn rmw_copy(&mut self, _old: &V, slot: ValueSlot<'_, V>) {
        slot.write(self.value);
    }
    fn rmw_atomic(&mut self, _: &V) -> bool {
        false
    }
    fn on_complete(&mut self, status: Status) {
        *self.result.lock().unwrap() = Some((status, self.value));
    }
}

fn round_trip_kv<
    K: Key + Copy + std::fmt::Debug,
    V: Value + Copy + Default + Eq + std::fmt::Debug,
>(
    pairs: &[(K, V)],
) {
    let store = FasterKv::<K, V>::new(small_store_config());
    let mut s = store.start_session();
    for (idx, &(k, v)) in pairs.iter().enumerate() {
        let mut up = SimpleOp::new(k, v);
        assert_eq!(s.upsert(&mut up, (idx + 1) as u64), Status::Ok);
    }
    for (idx, &(k, v)) in pairs.iter().enumerate() {
        let mut rd = SimpleOp::new(k, V::default());
        assert_eq!(s.read(&mut rd, (pairs.len() + idx + 1) as u64), Status::Ok);
        assert_eq!(rd.value, v);
    }
}

#[test]
fn atomic_byte_capacity_accounts_for_the_inline_header_before_allocation() {
    let max = u32::MAX as usize - AtomicSpanByte::HEADER_SIZE;
    let upsert = |cap| BytesUpsert::<AtomicSpanByte>::new(b"k", b"v").with_min_capacity(cap);
    let rmw =
        |cap| BytesRmw::<AtomicSpanByte>::new(b"k", b"v", <[u8]>::to_vec).with_min_capacity(cap);
    assert_eq!(upsert(max).value_size(), u32::MAX);
    assert_eq!(rmw(max).initial_value_size(), u32::MAX);
    for too_large in [max + 1, usize::MAX] {
        assert!(std::panic::catch_unwind(|| upsert(too_large)).is_err());
        assert!(std::panic::catch_unwind(|| rmw(too_large)).is_err());
    }
}

#[test]
fn builtin_scalar_and_byte_array_keys_and_values() {
    round_trip_kv::<u8, u8>(&[(0, 10), (42, 99), (u8::MAX, 7)]);
    round_trip_kv::<u16, u16>(&[(0, 1), (1000, 2000), (u16::MAX, 3)]);
    round_trip_kv::<u32, u32>(&[(1, 10), (u32::MAX, 20)]);
    round_trip_kv::<u64, u64>(&[(1, 100), (u64::MAX, 200)]);
    round_trip_kv::<usize, usize>(&[(0, 1), (usize::MAX, 2)]);
    round_trip_kv::<i8, i8>(&[(i8::MIN, -1), (0, 0), (i8::MAX, 1)]);
    round_trip_kv::<i16, i16>(&[(i16::MIN, -10), (i16::MAX, 10)]);
    round_trip_kv::<i32, i32>(&[(i32::MIN, -100), (i32::MAX, 100)]);
    round_trip_kv::<i64, i64>(&[(i64::MIN, -1000), (i64::MAX, 1000)]);
    round_trip_kv::<isize, isize>(&[(isize::MIN, -1), (isize::MAX, 1)]);
    round_trip_kv::<u128, u128>(&[(0, 1), (u128::MAX - 1, 0xDEAD_BEEF_CAFE_BABEu128 << 64)]);
    round_trip_kv::<i128, i128>(&[(i128::MIN, -42), (i128::MAX, 42)]);
    assert_eq!(i128::MIN.hash(), faster_hash(&i128::MIN.to_le_bytes()));
    assert_eq!(u128::MAX.hash(), faster_hash(&u128::MAX.to_le_bytes()));
    round_trip_kv::<[u8; 0], [u8; 0]>(&[([], [])]);
    round_trip_kv::<[u8; 16], [u8; 16]>(&[([1; 16], [9; 16]), ([2; 16], [8; 16])]);

    // `[u8; 48]` has no `Default` impl in std; verify direct ValueSlot + initialize_empty.
    let store = FasterKv::<[u8; 48], [u8; 48]>::new(small_store_config());
    let mut s = store.start_session();
    let k = [0x11u8; 48];
    let v = [0xABu8; 48];
    let mut up = SimpleOp {
        key: k,
        value: v,
        result: Arc::new(Mutex::new(None)),
    };
    assert_eq!(s.upsert(&mut up, 1), Status::Ok);
    let mut rd = SimpleOp {
        key: k,
        value: [0u8; 48],
        result: Arc::new(Mutex::new(None)),
    };
    assert_eq!(s.read(&mut rd, 2), Status::Ok);
    assert_eq!(rd.value, v);
}

// ---------------------------------------------------------------------------
// 5. >8-byte alignment (`u128`, `align(32)`, `align(64)`) across FasterKv & F2Kv
// ---------------------------------------------------------------------------

#[repr(C, align(32))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Align32Key([u64; 4]);

// SAFETY: fixed 32-byte aligned array of integers; accepts every bit pattern.
unsafe impl Key for Align32Key {
    fn hash(&self) -> u64 {
        faster_hash_u64(self.0[0] ^ self.0[3].rotate_left(17))
    }
}

#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Align64Value([u64; 8]);

// SAFETY: fixed 64-byte aligned array of integers; accepts every bit pattern.
unsafe impl Value for Align64Value {
    fn initialize_empty(slot: ValueSlot<'_, Self>) {
        slot.write(Self::default());
    }
}

/// In-memory device returning intentionally unaligned `Vec<u8>` slices to
/// exercise `DiskRecord::new_aligned` and `recovery.rs` alignment paths.
#[derive(Default)]
struct UnalignedMemDevice {
    pages: Mutex<BTreeMap<u64, u8>>,
}

impl Device for UnalignedMemDevice {
    fn read_async(
        &self,
        offset: u64,
        len: usize,
        callback: Box<dyn FnOnce(io::Result<Vec<u8>>) + Send>,
    ) {
        let map = self.pages.lock().unwrap();
        let mut raw = vec![0u8; len + 1];
        for i in 0..len {
            raw[i + 1] = *map.get(&(offset + i as u64)).unwrap_or(&0);
        }
        // Remove the leading byte via drain so the returned Vec starts at offset 0
        // (and test `DiskBuffer` when allocator alignment < 64).
        raw.remove(0);
        callback(Ok(raw));
    }

    unsafe fn write_async(
        &self,
        offset: u64,
        data: *const u8,
        len: usize,
        callback: Box<dyn FnOnce(io::Result<()>) + Send>,
    ) {
        // SAFETY: caller guarantees `data` is readable for `len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        let mut map = self.pages.lock().unwrap();
        for (i, &b) in bytes.iter().enumerate() {
            map.insert(offset + i as u64, b);
        }
        callback(Ok(()));
    }
}

#[test]
fn over_aligned_32_and_64_faster_kv_disk_read_cache_scan_compact_and_recovery() {
    let dir = TempDir::new("align_64_faster");
    let log_dir = dir.path().join("log");
    let ckpt_dir = dir.path().join("ckpt");
    let config = StoreConfig {
        checkpoint_dir: Some(ckpt_dir.clone()),
        ..small_store_config()
    };

    // First verify `UnalignedMemDevice` with 32B key + 64B value.
    {
        let dev = Arc::new(UnalignedMemDevice::default());
        let store = FasterKv::<Align32Key, Align64Value>::with_read_cache(
            small_store_config(),
            dev,
            small_read_cache_config(),
        );
        let mut s = store.start_session();
        for i in 0..200u64 {
            let mut up = SimpleOp::new(Align32Key([i, i + 1, i + 2, i + 3]), Align64Value([i; 8]));
            assert_eq!(s.upsert(&mut up, i + 1), Status::Ok);
        }
        s.refresh();
        assert!(store.head_address() > store.begin_address());

        // Pending disk read + ReadCache hit on 64-byte aligned value.
        let mut rd = SimpleOp::new(Align32Key([0, 1, 2, 3]), Align64Value::default());
        assert_eq!(s.read(&mut rd, 200), Status::Pending);
        s.complete_pending(true);
        assert_eq!(
            *rd.result.lock().unwrap(),
            Some((Status::Ok, Align64Value([0; 8])))
        );

        let mut rd_cached = SimpleOp::new(Align32Key([0, 1, 2, 3]), Align64Value::default());
        assert_eq!(s.read(&mut rd_cached, 201), Status::Ok);
        assert_eq!(rd_cached.value, Align64Value([0; 8]));

        // Pending disk RMW.
        let mut rmw = SimpleOp::new(Align32Key([1, 2, 3, 4]), Align64Value([777; 8]));
        assert_eq!(s.rmw(&mut rmw, 202), Status::Pending);
        s.complete_pending(true);
        assert_eq!(rmw.result.lock().unwrap().unwrap().0, Status::Ok);
        let mut rd1 = SimpleOp::new(Align32Key([1, 2, 3, 4]), Align64Value::default());
        assert_eq!(s.read(&mut rd1, 203), Status::Ok);
        assert_eq!(rd1.value, Align64Value([777; 8]));

        // Scan + compact on 64-byte aligned records.
        let sro = store.safe_read_only_address();
        let mut scanned = 0usize;
        let mut iter = store.scan_records(store.begin_address(), sro, LogBuffering::DoublePage);
        while let Some(rec) = iter.next_record().unwrap() {
            assert_eq!((rec.key as *const Align32Key).align_offset(32), 0);
            if let Some(v) = rec.value {
                assert_eq!((v as *const Align64Value).align_offset(64), 0);
            }
            scanned += 1;
        }
        assert!(scanned > 0);
        let until = store.safe_head_address();
        let res = s.compact(until, true, 2, false).unwrap();
        assert!(res.begin_address >= until);
    }

    // Persistent checkpoint + recovery with FileDevice.
    let tok = {
        let dev = Arc::new(FileDevice::open(&log_dir, 20, 2).unwrap());
        let store = FasterKv::<Align32Key, Align64Value>::with_device(config.clone(), dev);
        let mut s = store.start_session();
        for i in 0..90u64 {
            let mut up = SimpleOp::new(Align32Key([i, 0, 0, i]), Align64Value([i * 10; 8]));
            assert_eq!(s.upsert(&mut up, i + 1), Status::Ok);
        }
        run_checkpoint(&store, &mut s)
    };

    let dev = Arc::new(FileDevice::open(&log_dir, 20, 2).unwrap());
    let mut recovered = FasterKv::<Align32Key, Align64Value>::with_device(config, dev);
    recovered.recover(tok, tok).unwrap();
    let mut s = recovered.start_session();
    for i in [0u64, 15, 89] {
        let mut rd = SimpleOp::new(Align32Key([i, 0, 0, i]), Align64Value::default());
        if s.read(&mut rd, i + 1) == Status::Pending {
            s.complete_pending(true);
            assert_eq!(
                *rd.result.lock().unwrap(),
                Some((Status::Ok, Align64Value([i * 10; 8])))
            );
        } else {
            assert_eq!(rd.value, Align64Value([i * 10; 8]));
        }
    }
}

#[test]
fn over_aligned_64_f2_migration_cold_cache_rmw_and_recovery() {
    let dir = TempDir::new("align_64_f2");
    let cfg = f2_config_with_rc(dir.path());

    let tok = {
        let mut f2 = F2Kv::<Align32Key, Align64Value>::open(cfg.clone()).unwrap();
        {
            let mut s = f2.start_session();
            for i in 0..200u64 {
                let mut up = SimpleOp::new(Align32Key([i, 1, 2, i]), Align64Value([i + 1; 8]));
                assert_eq!(s.upsert(&mut up, i + 1), Status::Ok);
            }
            s.refresh();
        }
        let limit = f2.hot_compaction_limit();
        assert!(limit > Address::new(0, FIRST_VALID_OFFSET));
        let res = f2.compact_hot(limit, 1).unwrap();
        assert!(res.begin_address >= limit);

        {
            let mut s = f2.start_session();
            // Cold read -> hot read cache insertion (`ColdCacheRead`).
            let mut r0 = SimpleOp::new(Align32Key([0, 1, 2, 0]), Align64Value::default());
            if s.read(&mut r0, 1) == Status::Pending {
                s.complete_pending(true);
                assert_eq!(
                    *r0.result.lock().unwrap(),
                    Some((Status::Ok, Align64Value([1; 8])))
                );
            } else {
                assert_eq!(r0.value, Align64Value([1; 8]));
            }
            let mut r0_hit = SimpleOp::new(Align32Key([0, 1, 2, 0]), Align64Value::default());
            assert_eq!(s.read(&mut r0_hit, 2), Status::Ok);
            assert_eq!(r0_hit.value, Align64Value([1; 8]));

            // Cross-layer RMW (`ColdValueRead`) promotes 64-byte aligned value to hot.
            let mut rmw1 = SimpleOp::new(Align32Key([1, 1, 2, 1]), Align64Value([999; 8]));
            if s.rmw(&mut rmw1, 3) == Status::Pending {
                s.complete_pending(true);
                assert_eq!(rmw1.result.lock().unwrap().unwrap().0, Status::Ok);
            }
            let mut r1 = SimpleOp::new(Align32Key([1, 1, 2, 1]), Align64Value::default());
            assert_eq!(s.read(&mut r1, 4), Status::Ok);
            assert_eq!(r1.value, Align64Value([999; 8]));
        }

        f2.checkpoint().unwrap()
    };

    let mut recovered = F2Kv::<Align32Key, Align64Value>::open(cfg).unwrap();
    recovered.recover(tok).unwrap();
    let mut s = recovered.start_session();
    let mut r1 = SimpleOp::new(Align32Key([1, 1, 2, 1]), Align64Value::default());
    assert_eq!(s.read(&mut r1, 1), Status::Ok);
    assert_eq!(r1.value, Align64Value([999; 8]));
}
