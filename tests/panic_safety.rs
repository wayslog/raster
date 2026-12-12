//! Regression tests for unwind safety (issue #40):
//! - Unpublished record allocations turn into skip records instead of `0` holes.
//! - Panicking user callbacks do not deadlock `Session`/`ColdStoreSession`/`F2Session` `Drop`
//!   or double-invoke `LogCallback` (`SIGABRT`).
//! - Panicking `Device::write_async` / `Device::read_async` / worker jobs do not hang teardown.

use rasterkv::device::{Device, FileDevice, ReadCallback, WriteCallback};
use rasterkv::{
    Address, ColdStore, ColdStoreConfig, DeleteContext, F2Config, F2Kv, FasterKv, Guid, Key,
    KeyContext, LogBuffering, LogConfig, ReadCacheConfig, ReadContext, RmwContext, Status,
    StoreConfig, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("raster-panic-{label}-{}", Guid::new()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        Self(temp_dir(label))
    }
    fn path(&self) -> &PathBuf {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct KvOp {
    key: u64,
    value: u64,
    panic_on_put: bool,
    panic_on_rmw: bool,
    panic_on_complete: bool,
    panic_on_clone: bool,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl Clone for KvOp {
    fn clone(&self) -> Self {
        assert!(!self.panic_on_clone, "request clone failed");
        Self {
            out: self.out.clone(),
            ..*self
        }
    }
}

impl KvOp {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            panic_on_put: false,
            panic_on_rmw: false,
            panic_on_complete: false,
            panic_on_clone: false,
            out: Rc::default(),
        }
    }
}

// SAFETY: `key` is a fixed-size `u64` with stable bytes.
unsafe impl KeyContext<u64> for KvOp {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for KvOp {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Relaxed);
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
        if self.panic_on_complete {
            panic!("intentional ReadContext::on_complete panic");
        }
    }
}

// SAFETY: writes a complete `AtomicU64` when not unwinding.
unsafe impl UpsertContext<u64, AtomicU64> for KvOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        if self.panic_on_put {
            panic!("intentional UpsertContext::put panic");
        }
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: writes a complete `AtomicU64` when not unwinding.
unsafe impl RmwContext<u64, AtomicU64> for KvOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        if self.panic_on_rmw {
            panic!("intentional RmwContext::rmw_initial panic");
        }
        slot.write(AtomicU64::new(self.value));
    }

    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        if self.panic_on_rmw {
            panic!("intentional RmwContext::rmw_copy panic");
        }
        slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.value));
    }

    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: `KvOp` owns a complete `u64` key; tombstone value size defaults to `size_of::<AtomicU64>()`.
unsafe impl DeleteContext<u64> for KvOp {}

// Variable-length inline byte key for testing `write_key` panics.
#[repr(C)]
struct VarKey {
    len: u32,
}

impl PartialEq for VarKey {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}
impl Eq for VarKey {}

impl VarKey {
    fn bytes(&self) -> &[u8] {
        // SAFETY: `len` inline bytes immediately follow the fixed header.
        unsafe {
            std::slice::from_raw_parts((self as *const Self).add(1).cast::<u8>(), self.len as usize)
        }
    }
}

// SAFETY: `VarKey` has a 4-byte aligned header followed by `len` inline bytes.
unsafe impl Key for VarKey {
    fn size(&self) -> u32 {
        size_of::<Self>() as u32 + self.len
    }

    fn hash(&self) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        for &b in self.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }
}

#[derive(Clone)]
struct VarOp {
    bytes: Vec<u8>,
    value: u64,
    panic_on_write_key: bool,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

// SAFETY: writes `VarKey { len }` followed by `bytes` unless panicking before publication.
unsafe impl KeyContext<VarKey> for VarOp {
    fn key(&self) -> &VarKey {
        unreachable!("variable-length context overrides all key methods")
    }

    fn key_hash(&self) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        for &b in &self.bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }

    fn key_size(&self) -> u32 {
        size_of::<VarKey>() as u32 + self.bytes.len() as u32
    }

    fn key_equals(&self, key: &VarKey) -> bool {
        key.bytes() == self.bytes.as_slice()
    }

    unsafe fn write_key(&self, dst: *mut VarKey) {
        if self.panic_on_write_key {
            panic!("intentional KeyContext::write_key panic");
        }
        // SAFETY: `dst` owns `key_size()` aligned bytes.
        unsafe {
            dst.write(VarKey {
                len: self.bytes.len() as u32,
            });
            std::ptr::copy_nonoverlapping(
                self.bytes.as_ptr(),
                dst.add(1).cast::<u8>(),
                self.bytes.len(),
            );
        }
    }
}

impl ReadContext<VarKey, u64> for VarOp {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: writes a complete `u64`.
unsafe impl UpsertContext<VarKey, u64> for VarOp {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }
}

fn read_u64(
    session: &mut rasterkv::Session<'_, u64, AtomicU64>,
    key: u64,
    serial: u64,
) -> Option<u64> {
    let mut op = KvOp::new(key, 0);
    let status = session.read(&mut op, serial);
    if status == Status::Pending {
        session.complete_pending(true);
        let (st, val) = op.out.get().expect("pending read completed");
        return (st == Status::Ok).then_some(val);
    }
    (status == Status::Ok).then_some(op.value)
}

#[test]
fn panic_in_put_and_rmw_leaves_skip_record_preserving_same_page_scan_compact_and_recovery() {
    let dir = TempDir::new("skip-u64");
    let cfg = || StoreConfig {
        index_buckets: 64,
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    };

    let token = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg()).unwrap();
        let mut session = store.start_session();

        // Insert keys 1..=5 on page 0.
        for k in 1..=5u64 {
            assert_eq!(session.upsert(&mut KvOp::new(k, k * 10), k), Status::Ok);
        }
        // Panic mid-Upsert on the same page.
        let mut bad_put = KvOp::new(100, 999);
        bad_put.panic_on_put = true;
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = session.upsert(&mut bad_put, 100);
            }))
            .is_err()
        );

        // Insert keys 6..=10 AFTER the put panic on the same page.
        for k in 6..=10u64 {
            assert_eq!(session.upsert(&mut KvOp::new(k, k * 10), k), Status::Ok);
        }

        // Panic mid-RMW on the same page.
        let mut bad_rmw = KvOp::new(200, 777);
        bad_rmw.panic_on_rmw = true;
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = session.rmw(&mut bad_rmw, 200);
            }))
            .is_err()
        );

        // Insert keys 11..=15 AFTER the rmw panic on the same page.
        for k in 11..=15u64 {
            assert_eq!(session.upsert(&mut KvOp::new(k, k * 10), k), Status::Ok);
        }

        // Flush page 0 so it becomes immutable for scanning & compaction.
        let after_page0_tail = store.tail_address();
        store.shift_read_only_to(after_page0_tail);
        while store.safe_read_only_address() < after_page0_tail {
            session.refresh();
            std::thread::yield_now();
        }

        // 1. Page scanner sees all 15 committed keys with zero errors.
        let mut seen_scan = BTreeMap::new();
        let mut scanner = store.scan(store.begin_address(), store.safe_read_only_address());
        while let Some(mut page) = scanner.next_page().unwrap() {
            for rec in page.records() {
                if !rec.info.invalid() && !rec.info.tombstone() {
                    seen_scan.insert(*rec.key, rec.value.unwrap().load(Ordering::Relaxed));
                }
            }
            assert_eq!(page.error(), None);
        }
        assert_eq!(seen_scan.len(), 15);
        for k in 1..=15u64 {
            assert_eq!(seen_scan.get(&k), Some(&(k * 10)));
        }

        // 2. Buffered `scan_records` sees all 15 keys.
        let mut seen_iter = BTreeMap::new();
        let mut iter = store.scan_records(
            store.begin_address(),
            store.safe_read_only_address(),
            LogBuffering::DoublePage,
        );
        while let Some(rec) = iter.next_record().unwrap() {
            if !rec.info.invalid() && !rec.info.tombstone() {
                seen_iter.insert(*rec.key, rec.value.unwrap().load(Ordering::Relaxed));
            }
        }
        assert_eq!(seen_iter, seen_scan);

        // 3. Concurrent page scanner (`index_page_records`) sees exact offsets and values.
        let mut seen_conc = BTreeMap::new();
        let conc = store.scan_concurrent(store.begin_address(), store.safe_read_only_address());
        let mut worker = conc.worker().unwrap();
        while let Some(page) = worker.next_page().unwrap() {
            for rec in page.records() {
                if !rec.info.invalid() && !rec.info.tombstone() {
                    seen_conc.insert(*rec.key, rec.value.unwrap().load(Ordering::Relaxed));
                }
            }
            assert_eq!(page.error(), None);
        }
        drop(worker);
        assert_eq!(seen_conc, seen_scan);

        // 4. Compaction across skip records (including boundary right after a skip record).
        let mut bad_end = KvOp::new(300, 1);
        bad_end.panic_on_put = true;
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = session.upsert(&mut bad_end, 300);
            }))
            .is_err()
        );
        let after_end_skip = store.tail_address();
        store.shift_read_only_to(after_end_skip);
        while store.safe_read_only_address() < after_end_skip {
            session.refresh();
            std::thread::yield_now();
        }
        let compact = session.compact(after_end_skip, true, 2, false).unwrap();
        assert_eq!(compact.begin_address, after_end_skip);
        for k in 1..=15u64 {
            assert_eq!(read_u64(&mut session, k, 400 + k), Some(k * 10));
        }

        // 5. Add another skip record on the live tail page and checkpoint + recover.
        let mut bad_tail = KvOp::new(500, 1);
        bad_tail.panic_on_put = true;
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = session.upsert(&mut bad_tail, 500);
            }))
            .is_err()
        );
        assert_eq!(session.upsert(&mut KvOp::new(16, 160), 501), Status::Ok);

        let token = store.checkpoint(None, None).unwrap();
        session.complete_pending(true);
        token
    };

    // Recover and verify every key (including key 16 written after the tail skip record).
    let mut recovered = FasterKv::<u64, AtomicU64>::open(cfg()).unwrap();
    recovered.recover(token, token).unwrap();
    let mut session = recovered.start_session();
    for k in 1..=16u64 {
        assert_eq!(read_u64(&mut session, k, k), Some(k * 10));
    }
    assert_eq!(read_u64(&mut session, 100, 100), None);
    assert_eq!(read_u64(&mut session, 200, 200), None);
    assert_eq!(read_u64(&mut session, 500, 500), None);
}

#[test]
fn panic_in_variable_length_write_key_preserves_subsequent_records_and_recovery() {
    let dir = TempDir::new("skip-varlen");
    let cfg = || StoreConfig {
        index_buckets: 64,
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    };

    let token = {
        let store = FasterKv::<VarKey, u64>::open(cfg()).unwrap();
        let mut s = store.start_session();
        assert_eq!(
            s.upsert(
                &mut VarOp {
                    bytes: b"alpha".to_vec(),
                    value: 1,
                    panic_on_write_key: false,
                    out: Rc::default(),
                },
                1,
            ),
            Status::Ok
        );
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = s.upsert(
                    &mut VarOp {
                        bytes: b"panicking-variable-key-payload".to_vec(),
                        value: 2,
                        panic_on_write_key: true,
                        out: Rc::default(),
                    },
                    2,
                );
            }))
            .is_err()
        );
        assert_eq!(
            s.upsert(
                &mut VarOp {
                    bytes: b"omega".to_vec(),
                    value: 3,
                    panic_on_write_key: false,
                    out: Rc::default(),
                },
                3,
            ),
            Status::Ok
        );
        let token = store.checkpoint(None, None).unwrap();
        s.complete_pending(true);
        token
    };

    let mut recovered = FasterKv::<VarKey, u64>::open(cfg()).unwrap();
    recovered.recover(token, token).unwrap();
    let mut s = recovered.start_session();
    for (k, expected) in [(b"alpha".as_slice(), 1u64), (b"omega".as_slice(), 3u64)] {
        let mut op = VarOp {
            bytes: k.to_vec(),
            value: 0,
            panic_on_write_key: false,
            out: Rc::default(),
        };
        let st = s.read(&mut op, 10);
        if st == Status::Pending {
            s.complete_pending(true);
            assert_eq!(op.out.get(), Some((Status::Ok, expected)));
        } else {
            assert_eq!(st, Status::Ok);
            assert_eq!(op.value, expected);
        }
    }
}

#[test]
fn panic_in_read_context_on_complete_does_not_deadlock_session_drop() {
    let dir = TempDir::new("read-cb-single");
    let store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 64,
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    })
    .unwrap();

    // Write enough keys so key 1 is evicted to disk.
    {
        let mut s = store.start_session();
        for k in 1..=900u64 {
            assert_eq!(s.upsert(&mut KvOp::new(k, k * 3), k), Status::Ok);
        }
        assert!(store.head_address() > Address::new(0, 64));
    }

    // Trigger a pending disk read whose `on_complete` panics; verify Drop unwinds cleanly.
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = store.start_session();
        let mut op = KvOp::new(1, 0);
        op.panic_on_complete = true;
        assert_eq!(s.read(&mut op, 1), Status::Pending);
        let mut op2 = KvOp::new(2, 0);
        assert_eq!(s.read(&mut op2, 2), Status::Pending);
        s.complete_pending(true);
    }));
    assert!(res.is_err());

    // Store must remain completely healthy for subsequent sessions and checkpoints.
    let mut s = store.start_session();
    assert_eq!(read_u64(&mut s, 1, 1), Some(3));
    let _token = store.checkpoint(None, None).unwrap();
    s.complete_pending(true);
}

#[test]
fn panic_in_cold_store_read_on_complete_unwinds_cleanly() {
    let dir = TempDir::new("read-cb-cold");
    let cold = ColdStore::<u64, AtomicU64>::open(
        dir.path(),
        ColdStoreConfig {
            index_buckets: 64,
            index_log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            data_log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
    )
    .unwrap();

    {
        let mut s = cold.start_session();
        for k in 1..=700u64 {
            let st = s.upsert(&mut KvOp::new(k, k * 5), k);
            if st == Status::Pending {
                s.complete_pending(true);
            }
        }
        s.complete_pending(true);
    }

    let entered = Rc::new(Cell::new(false));
    let entered_cb = entered.clone();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = cold.start_session();
        let mut op = KvOp::new(1, 0);
        op.panic_on_complete = true;
        assert_eq!(s.read(&mut op, 1), Status::Pending);
        let mut op2 = KvOp::new(2, 0);
        assert_eq!(s.read(&mut op2, 2), Status::Pending);
        entered_cb.set(true);
        s.complete_pending(true);
    }));
    assert!(entered.get());
    assert!(res.is_err());

    let mut s = cold.start_session();
    let mut check = KvOp::new(1, 0);
    let st = s.read(&mut check, 2);
    if st == Status::Pending {
        s.complete_pending(true);
        assert_eq!(check.out.get(), Some((Status::Ok, 5)));
    } else {
        assert_eq!(st, Status::Ok);
        assert_eq!(check.value, 5);
    }
}

#[test]
fn panic_in_f2_read_on_complete_and_read_cache_write_key_unwinds_cleanly() {
    let dir = TempDir::new("read-cb-f2");
    let mut cfg = F2Config::new(dir.path());
    cfg.hot_index_buckets = 64;
    cfg.cold_index_buckets = 64;
    cfg.hot_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.cold_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.cold_index_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.hot_read_cache = Some(ReadCacheConfig {
        pre_allocate: false,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
    });

    let f2 = F2Kv::<u64, AtomicU64>::open(cfg).unwrap();
    {
        let mut s = f2.start_session();
        // Insert enough keys so after hot->cold migration, key 1 is evicted
        // below cold's in-memory head and reading it goes genuinely Pending on disk.
        for k in 1..=2500u64 {
            assert_eq!(s.upsert(&mut KvOp::new(k, k * 7), k), Status::Ok);
        }
        s.complete_pending(true);
    }
    let limit = f2.hot_compaction_limit();
    assert!(limit > Address::new(0, 64));
    let _ = f2.compact_hot(limit, 1).unwrap();
    assert!(
        f2.cold_compaction_limit() > Address::new(0, 64),
        "cold log must have disk-evicted pages so key 1 read returns Pending"
    );

    // Panic inside `ReadContext::on_complete` on a cold-tier read, with a second
    // pending read queued behind it so `RestoreReady` and unwind cleanup are exercised.
    let entered = Rc::new(Cell::new(false));
    let entered_cb = entered.clone();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = f2.start_session();
        let mut op = KvOp::new(1, 0);
        op.panic_on_complete = true;
        assert_eq!(s.read(&mut op, 1), Status::Pending);
        let mut op2 = KvOp::new(2, 0);
        assert_eq!(s.read(&mut op2, 2), Status::Pending);
        entered_cb.set(true);
        s.complete_pending(true);
    }));
    assert!(entered.get());
    assert!(res.is_err());

    // Subsequent F2 reads and concurrent checkpoint must complete without hanging.
    {
        let mut s = f2.start_session();
        let mut op = KvOp::new(1, 0);
        let st = s.read(&mut op, 2);
        if st == Status::Pending {
            s.complete_pending(true);
            assert_eq!(op.out.get(), Some((Status::Ok, 7)));
        } else {
            assert_eq!(st, Status::Ok);
            assert_eq!(op.value, 7);
        }
        let _token = f2.checkpoint_async(false, None).unwrap();
        s.complete_pending(true);
    }
    f2.wait_for_checkpoint().unwrap();
}

#[test]
fn panic_in_read_cache_insert_cold_cached_write_key_evicts_cleanly() {
    let dir = TempDir::new("rc-cold-write-key");
    let mut cfg = F2Config::new(dir.path());
    cfg.hot_index_buckets = 64;
    cfg.cold_index_buckets = 64;
    cfg.hot_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.cold_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.cold_index_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.hot_read_cache = Some(ReadCacheConfig {
        pre_allocate: false,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
    });

    let f2 = F2Kv::<VarKey, u64>::open(cfg).unwrap();
    {
        let mut s = f2.start_session();
        for i in 0..700u64 {
            let mut op = VarOp {
                bytes: format!("key-{i:04}-payload-padding").into_bytes(),
                value: i,
                panic_on_write_key: false,
                out: Rc::default(),
            };
            assert_eq!(s.upsert(&mut op, i + 1), Status::Ok);
        }
        s.complete_pending(true);
    }
    let limit = f2.hot_read_only_compaction_limit();
    assert!(limit >= Address::new(5, 0));
    let _ = f2.compact_hot(limit, 1).unwrap();

    // Trigger a cold read whose `write_key` panics during `insert_cold_cached`.
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = f2.start_session();
        let mut bad = VarOp {
            bytes: format!("key-{:04}-payload-padding", 0).into_bytes(),
            value: 0,
            panic_on_write_key: true,
            out: Rc::default(),
        };
        if s.read(&mut bad, 1) == Status::Pending {
            s.complete_pending(true);
        }
    }));
    assert!(res.is_err());

    // Now flood the read cache with >400 migrated cold keys (>16 KiB across a 4-page
    // read cache) to force `evict_cached` across page 0 containing the skip record,
    // then verify every key reads accurately across two full passes.
    let mut s = f2.start_session();
    for round in 0..2 {
        for i in 0..700u64 {
            let mut op = VarOp {
                bytes: format!("key-{i:04}-payload-padding").into_bytes(),
                value: 0,
                panic_on_write_key: false,
                out: Rc::default(),
            };
            let st = s.read(&mut op, round * 1000 + i + 1);
            if st == Status::Pending {
                s.complete_pending(true);
                assert_eq!(op.out.get(), Some((Status::Ok, i)));
            } else {
                assert_eq!(st, Status::Ok);
                assert_eq!(op.value, i);
            }
        }
    }
}

#[test]
fn panic_in_log_callback_never_double_invokes_or_wedges_checkpoint() {
    let dir = TempDir::new("log-cb-panic");
    let store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 64,
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    })
    .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let cb_calls = calls.clone();

    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = store.start_session();
        assert_eq!(s.upsert(&mut KvOp::new(1, 42), 1), Status::Ok);
        let _token = store
            .checkpoint(
                None,
                Some(Arc::new(move |_status, _serial| {
                    cb_calls.fetch_add(1, Ordering::SeqCst);
                    panic!("intentional LogCallback panic");
                })),
            )
            .unwrap();
        s.complete_pending(true);
    }));
    assert!(res.is_err());
    // Must have been invoked exactly once (never re-entered during Session::drop).
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // State machine must have returned cleanly to REST so a new session can start
    // and run another checkpoint without deadlocking.
    let mut s = store.start_session();
    assert_eq!(read_u64(&mut s, 1, 1), Some(42));
    let _token2 = store.checkpoint(None, None).unwrap();
    s.complete_pending(true);
}

#[derive(Default)]
struct PanicOnWriteDevice {
    panic_writes: AtomicBool,
    panic_reads: AtomicBool,
    panic_sync: AtomicBool,
    pages: Mutex<BTreeMap<u64, Vec<u8>>>,
}

impl Device for PanicOnWriteDevice {
    fn sync(&self) -> std::io::Result<()> {
        assert!(
            !self.panic_sync.swap(false, Ordering::AcqRel),
            "sync failed"
        );
        Ok(())
    }

    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        if self.panic_writes.load(Ordering::Acquire) {
            panic!("intentional synchronous write_async panic");
        }
        // SAFETY: `data..data+len` is valid for the duration of this call.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) }.to_vec();
        self.pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(offset, bytes);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        if self.panic_reads.load(Ordering::Acquire) {
            panic!("intentional synchronous read_async panic");
        }
        let guard = self.pages.lock().unwrap_or_else(|e| e.into_inner());
        for (&start, buf) in guard.iter() {
            if offset >= start && offset + (len as u64) <= start + (buf.len() as u64) {
                let rel = (offset - start) as usize;
                return done(Ok(buf[rel..rel + len].to_vec()));
            }
        }
        done(Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)));
    }
}

#[test]
fn prepare_unwind_releases_disk_locks_and_keeps_the_remaining_retries() {
    use rasterkv::Phase;
    let dir = TempDir::new("prepare-unwind");
    let device = Arc::new(PanicOnWriteDevice::default());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(dir.path().join("checkpoints")),
            index_buckets: 128,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        device.clone(),
    );
    let mut old = store.start_session();
    for key in 1..=900 {
        assert_eq!(old.upsert(&mut KvOp::new(key, key), key), Status::Ok);
    }
    assert!(store.head_address() > store.begin_address());
    let mut next = store.start_session();
    store.checkpoint(None, None).unwrap();
    next.refresh();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.system_state().phase != Phase::Prepare {
        old.refresh();
        assert!(std::time::Instant::now() < deadline);
    }
    old.refresh();
    let mut update = KvOp::new(1, 10);
    for (step, expected) in [
        "request clone failed",
        "intentional synchronous read_async panic",
        "intentional ReadContext::on_complete panic",
    ]
    .into_iter()
    .enumerate()
    {
        update.panic_on_clone = step == 0;
        device.panic_reads.store(step == 1, Ordering::Release);
        update.panic_on_complete = step == 2;
        let failure = catch_unwind(AssertUnwindSafe(|| {
            if step == 2 {
                assert_eq!(old.read(&mut update, 903), Status::Pending);
                old.complete_pending(false);
            } else {
                let _ = old.rmw(&mut update, 901 + step as u64);
            }
        }))
        .unwrap_err();
        assert_eq!(failure.downcast_ref::<&str>().copied(), Some(expected));
        assert_eq!(old.pending_count(), 0);
        assert_eq!(store.pending_ios(), 0);
    }
    assert_eq!(update.out.take(), Some((Status::Ok, 1)));
    let mut prior = KvOp::new(2, 20);
    assert_eq!(old.rmw(&mut prior, 904), Status::Pending);
    while store.system_state().phase == Phase::Prepare {
        next.refresh();
        assert!(std::time::Instant::now() < deadline);
    }
    next.refresh();
    assert_eq!(next.upsert(&mut KvOp::new(1, 77), 1), Status::Ok);
    let mut interrupted = KvOp::new(2, 101);
    interrupted.panic_on_put = true;
    assert_eq!(next.upsert(&mut interrupted, 2), Status::Pending);
    assert_eq!(next.upsert(&mut KvOp::new(2, 202), 3), Status::Pending);
    assert!(!old.complete_pending(false));
    let failure = catch_unwind(AssertUnwindSafe(|| next.complete_pending(false))).unwrap_err();
    assert_eq!(
        failure.downcast_ref::<&str>().copied(),
        Some("intentional UpsertContext::put panic")
    );
    assert_eq!(next.pending_count(), 1);
    loop {
        let old_done = old.complete_pending(false);
        let next_done = next.complete_pending(false);
        if old_done && next_done {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
    }
    assert_eq!(read_u64(&mut next, 1, 4), Some(77));
    assert_eq!(read_u64(&mut next, 2, 5), Some(202));
    assert_eq!(store.system_state().phase, Phase::Rest);
}

#[test]
fn registered_session_unwind_preserves_only_the_completed_checkpoint_prefix() {
    use rasterkv::Phase;
    for (shift, pending_serial) in [
        (false, None),
        (false, Some(902)),
        (true, None),
        (true, Some(902)),
        (true, Some(904)),
    ] {
        let dir = TempDir::new("registered-unwind");
        let config = || StoreConfig {
            index_buckets: 64,
            filepath: Some(dir.path().join("log")),
            checkpoint_dir: Some(dir.path().join("ckpt")),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        };
        let store = FasterKv::<u64, AtomicU64>::open(config()).unwrap();
        let mut old = store.start_session();
        let guid = old.guid();
        for key in 1..=900 {
            assert_eq!(old.upsert(&mut KvOp::new(key, key), key), Status::Ok);
        }
        let mut driver = store.start_session();
        let (tx, rx) = mpsc::channel();
        let token = store
            .checkpoint(
                None,
                Some(Arc::new(move |status, _| {
                    tx.send(status).unwrap();
                })),
            )
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        driver.refresh();
        while store.system_state().phase != Phase::Prepare {
            old.refresh();
            assert!(std::time::Instant::now() < deadline);
        }
        old.refresh();
        assert_eq!(old.upsert(&mut KvOp::new(901, 41), 901), Status::Ok);
        if pending_serial == Some(902) {
            assert_eq!(old.rmw(&mut KvOp::new(1, 7), 902), Status::Pending);
        }
        if shift {
            while store.system_state().phase == Phase::Prepare {
                driver.refresh();
                assert!(std::time::Instant::now() < deadline);
            }
            old.refresh();
            assert_eq!(old.upsert(&mut KvOp::new(903, 43), 903), Status::Ok);
            if pending_serial == Some(904) {
                assert_eq!(old.rmw(&mut KvOp::new(1, 7), 904), Status::Pending);
            }
        }
        let failure = catch_unwind(AssertUnwindSafe(move || {
            let _session = old;
            panic!("interrupted application");
        }))
        .unwrap_err();
        assert_eq!(
            failure.downcast_ref::<&str>().copied(),
            Some("interrupted application")
        );
        assert!(driver.complete_pending(true));
        assert_eq!(store.system_state().phase, Phase::Rest);
        assert_eq!(store.num_active_sessions(), 1);
        if pending_serial == Some(902) {
            assert_eq!(rx.try_iter().collect::<Vec<_>>(), [Status::IoError]);
            let dirs = rasterkv::CheckpointDirs {
                root: dir.path().join("ckpt"),
            };
            assert!(!dirs.index(token).exists() && !dirs.log(token).exists());
            assert_eq!(read_u64(&mut driver, 1, 1), Some(1));
            assert_eq!(driver.upsert(&mut KvOp::new(1, 42), 2), Status::Ok);
            let next = store.checkpoint(None, None).unwrap();
            assert!(driver.complete_pending(true));
            assert!(dirs.log(next).join("info.dat").exists());
            continue;
        }
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [Status::Ok]);
        drop(driver);
        drop(store);
        let mut restored = FasterKv::<u64, AtomicU64>::open(config()).unwrap();
        restored.recover(token, token).unwrap();
        let (mut session, serial) = restored.continue_session(guid).unwrap();
        assert_eq!(serial, 901);
        assert_eq!(read_u64(&mut session, 901, 904), Some(41));
        assert_eq!(read_u64(&mut session, 903, 905), None);
    }
}

#[test]
fn sync_panic_releases_the_checkpoint_and_preserves_the_next_commit() {
    let dir = TempDir::new("sync-panic");
    let device = Arc::new(PanicOnWriteDevice::default());
    let dirs = rasterkv::CheckpointDirs {
        root: dir.path().join("ckpt"),
    };
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 64,
            checkpoint_dir: Some(dirs.root.clone()),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device.clone(),
    );
    let (tx, rx) = mpsc::channel();
    let mut session = store.start_session();
    assert_eq!(session.upsert(&mut KvOp::new(1, 42), 1), Status::Ok);
    device.panic_sync.store(true, Ordering::Release);
    let token = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, serial| {
                tx.send((status, serial)).unwrap();
            })),
        )
        .unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| session.complete_pending(true)));
    assert!(result.is_err());
    assert!(session.complete_pending(true));
    assert_eq!(store.system_state().phase, rasterkv::Phase::Rest);
    assert!(!dirs.index(token).exists());
    assert!(!dirs.log(token).exists());
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [(Status::IoError, 1)]);
    assert_eq!(read_u64(&mut session, 1, 2), Some(42));
    let retry = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending(true));
    assert!(dirs.index(retry).join("info.dat").is_file());
    assert!(dirs.log(retry).join("info.dat").is_file());
}

#[test]
fn panic_in_sync_write_async_and_read_async_does_not_hang_drop() {
    let device = Arc::new(PanicOnWriteDevice::default());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 64,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device.clone(),
    );

    // 1. Trigger a synchronous `read_async` panic and verify Session drops cleanly.
    {
        let mut s = store.start_session();
        for k in 1..=900u64 {
            assert_eq!(s.upsert(&mut KvOp::new(k, k), k), Status::Ok);
        }
        assert!(store.head_address() > Address::new(0, 64));
    }
    device.panic_reads.store(true, Ordering::Release);
    let read_res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = store.start_session();
        let mut op = KvOp::new(1, 0);
        let _ = s.read(&mut op, 1);
    }));
    assert!(read_res.is_err());
    device.panic_reads.store(false, Ordering::Release);

    // 2. Trigger a synchronous `write_async` panic during flush and verify
    // `flush_failed()` is set and `drop(store)` does not hang on `pending_flushes`.
    device.panic_writes.store(true, Ordering::Release);
    let write_res = catch_unwind(AssertUnwindSafe(|| {
        let mut s = store.start_session();
        let tail = store.tail_address();
        store.shift_read_only_to(tail);
        for _ in 0..8 {
            s.refresh();
        }
    }));
    assert!(write_res.is_err());
    assert!(store.flush_failed());
    drop(store);
}

#[test]
fn compaction_helper_panic_does_not_deadlock_coordinator_or_wedge_maintenance() {
    struct PanicHelperReadDevice {
        inner: PanicOnWriteDevice,
        coordinator_tid: std::thread::ThreadId,
        panicked: AtomicBool,
    }
    impl Device for PanicHelperReadDevice {
        unsafe fn write_async(
            &self,
            offset: u64,
            data: *const u8,
            len: usize,
            done: WriteCallback,
        ) {
            // SAFETY: delegates directly to `inner`.
            unsafe { self.inner.write_async(offset, data, len, done) };
        }
        fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
            if std::thread::current().id() != self.coordinator_tid {
                if !self.panicked.swap(true, Ordering::SeqCst) {
                    panic!("intentional compaction helper disk read panic");
                }
            } else if !self.panicked.load(Ordering::Acquire) {
                // Give helper threads a deterministic window to claim at least one page.
                std::thread::sleep(Duration::from_millis(2));
            }
            self.inner.read_async(offset, len, done);
        }
    }

    let device = Arc::new(PanicHelperReadDevice {
        inner: PanicOnWriteDevice::default(),
        coordinator_tid: std::thread::current().id(),
        panicked: AtomicBool::new(false),
    });
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 64,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device.clone(),
    );

    let mut s = store.start_session();
    // Write enough pages (>16 pages) so helpers reliably claim disk pages.
    for k in 1..=3500u64 {
        assert_eq!(s.upsert(&mut KvOp::new(k, k * 2), k), Status::Ok);
    }
    let until = store.safe_head_address();
    assert!(until >= Address::new(10, 0));

    // Helper thread panics on its first disk read; coordinator must NOT deadlock
    // or panic, and must return `Err(Status::Aborted)`.
    let first = s.compact(until, true, 4, false);
    assert!(device.panicked.load(Ordering::SeqCst));
    assert_eq!(first, Err(Status::Aborted));
    // Second compaction must succeed cleanly (proving `maintenance` & `work` were cleaned up).
    let res = s.compact(until, true, 2, false).unwrap();
    assert_eq!(res.begin_address, until);
    for k in 1..=3500u64 {
        assert_eq!(read_u64(&mut s, k, 4000 + k), Some(k * 2));
    }
}

#[test]
fn file_device_survives_panicking_write_callback() {
    #[repr(align(4096))]
    struct AlignedSector([u8; 512]);

    let dir = TempDir::new("file-device-worker-panic");
    // Declare `buf` before `dev` so `buf` strictly outlives `dev` even on early unwind.
    let buf = AlignedSector([0xABu8; 512]);
    let dev = FileDevice::open_with(dir.path(), 20, 1, true).unwrap();

    let (tx1, rx1) = mpsc::channel();
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `buf` is 4096-byte aligned and outlives `dev` across all worker jobs.
        unsafe {
            dev.write_async(
                0,
                buf.0.as_ptr(),
                buf.0.len(),
                Box::new(move |_| {
                    let _ = tx1.send(());
                    panic!("intentional FileDevice callback panic");
                }),
            );
        }
    }));
    rx1.recv_timeout(Duration::from_secs(5))
        .expect("first callback ran");

    // Second write MUST still execute cleanly even after a panicking callback.
    let (tx2, rx2) = mpsc::channel();
    // SAFETY: `buf` is 4096-byte aligned and outlives `dev` and `rx2`.
    unsafe {
        dev.write_async(
            512,
            buf.0.as_ptr(),
            buf.0.len(),
            Box::new(move |r| {
                let _ = tx2.send(r);
            }),
        );
    }
    rx2.recv_timeout(Duration::from_secs(5))
        .expect("device stayed healthy after callback panic")
        .unwrap();
    drop(dev);
}
