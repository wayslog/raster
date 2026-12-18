//! Integration tests for Issue #16:
//! - `AlignedBufferPool` reuse, caps, zero_tail, poison resilience, ADR-0003 drop safety
//! - `max_pending_ios` throttling (exact cap, concurrent writers, epoch drain, F2 deadlock freedom)
//! - TOML configuration (`io_backend`, `max_pending_ios`)
//! - Linux `io_uring` `Device`, `FasterKv`, and `F2Kv` end-to-end coverage
mod common;

use rasterkv::device::{ReadCallback, SECTOR, WriteCallback};
use rasterkv::{
    ConfigError, DEFAULT_MAX_PENDING_IOS, DeleteContext, Device, F2Config, Guid, IoBackend,
    KeyContext, LogConfig, ReadContext, RmwContext, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::collections::VecDeque;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct KvOp {
    key: u64,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl KvOp {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: Rc::new(Cell::new(None)),
        }
    }
}

// SAFETY: `key` is a fixed-size `u64` stored inline.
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
    }
}

// SAFETY: `put` initializes the fixed-size `AtomicU64`; `put_atomic` uses an atomic store.
unsafe impl UpsertContext<u64, AtomicU64> for KvOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: `rmw_initial` and `rmw_copy` initialize `AtomicU64`; `rmw_atomic` uses `fetch_add`.
unsafe impl RmwContext<u64, AtomicU64> for KvOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.value));
    }

    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.value, Ordering::Relaxed);
        true
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size tombstone matches `AtomicU64`.
unsafe impl DeleteContext<u64> for KvOp {
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

/// In-memory asynchronous device that stores written bytes in RAM and queues
/// read completions until `try_complete()` or `complete_one()` drains them.
/// Fully Miri-compatible.
struct QueuedMemoryDevice {
    storage: Mutex<Vec<u8>>,
    pending_reads: Mutex<VecDeque<(u64, usize, ReadCallback)>>,
    pending_writes: Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
    defer_writes: AtomicBool,
    delay_polls: AtomicUsize,
    short_read_at: Mutex<Option<u64>>,
    in_flight_reads: AtomicUsize,
    peak_reads: AtomicUsize,
    try_complete_calls: AtomicUsize,
    auto_complete_in_try_complete: AtomicBool,
}

impl QueuedMemoryDevice {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            storage: Mutex::new(Vec::new()),
            pending_reads: Mutex::new(VecDeque::new()),
            pending_writes: Mutex::new(VecDeque::new()),
            defer_writes: AtomicBool::new(false),
            delay_polls: AtomicUsize::new(0),
            short_read_at: Mutex::new(None),
            in_flight_reads: AtomicUsize::new(0),
            peak_reads: AtomicUsize::new(0),
            try_complete_calls: AtomicUsize::new(0),
            auto_complete_in_try_complete: AtomicBool::new(true),
        })
    }

    fn complete_one_read(&self) -> bool {
        self.complete_read_with(Ok)
    }

    fn complete_read_with(&self, respond: impl FnOnce(Vec<u8>) -> io::Result<Vec<u8>>) -> bool {
        let next = self.pending_reads.lock().unwrap().pop_front();
        let Some((offset, len, done)) = next else {
            return false;
        };
        let result = {
            let data = self.storage.lock().unwrap();
            let start = offset as usize;
            let end = start + len;
            if end <= data.len() {
                Ok(data[start..end].to_vec())
            } else {
                Err(io::Error::from(io::ErrorKind::UnexpectedEof))
            }
        };
        self.in_flight_reads.fetch_sub(1, Ordering::AcqRel);
        done(result.and_then(respond));
        true
    }
}

impl Device for QueuedMemoryDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        if self.defer_writes.load(Ordering::Acquire) {
            struct RawPtr(*const u8);
            // SAFETY: The caller keeps `data..data+len` valid until `done` runs.
            unsafe impl Send for RawPtr {}
            impl RawPtr {
                fn get(&self) -> *const u8 {
                    self.0
                }
            }
            let ptr = RawPtr(data);
            let mut storage_copy = Vec::with_capacity(len);
            // SAFETY: `data..data+len` is valid for the duration of the write.
            let slice = unsafe { std::slice::from_raw_parts(ptr.get(), len) };
            storage_copy.extend_from_slice(slice);
            let this_offset = offset as usize;
            let writes = &self.pending_writes;
            // Store directly into `storage` when the deferred callback fires.
            // To avoid self-referential Arc cycles, write bytes immediately into
            // storage and only defer invoking `done` (the buffer stays valid
            // until `done` runs, exercising ADR-0003 drop ordering).
            {
                let mut storage = self.storage.lock().unwrap();
                let end = this_offset + len;
                if storage.len() < end {
                    storage.resize(end, 0);
                }
                storage[this_offset..end].copy_from_slice(&storage_copy);
            }
            writes.lock().unwrap().push_back(Box::new(move || {
                // Re-read the caller's source pointer right before completion so Miri
                // verifies the pooled buffer stayed valid and unaliased until `done`.
                // SAFETY: `ptr.get()..ptr.get()+len` must stay valid until `done` runs.
                let final_slice = unsafe { std::slice::from_raw_parts(ptr.get(), len) };
                assert_eq!(final_slice, storage_copy.as_slice());
                done(Ok(()));
            }));
            return;
        }
        // SAFETY: `data..data+len` stays valid until `done` runs.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        {
            let mut storage = self.storage.lock().unwrap();
            let start = offset as usize;
            let end = start + len;
            if storage.len() < end {
                storage.resize(end, 0);
            }
            storage[start..end].copy_from_slice(bytes);
        }
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let cur = self.in_flight_reads.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_reads.fetch_max(cur, Ordering::AcqRel);
        let short = *self.short_read_at.lock().unwrap() == Some(offset);
        let len = if short { len - 1 } else { len };
        self.pending_reads
            .lock()
            .unwrap()
            .push_back((offset, len, done));
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn try_complete(&self) -> bool {
        self.try_complete_calls.fetch_add(1, Ordering::AcqRel);
        if self.auto_complete_in_try_complete.load(Ordering::Acquire) {
            if self
                .delay_polls
                .try_update(Ordering::AcqRel, Ordering::Acquire, |polls| {
                    polls.checked_sub(1)
                })
                .is_ok()
            {
                return false;
            }
            let write = self.pending_writes.lock().unwrap().pop_front();
            if let Some(job) = write {
                job();
                return true;
            }
            self.complete_one_read()
        } else {
            false
        }
    }
}

#[test]
fn staged_reads_and_rmw_propagate_device_failures_without_publishing() {
    use rasterkv::{AtomicSpanByte, BytesRead, BytesRmw, BytesUpsert, FasterKv, SpanByteKey};
    use std::time::Duration;

    let device = QueuedMemoryDevice::new();
    let store = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(
        StoreConfig {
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
    let mut session = store.start_session();
    let key = [7; 96];
    let payload = vec![42; 1100];
    for i in 0..24u8 {
        let mut put = BytesUpsert::<AtomicSpanByte>::new([i; 96], payload.clone());
        assert_eq!(session.upsert(&mut put, u64::from(i)), Status::Ok);
        session.refresh();
    }
    let tail = store.tail_address();
    let mut serial = 24;
    type Response = fn(Vec<u8>) -> io::Result<Vec<u8>>;
    let faults: [(Status, Response); 3] = [
        (Status::IoError, |_| Err(io::Error::other("read failed"))),
        (Status::IoError, |mut bytes| {
            bytes.pop();
            Ok(bytes)
        }),
        (Status::Corruption, |mut bytes| {
            bytes[..8].fill(0);
            Ok(bytes)
        }),
    ];
    for stage in 0..3 {
        for (expected, respond) in faults {
            for update in [false, true] {
                let mut read = BytesRead::new(key);
                let mut rmw =
                    BytesRmw::<AtomicSpanByte>::new(key, b"new", |_| panic!("unexpected update"));
                let status = if update {
                    session.rmw(&mut rmw, serial)
                } else {
                    session.read(&mut read, serial)
                };
                serial += 1;
                assert_eq!(status, Status::Pending);
                device
                    .auto_complete_in_try_complete
                    .store(false, Ordering::Release);
                for _ in 0..stage {
                    assert!(device.complete_one_read());
                    assert!(!session.complete_pending_wait(Some(Duration::ZERO)));
                }
                device
                    .auto_complete_in_try_complete
                    .store(true, Ordering::Release);
                assert_eq!(store.pending_ios(), 1);
                assert!(device.complete_read_with(respond));
                assert_eq!(store.pending_ios(), 0);
                assert_eq!(session.pending_count(), 1);
                assert_eq!(read.result(), None);
                assert_eq!(rmw.status(), None);
                assert!(session.complete_pending(false));
                if update {
                    assert_eq!(rmw.status(), Some(expected));
                } else {
                    assert_eq!(read.take_result(), Some((expected, None)));
                }
                assert_eq!(session.pending_count(), 0);
                assert_eq!(store.tail_address(), tail);
            }
        }
    }
    let mut retry = BytesRmw::<AtomicSpanByte>::new(key, b"missing", |old| [old, b"!"].concat());
    assert_eq!(session.rmw(&mut retry, serial), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(retry.status(), Some(Status::Ok));
    let mut read = BytesRead::new(key);
    assert_eq!(session.read(&mut read, serial + 1), Status::Ok);
    assert_eq!(read.bytes().unwrap(), [payload.as_slice(), b"!"].concat());
}

const PAGED_KEYS: u64 = 900;

fn paged_store() -> (rasterkv::FasterKv<u64, AtomicU64>, Arc<QueuedMemoryDevice>) {
    use rasterkv::FasterKv;

    let device = QueuedMemoryDevice::new();
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 128,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            device: rasterkv::DeviceOptions {
                max_pending_ios: 4,
                ..Default::default()
            },
            ..StoreConfig::default()
        },
        device.clone(),
    );

    // Populate enough records (each 24 B, ~170/page across 4x4 KiB frames) to
    // push the earliest pages onto the in-memory device.
    {
        let mut session = store.start_session_with_guid(Guid(1));
        for k in 0..PAGED_KEYS {
            let mut op = KvOp::new(k, k * 10 + 7);
            assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
            if k % 32 == 0 {
                session.refresh();
            }
        }
        session.complete_pending(true);
    }

    let head_page = store.head_address().page();
    assert!(head_page > 0, "expected keys to be evicted to device");
    (store, device)
}

#[test]
fn idle_session_polls_only_while_a_log_flush_is_in_flight() {
    let (store, device) = paged_store();
    let mut session = store.start_session();
    let end = rasterkv::Address::new(store.tail_address().page(), 0);
    device.defer_writes.store(true, Ordering::Release);
    store.shift_read_only_to(end);
    session.refresh();
    let writes = device.pending_writes.lock().unwrap().len();
    assert!(writes > 0);
    assert_eq!(session.pending_count(), 0);
    for _ in 0..writes {
        assert!(session.complete_pending(false));
    }
    assert!(device.pending_writes.lock().unwrap().is_empty());
    assert_eq!(store.flushed_until_address(), end);
    let polls = device.try_complete_calls.load(Ordering::Acquire);
    assert!(session.complete_pending(false));
    assert_eq!(device.try_complete_calls.load(Ordering::Acquire), polls);
}

#[test]
fn polling_device_scans_and_recovers_every_record_without_a_worker_thread() {
    use rasterkv::{FasterKv, LogBuffering};
    let dir = common::varlen::TestDirectory::new("polling-recovery");
    let cfg = StoreConfig {
        index_buckets: 128,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        checkpoint_dir: Some(dir.0.clone()),
        ..Default::default()
    };
    let dev = QueuedMemoryDevice::new();
    let store = FasterKv::<u64, AtomicU64>::with_device(cfg.clone(), dev.clone());
    let mut session = store.start_session();
    let guid = session.guid();
    for key in 0..PAGED_KEYS {
        assert_eq!(
            session.upsert(&mut KvOp::new(key, key + 17), key + 1),
            Status::Ok
        );
    }
    assert!(store.head_address() > store.begin_address());
    let end = store.tail_address();
    assert!(!end.offset().is_multiple_of(SECTOR));
    dev.defer_writes.store(true, Ordering::Release);
    let token = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending(true));
    assert!(dev.pending_writes.lock().unwrap().is_empty());
    drop(session);
    drop(store);
    let saved = std::mem::take(&mut *dev.storage.lock().unwrap());
    let dirs = rasterkv::CheckpointDirs {
        root: dir.0.clone(),
    };
    let cpr = dirs.log(token);
    let snapshot = cpr.join("snapshot.dat");
    let mut log = rasterkv::LogMetadata::read(&cpr).unwrap();
    log.use_snapshot_file = true;
    log.flushed_address = rasterkv::Address::new(0, 64);
    log.write(&cpr).unwrap();
    let rejected = |reason| {
        let mut broken = FasterKv::<u64, AtomicU64>::with_device(cfg.clone(), dev.clone());
        assert_eq!(broken.recover(token, token).err(), Some(reason));
        assert!(broken.try_start_session().is_none());
        assert!(broken.continue_session(guid).is_none());
    };
    std::fs::write(&snapshot, &saved[..50]).unwrap();
    rejected(Status::Corruption);
    #[cfg(unix)]
    {
        std::fs::remove_file(&snapshot).unwrap();
        std::fs::create_dir(&snapshot).unwrap();
        rejected(Status::IoError);
        std::fs::remove_dir(&snapshot).unwrap();
    }
    std::fs::write(&snapshot, &saved).unwrap();
    let mut store = FasterKv::<u64, AtomicU64>::with_device(cfg, dev.clone());
    assert_eq!(store.recover(token, token).unwrap().sessions, [guid]);
    assert_eq!(*dev.storage.lock().unwrap(), saved);
    assert!(dev.pending_writes.lock().unwrap().is_empty());
    assert_eq!(store.tail_address(), end);
    let begin = store.begin_address();
    assert!(store.head_address() > begin);
    let expected: Vec<_> = (0..PAGED_KEYS).map(|key| (key, key + 17)).collect();
    let mut records = Vec::new();
    let mut scan = store.scan(begin, end);
    while let Some(mut page) = scan.next_page().unwrap() {
        for rec in page.records() {
            records.push((*rec.key, rec.value.unwrap().load(Ordering::Relaxed)));
        }
        assert_eq!(page.error(), None);
    }
    assert_eq!(records, expected);
    for buffering in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        let mut iter = store.scan_records(begin, end, buffering);
        records.clear();
        while let Some(rec) = iter.next_record().unwrap() {
            records.push((*rec.key, rec.value.unwrap().load(Ordering::Relaxed)));
        }
        assert_eq!(records, expected);
    }
    let pages = store.scan_concurrent_with_buffers(begin, end, 2);
    let mut worker = pages.worker().unwrap();
    records.clear();
    while let Some(page) = worker.next_page().unwrap() {
        for rec in page.records() {
            records.push((*rec.key, rec.value.unwrap().load(Ordering::Relaxed)));
        }
        assert_eq!(page.error(), None);
    }
    assert_eq!(records, expected);
    assert_eq!(dev.in_flight_reads.load(Ordering::Acquire), 0);
    let (session, serial) = store.continue_session(guid).unwrap();
    assert_eq!(serial, PAGED_KEYS);
    assert_eq!(session.serial(), PAGED_KEYS);
}

#[test]
fn short_second_page_keeps_the_valid_prefix_and_stops_every_buffering_mode() {
    use rasterkv::{Address, LogBuffering};
    let (store, dev) = paged_store();
    let begin = store.begin_address();
    let second = Address::new(1, 0);
    let end = Address::new(2, 0);
    assert!(end <= store.head_address());
    let mut scan = store.scan(begin, end);
    let prefix: Vec<_> = scan
        .next_page()
        .unwrap()
        .unwrap()
        .records()
        .map(|record| *record.key)
        .collect();
    assert!(!prefix.is_empty());
    for buffering in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        *dev.short_read_at.lock().unwrap() = Some(store.log_device_offset(second));
        let mut iter = store.scan_records(begin, end, buffering);
        for key in &prefix {
            let record = iter.next_record().unwrap().unwrap();
            assert_eq!(record.key, key);
            assert_eq!(record.value.unwrap().load(Ordering::Relaxed), key * 10 + 7);
        }
        assert_eq!(iter.next_record().err(), Some(Status::IoError));
        *dev.short_read_at.lock().unwrap() = None;
        let polls = dev.try_complete_calls.load(Ordering::Acquire);
        assert_eq!(iter.next_record().err(), Some(Status::IoError));
        assert_eq!(dev.try_complete_calls.load(Ordering::Acquire), polls);
        assert_eq!(dev.in_flight_reads.load(Ordering::Acquire), 0);
        let mut retry = store.scan_records(second, end, buffering);
        let record = retry.next_record().unwrap().unwrap();
        assert_eq!(record.address, second);
        assert_eq!(*record.key, prefix.len() as u64);
    }
}

#[test]
fn failed_prefetch_surfaces_once_per_attempt_without_reissuing_the_read() {
    let (store, dev) = paged_store();
    let begin = store.begin_address();
    let end = rasterkv::Address::new(1, 0);
    let pages = store.scan_concurrent_with_buffers(begin, end, 1);
    let mut worker = pages.worker().unwrap();
    assert!(dev.complete_read_with(|mut bytes| {
        bytes.pop();
        Ok(bytes)
    }));
    for _ in 0..2 {
        assert_eq!(worker.next_page().err(), Some(Status::IoError));
    }
    let saved = std::mem::take(&mut *dev.storage.lock().unwrap());
    assert_eq!(
        store.scan(begin, end).next_page().err(),
        Some(Status::IoError)
    );
    let mut iter = store.scan_records(begin, end, rasterkv::LogBuffering::DoublePage);
    for _ in 0..2 {
        assert_eq!(iter.next_record().err(), Some(Status::IoError));
    }
    assert_eq!(dev.in_flight_reads.load(Ordering::Acquire), 0);
    *dev.storage.lock().unwrap() = saved;
    let pages = store.scan_concurrent(begin, end);
    let mut worker = pages.worker().unwrap();
    let page = worker.next_page().unwrap().unwrap();
    assert_eq!(*page.next_record().unwrap().key, 0);
}

#[test]
fn last_session_unwind_finishes_maintenance_and_deferred_flushes() {
    use rasterkv::FasterKv;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let dir = common::varlen::TestDirectory::new("abandoned-phases");
    let dev = QueuedMemoryDevice::new();
    let dirs = rasterkv::CheckpointDirs {
        root: dir.0.join("checkpoints"),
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
        dev.clone(),
    );
    let mut session = store.start_session();
    for key in 1..=40 {
        assert_eq!(session.upsert(&mut KvOp::new(key, key), key), Status::Ok);
    }
    let abandon = |session: rasterkv::Session<'_, u64, AtomicU64>| {
        let result = catch_unwind(AssertUnwindSafe(move || {
            let _session = session;
            panic!("session interrupted");
        }));
        assert!(result.is_err());
        assert_eq!(store.num_active_sessions(), 0);
        assert_eq!(store.system_state().phase, rasterkv::Phase::Rest);
    };
    let (tx, rx) = std::sync::mpsc::channel();
    assert!(store.grow_index(Some(Box::new(move |n| tx.send(n).unwrap()))));
    abandon(session);
    assert_eq!(rx.try_recv().unwrap(), 128);
    let session = store.start_session();
    dev.defer_writes.store(true, Ordering::Release);
    dev.delay_polls.store(64, Ordering::Release);
    let token = store.checkpoint(None, None).unwrap();
    abandon(session);
    assert_eq!(dev.delay_polls.load(Ordering::Acquire), 0);
    assert!(dev.pending_writes.lock().unwrap().is_empty());
    let end = store.tail_address();
    assert_eq!(
        rasterkv::LogMetadata::read(&dirs.log(token))
            .unwrap()
            .final_address,
        end
    );
    let session = store.start_session();
    let (tx, rx) = std::sync::mpsc::channel();
    assert!(store.shift_begin_address(end, None, Some(Box::new(move || tx.send(()).unwrap()))));
    abandon(session);
    rx.try_recv().unwrap();
    let mut session = store.start_session();
    assert_eq!(session.read(&mut KvOp::new(1, 0), 1), Status::NotFound);
    for key in 1..=64 {
        assert_eq!(
            session.upsert(&mut KvOp::new(key, key), key + 1),
            Status::Ok
        );
    }
    drop(session);
    dev.delay_polls.store(8, Ordering::Release);
    store.shift_read_only_to(store.tail_address());
    store.wait_for_flushes().unwrap();
    assert_eq!(dev.delay_polls.load(Ordering::Acquire), 0);
    assert!(dev.pending_writes.lock().unwrap().is_empty());
}

#[test]
fn growth_yields_to_other_sessions_and_drains_already_delivered_reads() {
    use std::task::{Context, Waker};
    use std::time::Duration;

    let (store, device) = paged_store();
    let mut reader = store.start_session();
    let mut blocker = store.start_session();
    device
        .auto_complete_in_try_complete
        .store(false, Ordering::Release);
    let mut read = KvOp::new(1, 0);
    assert_eq!(reader.read(&mut read, 1), Status::Pending);
    assert!(store.grow_index(None));
    assert!(!reader.complete_pending(false));
    assert!(!reader.complete_pending_wait(Some(Duration::from_millis(5))));
    assert!(device.complete_one_read());
    device
        .auto_complete_in_try_complete
        .store(true, Ordering::Release);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        std::pin::pin!(reader.complete_pending_future())
            .poll(&mut cx)
            .is_pending()
    );
    assert!(read.out.get().is_none());

    blocker.refresh();
    assert!(!reader.complete_pending(false));
    blocker.refresh();
    assert!(reader.complete_pending_wait(Some(Duration::from_secs(1))));
    assert_eq!(read.out.take(), Some((Status::Ok, 17)));
    assert_eq!(store.pending_ios(), 0);
    assert_eq!(reader.pending_count(), 0);
}

#[test]
fn f2_timed_out_read_keeps_its_callback_until_the_future_completes() {
    use rasterkv::{ColdStore, ColdStoreConfig, F2Kv};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    let (hot, device) = paged_store();
    let dir = common::varlen::TestDirectory::new("f2-read-timeout");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 64,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    let store = F2Kv::new(hot, cold);
    let mut session = store.start_session();
    let mut read = KvOp::new(1, 0);
    device
        .auto_complete_in_try_complete
        .store(false, Ordering::Release);
    assert_eq!(session.read(&mut read, 1), Status::Pending);
    assert!(!session.complete_pending_wait(Some(Duration::from_millis(5))));
    assert_eq!(store.pending_ios(), 1);
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut future = std::pin::pin!(session.complete_pending_future());
        assert_eq!(future.as_mut().poll(&mut cx), Poll::Pending);
        assert!(device.complete_read_with(|_| Err(io::Error::other("read failed"))));
        assert!(read.out.get().is_none());
        assert_eq!(future.as_mut().poll(&mut cx), Poll::Ready(()));
    }
    assert_eq!(read.out.take(), Some((Status::IoError, 0)));
    assert_eq!(store.pending_ios(), 0);
    device
        .auto_complete_in_try_complete
        .store(true, Ordering::Release);
    assert_eq!(session.read(&mut read, 2), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(read.out.take(), Some((Status::Ok, 17)));
}

#[test]
fn pending_reads_retry_from_the_current_index_after_a_begin_shift() {
    let (store, device) = paged_store();
    let mut session = store.start_session();
    let mut removed = KvOp::new(1, 0);
    let mut replaced = KvOp::new(2, 0);
    let mut retained = KvOp::new(200, 0);
    for (serial, op) in [(1, &mut removed), (2, &mut replaced), (3, &mut retained)] {
        assert_eq!(
            session.read_with_options(op, serial, Default::default()),
            Status::Pending
        );
        assert!(device.complete_read_with(|_| Err(io::Error::other("read failed"))));
    }
    assert_eq!(session.pending_count(), 3);
    let (mut session, status) = session.pause().unwrap_err();
    assert_eq!(status, Status::Pending);
    assert_eq!(session.serial(), 3);
    assert_eq!(session.upsert(&mut KvOp::new(2, 123), 4), Status::Ok);
    assert!(store.shift_begin_address(rasterkv::Address::new(1, 0), None, None));
    assert!(session.complete_pending(true));
    assert_eq!(removed.out.take(), Some((Status::NotFound, 0)));
    assert_eq!(replaced.out.take(), Some((Status::Ok, 123)));
    assert_eq!(retained.out.take(), Some((Status::Ok, 2007)));
    assert_eq!(session.pending_count(), 0);
    assert_eq!(store.pending_ios(), 0);
}

#[test]
fn pending_io_throttling_single_writer_exact_cap_and_disable() {
    use rasterkv::FasterKv;

    let total_keys = PAGED_KEYS;
    let (store, device) = paged_store();

    // Issue reads for the earliest (on-disk) keys without calling `complete_pending`
    // in between: throttling must cap in-flight reads strictly at `max_pending_ios = 4`.
    let read_keys = 32u64;
    let mut ops = Vec::new();
    {
        let mut session = store.start_session_with_guid(Guid(2));
        for k in 0..read_keys {
            let mut op = KvOp::new(k, 0);
            let status = session.read(&mut op, total_keys + k + 1);
            assert!(
                matches!(status, Status::Pending | Status::Ok),
                "unexpected status {status:?} for key {k}"
            );
            assert!(
                store.pending_ios() <= 4,
                "pending_ios {} exceeded max_pending_ios 4",
                store.pending_ios()
            );
            ops.push((k, status, op));
        }
        session.complete_pending(true);
    }

    assert_eq!(store.pending_ios(), 0);
    assert!(
        device.peak_reads.load(Ordering::Acquire) <= 4,
        "peak device reads {} exceeded cap 4",
        device.peak_reads.load(Ordering::Acquire)
    );
    assert!(
        device.try_complete_calls.load(Ordering::Acquire) > 0,
        "expected throttling/completion to invoke Device::try_complete"
    );
    for (k, status, op) in ops {
        if status == Status::Pending {
            assert_eq!(op.out.get(), Some((Status::Ok, k * 10 + 7)));
        } else {
            assert_eq!(op.value, k * 10 + 7);
        }
    }

    // Now verify `max_pending_ios = 0` disables throttling completely.
    let device_unbounded = QueuedMemoryDevice::new();
    let store_unbounded = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 128,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            device: rasterkv::DeviceOptions {
                max_pending_ios: 0,
                ..Default::default()
            },
            ..StoreConfig::default()
        },
        device_unbounded.clone(),
    );
    {
        let mut session = store_unbounded.start_session_with_guid(Guid(3));
        for k in 0..total_keys {
            let mut op = KvOp::new(k, k * 3 + 1);
            assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
            if k % 32 == 0 {
                session.refresh();
            }
        }
        session.complete_pending(true);
    }
    {
        let mut session = store_unbounded.start_session_with_guid(Guid(4));
        for k in 0..24u64 {
            let mut op = KvOp::new(k, 0);
            let _ = session.read(&mut op, total_keys + k + 1);
        }
        assert!(
            store_unbounded.pending_ios() > 4,
            "expected >4 concurrent pending reads when max_pending_ios = 0, got {}",
            store_unbounded.pending_ios()
        );
        session.complete_pending(true);
    }
    assert_eq!(store_unbounded.pending_ios(), 0);
}

#[test]
fn pending_io_throttling_concurrent_readers_bounded_and_epoch_drains() {
    use rasterkv::FasterKv;

    let device = QueuedMemoryDevice::new();
    let store = Arc::new(FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 128,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            device: rasterkv::DeviceOptions {
                max_pending_ios: 4,
                ..Default::default()
            },
            ..StoreConfig::default()
        },
        device.clone(),
    ));

    let total_keys: u64 = 900;
    {
        let mut session = store.start_session_with_guid(Guid(10));
        for k in 0..total_keys {
            let mut op = KvOp::new(k, k + 1000);
            assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
            if k % 32 == 0 {
                session.refresh();
            }
        }
        session.complete_pending(true);
    }
    assert!(
        store.head_address().page() > 0,
        "expected earliest keys to be evicted to device"
    );

    // 1. Concurrent readers bounded by max_pending_ios = 4.
    let threads = if cfg!(miri) { 2 } else { 4 };
    let reads_per_thread: u64 = if cfg!(miri) { 12 } else { 40 };
    let mut handles = Vec::new();
    for tid in 0..threads {
        let store = store.clone();
        handles.push(std::thread::spawn(move || {
            let mut session = store.start_session_with_guid(Guid(100 + tid as u128));
            let mut pending_ops = Vec::new();
            for i in 0..reads_per_thread {
                let k = (tid as u64 * reads_per_thread + i) % 48;
                let mut op = KvOp::new(k, 0);
                let status = session.read(&mut op, i + 1);
                assert!(matches!(status, Status::Pending | Status::Ok));
                pending_ops.push((k, status, op));
            }
            session.complete_pending(true);
            for (k, status, op) in pending_ops {
                if status == Status::Pending {
                    assert_eq!(op.out.get(), Some((Status::Ok, k + 1000)));
                } else {
                    assert_eq!(op.value, k + 1000);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(store.pending_ios(), 0);
    assert!(
        device.peak_reads.load(Ordering::Acquire) <= 4,
        "peak concurrent reads {} exceeded cap 4",
        device.peak_reads.load(Ordering::Acquire)
    );

    // 2. Verify epoch drains while a session is blocked inside `throttle_pending_io`.
    device
        .auto_complete_in_try_complete
        .store(false, Ordering::Release);
    let throttled = Arc::new(AtomicBool::new(false));
    let throttled_worker = throttled.clone();
    let store_worker = store.clone();
    let reader = std::thread::spawn(move || {
        let mut session = store_worker.start_session_with_guid(Guid(200));
        let mut ops = Vec::new();
        for k in 0..5u64 {
            if k == 4 {
                throttled_worker.store(true, Ordering::Release);
            }
            let mut op = KvOp::new(k, 0);
            let status = session.read(&mut op, k + 1);
            ops.push((k, status, op));
        }
        session.complete_pending(true);
        for (k, status, op) in ops {
            if status == Status::Pending {
                assert_eq!(op.out.get(), Some((Status::Ok, k + 1000)));
            }
        }
    });

    // Wait until the reader has queued 4 pending I/Os and entered the 5th (throttled) read.
    while !throttled.load(Ordering::Acquire) || store.pending_ios() < 4 {
        std::thread::yield_now();
    }

    // Trigger a read-only shift (which registers an epoch action on `store.hlog`).
    // Because `throttle_pending_io` calls `epoch.protect_and_drain`, `safe_read_only`
    // must advance even while the reader is blocked in `throttle_pending_io`!
    let target_ro = store.tail_address();
    store.shift_read_only_to(target_ro);
    while store.safe_read_only_address() < target_ro {
        std::thread::yield_now();
    }

    // Now unblock the queued reads and join the reader thread cleanly.
    device
        .auto_complete_in_try_complete
        .store(true, Ordering::Release);
    while !reader.is_finished() {
        device.complete_one_read();
        std::thread::yield_now();
    }
    reader.join().unwrap();
    assert_eq!(store.pending_ios(), 0);
}

#[test]
fn toml_parses_io_backend_and_max_pending_ios() {
    let default_store = StoreConfig::from_toml_str(
        r#"
        filepath = ""
        [hlog]
        in_mem_size_mb = 128
        [index]
        table_size = 1024
        "#,
    )
    .unwrap();
    assert_eq!(default_store.device.io_backend, IoBackend::ThreadPool);
    assert_eq!(
        default_store.device.max_pending_ios,
        DEFAULT_MAX_PENDING_IOS
    );

    let uring_store = StoreConfig::from_toml_str(
        r#"
        [faster]
        filepath = "/tmp/raster-test"
        io_backend = "io_uring"
        max_pending_ios = 64
        [faster.hlog]
        in_mem_size_mb = 128
        [faster.index]
        table_size = 1024
        "#,
    )
    .unwrap();
    assert_eq!(uring_store.device.io_backend, IoBackend::IoUring);
    assert_eq!(uring_store.device.max_pending_ios, 64);

    let disabled_throttle = StoreConfig::from_toml_str(
        r#"
        filepath = ""
        io_backend = "thread_pool"
        max_pending_ios = 0
        [hlog]
        in_mem_size_mb = 128
        [index]
        table_size = 1024
        "#,
    )
    .unwrap();
    assert_eq!(disabled_throttle.device.io_backend, IoBackend::ThreadPool);
    assert_eq!(disabled_throttle.device.max_pending_ios, 0);

    let bad_backend = StoreConfig::from_toml_str(
        r#"
        filepath = ""
        io_backend = "libaio"
        [hlog]
        in_mem_size_mb = 128
        [index]
        table_size = 1024
        "#,
    );
    assert!(matches!(bad_backend, Err(ConfigError::Toml(_))));

    let f2_cfg = F2Config::from_toml_str(
        r#"
        [f2]
        filepath = "/tmp/raster-f2"
        io_backend = "io_uring"
        max_pending_ios = 32
        [f2.hot]
        filepath = ""
        [f2.hot.hlog]
        in_mem_size_mb = 128
        [f2.hot.index]
        table_size = 1024
        [f2.cold]
        filepath = "cold"
        [f2.cold.hlog]
        in_mem_size_mb = 128
        [f2.cold.index]
        table_size = 1024
        in_mem_size_mb = 128
        "#,
    )
    .unwrap();
    assert_eq!(f2_cfg.device.io_backend, IoBackend::IoUring);
    assert_eq!(f2_cfg.device.max_pending_ios, 32);
    assert!(f2_cfg.hot_dir.as_os_str().is_empty());
}

#[test]
fn memory_only_store_allows_io_uring_config_with_null_device() {
    use rasterkv::FasterKv;

    // `filepath: None` must always use `NullDevice` regardless of `io_backend`.
    let store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 64,
        filepath: None,
        device: rasterkv::DeviceOptions {
            io_backend: IoBackend::IoUring,
            max_pending_ios: 16,
            ..Default::default()
        },
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    })
    .unwrap();
    let mut session = store.start_session_with_guid(Guid(300));
    let mut op = KvOp::new(7, 77);
    assert_eq!(session.upsert(&mut op, 1), Status::Ok);
    let mut read = KvOp::new(7, 0);
    assert_eq!(session.read(&mut read, 2), Status::Ok);
    assert_eq!(read.value, 77);
    assert_eq!(store.pending_ios(), 0);
}

#[cfg(not(all(target_os = "linux", feature = "io_uring", not(miri))))]
#[test]
fn file_backed_io_uring_returns_unsupported_when_unavailable() {
    use rasterkv::FasterKv;

    let dir = std::env::temp_dir().join(format!("raster-uring-unsupported-{}", std::process::id()));
    let res = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 64,
        filepath: Some(dir),
        device: rasterkv::DeviceOptions {
            io_backend: IoBackend::IoUring,
            ..Default::default()
        },
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    });
    match res {
        Ok(_) => panic!("expected Unsupported error when io_uring is disabled"),
        Err(err) => assert_eq!(err.kind(), io::ErrorKind::Unsupported),
    }
}

#[cfg(not(miri))]
mod disk_tests {
    use super::*;
    use rasterkv::F2Kv;
    use std::path::PathBuf;

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(prefix: &str) -> Self {
            static SEQ: AtomicUsize = AtomicUsize::new(0);
            let n = SEQ.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "raster-async-io-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn file_device_rejects_u64_max_offset_overflow() {
        use rasterkv::FileDevice;
        use std::sync::mpsc;

        let dir = TempDir::new("file-overflow");
        let dev = FileDevice::open_with(&dir.0, 12, 1, false).unwrap();
        let buf = [0u8; 16];
        let (tx, rx) = mpsc::channel();
        // SAFETY: `buf` outlives the wait below.
        unsafe {
            dev.write_async(
                u64::MAX - 4,
                buf.as_ptr(),
                buf.len(),
                Box::new(move |r| tx.send(r).unwrap()),
            );
        }
        assert_eq!(
            rx.recv().unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        let (tx, rx) = mpsc::channel();
        dev.read_async(u64::MAX - 4, 16, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(
            rx.recv().unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn f2_with_tight_max_pending_ios_is_deadlock_free() {
        let dir = TempDir::new("f2-throttle");
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let store = Arc::new(
            F2Kv::<u64, AtomicU64>::open(F2Config {
                hot_index_buckets: 128,
                cold_index_buckets: 64,
                hot_log: log,
                cold_log: log,
                cold_index_log: log,
                device: rasterkv::DeviceOptions {
                    max_pending_ios: 1,
                    ..Default::default()
                },
                ..F2Config::new(&dir.0)
            })
            .unwrap(),
        );

        let keys = 900u64;
        {
            let mut session = store.start_session();
            for k in 0..keys {
                let mut op = KvOp::new(k, k * 11 + 3);
                assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
                if k % 32 == 0 {
                    session.refresh();
                }
            }
            session.complete_pending(true);
        }
        let until = store.hot_read_only_compaction_limit();
        assert!(until.page() > 0, "expected immutable hot prefix to compact");
        let _ = store.compact_hot(until, 1).unwrap();

        // Concurrent readers & RMW promotions with `max_pending_ios = 1`.
        let mut handles = Vec::new();
        for t in 0..4u64 {
            let store = store.clone();
            handles.push(std::thread::spawn(move || {
                let mut session = store.start_session();
                for i in 0..50u64 {
                    let k = (t * 50 + i) % keys;
                    let mut read = KvOp::new(k, 0);
                    let status = session.read(&mut read, i * 2 + 1);
                    if status == Status::Pending {
                        session.complete_pending(true);
                        assert_eq!(read.out.get().unwrap().0, Status::Ok);
                    } else {
                        assert_eq!(status, Status::Ok);
                    }
                    let mut rmw = KvOp::new(k, 1);
                    let status = session.rmw(&mut rmw, i * 2 + 2);
                    if status == Status::Pending {
                        session.complete_pending(true);
                    }
                }
                session.complete_pending(true);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(store.pending_ios(), 0);
    }

    #[test]
    fn direct_device_widens_varlen_read_to_single_sector_io() {
        use crate::common::varlen::{VarKey, VarRequest, VarValue};
        use rasterkv::{FasterKv, FileDevice, NullDevice};

        struct DirectCountingDevice {
            file: FileDevice,
            reads: Mutex<Vec<(u64, usize)>>,
        }

        impl Device for DirectCountingDevice {
            unsafe fn write_async(
                &self,
                offset: u64,
                data: *const u8,
                len: usize,
                done: WriteCallback,
            ) {
                // SAFETY: forwarded from the caller.
                unsafe { self.file.write_async(offset, data, len, done) };
            }

            fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
                self.reads.lock().unwrap().push((offset, len));
                self.file.read_async(offset, len, done);
            }

            fn is_direct(&self) -> bool {
                true
            }
        }

        assert!(!NullDevice.is_direct());
        let dir = TempDir::new("direct-varlen-sector");
        let file = FileDevice::open(dir.0.join("log"), 16, 2).unwrap();
        assert!(!file.is_direct());
        let device = Arc::new(DirectCountingDevice {
            file,
            reads: Mutex::new(Vec::new()),
        });
        let store = FasterKv::<VarKey, VarValue>::with_device(
            StoreConfig {
                index_buckets: 1 << 12,
                device: rasterkv::DeviceOptions {
                    pre_allocate: true,
                    ..Default::default()
                },
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..StoreConfig::default()
            },
            device.clone(),
        );
        let mut session = store.start_session();

        // Key 0 starts at offset 64 with a 128-byte value, fitting completely inside
        // the first 512-byte sector `[0, 512)`.
        let small_addr = store.tail_address();
        let mut small_op = VarRequest::new(0, 16, 128);
        assert_eq!(session.upsert(&mut small_op, 1), Status::Ok);

        // Key 1 spans > 1 sector (701-byte key + 713-byte value) so `NeedMore` expansion runs.
        let large_addr = store.tail_address();
        let mut large_op = VarRequest::new(1, 701, 713);
        assert_eq!(session.upsert(&mut large_op, 2), Status::Ok);

        // Evict both records to disk.
        for id in 2..400u64 {
            let mut filler = VarRequest::new(id, 24, 256);
            assert_eq!(session.upsert(&mut filler, id + 1), Status::Ok);
            if id % 16 == 0 {
                session.refresh();
            }
        }
        session.complete_pending(true);
        assert!(small_addr < store.head_address());
        assert!(large_addr < store.head_address());

        // Reading the single-sector record must issue exactly 1 `read_async` call,
        // widened to the end of its 512-byte sector.
        device.reads.lock().unwrap().clear();
        let (status, bytes, pending) = small_op.read(&mut session, 500);
        assert_eq!((status, bytes, pending), (Status::Ok, vec![88; 128], true));
        let small_offset = store.log_device_offset(small_addr);
        let small_reads: Vec<usize> = device
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|(at, _)| *at == small_offset)
            .map(|(_, len)| *len)
            .collect();
        assert_eq!(small_reads.len(), 1);
        assert_eq!(
            (small_offset + small_reads[0] as u64) % SECTOR,
            0,
            "direct read should widen to sector boundary"
        );

        // Reading the multi-sector record must still expand cleanly via `NeedMore`
        // and finish with a sector-aligned read covering the full record.
        device.reads.lock().unwrap().clear();
        let (status, bytes, pending) = large_op.read(&mut session, 501);
        assert_eq!((status, bytes, pending), (Status::Ok, vec![88; 713], true));
        let large_offset = store.log_device_offset(large_addr);
        let large_reads: Vec<usize> = device
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|(at, _)| *at == large_offset)
            .map(|(_, len)| *len)
            .collect();
        assert!(large_reads.len() >= 2);
        assert!(large_reads.windows(2).all(|w| w[1] > w[0]));
        assert_eq!(
            (large_offset + *large_reads.last().unwrap() as u64) % SECTOR,
            0
        );
    }

    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    mod linux_io_uring {
        use super::*;
        use rasterkv::{FasterKv, IoUringDevice, ReadCacheConfig};
        use std::sync::mpsc;

        fn io_uring_available() -> bool {
            let probe = TempDir::new("uring-probe");
            match IoUringDevice::open_with(&probe.0, 12, false) {
                Ok(dev) => {
                    drop(dev);
                    true
                }
                Err(err) => {
                    // On containers with seccomp blocking io_uring_setup, skip cleanly.
                    let raw = err.raw_os_error();
                    if matches!(raw, Some(1 | 13 | 38)) {
                        return false;
                    }
                    panic!("unexpected io_uring_setup error: {err}");
                }
            }
        }

        fn supports_o_direct(dir: &std::path::Path) -> bool {
            use std::os::unix::fs::OpenOptionsExt;
            #[cfg(target_arch = "aarch64")]
            const O_DIRECT: i32 = 0o200000;
            #[cfg(not(target_arch = "aarch64"))]
            const O_DIRECT: i32 = 0o40000;

            let probe = dir.join(".o_direct_probe");
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .custom_flags(O_DIRECT)
                .open(&probe);
            let _ = std::fs::remove_file(&probe);
            file.is_ok()
        }

        #[repr(C, align(4096))]
        #[derive(Clone, Copy)]
        struct AlignedPage([u8; 4096]);

        const _: () = assert!(std::mem::size_of::<AlignedPage>() == 4096);

        struct AlignedTestBuf(Vec<AlignedPage>);

        impl AlignedTestBuf {
            fn new(bytes: usize) -> Self {
                assert!(bytes.is_multiple_of(4096));
                let buf = Self(vec![AlignedPage([0u8; 4096]); bytes / 4096]);
                assert!((buf.as_ptr() as usize).is_multiple_of(4096));
                buf
            }
            fn len(&self) -> usize {
                self.0.len() * 4096
            }
            fn as_ptr(&self) -> *const u8 {
                self.0.as_ptr().cast::<u8>()
            }
            fn as_slice(&self) -> &[u8] {
                // SAFETY: `AlignedPage` is `#[repr(C, align(4096))]` wrapping `[u8; 4096]`
                // with verified size 4096 and no padding bytes.
                unsafe { std::slice::from_raw_parts(self.as_ptr(), self.len()) }
            }
            fn as_mut_slice(&mut self) -> &mut [u8] {
                let len = self.len();
                // SAFETY: `AlignedPage` is `#[repr(C, align(4096))]` wrapping `[u8; 4096]`
                // with verified size 4096 and no padding bytes; `&mut self` grants exclusive access.
                unsafe { std::slice::from_raw_parts_mut(self.0.as_mut_ptr().cast::<u8>(), len) }
            }
        }

        #[test]
        fn io_uring_device_buffered_and_direct_round_trip() {
            if !io_uring_available() {
                return;
            }
            for direct in [false, true] {
                let dir = TempDir::new(if direct { "uring-direct" } else { "uring-buf" });
                if direct && !supports_o_direct(&dir.0) {
                    continue;
                }
                let device = IoUringDevice::open_with(&dir.0, 13, direct).unwrap();
                let mut payload = AlignedTestBuf::new(16_384);
                for (i, byte) in payload.as_mut_slice().iter_mut().enumerate() {
                    *byte = (i.wrapping_mul(17) ^ 0xA5) as u8;
                }

                let (tx, rx) = mpsc::channel();
                // SAFETY: `payload` outlives the async write wait below.
                unsafe {
                    device.write_async(
                        4096,
                        payload.as_ptr(),
                        payload.len(),
                        Box::new(move |r| tx.send(r).unwrap()),
                    );
                }
                rx.recv().unwrap().unwrap();
                device.sync().unwrap();

                // Unaligned read crossing segment boundaries (segment_size = 8192).
                let (tx, rx) = mpsc::channel();
                device.read_async(7900, 1500, Box::new(move |r| tx.send(r).unwrap()));
                let got = rx.recv().unwrap().unwrap();
                assert_eq!(got, &payload.as_slice()[3804..5304]);

                // Offset overflow returns InvalidInput without panicking or wrapping.
                let (tx, rx) = mpsc::channel();
                // SAFETY: `payload` outlives the wait below.
                unsafe {
                    device.write_async(
                        u64::MAX - 4,
                        payload.as_ptr(),
                        512,
                        Box::new(move |r| tx.send(r).unwrap()),
                    );
                }
                assert_eq!(
                    rx.recv().unwrap().unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
                let (tx, rx) = mpsc::channel();
                device.read_async(u64::MAX - 4, 512, Box::new(move |r| tx.send(r).unwrap()));
                assert_eq!(
                    rx.recv().unwrap().unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );

                // Verify O_DIRECT mid-sector short read returns UnexpectedEof rather than EINVAL.
                if direct {
                    let short_dir = TempDir::new("uring-short-eof");
                    // Create a 600-byte segment file (not a multiple of 512).
                    std::fs::write(short_dir.0.join("log.log0"), vec![0x77u8; 600]).unwrap();
                    let short_dev = IoUringDevice::open_with(&short_dir.0, 13, true).unwrap();
                    let (tx, rx) = mpsc::channel();
                    short_dev.read_async(0, 1024, Box::new(move |r| tx.send(r).unwrap()));
                    let err = rx.recv().unwrap().unwrap_err();
                    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
                }
            }
        }

        #[test]
        fn reaper_drains_coalesced_completions_without_foreground_polling() {
            if !io_uring_available() {
                return;
            }
            for direct in [false, true] {
                let dir = TempDir::new("uring-batches");
                if direct && !supports_o_direct(&dir.0) {
                    continue;
                }
                let device = IoUringDevice::open_with(&dir.0, 12, direct).unwrap();
                let contents: Vec<_> = (0..4096).map(|i| (i % 251) as u8).collect();
                std::fs::write(dir.0.join("log.log0"), &contents).unwrap();
                let timeout = std::time::Duration::from_secs(10);
                let (entered, first) = mpsc::channel();
                let (release, gate) = mpsc::channel();
                device.read_async(
                    0,
                    1,
                    Box::new(move |r| {
                        entered.send(r).unwrap();
                        gate.recv_timeout(timeout).unwrap();
                    }),
                );
                assert_eq!(first.recv_timeout(timeout).unwrap().unwrap(), [0]);

                const WORKERS: usize = 3;
                const READS: usize = 130;
                let (tx, rx) = mpsc::channel();
                std::thread::scope(|scope| {
                    for worker in 0..WORKERS {
                        let tx = tx.clone();
                        let device = &device;
                        scope.spawn(move || {
                            for i in 0..READS {
                                let offset = worker * READS + i;
                                let done = tx.clone();
                                device.read_async(
                                    offset as u64,
                                    1,
                                    Box::new(move |r| done.send((offset, r)).unwrap()),
                                );
                            }
                        });
                    }
                });
                drop(tx);
                release.send(()).unwrap();
                let mut seen = [false; WORKERS * READS];
                for _ in 0..seen.len() {
                    let (offset, bytes) = rx.recv_timeout(timeout).unwrap();
                    assert_eq!(bytes.unwrap(), [contents[offset]]);
                    assert!(!std::mem::replace(&mut seen[offset], true));
                }
            }
        }

        #[test]
        fn io_uring_truncate_with_inflight_reads_and_callback_self_drop() {
            if !io_uring_available() {
                return;
            }
            let dir = TempDir::new("uring-truncate");
            let device = Arc::new(IoUringDevice::open_with(&dir.0, 12, false).unwrap());
            let mut payload = AlignedTestBuf::new(12_288);
            for (i, b) in payload.as_mut_slice().iter_mut().enumerate() {
                *b = (i as u8).wrapping_add(1);
            }
            let (tx, rx) = mpsc::channel();
            // SAFETY: `payload` outlives the wait below.
            unsafe {
                device.write_async(
                    0,
                    payload.as_ptr(),
                    payload.len(),
                    Box::new(move |r| tx.send(r).unwrap()),
                );
            }
            rx.recv().unwrap().unwrap();

            // Issue concurrent reads on segment 0 while truncating segment 0.
            // Because `OpState` retains `Arc<File>`, in-flight SQEs must not observe EBADF.
            let mut rxs = Vec::new();
            for i in 0..32u64 {
                let (tx, rx) = mpsc::channel();
                let off = (i * 64) % 3072;
                device.read_async(off, 256, Box::new(move |r| tx.send((off, r)).unwrap()));
                rxs.push(rx);
            }
            let (ttx, trx) = mpsc::channel();
            device.truncate(4096, Box::new(move |actual| ttx.send(actual).unwrap()));
            assert_eq!(trx.recv().unwrap(), 4096);
            for rx in rxs {
                let (off, res) = rx.recv().unwrap();
                if let Ok(bytes) = res {
                    let s = off as usize;
                    assert_eq!(bytes, &payload.as_slice()[s..s + 256]);
                }
            }

            // Callback dropping the last Arc<IoUringDevice> on the reaper thread while
            // multiple queues have outstanding operations must
            // drain every sibling completion without deadlocking.
            let drop_dir = TempDir::new("uring-self-drop");
            let dev = Arc::new(IoUringDevice::open_with(&drop_dir.0, 12, false).unwrap());
            let (wtx, wrx) = mpsc::channel();
            // SAFETY: `payload` outlives the wait below.
            unsafe {
                dev.write_async(
                    0,
                    payload.as_ptr(),
                    4096,
                    Box::new(move |r| wtx.send(r).unwrap()),
                );
            }
            wrx.recv().unwrap().unwrap();

            let shared_dev = Arc::new(Mutex::new(Some(dev.clone())));
            let armed = Arc::new(AtomicBool::new(false));
            let dropped_in_cb = Arc::new(AtomicBool::new(false));
            let mut done_rxs = Vec::new();
            std::thread::scope(|scope| {
                let dev = &dev;
                for i in 0..8usize {
                    let (done_tx, done_rx) = mpsc::channel();
                    let shared_dev = shared_dev.clone();
                    let armed = armed.clone();
                    let dropped_in_cb = dropped_in_cb.clone();
                    let off = (i * 256) as u64;
                    scope.spawn(move || {
                        dev.read_async(
                            off,
                            256,
                            Box::new(move |res| {
                                while !armed.load(Ordering::Acquire) {
                                    std::thread::yield_now();
                                }
                                // Bind on its own statement so the MutexGuard drops BEFORE `drop(last)`
                                // re-entrantly dispatches sibling callbacks on the same reaper thread.
                                let last = shared_dev.lock().unwrap().take();
                                if let Some(last) = last {
                                    dropped_in_cb.store(true, Ordering::Release);
                                    // Drop the last `Arc<IoUringDevice>` on the reaper thread
                                    // while sibling operations remain in flight.
                                    drop(last);
                                }
                                done_tx.send((i, res)).unwrap();
                            }),
                        )
                    });
                    done_rxs.push(done_rx);
                }
            });
            // Drop the caller's handle so `shared_dev` owns the last `Arc`, then arm.
            drop(dev);
            armed.store(true, Ordering::Release);
            for rx in done_rxs {
                let (i, res) = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
                let bytes = res.unwrap();
                let start = i * 256;
                assert_eq!(bytes, &payload.as_slice()[start..start + 256]);
            }
            assert!(
                dropped_in_cb.load(Ordering::Acquire),
                "expected callback on reaper thread to drop the last Arc<IoUringDevice>"
            );
        }

        #[test]
        fn io_uring_high_concurrency_exceeding_sq_depth() {
            if !io_uring_available() {
                return;
            }
            let dir = TempDir::new("uring-stress");
            let device = Arc::new(IoUringDevice::open_with(&dir.0, 15, false).unwrap());
            let mut payload = AlignedTestBuf::new(32_768);
            for (i, b) in payload.as_mut_slice().iter_mut().enumerate() {
                *b = (i.wrapping_mul(13) ^ 0x3C) as u8;
            }
            let (tx, rx) = mpsc::channel();
            // SAFETY: `payload` outlives the wait below.
            unsafe {
                device.write_async(
                    0,
                    payload.as_ptr(),
                    payload.len(),
                    Box::new(move |r| tx.send(r).unwrap()),
                );
            }
            rx.recv().unwrap().unwrap();

            let expected = Arc::new(payload.as_slice().to_vec());
            let mut handles = Vec::new();
            for tid in 0..4usize {
                let dev = device.clone();
                let expected = expected.clone();
                handles.push(std::thread::spawn(move || {
                    let mut rxs = Vec::with_capacity(400);
                    for i in 0..400usize {
                        let off = ((tid * 400 + i) * 64) % (32_768 - 256);
                        let (tx, rx) = mpsc::channel();
                        dev.read_async(
                            off as u64,
                            256,
                            Box::new(move |r| tx.send((off, r)).unwrap()),
                        );
                        rxs.push(rx);
                    }
                    for rx in rxs {
                        let (off, res) = rx.recv().unwrap();
                        let bytes = res.unwrap();
                        assert_eq!(bytes, &expected[off..off + 256]);
                    }
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        }

        #[test]
        fn io_uring_multithreaded_read_async_and_try_complete_stress() {
            if !io_uring_available() {
                return;
            }
            for direct in [false, true] {
                let dir = TempDir::new(if direct {
                    "uring-mt-direct"
                } else {
                    "uring-mt-buf"
                });
                if direct && !supports_o_direct(&dir.0) {
                    continue;
                }
                let device = Arc::new(IoUringDevice::open_with(&dir.0, 15, direct).unwrap());
                let mut payload = AlignedTestBuf::new(65_536);
                for (i, b) in payload.as_mut_slice().iter_mut().enumerate() {
                    *b = (i.wrapping_mul(29) ^ 0x6D) as u8;
                }
                let (wtx, wrx) = mpsc::channel();
                // SAFETY: `payload` outlives the write completion below.
                unsafe {
                    device.write_async(
                        0,
                        payload.as_ptr(),
                        payload.len(),
                        Box::new(move |r| wtx.send(r).unwrap()),
                    );
                }
                wrx.recv().unwrap().unwrap();
                device.sync().unwrap();

                let expected = Arc::new(payload.as_slice().to_vec());
                let threads = 6usize;
                let barrier = Arc::new(std::sync::Barrier::new(threads));
                let mut handles = Vec::with_capacity(threads);
                for tid in 0..threads {
                    let dev = device.clone();
                    let expected = expected.clone();
                    let barrier = barrier.clone();
                    handles.push(std::thread::spawn(move || {
                        barrier.wait();
                        let ops_per_thread = 300usize;
                        let batch_size = 32usize;
                        for batch_start in (0..ops_per_thread).step_by(batch_size) {
                            let batch_end = (batch_start + batch_size).min(ops_per_thread);
                            let mut rxs = Vec::with_capacity(batch_end - batch_start);
                            for i in batch_start..batch_end {
                                let len = 192 + (i % 7) * 64;
                                let off = ((tid * ops_per_thread + i) * 192) % (65_536 - len);
                                let (tx, rx) = mpsc::channel();
                                dev.read_async(
                                    off as u64,
                                    len,
                                    Box::new(move |r| tx.send((off, len, r)).unwrap()),
                                );
                                rxs.push(rx);
                                let _ = dev.try_complete();
                            }
                            for rx in rxs {
                                loop {
                                    match rx.try_recv() {
                                        Ok((off, len, res)) => {
                                            let bytes = res.unwrap();
                                            assert_eq!(bytes, &expected[off..off + len]);
                                            break;
                                        }
                                        Err(mpsc::TryRecvError::Empty) => {
                                            if !dev.try_complete() {
                                                std::thread::yield_now();
                                            }
                                        }
                                        Err(mpsc::TryRecvError::Disconnected) => {
                                            panic!("completion sender disconnected");
                                        }
                                    }
                                }
                            }
                        }
                    }));
                }
                for h in handles {
                    h.join().unwrap();
                }
            }
        }

        #[test]
        fn faster_kv_full_lifecycle_on_io_uring() {
            if !io_uring_available() {
                return;
            }
            let dir = TempDir::new("uring-faster");
            let config = StoreConfig {
                index_buckets: 256,
                filepath: Some(dir.0.join("log")),
                checkpoint_dir: Some(dir.0.join("checkpoints")),
                device: rasterkv::DeviceOptions {
                    io_backend: IoBackend::IoUring,
                    max_pending_ios: 16,
                    segment_bits: 14,
                    ..Default::default()
                },
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..StoreConfig::default()
            };

            let keys = 1000u64;
            let token = {
                let store = FasterKv::<u64, AtomicU64>::open(config.clone()).unwrap();
                let token = {
                    let mut session = store.start_session();
                    for k in 0..keys {
                        let mut op = KvOp::new(k, k * 100);
                        assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
                        if k % 32 == 0 {
                            session.refresh();
                        }
                    }
                    // RMW + delete on disk-evicted keys.
                    for k in 0..50u64 {
                        let mut rmw = KvOp::new(k, 5);
                        let st = session.rmw(&mut rmw, keys + k + 1);
                        if st == Status::Pending {
                            session.complete_pending(true);
                        }
                    }
                    for k in 50..70u64 {
                        let del = KvOp::new(k, 0);
                        assert_eq!(session.delete(&del, keys + k + 1), Status::Ok);
                    }
                    // Compact from the active session, then drive a full CPR checkpoint.
                    let until = store.safe_read_only_address();
                    let _ = session.compact(until, true, 1, false).unwrap();
                    session.complete_pending(true);

                    let log_status = Arc::new(Mutex::new(None));
                    let log_status_cb = log_status.clone();
                    let token = store
                        .checkpoint(
                            None,
                            Some(Arc::new(move |status, _| {
                                *log_status_cb.lock().unwrap() = Some(status);
                            })),
                        )
                        .unwrap();
                    assert!(session.complete_pending(true));
                    assert_eq!(*log_status.lock().unwrap(), Some(Status::Ok));
                    token
                };
                assert_eq!(store.pending_ios(), 0);
                token
            };

            // Recover on io_uring and verify every key.
            let mut recovered = FasterKv::<u64, AtomicU64>::open(config).unwrap();
            recovered.recover(token, token).unwrap();
            let mut session = recovered.start_session();
            for k in 0..keys {
                let mut op = KvOp::new(k, 0);
                let st = session.read(&mut op, k + 1);
                let (final_st, val) = if st == Status::Pending {
                    session.complete_pending(true);
                    op.out.get().unwrap()
                } else {
                    (st, op.value)
                };
                if (50..70).contains(&k) {
                    assert_eq!(final_st, Status::NotFound);
                } else if k < 50 {
                    assert_eq!(final_st, Status::Ok);
                    assert_eq!(val, k * 100 + 5);
                } else {
                    assert_eq!(final_st, Status::Ok);
                    assert_eq!(val, k * 100);
                }
            }
            assert_eq!(recovered.pending_ios(), 0);
        }

        #[test]
        fn f2_kv_full_lifecycle_and_memory_hot_on_io_uring() {
            if !io_uring_available() {
                return;
            }
            let log = LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            };

            // 1. Persistent hot + cold on io_uring with read cache and joint checkpoint/recovery.
            let dir = TempDir::new("uring-f2");
            let cfg = F2Config {
                hot_index_buckets: 128,
                cold_index_buckets: 64,
                hot_log: log,
                cold_log: log,
                cold_index_log: log,
                device: rasterkv::DeviceOptions {
                    io_backend: IoBackend::IoUring,
                    max_pending_ios: 16,
                    segment_bits: 14,
                    ..Default::default()
                },
                hot_read_cache: Some(ReadCacheConfig {
                    log,
                    pre_allocate: false,
                }),
                ..F2Config::new(&dir.0)
            };

            let keys = 900u64;
            let token = {
                let mut f2 = F2Kv::<u64, AtomicU64>::open(cfg.clone()).unwrap();
                {
                    let mut session = f2.start_session();
                    for k in 0..keys {
                        let mut op = KvOp::new(k, k * 7 + 1);
                        assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
                        if k % 32 == 0 {
                            session.refresh();
                        }
                    }
                    session.complete_pending(true);
                }
                let hot_until = f2.hot_read_only_compaction_limit();
                assert!(hot_until.page() > 0);
                let _ = f2.compact_hot(hot_until, 1).unwrap();
                {
                    let mut session = f2.start_session();
                    for k in 0..40u64 {
                        let mut rmw = KvOp::new(k, 10);
                        let st = session.rmw(&mut rmw, keys + k + 1);
                        if st == Status::Pending {
                            session.complete_pending(true);
                        }
                    }
                    session.complete_pending(true);
                }
                assert_eq!(f2.pending_ios(), 0);
                f2.checkpoint().unwrap()
            };

            let mut recovered = F2Kv::<u64, AtomicU64>::open(cfg).unwrap();
            recovered.recover(token).unwrap();
            {
                let mut session = recovered.start_session();
                for k in 0..keys {
                    let mut op = KvOp::new(k, 0);
                    let st = session.read(&mut op, k + 1);
                    let (final_st, val) = if st == Status::Pending {
                        session.complete_pending(true);
                        op.out.get().unwrap()
                    } else {
                        (st, op.value)
                    };
                    assert_eq!(final_st, Status::Ok);
                    let expected = if k < 40 { k * 7 + 11 } else { k * 7 + 1 };
                    assert_eq!(val, expected);
                }
            }
            assert_eq!(recovered.pending_ios(), 0);

            // 2. Memory-only hot (`hot_dir = ""`) + io_uring cold.
            // Keep the written working set inside the in-memory hot window so
            // pages 0..`mem_until` are read-only in RAM (not evicted to `NullDevice`)
            // when `compact_hot` migrates them into the `io_uring` cold tier.
            let mem_dir = TempDir::new("uring-f2-mem-hot");
            let mem_hot_log = LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.25,
            };
            let mem_f2 = F2Kv::<u64, AtomicU64>::open(F2Config {
                hot_dir: PathBuf::new(),
                hot_index_buckets: 128,
                cold_index_buckets: 64,
                hot_log: mem_hot_log,
                cold_log: log,
                cold_index_log: log,
                device: rasterkv::DeviceOptions {
                    io_backend: IoBackend::IoUring,
                    max_pending_ios: 8,
                    segment_bits: 14,
                    ..Default::default()
                },
                ..F2Config::new(&mem_dir.0)
            })
            .unwrap();
            let mem_keys = 600u64;
            {
                let mut session = mem_f2.start_session();
                for k in 0..mem_keys {
                    let mut op = KvOp::new(k, k * 5);
                    assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
                    if k % 32 == 0 {
                        session.refresh();
                    }
                }
                session.complete_pending(true);
            }
            let mem_until = mem_f2.hot_read_only_compaction_limit();
            assert!(mem_until.page() > 0);
            let _ = mem_f2.compact_hot(mem_until, 1).unwrap();
            {
                let mut session = mem_f2.start_session();
                for k in 0..mem_keys {
                    let mut op = KvOp::new(k, 0);
                    let st = session.read(&mut op, k + 1000);
                    let (final_st, val) = if st == Status::Pending {
                        session.complete_pending(true);
                        op.out.get().unwrap()
                    } else {
                        (st, op.value)
                    };
                    assert_eq!(final_st, Status::Ok);
                    assert_eq!(val, k * 5);
                }
            }
            assert_eq!(mem_f2.pending_ios(), 0);
        }
    }
}
