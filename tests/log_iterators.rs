//! Integration and stress tests for `LogRecordIterator` and
//! `ConcurrentLogPageIterator` (FASTER `log_scan.h` / `scan_test.cc` parity).
mod common;

use common::varlen::{self as variable, TestDirectory};
use raster::core::address::Address;
use raster::core::device::{Device, FileDevice, ReadCallback, WriteCallback};
use raster::core::hlog::{Allocation, LogConfig};
use raster::core::*;
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct PutFixed {
    key: u64,
    value: u64,
}

// SAFETY: fixed-size integer key with stable bytes.
unsafe impl KeyContext<u64> for PutFixed {
    fn key(&self) -> &u64 {
        &self.key
    }
}

// SAFETY: fully initializes fixed-size AtomicU64 value; atomic in-place writes.
unsafe impl UpsertContext<u64, AtomicU64> for PutFixed {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

fn collect_via_scanner(
    store: &FasterKv<u64, AtomicU64>,
    begin: Address,
    until: Address,
) -> Vec<(Address, u64, u64)> {
    let mut out = Vec::new();
    let mut scanner = store.scan(begin, until);
    while let Some(mut page) = scanner.next_page().unwrap() {
        for rec in page.records() {
            if !rec.info.invalid() && !rec.info.tombstone() {
                out.push((
                    rec.address,
                    *rec.key,
                    rec.value.unwrap().load(Ordering::Relaxed),
                ));
            }
        }
        assert_eq!(page.error(), None);
    }
    out
}

fn collect_via_record_iter(
    store: &FasterKv<u64, AtomicU64>,
    begin: Address,
    until: Address,
    mode: LogBuffering,
) -> Vec<(Address, u64, u64)> {
    let mut out = Vec::new();
    let mut iter = store.scan_records(begin, until, mode);
    while let Some(rec) = iter.next_record().unwrap() {
        if !rec.info.invalid() && !rec.info.tombstone() {
            out.push((
                rec.address,
                *rec.key,
                rec.value.unwrap().load(Ordering::Relaxed),
            ));
        }
    }
    out
}

fn collect_via_concurrent_iter(
    store: &FasterKv<u64, AtomicU64>,
    begin: Address,
    until: Address,
    num_pages: usize,
    threads: usize,
) -> Vec<(Address, u64, u64)> {
    let iter = store.scan_concurrent_with_buffers(begin, until, num_pages);
    let collected = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            let iter = &iter;
            let collected = &collected;
            scope.spawn(move || {
                let mut local = Vec::new();
                let mut worker = iter.worker().unwrap();
                while let Some(page) = worker.next_page().unwrap() {
                    for rec in page.records() {
                        if !rec.info.invalid() && !rec.info.tombstone() {
                            local.push((
                                rec.address,
                                *rec.key,
                                rec.value.unwrap().load(Ordering::Relaxed),
                            ));
                        }
                    }
                    assert_eq!(page.error(), None);
                }
                collected.lock().unwrap().extend(local);
            });
        }
    });
    let mut out = collected.into_inner().unwrap();
    out.sort_by_key(|(addr, _, _)| *addr);
    out
}

/// Mirrors C++ `scan_test.cc::TEST(ScanIter, InMem)`.
#[test]
fn in_memory_record_iterators_match_cpp_scan_test() {
    let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 128,
        log: LogConfig {
            page_bits: 16,
            memory_pages: 8,
            mutable_fraction: 0.5,
        },
        ..Default::default()
    });
    const NUM_RECORDS: u64 = 256;
    let mut session = store.start_session();
    for key in 0..NUM_RECORDS {
        assert_eq!(
            session.upsert(&mut PutFixed { key, value: 23 }, key + 1),
            Status::Ok
        );
    }
    let end = store.hlog.tail();
    store.hlog.shift_read_only_to(end);
    while store.hlog.safe_read_only.load() < end {
        session.refresh();
    }
    let begin = store.hlog.begin.load();

    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        let mut iter = store.scan_records(begin, end, mode);
        assert_eq!(iter.buffering(), mode);
        assert_eq!(iter.until(), end);
        let mut count = 0u64;
        while let Some(rec) = iter.next_record().unwrap() {
            assert_eq!(*rec.key, count);
            assert_eq!(rec.value.unwrap().load(Ordering::Relaxed), 23);
            count += 1;
        }
        assert_eq!(count, NUM_RECORDS);
        assert!(iter.next_record().unwrap().is_none());
    }

    let concurrent = collect_via_concurrent_iter(&store, begin, end, 3, 4);
    assert_eq!(concurrent.len(), NUM_RECORDS as usize);
    for (idx, (_, key, val)) in concurrent.into_iter().enumerate() {
        assert_eq!(key, idx as u64);
        assert_eq!(val, 23);
    }
}

#[test]
fn disk_and_memory_boundary_spans_match_log_scanner() {
    let dir = TestDirectory::new("log-iter-disk-mem");
    let device = Arc::new(FileDevice::open(&dir.0, 20, 4).unwrap());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 1 << 14,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        device,
    );
    const KEYS: u64 = 15_000;
    {
        let mut session = store.start_session();
        for key in 0..KEYS {
            assert_eq!(
                session.upsert(
                    &mut PutFixed {
                        key,
                        value: key * 3 + 1
                    },
                    key + 1
                ),
                Status::Ok
            );
        }
    }
    let head = store.hlog.head.load();
    let until = store.hlog.safe_read_only.load();
    assert!(head > store.hlog.begin.load(), "expected disk pages");
    assert!(until > head, "expected in-memory read-only pages");

    let expected = collect_via_scanner(&store, Address::new(0, 0), Address::MAX);
    assert!(expected.iter().any(|(a, _, _)| *a < head));
    assert!(expected.iter().any(|(a, _, _)| *a >= head));

    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        let got = collect_via_record_iter(&store, Address::new(0, 0), Address::MAX, mode);
        assert_eq!(got, expected, "mismatch in mode {mode:?}");
    }

    for threads in [1, 4, 8] {
        let got = collect_via_concurrent_iter(
            &store,
            Address::new(0, 0),
            Address::MAX,
            ConcurrentLogPageIterator::<u64, AtomicU64>::DEFAULT_NUM_PAGES,
            threads,
        );
        assert_eq!(got, expected, "mismatch with {threads} concurrent workers");
    }
}

#[test]
fn variable_length_records_and_tombstones_across_disk_and_memory() {
    let dir = TestDirectory::new("log-iter-varlen");
    let store = variable::store(&dir, false, false);
    let mut session = store.start_session();
    for id in 0..700 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 1 + id as usize % 997), id),
            Status::Ok
        );
    }
    for id in (0..700).step_by(3) {
        assert_eq!(
            session.delete(&variable::request(id, id as usize % 37), 700 + id),
            Status::Ok
        );
    }
    let end = store.hlog.tail();
    store.hlog.shift_read_only_to(end);
    while store.hlog.safe_read_only.load() < end {
        session.refresh();
    }
    let begin = store.hlog.begin.load();
    assert!(store.hlog.head.load() > begin, "expected varlen disk spill");

    let mut expected = Vec::new();
    let mut scanner = store.scan(begin, end);
    while let Some(mut page) = scanner.next_page().unwrap() {
        for rec in page.records() {
            expected.push((
                rec.address,
                rec.info,
                rec.key.bytes().to_vec(),
                rec.value.map(|v| v.snapshot()),
            ));
        }
        assert_eq!(page.error(), None);
    }
    assert!(
        expected
            .iter()
            .filter(|(_, info, _, _)| info.tombstone())
            .count()
            >= 234
    );

    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        let mut got = Vec::new();
        let mut iter = store.scan_records(begin, end, mode);
        while let Some(rec) = iter.next_record().unwrap() {
            if rec.info.tombstone() {
                assert!(rec.value.is_none());
            }
            got.push((
                rec.address,
                rec.info,
                rec.key.bytes().to_vec(),
                rec.value.map(|v| v.snapshot()),
            ));
        }
        assert_eq!(got, expected, "varlen mismatch in {mode:?}");
    }

    let concurrent = store.scan_concurrent(begin, end);
    let collected = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let concurrent = &concurrent;
            let collected = &collected;
            scope.spawn(move || {
                let mut local = Vec::new();
                let mut worker = concurrent.worker().unwrap();
                while let Some(page) = worker.next_page().unwrap() {
                    for rec in page.records() {
                        if rec.info.tombstone() {
                            assert!(rec.value.is_none());
                        }
                        local.push((
                            rec.address,
                            rec.info,
                            rec.key.bytes().to_vec(),
                            rec.value.map(|v| v.snapshot()),
                        ));
                    }
                    assert_eq!(page.error(), None);
                }
                collected.lock().unwrap().extend(local);
            });
        }
    });
    let mut got = collected.into_inner().unwrap();
    got.sort_by_key(|(addr, _, _, _)| *addr);
    assert_eq!(got, expected);
}

#[test]
fn partial_tail_page_canonical_end_and_empty_ranges() {
    let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        },
        ..Default::default()
    });
    {
        let mut session = store.start_session();
        // ~170 records fit per 4096-byte page (24 bytes each); 360 spans 3 pages
        // with a partial tail on page 2.
        for key in 0..360u64 {
            assert_eq!(
                session.upsert(
                    &mut PutFixed {
                        key,
                        value: key * 7
                    },
                    key + 1
                ),
                Status::Ok
            );
        }
        let end = store.hlog.tail();
        assert_eq!(end.page(), 2);
        assert!(end.offset() > 0, "tail page must be partial");
        store.hlog.shift_read_only_to(end);
        while store.hlog.safe_read_only.load() < end {
            session.refresh();
        }
    }
    let begin = store.hlog.begin.load();
    let end = store.hlog.safe_read_only.load();

    // 1. Canonical page end (page 1, offset 0) -> covers only page 0.
    let canon = Address::new(1, 0);
    let expected_p0 = collect_via_scanner(&store, begin, canon);
    assert!(!expected_p0.is_empty());
    assert!(expected_p0.iter().all(|(a, _, _)| a.page() == 0));
    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        assert_eq!(
            collect_via_record_iter(&store, begin, canon, mode),
            expected_p0
        );
    }
    assert_eq!(
        collect_via_concurrent_iter(&store, begin, canon, 3, 2),
        expected_p0
    );

    // 2. Single partial page inside page 2: [Address(2, 0), end).
    let p2_start = Address::new(2, 0);
    let expected_p2 = collect_via_scanner(&store, p2_start, end);
    assert!(!expected_p2.is_empty());
    assert!(expected_p2.iter().all(|(a, _, _)| a.page() == 2));
    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        assert_eq!(
            collect_via_record_iter(&store, p2_start, end, mode),
            expected_p2
        );
    }
    assert_eq!(
        collect_via_concurrent_iter(&store, p2_start, end, 3, 2),
        expected_p2
    );

    // 3. Empty ranges (including when all 128 store.epoch slots are occupied!).
    let mut sessions = Vec::new();
    while let Some(s) = store.try_start_session() {
        sessions.push(s);
    }
    for (b, u) in [
        (begin, begin),
        (end, end),
        (Address::new(5, 0), end),
        (Address::new(1, 0), Address::new(0, 64)),
    ] {
        for mode in [
            LogBuffering::UnBuffered,
            LogBuffering::SinglePage,
            LogBuffering::DoublePage,
        ] {
            let mut iter = store.scan_records(b, u, mode);
            assert!(
                iter.next_record().unwrap().is_none(),
                "empty range must succeed without needing an epoch slot"
            );
        }
        let concurrent = store.scan_concurrent(b, u);
        let mut worker = concurrent.worker().unwrap();
        assert!(worker.next_page().unwrap().is_none());
    }
    drop(sessions);

    // 4. `Address::INVALID` as `begin` clamps up to `hlog.begin`; as `until` clamps to empty.
    let expected_all = collect_via_scanner(&store, begin, end);
    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        assert_eq!(
            collect_via_record_iter(&store, Address::INVALID, end, mode),
            expected_all
        );
        let mut empty_until = store.scan_records(begin, Address::INVALID, mode);
        assert!(empty_until.next_record().unwrap().is_none());
    }
    assert_eq!(
        collect_via_concurrent_iter(&store, Address::INVALID, end, 3, 2),
        expected_all
    );
    let empty_concurrent = store.scan_concurrent(begin, Address::INVALID);
    assert!(
        empty_concurrent
            .worker()
            .unwrap()
            .next_page()
            .unwrap()
            .is_none()
    );

    // 5. Unaligned `begin > hlog.begin` (e.g., offset 68) never causes alignment UB
    //    and reports corruption cleanly on truncated misaligned slices.
    let unaligned = Address::new(0, 68);
    let short_end = Address::new(0, 88);
    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        let mut iter = store.scan_records(unaligned, short_end, mode);
        assert_eq!(iter.next_record().err(), Some(Status::Corruption));
        // Spanning full range with unaligned start also finishes cleanly without panic.
        let mut full = store.scan_records(unaligned, end, mode);
        while let Ok(Some(_)) = full.next_record() {}
    }
    let concurrent_short = store.scan_concurrent(unaligned, short_end);
    let mut worker = concurrent_short.worker().unwrap();
    let page = worker.next_page().unwrap().unwrap();
    assert_eq!(page.base(), unaligned);
    assert_eq!(page.error(), Some(Status::Corruption));
    assert!(page.next_record().is_none());
    drop(page);
    assert!(worker.next_page().unwrap().is_none());
}

#[test]
fn invalid_out_of_page_ranges_rejected_without_io() {
    #[derive(Default)]
    struct ReadCounter(AtomicU64);

    impl Device for ReadCounter {
        unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
            done(Ok(()));
        }
        fn read_async(&self, _: u64, _: usize, done: ReadCallback) {
            self.0.fetch_add(1, Ordering::Relaxed);
            done(Err(io::Error::other("unexpected read")));
        }
    }

    let device = Arc::new(ReadCounter::default());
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
        device.clone(),
    );
    assert!(matches!(store.hlog.allocate(4096 - 64), Allocation::Ok(_)));
    store.hlog.shift_read_only_to(store.hlog.tail());
    for _ in 0..8 {
        loop {
            match store.hlog.allocate(4096) {
                Allocation::Ok(_) => break,
                Allocation::PageFull(p) | Allocation::Retry(p) => {
                    store.hlog.new_page(p);
                }
            }
        }
    }
    assert!(store.hlog.head.load().page() > 0);

    for (begin, until) in [
        (Address::new(0, 64), Address::new(0, 4097)),
        (Address::new(0, 64), Address::new(0, 4096)),
        (Address::new(0, 4096), Address::new(1, 0)),
        (Address::new(0, 8192), Address::new(1, 0)),
    ] {
        for mode in [
            LogBuffering::UnBuffered,
            LogBuffering::SinglePage,
            LogBuffering::DoublePage,
        ] {
            let mut iter = store.scan_records(begin, until, mode);
            for _ in 0..2 {
                assert_eq!(iter.next_record().err(), Some(Status::InvalidArgument));
            }
        }
        let concurrent = store.scan_concurrent(begin, until);
        let mut worker = concurrent.worker().unwrap();
        for _ in 0..2 {
            assert_eq!(worker.next_page().err(), Some(Status::InvalidArgument));
        }
    }
    assert_eq!(device.0.load(Ordering::Relaxed), 0);
}

#[test]
fn truncated_and_shifted_begin_address_is_clamped() {
    let dir = TestDirectory::new("log-iter-shift-begin");
    // Segment size = 2^14 = 16 KiB (4 pages per segment) so truncation actually removes files.
    let device = Arc::new(FileDevice::open(&dir.0, 14, 2).unwrap());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 1 << 12,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        device,
    );
    let mut session = store.start_session();
    for key in 0..4_000u64 {
        assert_eq!(
            session.upsert(
                &mut PutFixed {
                    key,
                    value: key * 5
                },
                key + 1
            ),
            Status::Ok
        );
    }
    let safe_ro = store.hlog.safe_read_only.load();
    assert!(safe_ro.page() >= 10, "expected >= 10 immutable pages");

    // 1. Shift begin to a page-aligned boundary past the first segment.
    let aligned_shift = Address::new(5, 0);
    assert!(store.shift_begin_address(aligned_shift, None, None));
    assert!(session.complete_pending(true));
    assert_eq!(store.hlog.begin.load(), aligned_shift);

    let expected_aligned = collect_via_scanner(&store, Address::new(0, 0), Address::MAX);
    assert!(!expected_aligned.is_empty());
    assert!(expected_aligned.iter().all(|(a, _, _)| *a >= aligned_shift));
    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        assert_eq!(
            collect_via_record_iter(&store, Address::new(0, 0), Address::MAX, mode),
            expected_aligned
        );
    }
    assert_eq!(
        collect_via_concurrent_iter(&store, Address::new(0, 0), Address::MAX, 3, 4),
        expected_aligned
    );

    // 2. Shift begin to a mid-page record boundary (5 records into page 6).
    let mid_page_addr = expected_aligned
        .iter()
        .find(|(a, _, _)| a.page() == 6 && a.offset() > 0)
        .expect("record inside page 6")
        .0;
    assert!(store.shift_begin_address(mid_page_addr, None, None));
    assert!(session.complete_pending(true));
    assert_eq!(store.hlog.begin.load(), mid_page_addr);

    let expected_mid = collect_via_scanner(&store, Address::new(0, 0), Address::MAX);
    assert_eq!(expected_mid[0].0, mid_page_addr);
    for mode in [
        LogBuffering::UnBuffered,
        LogBuffering::SinglePage,
        LogBuffering::DoublePage,
    ] {
        assert_eq!(
            collect_via_record_iter(&store, Address::new(0, 0), Address::MAX, mode),
            expected_mid
        );
    }
    assert_eq!(
        collect_via_concurrent_iter(&store, Address::new(0, 0), Address::MAX, 3, 4),
        expected_mid
    );
}

/// In-memory async device with a real worker thread pool, configurable per-read
/// latency, optional page failure injection, and concurrency telemetry.
struct AsyncInstrumentedDevice {
    inner: Arc<AsyncDeviceInner>,
    queue: Arc<AsyncQueue>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

struct AsyncDeviceInner {
    pages: Mutex<BTreeMap<u64, Vec<u8>>>,
    page_bits: u32,
    read_delay: Duration,
    fail_page: Option<u64>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    total_reads: AtomicUsize,
}

type AsyncJob = Box<dyn FnOnce() + Send>;

struct AsyncQueue {
    jobs: Mutex<(Vec<AsyncJob>, bool)>,
    ready: Condvar,
}

impl AsyncInstrumentedDevice {
    fn new(page_bits: u32, threads: usize, read_delay: Duration, fail_page: Option<u64>) -> Self {
        let queue = Arc::new(AsyncQueue {
            jobs: Mutex::new((Vec::new(), false)),
            ready: Condvar::new(),
        });
        let workers = (0..threads.max(1))
            .map(|_| {
                let queue = queue.clone();
                std::thread::spawn(move || {
                    loop {
                        let job = {
                            let mut guard = queue.jobs.lock().unwrap();
                            loop {
                                if let Some(job) = guard.0.pop() {
                                    break job;
                                }
                                if guard.1 {
                                    return;
                                }
                                guard = queue.ready.wait(guard).unwrap();
                            }
                        };
                        job();
                    }
                })
            })
            .collect();
        Self {
            inner: Arc::new(AsyncDeviceInner {
                pages: Mutex::new(BTreeMap::new()),
                page_bits,
                read_delay,
                fail_page,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                total_reads: AtomicUsize::new(0),
            }),
            queue,
            workers,
        }
    }

    fn reset_metrics(&self) {
        self.inner.in_flight.store(0, Ordering::SeqCst);
        self.inner.max_in_flight.store(0, Ordering::SeqCst);
        self.inner.total_reads.store(0, Ordering::SeqCst);
    }

    fn max_in_flight(&self) -> usize {
        self.inner.max_in_flight.load(Ordering::SeqCst)
    }

    fn total_reads(&self) -> usize {
        self.inner.total_reads.load(Ordering::SeqCst)
    }
}

impl Device for AsyncInstrumentedDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        // SAFETY: caller guarantees `data..data + len` is valid until `done`.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        let page_size = 1usize << self.inner.page_bits;
        let mut pages = self.inner.pages.lock().unwrap();
        let mut written = 0usize;
        while written < len {
            let at = offset + written as u64;
            let page = at >> self.inner.page_bits;
            let in_page = (at & ((page_size - 1) as u64)) as usize;
            let chunk = (page_size - in_page).min(len - written);
            let entry = pages.entry(page).or_insert_with(|| vec![0u8; page_size]);
            entry[in_page..in_page + chunk].copy_from_slice(&bytes[written..written + chunk]);
            written += chunk;
        }
        drop(pages);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let inner = self.inner.clone();
        let cur = inner.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        inner.max_in_flight.fetch_max(cur, Ordering::AcqRel);
        inner.total_reads.fetch_add(1, Ordering::AcqRel);

        let mut guard = self.queue.jobs.lock().unwrap();
        guard.0.push(Box::new(move || {
            if !inner.read_delay.is_zero() {
                std::thread::sleep(inner.read_delay);
            }
            let page_size = 1usize << inner.page_bits;
            let page = offset >> inner.page_bits;
            let res = if inner.fail_page == Some(page) {
                Err(io::Error::other("injected read failure"))
            } else {
                let pages = inner.pages.lock().unwrap();
                let mut out = vec![0u8; len];
                let mut read = 0usize;
                let mut ok = true;
                while read < len {
                    let at = offset + read as u64;
                    let p = at >> inner.page_bits;
                    let in_page = (at & ((page_size - 1) as u64)) as usize;
                    let chunk = (page_size - in_page).min(len - read);
                    if let Some(buf) = pages.get(&p) {
                        out[read..read + chunk].copy_from_slice(&buf[in_page..in_page + chunk]);
                    } else {
                        ok = false;
                        break;
                    }
                    read += chunk;
                }
                if ok {
                    Ok(out)
                } else {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, "missing page"))
                }
            };
            inner.in_flight.fetch_sub(1, Ordering::AcqRel);
            done(res);
        }));
        self.queue.ready.notify_one();
    }
}

impl Drop for AsyncInstrumentedDevice {
    fn drop(&mut self) {
        self.queue.jobs.lock().unwrap().1 = true;
        self.queue.ready.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn populate_disk_store(
    device: Arc<AsyncInstrumentedDevice>,
    keys: u64,
) -> FasterKv<u64, AtomicU64> {
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 1 << 13,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        device,
    );
    {
        let mut session = store.start_session();
        for key in 0..keys {
            assert_eq!(
                session.upsert(
                    &mut PutFixed {
                        key,
                        value: key * 11
                    },
                    key + 1
                ),
                Status::Ok
            );
        }
    }
    store
}

#[test]
fn disk_io_error_surfaces_after_prior_valid_pages_without_hanging() {
    let device = Arc::new(AsyncInstrumentedDevice::new(12, 4, Duration::ZERO, Some(4)));
    let store = populate_disk_store(device, 2_500);
    let head = store.hlog.head.load();
    assert!(head.page() >= 8, "expected page 4 on disk");

    // Ground truth for pages 0..4 (all before the failing page 4).
    let expected_prefix = collect_via_scanner(&store, Address::new(0, 0), Address::new(4, 0));
    assert!(!expected_prefix.is_empty());

    // LogRecordIterator(DoublePage): even though page 4 is prefetched early,
    // all records from pages 0..4 must be delivered before IoError fires.
    let mut iter = store.scan_records(Address::new(0, 0), head, LogBuffering::DoublePage);
    let mut seen = Vec::new();
    let err = loop {
        match iter.next_record() {
            Ok(Some(rec)) => seen.push((
                rec.address,
                *rec.key,
                rec.value.unwrap().load(Ordering::Relaxed),
            )),
            Ok(None) => panic!("expected IoError on page 4"),
            Err(status) => break status,
        }
    };
    assert_eq!(err, Status::IoError);
    assert_eq!(seen, expected_prefix);
    // Sticky error on repeated calls.
    assert_eq!(iter.next_record().err(), Some(Status::IoError));

    // ConcurrentLogPageIterator: 4 workers consume pages 0..4, then every worker
    // cleanly observes Err(Status::IoError) and exits without hanging.
    let concurrent = store.scan_concurrent(Address::new(0, 0), head);
    let collected = Mutex::new(Vec::new());
    let errors = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let concurrent = &concurrent;
            let collected = &collected;
            let errors = &errors;
            scope.spawn(move || {
                let mut local = Vec::new();
                let mut worker = concurrent.worker().unwrap();
                loop {
                    match worker.next_page() {
                        Ok(Some(page)) => {
                            for rec in page.records() {
                                local.push((
                                    rec.address,
                                    *rec.key,
                                    rec.value.unwrap().load(Ordering::Relaxed),
                                ));
                            }
                        }
                        Ok(None) => panic!("expected IoError on page 4"),
                        Err(Status::IoError) => {
                            errors.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        Err(other) => panic!("unexpected error {other:?}"),
                    }
                }
                collected.lock().unwrap().extend(local);
            });
        }
    });
    assert_eq!(errors.load(Ordering::Relaxed), 4);
    let mut got = collected.into_inner().unwrap();
    got.sort_by_key(|(addr, _, _)| *addr);
    assert_eq!(got, expected_prefix);
}

#[test]
fn concurrent_stress_epoch_buffer_reuse_across_ring_sizes() {
    let device = Arc::new(AsyncInstrumentedDevice::new(12, 4, Duration::ZERO, None));
    let store = populate_disk_store(device, 6_500);
    let until = store.hlog.safe_read_only.load();
    assert!(
        until.page() >= 35,
        "expected >= 35 pages, got {}",
        until.page()
    );

    let expected = collect_via_scanner(&store, Address::new(0, 0), until);
    let max_key = expected.iter().map(|(_, k, _)| *k).max().unwrap() as usize;

    for (ring_size, threads) in [(1, 4), (2, 6), (3, 8), (4, 8)] {
        let hits: Vec<AtomicUsize> = (0..=max_key).map(|_| AtomicUsize::new(0)).collect();
        let total = AtomicUsize::new(0);
        let iter = store.scan_concurrent_with_buffers(Address::new(0, 0), until, ring_size);
        assert_eq!(iter.num_pages(), ring_size);

        std::thread::scope(|scope| {
            for tid in 0..threads {
                let iter = &iter;
                let hits = &hits;
                let total = &total;
                scope.spawn(move || {
                    let mut worker = iter.worker().unwrap();
                    while let Some(page) = worker.next_page().unwrap() {
                        for rec in page.records() {
                            let key = *rec.key as usize;
                            assert_eq!(rec.value.unwrap().load(Ordering::Relaxed), (*rec.key) * 11);
                            hits[key].fetch_add(1, Ordering::Relaxed);
                            total.fetch_add(1, Ordering::Relaxed);
                            // Asymmetric pacing: thread 0 yields periodically while
                            // holding a page guard to exercise epoch-deferred reuse.
                            if tid == 0 && key.is_multiple_of(31) {
                                std::thread::yield_now();
                            }
                        }
                        assert_eq!(page.error(), None);
                    }
                });
            }
        });

        assert_eq!(
            total.load(Ordering::Relaxed),
            expected.len(),
            "count mismatch for ring_size={ring_size}, threads={threads}"
        );
        for (_, key, _) in &expected {
            assert_eq!(
                hits[*key as usize].load(Ordering::Relaxed),
                1,
                "key {key} not visited exactly once (ring_size={ring_size}, threads={threads})"
            );
        }
    }
}

#[test]
fn concurrent_iterator_does_not_deadlock_with_unrefreshed_session_on_same_thread() {
    let device = Arc::new(AsyncInstrumentedDevice::new(12, 2, Duration::ZERO, None));
    let store = populate_disk_store(device, 4_000);
    let until = store.hlog.safe_read_only.load();
    assert!(until.page() >= 20);

    // Keep a Session open on THIS thread without ever calling `refresh()`.
    let _pinned_session = store.start_session();
    let expected = collect_via_scanner(&store, Address::new(0, 0), until);
    let got = collect_via_concurrent_iter(&store, Address::new(0, 0), until, 2, 2);
    assert_eq!(got, expected);
}

#[test]
fn concurrent_eviction_and_writers_while_scanning() {
    let dir = TestDirectory::new("log-iter-concurrent-evict");
    let device = Arc::new(FileDevice::open(&dir.0, 20, 4).unwrap());
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 1 << 14,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 6,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        device,
    );
    // Seed initial immutable pages.
    {
        let mut session = store.start_session();
        for key in 0..2_000u64 {
            assert_eq!(
                session.upsert(
                    &mut PutFixed {
                        key,
                        value: key * 3
                    },
                    key + 1
                ),
                Status::Ok
            );
        }
    }

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut session = store.start_session();
            for key in 2_000..10_000u64 {
                assert_eq!(
                    session.upsert(
                        &mut PutFixed {
                            key,
                            value: key * 3
                        },
                        key + 1
                    ),
                    Status::Ok
                );
                if key % 128 == 0 {
                    session.refresh();
                }
            }
            done.store(true, Ordering::Release);
        });

        // Repeatedly run DoublePage record scans and multi-worker concurrent scans
        // while the writer pushes head forward and flushes pages to disk.
        let mut passes = 0usize;
        while !done.load(Ordering::Acquire) || passes < 2 {
            let until = store.hlog.safe_read_only.load();
            let mut iter = store.scan_records(Address::new(0, 0), until, LogBuffering::DoublePage);
            let mut last = Address::default();
            while let Some(rec) = iter.next_record().unwrap() {
                assert!(rec.address > last);
                last = rec.address;
                assert_eq!(rec.value.unwrap().load(Ordering::Relaxed), (*rec.key) * 3);
            }

            let concurrent = store.scan_concurrent(Address::new(0, 0), until);
            std::thread::scope(|inner| {
                for _ in 0..2 {
                    let concurrent = &concurrent;
                    inner.spawn(move || {
                        let mut worker = concurrent.worker().unwrap();
                        while let Some(page) = worker.next_page().unwrap() {
                            for rec in page.records() {
                                assert_eq!(
                                    rec.value.unwrap().load(Ordering::Relaxed),
                                    (*rec.key) * 3
                                );
                            }
                            assert_eq!(page.error(), None);
                        }
                    });
                }
            });
            passes += 1;
        }
    });
}

#[test]
fn concurrent_iterator_no_spurious_oom_when_head_is_ready() {
    let device = Arc::new(AsyncInstrumentedDevice::new(12, 2, Duration::ZERO, None));
    let store = populate_disk_store(device, 2_000);
    let until = store.hlog.safe_read_only.load();
    assert!(until.page() >= 6);

    // Construction prefetches pages 0..3 into the ring.
    let iter = store.scan_concurrent_with_buffers(Address::new(0, 0), until, 3);
    // Give async worker threads time to finish prefetching pages 0..3.
    let mut worker = iter.worker().unwrap();
    let page0 = worker.next_page().unwrap().unwrap();
    assert_eq!(page0.page_id(), 0);
    drop(page0);

    // Exhaust ALL 128 store.epoch slots so `reserve_helper()` returns None!
    let mut sessions = Vec::new();
    while let Some(s) = store.try_start_session() {
        sessions.push(s);
    }

    // Already-prefetched page 1 MUST still succeed without spurious OutOfMemory.
    let page1 = worker.next_page().unwrap().unwrap();
    assert_eq!(page1.page_id(), 1);
    drop(page1);

    // Eventually we reach an unprefetched page that requires a helper slot ->
    // returns Err(Status::OutOfMemory) cleanly without leaving scan_epoch pinned.
    let mut saw_oom = false;
    loop {
        match worker.next_page() {
            Ok(Some(_page)) => {}
            Ok(None) => break,
            Err(Status::OutOfMemory) => {
                saw_oom = true;
                break;
            }
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }
    assert!(saw_oom, "expected OutOfMemory once prefetched ring drained");

    // Release one session slot -> worker resumes cleanly and finishes the scan.
    sessions.pop();
    while let Some(page) = worker.next_page().unwrap() {
        for _ in page.records() {}
    }
    drop(sessions);
}

#[test]
fn double_page_and_concurrent_overlap_disk_io_and_improve_throughput() {
    // 15ms per-page async read latency on a 4-thread I/O pool across 12 disk pages.
    let delay = Duration::from_millis(15);
    let device = Arc::new(AsyncInstrumentedDevice::new(12, 4, delay, None));
    let store = populate_disk_store(device.clone(), 3_000);
    let head = store.hlog.head.load();
    assert!(
        head.page() >= 12,
        "expected >= 12 disk pages, got {}",
        head.page()
    );
    let scan_end = Address::new(12, 0);

    // 1. UnBuffered: strictly sequential (max_in_flight == 1).
    device.reset_metrics();
    let t0 = Instant::now();
    let unbuf = collect_via_record_iter(
        &store,
        Address::new(0, 0),
        scan_end,
        LogBuffering::UnBuffered,
    );
    let unbuf_elapsed = t0.elapsed();
    assert_eq!(device.total_reads(), 12);
    assert_eq!(device.max_in_flight(), 1);

    // 2. SinglePage: 1 page prefetched ahead (max_in_flight >= 2).
    device.reset_metrics();
    let single = collect_via_record_iter(
        &store,
        Address::new(0, 0),
        scan_end,
        LogBuffering::SinglePage,
    );
    assert_eq!(single, unbuf);
    assert_eq!(device.total_reads(), 12);
    assert!(
        device.max_in_flight() >= 2,
        "SinglePage expected >= 2 overlapping reads, got {}",
        device.max_in_flight()
    );

    // 3. DoublePage: 2 pages prefetched ahead (max_in_flight >= 3) & faster than UnBuffered.
    device.reset_metrics();
    let t1 = Instant::now();
    let double = collect_via_record_iter(
        &store,
        Address::new(0, 0),
        scan_end,
        LogBuffering::DoublePage,
    );
    let double_elapsed = t1.elapsed();
    assert_eq!(double, unbuf);
    assert_eq!(device.total_reads(), 12);
    assert!(
        device.max_in_flight() >= 3,
        "DoublePage expected >= 3 overlapping reads, got {}",
        device.max_in_flight()
    );
    assert!(
        double_elapsed < unbuf_elapsed,
        "DoublePage ({double_elapsed:?}) should overlap I/O faster than UnBuffered ({unbuf_elapsed:?})"
    );

    // 4. ConcurrentLogPageIterator (4 buffers, 4 workers): overlapping reads & faster than UnBuffered.
    device.reset_metrics();
    let t2 = Instant::now();
    let concurrent = collect_via_concurrent_iter(&store, Address::new(0, 0), scan_end, 4, 4);
    let concurrent_elapsed = t2.elapsed();
    assert_eq!(concurrent, unbuf);
    assert_eq!(device.total_reads(), 12);
    assert!(
        device.max_in_flight() >= 3,
        "ConcurrentLogPageIterator expected >= 3 overlapping reads, got {}",
        device.max_in_flight()
    );
    assert!(
        concurrent_elapsed < unbuf_elapsed,
        "ConcurrentLogPageIterator ({concurrent_elapsed:?}) should overlap I/O faster than UnBuffered ({unbuf_elapsed:?})"
    );
}
