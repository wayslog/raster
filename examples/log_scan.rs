//! Hybrid-log scanning across on-disk and in-memory read-only pages:
//! `cargo run --example log_scan`
//!
//! Demonstrates all three log scanners in `rasterkv::scan`:
//! 1. `FasterKv::scan` (`LogScanner`): page-at-a-time sequential scanning.
//! 2. `FasterKv::scan_records` (`LogRecordIterator`): prefetched record streaming
//!    (`LogBuffering::DoublePage`), inspecting tombstones and historical versions.
//! 3. `FasterKv::scan_concurrent` (`ConcurrentLogPageIterator`): multi-threaded
//!    parallel page scanning across worker threads.

use rasterkv::{LogBuffering, prelude::*};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

struct TempDir {
    path: PathBuf,
    cleanup: bool,
}

impl TempDir {
    fn from_args_or_temp(prefix: &str) -> Self {
        if let Some(arg) = std::env::args_os().nth(1) {
            let path = PathBuf::from(arg);
            std::fs::create_dir_all(&path).expect("create user directory");
            return Self {
                path,
                cleanup: false,
            };
        }
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create temp directory");
        Self {
            path,
            cleanup: true,
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-log-scan");

    // 4 KiB pages (`page_bits = 12`) and 4 memory frames (`memory_pages = 4`)
    // ensure older pages flush to disk while newer pages stay resident in RAM.
    let store = FasterKv::<SpanByteKey, SpanByte>::open(StoreConfig {
        index_buckets: 128,
        filepath: Some(dir.path().join("hlog")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    })
    .expect("open file-backed FasterKv");

    {
        let mut session = store.start_session();
        let mut serial = 1u64;

        // Insert 240 variable-length records (~110 B each -> ~26 KiB across ~7 pages).
        for id in 0..240u32 {
            let key = format!("event:{id:04}");
            let val = format!("v1-payload-{id:04}-{}", "d".repeat(64));
            let mut put = BytesUpsert::<SpanByte>::new(key.into_bytes(), val.into_bytes());
            assert_eq!(session.upsert(&mut put, serial), Status::Ok);
            serial += 1;
            if id % 16 == 15 {
                session.refresh();
            }
        }

        // Overwrite 10 keys (appends newer records) and delete 5 keys (appends tombstones).
        for id in 0..10u32 {
            let key = format!("event:{id:04}");
            let val = format!("v2-updated-{id:04}-{}", "u".repeat(64));
            let mut put = BytesUpsert::<SpanByte>::new(key.into_bytes(), val.into_bytes());
            assert_eq!(session.upsert(&mut put, serial), Status::Ok);
            serial += 1;
        }
        for id in 10..15u32 {
            let del = BytesDelete::new(format!("event:{id:04}").into_bytes());
            assert_eq!(session.delete(&del, serial), Status::Ok);
            serial += 1;
        }
        session.complete_pending(true);
    }

    // Seal the mutable tail into the immutable read-only region so scans cover all 255 records.
    store.shift_read_only_to(store.tail_address());
    store.wait_for_flushes().expect("flushes succeed");

    let begin = store.begin_address();
    let head = store.head_address();
    let until = store.safe_read_only_address();
    assert!(
        head > begin,
        "scan range must span both disk and memory pages"
    );

    // 1. Page-by-page sequential scan (`LogScanner`).
    let mut scanner = store.scan(begin, until);
    let (mut disk_pages, mut mem_pages, mut page_scan_records) = (0usize, 0usize, 0usize);
    while let Some(mut page) = scanner.next_page().expect("scan page") {
        if page.base() < head {
            disk_pages += 1;
        } else {
            mem_pages += 1;
        }
        page_scan_records += page.records().count();
        assert_eq!(page.error(), None);
    }
    assert_eq!(page_scan_records, 255);
    println!(
        "LogScanner: {page_scan_records} records across {disk_pages} disk pages + {mem_pages} memory pages"
    );

    // 2. Prefetched record-by-record streaming (`LogRecordIterator` + `DoublePage`).
    let mut record_iter = store.scan_records(begin, until, LogBuffering::DoublePage);
    let (mut live_records, mut tombstones, mut seq_digest) = (0usize, 0usize, 0u64);
    while let Some(rec) = record_iter.next_record().expect("next scanned record") {
        let mut entry_hash = fnv1a(rec.key_bytes());
        if rec.info.tombstone() {
            assert!(rec.value_bytes().is_none());
            tombstones += 1;
            entry_hash ^= 0xDEAD_BEEF;
        } else {
            let val = rec.value_bytes().expect("non-tombstone carries value");
            live_records += 1;
            entry_hash ^= fnv1a(val);
        }
        // Order-independent XOR/wrapping sum so concurrent workers can compare directly.
        seq_digest = seq_digest.wrapping_add(entry_hash);
    }
    assert_eq!(live_records, 250);
    assert_eq!(tombstones, 5);
    println!(
        "LogRecordIterator (DoublePage): {live_records} value records + {tombstones} tombstones"
    );

    // 3. Multi-threaded parallel scan (`ConcurrentLogPageIterator`).
    let concurrent = store.scan_concurrent(begin, until);
    let par_records = AtomicUsize::new(0);
    let par_digest = AtomicU64::new(0);

    std::thread::scope(|scope| {
        for _ in 0..4 {
            let (concurrent, par_records, par_digest) = (&concurrent, &par_records, &par_digest);
            scope.spawn(move || {
                let mut worker = concurrent.worker().expect("reserve scan worker");
                let (mut local_count, mut local_digest) = (0usize, 0u64);
                while let Some(page) = worker.next_page().expect("claim ready page") {
                    for rec in page.records() {
                        local_count += 1;
                        let mut h = fnv1a(rec.key_bytes());
                        if let Some(val) = rec.value_bytes() {
                            h ^= fnv1a(val);
                        } else {
                            h ^= 0xDEAD_BEEF;
                        }
                        local_digest = local_digest.wrapping_add(h);
                    }
                    assert_eq!(page.error(), None);
                }
                par_records.fetch_add(local_count, Ordering::Relaxed);
                par_digest.fetch_add(local_digest, Ordering::Relaxed);
            });
        }
    });

    assert_eq!(par_records.load(Ordering::Relaxed), page_scan_records);
    assert_eq!(par_digest.load(Ordering::Relaxed), seq_digest);
    println!(
        "ConcurrentLogPageIterator (4 workers): verified {} records matching sequential digest {:#x}",
        par_records.load(Ordering::Relaxed),
        seq_digest
    );
}
