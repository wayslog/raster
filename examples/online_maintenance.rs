//! Online maintenance: index growth, session pooling (`pause`/`resume`),
//! manual lookup compaction, and background `AutoCompaction`:
//! `cargo run --example online_maintenance`
//!
//! Demonstrates:
//! - Inspecting hash-bucket layout (`index_stats`) and doubling the table online (`grow_index`).
//! - Parking idle pooled sessions (`Session::pause` -> `PausedSession::resume`) so they release
//!   their epoch slots without losing their `(guid, serial)` identity.
//! - Reclaiming superseded and deleted records via lookup-based `Session::compact`.
//! - Running background `AutoCompaction` on an `Arc<FasterKv<...>>`.

use rasterkv::{AutoCompactionConfig, Phase, prelude::*};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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

fn read_value(
    session: &mut Session<'_, SpanByteKey, AtomicSpanByte>,
    key: &[u8],
    serial: u64,
) -> Option<Vec<u8>> {
    let mut read = BytesRead::<AtomicSpanByte>::new(key);
    match session.read(&mut read, serial) {
        Status::Ok => read.bytes().map(<[u8]>::to_vec),
        Status::NotFound => None,
        Status::Pending => {
            assert!(session.complete_pending(true));
            let (status, bytes) = read.take_result().expect("pending read result");
            match status {
                Status::Ok => bytes,
                Status::NotFound => None,
                other => panic!("unexpected pending status: {other:?}"),
            }
        }
        other => panic!("unexpected status: {other:?}"),
    }
}

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-online-maintenance");

    let store = Arc::new(
        FasterKv::<SpanByteKey, AtomicSpanByte>::open(StoreConfig {
            // Start with 64 buckets so 300 keys create overflow chains.
            index_buckets: 64,
            filepath: Some(dir.path().join("hlog")),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        })
        .expect("open FasterKv"),
    );

    let mut worker = store.start_session();
    let mut serial = 1u64;

    // 1. Populate 300 keys and inspect primary vs. overflow bucket counts.
    for id in 0..300u32 {
        let key = format!("k:{id:04}");
        let val = format!("v1-{id:04}-{}", "a".repeat(48));
        let mut put = BytesUpsert::<AtomicSpanByte>::new(key.into_bytes(), val.into_bytes());
        assert_eq!(worker.upsert(&mut put, serial), Status::Ok);
        serial += 1;
        if id % 16 == 15 {
            worker.refresh();
        }
    }
    let before_grow = store.index_stats().expect("index stats before grow");
    println!(
        "before grow_index: primary={} overflow={}",
        before_grow.primary_buckets, before_grow.overflow_buckets
    );

    // 2. Park an idle pooled session so it does not pin epoch reclamation or index growth.
    let mut pooled = store.start_session();
    let pooled_guid = pooled.guid();
    let mut put_pool = BytesUpsert::<AtomicSpanByte>::new(b"pooled:meta", b"conn-1");
    assert_eq!(pooled.upsert(&mut put_pool, 42), Status::Ok);
    assert_eq!(store.num_active_sessions(), 2);

    let paused = pooled
        .pause()
        .map_err(|(_, status)| status)
        .expect("park idle session");
    assert_eq!(store.num_active_sessions(), 1);
    println!(
        "parked pooled session guid={} at serial={} (active_sessions={})",
        paused.guid(),
        paused.serial(),
        store.num_active_sessions()
    );

    // 3. Double the hash index online from 64 -> 128 buckets while `worker` stays active.
    let new_buckets = Arc::new(AtomicU64::new(0));
    let buckets_out = Arc::clone(&new_buckets);
    assert!(store.grow_index(Some(Box::new(move |n| {
        buckets_out.store(n, Ordering::Release);
    }))));
    while new_buckets.load(Ordering::Acquire) == 0 || store.system_state().phase != Phase::Rest {
        worker.complete_pending(false);
        std::thread::yield_now();
    }
    let after_grow = store.index_stats().expect("index stats after grow");
    assert_eq!(after_grow.primary_buckets, 128);
    println!(
        "after grow_index:  primary={} overflow={}",
        after_grow.primary_buckets, after_grow.overflow_buckets
    );

    // 4. Resume the parked session with its original GUID and serial preserved.
    let mut resumed = paused.resume().expect("resume pooled session");
    assert_eq!(resumed.guid(), pooled_guid);
    assert_eq!(resumed.serial(), 42);
    let mut put_pool2 = BytesUpsert::<AtomicSpanByte>::new(b"pooled:meta", b"conn-1-resumed");
    assert_eq!(resumed.upsert(&mut put_pool2, 43), Status::Ok);
    drop(resumed);

    // 5. Overwrite and delete keys to generate dead log history, then run lookup compaction.
    for id in 0..150u32 {
        let key = format!("k:{id:04}");
        let val = format!("v2-{id:04}-{}", "b".repeat(56));
        let mut put = BytesUpsert::<AtomicSpanByte>::new(key.into_bytes(), val.into_bytes());
        assert_eq!(worker.upsert(&mut put, serial), Status::Ok);
        serial += 1;
    }
    for id in 150..250u32 {
        let del = BytesDelete::new(format!("k:{id:04}").into_bytes());
        assert_eq!(worker.delete(&del, serial), Status::Ok);
        serial += 1;
    }
    worker.complete_pending(true);
    store.wait_for_flushes().expect("flushes finish");

    let begin_before = store.begin_address();
    let size_before = store.log_size();
    let until = store.safe_read_only_address();
    let compact_res = worker
        .compact(until, true, 2, false)
        .expect("lookup compaction succeeds");
    assert_eq!(compact_res.until, until);
    assert!(store.begin_address() > begin_before);
    println!(
        "manual compact: begin {:?} -> {:?}, log_size {} B -> {} B",
        begin_before,
        store.begin_address(),
        size_before,
        store.log_size()
    );

    // 6. Start background AutoCompaction while generating one more wave of updates.
    let auto_guard = store.spawn_auto_compaction(AutoCompactionConfig {
        log_size_budget: 16 * 1024,
        check_interval: Duration::from_millis(20),
        trigger_fraction: 0.5,
        compact_fraction: 0.5,
        max_compacted_bytes: 64 * 1024,
        threads: 2,
    });
    for id in 0..100u32 {
        let key = format!("k:{id:04}");
        let val = format!("v3-{id:04}-{}", "c".repeat(56));
        let mut put = BytesUpsert::<AtomicSpanByte>::new(key.into_bytes(), val.into_bytes());
        assert_eq!(worker.upsert(&mut put, serial), Status::Ok);
        serial += 1;
        if id % 16 == 15 {
            worker.complete_pending(false);
        }
    }
    worker.complete_pending_compactions();
    drop(auto_guard);

    // Verify surviving, updated, and deleted keys after growth + compactions.
    assert_eq!(
        read_value(&mut worker, b"pooled:meta", serial).as_deref(),
        Some(b"conn-1-resumed".as_slice())
    );
    assert_eq!(
        read_value(&mut worker, b"k:0010", serial + 1).as_deref(),
        Some(format!("v3-0010-{}", "c".repeat(56)).as_bytes())
    );
    assert_eq!(read_value(&mut worker, b"k:0200", serial + 2), None);
    println!("verified live, updated, and tombstoned keys after online maintenance");
}
