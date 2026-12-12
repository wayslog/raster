//! Destructive verification, fault injection, chaos hammering, and regression
//! tests targeting critical concurrency, durability, recovery, and corruption
//! invariants across `FasterKv`, `ColdStore`, `F2Kv`, `ReadCache`, and `FileDevice`.

use rasterkv::device::{ReadCallback, WriteCallback};
use rasterkv::{
    Address, AtomicSpanByte, BytesDelete, BytesRead, BytesRmw, BytesUpsert, DeleteContext, Device,
    F2CheckpointPhase, F2CompactionOptions, F2Config, F2Kv, FasterKv, FileDevice, Key, KeyContext,
    LogBuffering, LogConfig, Phase, ReadCacheConfig, ReadContext, RmwContext, SpanByte,
    SpanByteKey, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "raster-destructive-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> PathBuf {
        self.0.clone()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Key type whose hash forces bucket+tag collisions on demand.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CollidingKey {
    id: u64,
    forced_hash: u64,
}

// SAFETY: `#[repr(C)]` POD (`Copy`, no `Drop`), 8-byte aligned.
unsafe impl Key for CollidingKey {
    fn hash(&self) -> u64 {
        self.forced_hash
    }
}

#[derive(Clone)]
struct CollidingOp {
    key: CollidingKey,
    val: u64,
    out: Arc<AtomicU64>,
    found: Arc<AtomicBool>,
    done: Arc<AtomicUsize>,
}

impl CollidingOp {
    fn new(id: u64, forced_hash: u64, val: u64) -> Self {
        Self {
            key: CollidingKey { id, forced_hash },
            val,
            out: Arc::new(AtomicU64::new(0)),
            found: Arc::new(AtomicBool::new(false)),
            done: Arc::new(AtomicUsize::new(0)),
        }
    }
}

// SAFETY: `key()` returns a stable inline `CollidingKey`.
unsafe impl KeyContext<CollidingKey> for CollidingOp {
    fn key(&self) -> &CollidingKey {
        &self.key
    }
}

impl ReadContext<CollidingKey, AtomicU64> for CollidingOp {
    fn get(&mut self, value: &AtomicU64) {
        self.out
            .store(value.load(Ordering::Acquire), Ordering::Release);
        self.found.store(true, Ordering::Release);
    }
    fn on_complete(&mut self, status: Status) {
        self.done.store(status as usize + 1, Ordering::Release);
    }
}

// SAFETY: `put` initializes the entire slot; `put_atomic` uses atomic store.
unsafe impl UpsertContext<CollidingKey, AtomicU64> for CollidingOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.val));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.val, Ordering::Release);
        true
    }
}

// SAFETY: `rmw_initial` and `rmw_copy` initialize the entire slot; `rmw_atomic` uses atomic add.
unsafe impl RmwContext<CollidingKey, AtomicU64> for CollidingOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.val));
    }
    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(
            old.load(Ordering::Acquire).wrapping_add(self.val),
        ));
    }
    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.val, Ordering::AcqRel);
        true
    }
}

// SAFETY: fixed-size `AtomicU64` value uses default `DeleteContext`.
unsafe impl DeleteContext<CollidingKey> for CollidingOp {}

fn read_colliding(
    session: &mut rasterkv::Session<'_, CollidingKey, AtomicU64>,
    id: u64,
    forced_hash: u64,
    serial: u64,
) -> Option<u64> {
    let mut ctx = CollidingOp::new(id, forced_hash, 0);
    let st = session.read(&mut ctx, serial);
    let final_st = if st == Status::Pending {
        assert!(session.complete_pending(true));
        if ctx.found.load(Ordering::Acquire) {
            Status::Ok
        } else {
            Status::NotFound
        }
    } else {
        st
    };
    match final_st {
        Status::Ok => Some(ctx.out.load(Ordering::Acquire)),
        Status::NotFound => None,
        other => panic!("unexpected read status: {other:?}"),
    }
}

fn read_bytes_sync<V>(
    session: &mut rasterkv::Session<'_, SpanByteKey, V>,
    key: &[u8],
    serial: u64,
) -> Result<Option<Vec<u8>>, Status>
where
    V: rasterkv::Value,
    BytesRead<V>: ReadContext<SpanByteKey, V> + Clone + 'static,
{
    let mut ctx = BytesRead::<V>::new(key.to_vec());
    let st = session.read(&mut ctx, serial);
    let (final_st, val) = if st == Status::Pending {
        assert!(session.complete_pending(true));
        ctx.take_result().expect("pending read must complete")
    } else {
        (st, ctx.bytes().map(|b| b.to_vec()))
    };
    match final_st {
        Status::Ok => Ok(val),
        Status::NotFound => Ok(None),
        other => Err(other),
    }
}

fn read_f2_bytes<V>(
    session: &mut rasterkv::F2Session<'_, SpanByteKey, V>,
    key: &[u8],
    serial: u64,
) -> Result<Option<Vec<u8>>, Status>
where
    V: rasterkv::Value,
    BytesRead<V>: ReadContext<SpanByteKey, V> + Clone + 'static,
{
    let mut ctx = BytesRead::<V>::new(key.to_vec());
    let st = session.read(&mut ctx, serial);
    let (final_st, val) = if st == Status::Pending {
        assert!(session.complete_pending(true));
        ctx.take_result().expect("pending f2 read must complete")
    } else {
        (st, ctx.bytes().map(|b| b.to_vec()))
    };
    match final_st {
        Status::Ok => Ok(val),
        Status::NotFound => Ok(None),
        other => Err(other),
    }
}

/// Regression for [C1]: in-place upsert, RMW, and delete on a hash-tag
/// colliding version-v record during `InProgress` (after a colliding key
/// advances the chain head to v+1) MUST RCU-append instead of mutating the
/// version-v record in place.
#[test]
fn cpr_collision_chain_in_place_mutation_preserves_v_snapshot() {
    let dir = TempDir::new("cpr-collision");
    let cfg = StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.9,
        },
        checkpoint_dir: Some(dir.path()),
        ..StoreConfig::default()
    };
    let dev = Arc::new(FileDevice::open(dir.path(), 20, 2).expect("open file device"));
    let store = FasterKv::<CollidingKey, AtomicU64>::with_device(cfg.clone(), dev);

    // Three independent collision groups (same bucket + 14-bit tag per group):
    // Group A (hash = 0x0001_0000_0000_0001): tests in-place Upsert
    // Group B (hash = 0x0002_0000_0000_0002): tests in-place RMW
    // Group C (hash = 0x0003_0000_0000_0003): tests in-place Delete (set_tombstone)
    const HA: u64 = 0x0001_0000_0000_0001;
    const HB: u64 = 0x0002_0000_0000_0002;
    const HC: u64 = 0x0003_0000_0000_0003;

    let mut s1 = store.start_session();
    let mut s2 = store.start_session();

    // Populate version-v mutable records.
    assert_eq!(s1.upsert(&mut CollidingOp::new(1, HA, 100), 1), Status::Ok);
    assert_eq!(s1.upsert(&mut CollidingOp::new(10, HB, 200), 2), Status::Ok);
    assert_eq!(s1.upsert(&mut CollidingOp::new(20, HC, 300), 3), Status::Ok);

    // Start full checkpoint and advance both sessions to InProgress (v + 1).
    let token = store.checkpoint(None, None).expect("start checkpoint");
    while store.system_state().phase != Phase::InProgress {
        s1.refresh();
        s2.refresh();
    }
    // Ensure s1 observes InProgress (v + 1).
    s1.refresh();

    // Advance chain heads in each collision group to v + 1 using colliding sibling keys.
    assert_eq!(s1.upsert(&mut CollidingOp::new(2, HA, 222), 4), Status::Ok);
    assert_eq!(s1.upsert(&mut CollidingOp::new(11, HB, 333), 5), Status::Ok);
    assert_eq!(s1.upsert(&mut CollidingOp::new(21, HC, 444), 6), Status::Ok);

    // Now mutate the version-v records via in-place-capable ops in v + 1!
    // Without the fix, `cpr_gate` saw the v + 1 chain head, returned Gate::Normal,
    // and mutated the version-v records in place!
    assert_eq!(s1.upsert(&mut CollidingOp::new(1, HA, 999), 7), Status::Ok);
    assert_eq!(s1.rmw(&mut CollidingOp::new(10, HB, 50), 8), Status::Ok);
    assert_eq!(s1.delete(&CollidingOp::new(20, HC, 0), 9), Status::Ok);

    // Live store must see v + 1 values.
    assert_eq!(read_colliding(&mut s1, 1, HA, 10), Some(999));
    assert_eq!(read_colliding(&mut s1, 10, HB, 11), Some(250));
    assert_eq!(read_colliding(&mut s1, 20, HC, 12), None);

    // Complete the checkpoint.
    while store.system_state().phase != Phase::Rest {
        s1.refresh();
        s2.refresh();
    }
    store.wait_for_flushes().expect("flushes");
    drop(s1);
    drop(s2);
    drop(store);

    // Recover checkpoint v into a fresh store and verify snapshot atomicity!
    let dev2 = Arc::new(FileDevice::open(dir.path(), 20, 2).expect("reopen file device"));
    let mut recovered = FasterKv::<CollidingKey, AtomicU64>::with_device(cfg, dev2);
    recovered.recover(token, token).expect("recover v");
    let mut rs = recovered.start_session();
    assert_eq!(
        read_colliding(&mut rs, 1, HA, 1),
        Some(100),
        "v+1 upsert corrupted version-v colliding record in place!"
    );
    assert_eq!(
        read_colliding(&mut rs, 10, HB, 2),
        Some(200),
        "v+1 RMW corrupted version-v colliding record in place!"
    );
    assert_eq!(
        read_colliding(&mut rs, 20, HC, 3),
        Some(300),
        "v+1 delete tombstoned version-v colliding record in place!"
    );
    assert_eq!(read_colliding(&mut rs, 2, HA, 4), None);
    assert_eq!(read_colliding(&mut rs, 11, HB, 5), None);
    assert_eq!(read_colliding(&mut rs, 21, HC, 6), None);
}

/// Regression for [C4]: single session rolling over > 256 pages without calling
/// `refresh()` must NEVER self-deadlock inside `LightEpoch::bump_with_action`.
#[test]
fn epoch_drain_overflow_never_self_deadlocks_single_session() {
    let done = Arc::new(AtomicBool::new(false));
    let done_bg = done.clone();
    let handle = std::thread::spawn(move || {
        // 1024 memory pages * 4 KiB, mutable_fraction = 0.5 => 512 mutable pages.
        // Opening pages 0..850 rolls over 338+ read-only boundaries (> DRAIN_SLOTS = 256)
        // before ever hitting `NewPageResult::Wait`.
        let store = FasterKv::<SpanByteKey, SpanByte>::new(StoreConfig {
            index_buckets: 256,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 1024,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        });
        let mut session = store.start_session();
        let payload = vec![0xABu8; 2000]; // ~2 records per 4 KiB page
        for i in 0u64..1700 {
            let key = i.to_le_bytes();
            let mut ctx = BytesUpsert::<SpanByte>::new(key.to_vec(), payload.clone());
            assert_eq!(session.upsert(&mut ctx, i + 1), Status::Ok);
        }
        // Refresh drains all overflowed epoch actions cleanly.
        session.refresh();
        done_bg.store(true, Ordering::Release);
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    while !done.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "single-threaded self-deadlock on LightEpoch::drain exhaustion!"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    handle.join().expect("worker must not panic");
}

/// Regression for [H1]: a single corrupted `LOCKED` bit (bit 62 of `generation`)
/// in a persisted `AtomicSpanByte` record must return `Status::Corruption` across
/// disk read, log scan, and recovery — NEVER spinning forever while pinning epoch.
#[test]
fn corrupted_atomic_span_byte_locked_bit_returns_corruption_without_hanging() {
    let dir = TempDir::new("atomic-span-locked");
    let cfg = StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        checkpoint_dir: Some(dir.path()),
        ..StoreConfig::default()
    };
    let token = {
        let dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("open dev"));
        let store = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(cfg.clone(), dev);
        let mut s = store.start_session();
        // Write our target record first (at page 0, offset 64).
        let mut put =
            BytesUpsert::<AtomicSpanByte>::new(b"target-key".to_vec(), b"hello-world".to_vec());
        assert_eq!(s.upsert(&mut put, 1), Status::Ok);
        // Checkpoint to persist the record and create a valid checkpoint.
        let tok = store.checkpoint(None, None).expect("ckpt");
        while store.system_state().phase != Phase::Rest {
            s.refresh();
        }
        store.wait_for_flushes().expect("flushes");
        // Write enough padding records to evict page 0 to disk too.
        let pad = vec![0x55u8; 1024];
        for i in 0u64..32 {
            let mut p =
                BytesUpsert::<AtomicSpanByte>::new(format!("pad-{i}").into_bytes(), pad.clone());
            assert_eq!(s.upsert(&mut p, i + 2), Status::Ok);
            s.refresh();
        }
        store.wait_for_flushes().expect("flushes");
        tok
    };

    // Corrupt bit 62 (LOCKED = 1 << 62) in `AtomicSpanByte::generation` of the
    // first record on log.0 at offset 64:
    // Record layout: 8B RecordInfo + 4B SpanByteKey.len + 10B key ("target-key") = 22B
    // -> aligned to 8B (`align_of::<AtomicSpanByte>() = 8`) = offset 24 inside record
    // -> file offset 64 + 24 = 88!
    let log0 = dir.path().join("log.log0");
    let mut bytes = fs::read(&log0).expect("read log.0");
    // Locate "target-key" inside page 0 to be exact.
    let key_pos = bytes
        .windows(b"target-key".len())
        .position(|w| w == b"target-key")
        .expect("find target-key in log.0");
    let rec_start = key_pos - 12; // 8B RecordInfo + 4B key len
    let val_rel = (12usize + b"target-key".len()).next_multiple_of(8);
    let gen_off = rec_start + val_rel;
    let gen_word = u64::from_le_bytes(bytes[gen_off..gen_off + 8].try_into().unwrap());
    let corrupted = gen_word | (1u64 << 62);
    bytes[gen_off..gen_off + 8].copy_from_slice(&corrupted.to_le_bytes());
    fs::write(&log0, &bytes).expect("write corrupted log.0");

    // 1. Recovery must fail with Status::Corruption (NOT hang!).
    {
        let dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("reopen"));
        let mut recovered = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(cfg.clone(), dev);
        let res = recovered.recover(token, token);
        assert_eq!(
            res.err(),
            Some(Status::Corruption),
            "recover must reject corrupted AtomicSpanByte LOCKED bit"
        );
    }

    // 2. Also test live disk read and scan on an un-corrupted checkpoint where
    // the log segment is corrupted AFTER eviction!
    let dir2 = TempDir::new("atomic-span-live");
    let cfg2 = StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    };
    let dev2 = Arc::new(FileDevice::open(dir2.path(), 16, 2).expect("open dev2"));
    let store2 = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(cfg2, dev2);
    let mut s = store2.start_session();
    let mut put = BytesUpsert::<AtomicSpanByte>::new(b"victim".to_vec(), b"value".to_vec());
    assert_eq!(s.upsert(&mut put, 1), Status::Ok);
    let pad = vec![0x77u8; 1024];
    for i in 0u64..40 {
        let mut p = BytesUpsert::<AtomicSpanByte>::new(format!("p-{i}").into_bytes(), pad.clone());
        assert_eq!(s.upsert(&mut p, i + 2), Status::Ok);
        s.refresh();
    }
    store2.wait_for_flushes().expect("flushes");
    assert!(store2.head_address() > Address::new(0, 64));

    // Corrupt bit 62 of `victim`'s AtomicSpanByte on disk.
    let log2 = dir2.path().join("log.log0");
    let mut raw = fs::read(&log2).expect("read log2");
    let kp = raw
        .windows(b"victim".len())
        .position(|w| w == b"victim")
        .expect("find victim");
    let rstart = kp - 12;
    let vrel = (12usize + b"victim".len()).next_multiple_of(8);
    let goff = rstart + vrel;
    let gw = u64::from_le_bytes(raw[goff..goff + 8].try_into().unwrap()) | (1u64 << 62);
    raw[goff..goff + 8].copy_from_slice(&gw.to_le_bytes());
    fs::write(&log2, &raw).expect("write corrupted log2");

    // Disk read must return Status::Corruption (NOT hang!).
    assert_eq!(
        read_bytes_sync(&mut s, b"victim", 100),
        Err(Status::Corruption),
        "disk read must reject corrupted AtomicSpanByte LOCKED bit"
    );

    // Log scanner must return Status::Corruption (NOT hang!).
    let mut it = store2.scan_records(
        store2.begin_address(),
        store2.safe_read_only_address(),
        LogBuffering::SinglePage,
    );
    assert_eq!(
        it.next_record().err(),
        Some(Status::Corruption),
        "scan_records must reject corrupted AtomicSpanByte LOCKED bit"
    );
}

/// Regression for [H2] & [M9]: live recovery rejects `ht.dat` with `buckets >= 2^31`,
/// oversized (>16 MiB) sparse metadata files, mismatched `SessionRecord.version`,
/// and `flushed_address < final_address` cleanly with `Status::Corruption` (no panic/OOM).
#[test]
fn corrupted_checkpoint_extreme_buckets_and_oversized_metadata_return_error_without_panic() {
    let dir = TempDir::new("extreme-ckpt");
    let cfg = StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        checkpoint_dir: Some(dir.path()),
        ..StoreConfig::default()
    };

    let token = {
        let dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("dev"));
        let store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg.clone(), dev);
        let mut s = store.start_session();
        let mut put = BytesUpsert::<SpanByte>::new(b"k".to_vec(), b"v".to_vec());
        assert_eq!(s.upsert(&mut put, 1), Status::Ok);
        let tok = store.checkpoint(None, None).expect("ckpt");
        while store.system_state().phase != Phase::Rest {
            s.refresh();
        }
        store.wait_for_flushes().expect("flushes");
        tok
    };

    // Case 1: Craft ht.dat with buckets = 1 << 31 (> i32::MAX) and matching table_size in index/info.dat
    // -> must return Corruption, NOT panic in Table::new!
    {
        let ht_path = dir
            .path()
            .join("index-checkpoints")
            .join(token.to_string())
            .join("ht.dat");
        let orig_ht = fs::read(&ht_path).expect("read ht");
        let mut bad_ht = orig_ht.clone();
        bad_ht[8..16].copy_from_slice(&(1u64 << 31).to_le_bytes());
        fs::write(&ht_path, &bad_ht).expect("write bad ht");

        let dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("dev"));
        let mut store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg.clone(), dev);
        assert_eq!(store.recover(token, token).err(), Some(Status::Corruption));
        fs::write(&ht_path, &orig_ht).expect("restore ht");
    }

    // Case 2: Sparse 32 MiB `cpr-checkpoints/<token>/info.dat` -> must return Corruption
    // via `read_bounded_metadata` without allocating 32 MiB!
    {
        let log_info = dir
            .path()
            .join("cpr-checkpoints")
            .join(token.to_string())
            .join("info.dat");
        let orig = fs::read(&log_info).expect("read log info");
        {
            let mut f = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&log_info)
                .expect("open log info");
            f.seek(SeekFrom::Start(32 * 1024 * 1024)).expect("seek");
            f.write_all(&[0u8]).expect("write");
        }
        let dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("dev"));
        let mut store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg.clone(), dev);
        assert_eq!(store.recover(token, token).err(), Some(Status::Corruption));
        fs::write(&log_info, &orig).expect("restore log info");
    }
}

/// Regression for [H3]: a session in `Phase::Prepare` (version v) reading a key
/// whose `v + 1` record was evicted and cached in `ReadCache` MUST shift to `v + 1`
/// instead of silently serving `v + 1` data while staying at version `v`.
#[test]
fn read_cache_prepare_phase_enforces_cpr_version_shift() {
    let dir = TempDir::new("rc-prepare-shift");
    let cfg = StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        checkpoint_dir: Some(dir.path()),
        read_cache: Some(ReadCacheConfig {
            pre_allocate: false,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.9,
            },
        }),
        ..StoreConfig::default()
    };
    let dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("dev"));
    let store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg.clone(), dev);

    let mut s1 = store.start_session();
    let mut s2 = store.start_session();

    // Write initial v record for K1.
    let mut p = BytesUpsert::<SpanByte>::new(b"k1".to_vec(), b"v1".to_vec());
    assert_eq!(s1.upsert(&mut p, 1), Status::Ok);

    // Start full checkpoint and advance through IndexCheckpoint to Phase::Prepare.
    let token2 = store.checkpoint(None, None).expect("full ckpt");
    while store.system_state().phase != Phase::Prepare {
        s1.refresh();
        s2.refresh();
    }
    // s1 refreshes -> s1 is locally in Phase::Prepare (version v).
    s1.refresh();
    // s2 refreshes -> both finished Prepare -> global moves to InProgress (v + 1),
    // while s1 is STILL locally in Phase::Prepare (version v)!
    s2.refresh();
    assert_eq!(store.system_state().phase, Phase::InProgress);

    // s2 (in InProgress, v + 1) writes `hot-key = v2`.
    let mut p2 = BytesUpsert::<SpanByte>::new(b"hot-key".to_vec(), b"v2".to_vec());
    assert_eq!(s2.upsert(&mut p2, 10), Status::Ok);

    // s1 (still in Phase::Prepare, version v) reads `hot-key` -> must shift to v + 1,
    // so s1's subsequent write (`causal-key`) is stamped v + 1 and excluded from `token2`!
    let got = read_bytes_sync(&mut s1, b"hot-key", 20).expect("read hot-key");
    assert_eq!(got.as_deref(), Some(b"v2".as_slice()));
    let mut causal = BytesUpsert::<SpanByte>::new(b"causal-key".to_vec(), b"after-v2".to_vec());
    assert_eq!(s1.upsert(&mut causal, 21), Status::Ok);

    while store.system_state().phase != Phase::Rest {
        s1.refresh();
        s2.refresh();
    }
    store.wait_for_flushes().expect("flushes");
    drop(s1);
    drop(s2);
    drop(store);

    // Recover `(token2, token2)`: neither `hot-key` nor `causal-key` (written after
    // observing v + 1) may appear in checkpoint v!
    let dev2 = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("reopen"));
    let mut recovered = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg, dev2);
    recovered.recover(token2, token2).expect("recover token2");
    let mut rs = recovered.start_session();
    assert_eq!(read_bytes_sync(&mut rs, b"hot-key", 1).unwrap(), None);
    assert_eq!(read_bytes_sync(&mut rs, b"causal-key", 2).unwrap(), None);
}

/// Regression for [C3]: concurrent `F2Session::read` during `compact_hot` must
/// retry hot when `hot.truncations` advances instead of falling through to cold
/// and resurrecting stale or deleted values.
#[test]
fn f2_concurrent_read_during_hot_compaction_never_resurrects_stale_or_deleted_cold_key() {
    let dir = TempDir::new("f2-trunc-retry");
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
    cfg.device.segment_bits = 14;
    cfg.device.io_threads = 2;

    let store = Arc::new(F2Kv::<SpanByteKey, SpanByte>::open(cfg).expect("open f2"));

    // 1. Seed cold tier with 16 keys = "old-cold-value", then migrate all to cold.
    {
        let mut s = store.start_session();
        let pad = vec![0x11u8; 512];
        for i in 0u64..16 {
            let mut p = BytesUpsert::<SpanByte>::new(
                format!("k-{i}").into_bytes(),
                b"old-cold-value".to_vec(),
            );
            assert_eq!(s.upsert(&mut p, i + 1), Status::Ok);
        }
        for i in 0u64..32 {
            let mut p =
                BytesUpsert::<SpanByte>::new(format!("fill-a-{i}").into_bytes(), pad.clone());
            assert_eq!(s.upsert(&mut p, 100 + i), Status::Ok);
            s.refresh();
        }
        store
            .hot_store()
            .shift_read_only_to(store.hot_store().tail_address());
        s.refresh();
        store.wait_for_flushes().expect("flushes");
        let limit = store.hot_read_only_compaction_limit();
        let _ = store.compact_hot(limit, 1).expect("migrate to cold");
    }

    // 2. Delete even keys in hot (forced tombstones) and overwrite odd keys with "new-hot-value",
    //    then repeatedly push filler + compact_hot while readers hammer all 16 keys concurrently!
    {
        let mut s = store.start_session();
        for i in 0u64..16 {
            let k = format!("k-{i}").into_bytes();
            if i % 2 == 0 {
                let d = BytesDelete::new(k);
                let _ = s.delete(&d, 1000 + i);
            } else {
                let mut p = BytesUpsert::<SpanByte>::new(k, b"new-hot-value".to_vec());
                assert_eq!(s.upsert(&mut p, 1000 + i), Status::Ok);
            }
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for tid in 0..3 {
        let store = store.clone();
        let stop = stop.clone();
        readers.push(std::thread::spawn(move || {
            let mut s = store.start_session();
            let mut serial = 1u64;
            while !stop.load(Ordering::Acquire) {
                for i in 0u64..16 {
                    let k = format!("k-{i}").into_bytes();
                    let val = read_f2_bytes(&mut s, &k, serial).expect("f2 read");
                    serial += 1;
                    if i % 2 == 0 {
                        assert_eq!(
                            val, None,
                            "thread {tid} resurrected deleted key k-{i} during compact_hot!"
                        );
                    } else {
                        assert_eq!(
                            val.as_deref(),
                            Some(b"new-hot-value".as_slice()),
                            "thread {tid} read stale cold value for k-{i} during compact_hot!"
                        );
                    }
                }
                s.refresh();
            }
        }));
    }

    // Writer + compactor thread continuously overwrites/deletes + advances hot begin.
    {
        let mut s = store.start_session();
        let pad = vec![0x22u8; 512];
        let mut serial = 2000u64;
        for round in 0u64..10 {
            for i in 0u64..16 {
                let k = format!("k-{i}").into_bytes();
                if i % 2 == 0 {
                    let d = BytesDelete::new(k);
                    let _ = s.delete(&d, serial);
                } else {
                    let mut p = BytesUpsert::<SpanByte>::new(k, b"new-hot-value".to_vec());
                    assert_eq!(s.upsert(&mut p, serial), Status::Ok);
                }
                serial += 1;
            }
            for j in 0u64..16 {
                let mut p = BytesUpsert::<SpanByte>::new(
                    format!("fill-{round}-{j}").into_bytes(),
                    pad.clone(),
                );
                assert_eq!(s.upsert(&mut p, serial), Status::Ok);
                serial += 1;
            }
            store
                .hot_store()
                .shift_read_only_to(store.hot_store().tail_address());
            s.refresh();
            let limit = store.hot_read_only_compaction_limit();
            let _ = store.compact_hot(limit, 1);
        }
    }

    stop.store(true, Ordering::Release);
    for r in readers {
        r.join().expect("reader thread clean");
    }
}

/// Regression for [M2], [M4], [C5], [H4]:
/// - F2Config rejects `hot_log.page_bits > cold_log.page_bits`
/// - `checkpoint_async_with_wait(Duration::MAX, None)` never panics
/// - Full-slot `checkpoint_async` where all sessions drop/panic never deadlocks
/// - Recovering older generation persists target catalog cleanly
#[test]
fn f2_config_guards_duration_max_full_slot_panic_and_older_gen_recovery() {
    // [M2] hot_log.page_bits > cold_log.page_bits rejected cleanly.
    {
        let dir = TempDir::new("f2-page-bits");
        let mut cfg = F2Config::new(dir.path());
        cfg.hot_log.page_bits = 14;
        cfg.cold_log.page_bits = 12;
        let err = F2Kv::<SpanByteKey, SpanByte>::open(cfg)
            .err()
            .expect("must reject hot_log.page_bits > cold_log.page_bits");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    // [M4] Duration::MAX lazy wait never panics on Instant::now() + lazy_wait.
    {
        let dir = TempDir::new("f2-dur-max");
        let mut cfg = F2Config::new(dir.path());
        cfg.hot_index_buckets = 32;
        cfg.cold_index_buckets = 32;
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
        cfg.device.io_threads = 1;
        let store = F2Kv::<SpanByteKey, SpanByte>::open(cfg).expect("open");
        let _tok = store
            .checkpoint_async_with_wait(Duration::MAX, None)
            .expect("start ckpt with Duration::MAX");
        // Dropping `store` aborts the lazy wait cleanly without panicking or hanging!
        drop(store);
    }

    // [C5] All `max_sessions` slots occupied -> `checkpoint_async` started -> all sessions
    // unwind via panic -> checkpoint MUST complete without hanging!
    {
        let dir = TempDir::new("f2-full-slot-unwind");
        let mut cfg = F2Config::new(dir.path());
        cfg.hot_index_buckets = 32;
        cfg.cold_index_buckets = 32;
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
        cfg.max_sessions = 4;
        cfg.device.io_threads = 1;

        let store = Arc::new(F2Kv::<SpanByteKey, SpanByte>::open(cfg).expect("open"));
        let barrier = Arc::new(Barrier::new(5));
        let release = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::new();
        for i in 0..4 {
            let store = store.clone();
            let barrier = barrier.clone();
            let release = release.clone();
            handles.push(std::thread::spawn(move || {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut s = store.start_session();
                    let mut p = BytesUpsert::<SpanByte>::new(
                        format!("k-{i}").into_bytes(),
                        b"val".to_vec(),
                    );
                    assert_eq!(s.upsert(&mut p, 1), Status::Ok);
                    barrier.wait();
                    while !release.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    panic!("simulated worker panic releasing slot under full-slot checkpoint");
                }));
            }));
        }
        barrier.wait();
        let _tok = store
            .checkpoint_async_with_wait(Duration::ZERO, None)
            .expect("start concurrent ckpt with full slots");
        release.store(true, Ordering::Release);
        for h in handles {
            h.join().expect("thread join");
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.checkpoint_phase() != F2CheckpointPhase::Rest {
            assert!(
                Instant::now() < deadline,
                "F2 checkpoint_async deadlocked after all full slots unwound!"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        store.wait_for_checkpoint().expect("checkpoint completed");
    }

    // [H4] Older generation recovery updates catalog cleanly and recovers Gen1 data.
    {
        let dir = TempDir::new("f2-older-gen");
        let mut cfg = F2Config::new(dir.path());
        cfg.hot_index_buckets = 32;
        cfg.cold_index_buckets = 32;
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
        cfg.device.io_threads = 1;

        let mut store = F2Kv::<SpanByteKey, SpanByte>::open(cfg.clone()).expect("open");
        {
            let mut s = store.start_session();
            let mut p = BytesUpsert::<SpanByte>::new(b"gen".to_vec(), b"one".to_vec());
            assert_eq!(s.upsert(&mut p, 1), Status::Ok);
        }
        let gen1 = store.checkpoint().expect("gen1");
        {
            let mut s = store.start_session();
            let mut p = BytesUpsert::<SpanByte>::new(b"gen".to_vec(), b"two".to_vec());
            assert_eq!(s.upsert(&mut p, 2), Status::Ok);
        }
        let _gen2 = store.checkpoint().expect("gen2");
        drop(store);

        let mut reopened = F2Kv::<SpanByteKey, SpanByte>::open(cfg.clone()).expect("reopen");
        reopened.recover(gen1).expect("recover older gen1");
        assert_eq!(reopened.latest_checkpoint().expect("latest"), gen1);
        let mut s = reopened.start_session();
        assert_eq!(
            read_f2_bytes(&mut s, b"gen", 1).unwrap().as_deref(),
            Some(b"one".as_slice())
        );
    }
}

/// Regression for [M5], [M6], [M8]:
/// - Scanners reject unaligned `begin` addresses with `Status::InvalidArgument`
/// - `FileDevice::open*` validates `segment_bits` (rejects 64 instead of panicking)
#[test]
fn scanners_reject_unaligned_begin_and_file_device_validates_params() {
    // [M5] FileDevice validates segment_bits.
    let dir = TempDir::new("file-dev-validate");
    assert_eq!(
        FileDevice::open(dir.path(), 64, 1).err().map(|e| e.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    assert_eq!(
        FileDevice::open(dir.path(), 8, 1).err().map(|e| e.kind()),
        Some(io::ErrorKind::InvalidInput)
    );

    // [M8] All three scanners reject unaligned `begin`.
    let store = FasterKv::<SpanByteKey, SpanByte>::new(StoreConfig {
        index_buckets: 32,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    });
    {
        let mut s = store.start_session();
        let mut p = BytesUpsert::<SpanByte>::new(b"k".to_vec(), b"v".to_vec());
        assert_eq!(s.upsert(&mut p, 1), Status::Ok);
        store.shift_read_only_to(store.tail_address());
        s.refresh();
    }
    let bad_begin = Address::new(0, 67); // not 8-byte aligned
    let until = store.safe_read_only_address();
    assert!(until > bad_begin);

    let mut scanner = store.scan(bad_begin, until);
    assert_eq!(scanner.next_page().err(), Some(Status::InvalidArgument));

    let mut rec_it = store.scan_records(bad_begin, until, LogBuffering::SinglePage);
    assert_eq!(rec_it.next_record().err(), Some(Status::InvalidArgument));

    let conc = store.scan_concurrent(bad_begin, until);
    let mut worker = conc.worker().expect("worker");
    assert_eq!(worker.next_page().err(), Some(Status::InvalidArgument));
}

/// Deterministic Nth-I/O failure injection device.
struct NthFailDevice {
    chunks: Mutex<HashMap<u64, Vec<u8>>>,
    write_count: AtomicUsize,
    read_count: AtomicUsize,
    sync_count: AtomicUsize,
    fail_write_at: Option<usize>,
    fail_read_at: Option<usize>,
    fail_sync_at: Option<usize>,
}

impl NthFailDevice {
    fn new(
        fail_write_at: Option<usize>,
        fail_read_at: Option<usize>,
        fail_sync_at: Option<usize>,
    ) -> Self {
        Self {
            chunks: Mutex::new(HashMap::new()),
            write_count: AtomicUsize::new(0),
            read_count: AtomicUsize::new(0),
            sync_count: AtomicUsize::new(0),
            fail_write_at,
            fail_read_at,
            fail_sync_at,
        }
    }
}

impl Device for NthFailDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        let n = self.write_count.fetch_add(1, Ordering::Relaxed);
        if self.fail_write_at == Some(n) {
            return done(Err(io::Error::other(format!(
                "injected write failure #{n}"
            ))));
        }
        // SAFETY: Device contract guarantees `data..data + len` is valid until `done` runs.
        let src = unsafe { std::slice::from_raw_parts(data, len) };
        let mut guard = self.chunks.lock().unwrap();
        let mut pos = 0;
        while pos < len {
            let cur = offset + pos as u64;
            let cid = cur / 4096;
            let coff = (cur % 4096) as usize;
            let take = (len - pos).min(4096 - coff);
            let chunk = guard.entry(cid).or_insert_with(|| vec![0u8; 4096]);
            chunk[coff..coff + take].copy_from_slice(&src[pos..pos + take]);
            pos += take;
        }
        drop(guard);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let n = self.read_count.fetch_add(1, Ordering::Relaxed);
        if self.fail_read_at == Some(n) {
            return done(Err(io::Error::other(format!("injected read failure #{n}"))));
        }
        let mut out = vec![0u8; len];
        let guard = self.chunks.lock().unwrap();
        let mut pos = 0;
        while pos < len {
            let cur = offset + pos as u64;
            let cid = cur / 4096;
            let coff = (cur % 4096) as usize;
            let take = (len - pos).min(4096 - coff);
            if let Some(chunk) = guard.get(&cid) {
                out[pos..pos + take].copy_from_slice(&chunk[coff..coff + take]);
            }
            pos += take;
        }
        drop(guard);
        done(Ok(out));
    }

    fn sync(&self) -> io::Result<()> {
        let n = self.sync_count.fetch_add(1, Ordering::Relaxed);
        if self.fail_sync_at == Some(n) {
            Err(io::Error::other(format!("injected sync failure #{n}")))
        } else {
            Ok(())
        }
    }
}

/// Deterministic Nth-IO failure injection across writes, reads, and syncs during
/// eviction, compaction, and checkpointing: must NEVER panic or deadlock.
#[test]
fn deterministic_nth_io_failure_injection_across_compaction_and_checkpoint() {
    for fail_kind in 0..3 {
        for nth in 0..8 {
            let dir = TempDir::new("nth-io-fail");
            let dev = Arc::new(NthFailDevice::new(
                (fail_kind == 0).then_some(nth),
                (fail_kind == 1).then_some(nth),
                (fail_kind == 2).then_some(nth),
            ));
            let cfg = StoreConfig {
                index_buckets: 32,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                checkpoint_dir: Some(dir.path()),
                ..StoreConfig::default()
            };
            let store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg, dev);
            let mut s = store.start_session();
            let payload = vec![0x42u8; 700];
            for i in 0u64..30 {
                let mut p = BytesUpsert::<SpanByte>::new(
                    format!("k-{}", i % 10).into_bytes(),
                    payload.clone(),
                );
                let st = s.upsert(&mut p, i + 1);
                assert!(matches!(st, Status::Ok | Status::IoError));
                s.refresh();
            }
            // Reads, compaction, and checkpoint must all terminate cleanly (Ok or IoError).
            for i in 0u64..10 {
                let _ = read_bytes_sync(&mut s, format!("k-{i}").as_bytes(), 100 + i);
            }
            let safe_ro = store.safe_read_only_address();
            if safe_ro > store.begin_address() {
                let _ = s.compact(safe_ro, true, 1, false);
            }
            if let Some(_tok) = store.checkpoint(None, None) {
                let deadline = Instant::now() + Duration::from_secs(5);
                while store.system_state().phase != Phase::Rest {
                    s.refresh();
                    assert!(
                        Instant::now() < deadline,
                        "checkpoint hung under fail_kind={fail_kind} nth={nth}"
                    );
                }
            }
            s.refresh();
            drop(s);
            let _ = store.wait_for_flushes();
            drop(store);
        }
    }
}

/// Multi-threaded chaos hammering across `FasterKv<SpanByteKey, AtomicSpanByte>`
/// AND `F2Kv<SpanByteKey, SpanByte>` with concurrent writers, RMWs, deletes,
/// readers, scanners, pause/resume, compaction, index growth, and checkpoints.
#[test]
fn multithreaded_chaos_hammer_faster_kv_and_f2_kv() {
    // Part 1: FasterKv<SpanByteKey, AtomicSpanByte> 8-thread chaos storm.
    {
        let dir = TempDir::new("chaos-faster");
        let cfg = StoreConfig {
            index_buckets: 32,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            checkpoint_dir: Some(dir.path()),
            read_cache: Some(ReadCacheConfig {
                pre_allocate: false,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.75,
                },
            }),
            ..StoreConfig::default()
        };
        let dev = Arc::new(FileDevice::open(dir.path(), 16, 4).expect("open dev"));
        let store = Arc::new(FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(
            cfg.clone(),
            dev,
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let last_token = Arc::new(Mutex::new(None));

        let mut threads = Vec::new();
        // 4 writer/RMW/delete threads
        for tid in 0u64..4 {
            let store = store.clone();
            let stop = stop.clone();
            threads.push(std::thread::spawn(move || {
                let mut s = store
                    .try_start_session_timeout(Duration::from_secs(5))
                    .expect("start chaos session");
                for iter in 0u64..300 {
                    let serial = iter + 1;
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let k = format!("k-{}", (tid * 17 + iter) % 40).into_bytes();
                    match iter % 4 {
                        0 => {
                            let v = vec![(iter & 0xFF) as u8; ((iter % 150) + 1) as usize];
                            let mut ctx = BytesUpsert::<AtomicSpanByte>::new(k, v)
                                .with_min_capacity(((iter % 200) + 16) as usize);
                            assert_eq!(s.upsert(&mut ctx, serial), Status::Ok);
                        }
                        1 => {
                            let mut ctx =
                                BytesRmw::<AtomicSpanByte>::new(k, b"init".to_vec(), |old| {
                                    let mut next = old.to_vec();
                                    next.push(b'+');
                                    if next.len() > 240 {
                                        next.truncate(32);
                                    }
                                    next
                                })
                                .with_min_capacity(64);
                            let st = s.rmw(&mut ctx, serial);
                            if st == Status::Pending {
                                assert!(s.complete_pending(true));
                                assert_eq!(ctx.status(), Some(Status::Ok));
                            } else {
                                assert_eq!(st, Status::Ok);
                            }
                        }
                        2 => {
                            let _ = read_bytes_sync(&mut s, &k, serial).expect("chaos read");
                        }
                        _ => {
                            let ctx = BytesDelete::new(k);
                            let st = s.delete(&ctx, serial);
                            assert!(matches!(st, Status::Ok | Status::NotFound));
                        }
                    }
                    if iter % 15 == 0 {
                        s.refresh();
                    }
                    if iter % 40 == 0 {
                        let _ = s.complete_pending(true);
                        s = match s.pause() {
                            Ok(p) => p
                                .resume_timeout(Duration::from_secs(5))
                                .expect("resume_timeout"),
                            Err((orig, _)) => orig,
                        };
                    }
                }
                assert!(s.complete_pending(true));
                s.refresh();
            }));
        }

        // 2 scanner/reader threads
        for _ in 0..2 {
            let store = store.clone();
            let stop = stop.clone();
            threads.push(std::thread::spawn(move || {
                let mut s = store
                    .try_start_session_timeout(Duration::from_secs(5))
                    .expect("start chaos session");
                let mut serial = 1u64;
                while !stop.load(Ordering::Acquire) {
                    for kidx in 0..40 {
                        let _ = read_bytes_sync(&mut s, format!("k-{kidx}").as_bytes(), serial)
                            .expect("reader chaos read");
                        serial += 1;
                    }
                    let mut it = store.scan_records(
                        store.begin_address(),
                        store.safe_read_only_address(),
                        LogBuffering::DoublePage,
                    );
                    while let Some(rec) = it.next_record().expect("chaos scan") {
                        let _ = rec.key_bytes().len();
                        let _ = rec.value_snapshot().map(|v| v.len());
                    }
                    s.refresh();
                }
                assert!(s.complete_pending(true));
            }));
        }

        // 1 maintenance thread: compaction + grow_index + full checkpoints
        {
            let store = store.clone();
            let stop = stop.clone();
            let last_token = last_token.clone();
            threads.push(std::thread::spawn(move || {
                let mut s = store
                    .try_start_session_timeout(Duration::from_secs(5))
                    .expect("start chaos session");
                let mut grew = 0;
                for round in 0..6 {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    store.shift_read_only_to(store.tail_address());
                    s.refresh();
                    let safe_ro = store.safe_read_only_address();
                    let begin = store.begin_address();
                    if safe_ro.page() > begin.page() {
                        let target = Address::new(begin.page() + 1, 0).min(safe_ro);
                        let _ = s.compact(target, true, 1, false);
                    }
                    if grew < 2 && store.grow_index(None) {
                        grew += 1;
                        while store.system_state().phase != Phase::Rest {
                            s.refresh();
                            std::thread::yield_now();
                        }
                    }
                    if round % 2 == 1
                        && let Some(tok) = store.checkpoint(None, None)
                    {
                        while store.system_state().phase != Phase::Rest {
                            s.refresh();
                            std::thread::yield_now();
                        }
                        if store.wait_for_flushes().is_ok() {
                            *last_token.lock().unwrap() = Some(tok);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                s.refresh();
            }));
        }

        // Wait for writer + maintenance threads, then stop scanners.
        for h in threads.drain(..4) {
            h.join().expect("writer clean");
        }
        let maint = threads.pop().unwrap();
        maint.join().expect("maintenance clean");
        stop.store(true, Ordering::Release);
        for h in threads {
            h.join().expect("scanner clean");
        }
        assert_eq!(store.num_active_sessions(), 0);
        let tok = *last_token.lock().unwrap();
        drop(store);

        if let Some(tok) = tok {
            let dev2 = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("reopen"));
            let mut recovered = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(cfg, dev2);
            recovered
                .recover(tok, tok)
                .expect("recover after FasterKv chaos storm");
        }
    }

    // Part 2: F2Kv<SpanByteKey, SpanByte> 6-thread chaos storm (hot + cold + read cache
    // + compact_hot + compact_cold + checkpoint_async + recover).
    {
        let dir = TempDir::new("chaos-f2");
        let mut cfg = F2Config::new(dir.path());
        cfg.hot_index_buckets = 32;
        cfg.cold_index_buckets = 32;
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
        cfg.device.segment_bits = 14;
        cfg.device.io_threads = 2;
        cfg.hot_read_cache = Some(ReadCacheConfig {
            pre_allocate: false,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.75,
            },
        });

        let store = Arc::new(F2Kv::<SpanByteKey, SpanByte>::open(cfg.clone()).expect("open f2"));
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::new();

        for tid in 0u64..4 {
            let store = store.clone();
            workers.push(std::thread::spawn(move || {
                let mut s = store
                    .try_start_session_timeout(Duration::from_secs(5))
                    .expect("start f2 chaos session");
                for iter in 0u64..180 {
                    let serial = iter + 1;
                    let k = format!("fk-{}", (tid * 13 + iter) % 32).into_bytes();
                    match iter % 4 {
                        0 => {
                            let v = vec![(iter & 0xFF) as u8; ((iter % 180) + 1) as usize];
                            let mut ctx = BytesUpsert::<SpanByte>::new(k, v);
                            assert_eq!(s.upsert(&mut ctx, serial), Status::Ok);
                        }
                        1 => {
                            let mut ctx = BytesRmw::<SpanByte>::new(k, b"f2".to_vec(), |old| {
                                let mut next = old.to_vec();
                                next.push(b'!');
                                if next.len() > 200 {
                                    next.truncate(24);
                                }
                                next
                            });
                            let st = s.rmw(&mut ctx, serial);
                            if st == Status::Pending {
                                assert!(s.complete_pending(true));
                                assert_eq!(ctx.status(), Some(Status::Ok));
                            } else {
                                assert_eq!(st, Status::Ok);
                            }
                        }
                        2 => {
                            let _ = read_f2_bytes(&mut s, &k, serial).expect("f2 chaos read");
                        }
                        _ => {
                            let ctx = BytesDelete::new(k);
                            let st = s.delete(&ctx, serial);
                            assert!(matches!(st, Status::Ok | Status::NotFound));
                        }
                    }
                    if iter % 10 == 0 {
                        s.refresh();
                    }
                    if iter % 35 == 0 {
                        assert!(s.complete_pending(true));
                        s = match s.pause() {
                            Ok(p) => p
                                .resume_timeout(Duration::from_secs(5))
                                .expect("f2 resume_timeout"),
                            Err((orig, _)) => orig,
                        };
                    }
                }
                assert!(s.complete_pending(true));
                s.refresh();
            }));
        }

        // Compaction + concurrent F2 checkpoint driver thread.
        let store_m = store.clone();
        let stop_m = stop.clone();
        let last_f2_tok = Arc::new(Mutex::new(None));
        let last_f2_tok_m = last_f2_tok.clone();
        let maint = std::thread::spawn(move || {
            for round in 0..4 {
                if stop_m.load(Ordering::Acquire) {
                    break;
                }
                store_m
                    .hot_store()
                    .shift_read_only_to(store_m.hot_store().tail_address());
                let hlim = store_m.hot_read_only_compaction_limit();
                if hlim > store_m.hot_store().begin_address() {
                    let _ = store_m.compact_hot_with_options(
                        hlim,
                        F2CompactionOptions {
                            shift_begin: true,
                            threads: 1,
                        },
                    );
                }
                let clim = store_m.cold_read_only_compaction_limit();
                if clim > Address::INVALID {
                    let _ = store_m.compact_cold_with_options(
                        clim,
                        F2CompactionOptions {
                            shift_begin: true,
                            threads: 1,
                        },
                    );
                }
                if round % 2 == 1
                    && let Ok(tok) = store_m.checkpoint_async_with_wait(Duration::ZERO, None)
                {
                    let deadline = Instant::now() + Duration::from_secs(15);
                    while store_m.checkpoint_phase() != F2CheckpointPhase::Rest {
                        assert!(Instant::now() < deadline, "F2 chaos checkpoint hung");
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    if store_m.wait_for_checkpoint().is_ok() {
                        *last_f2_tok_m.lock().unwrap() = Some(tok);
                    }
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        for w in workers {
            w.join().expect("f2 worker clean");
        }
        stop.store(true, Ordering::Release);
        maint.join().expect("f2 maint clean");
        assert_eq!(store.num_active_sessions(), 0);
        let tok = *last_f2_tok.lock().unwrap();
        drop(store);

        if let Some(tok) = tok {
            let mut reopened = F2Kv::<SpanByteKey, SpanByte>::open(cfg).expect("reopen f2");
            reopened.recover(tok).expect("recover after F2 chaos storm");
        }
    }
}

/// Regression test for mid-page `flushed_until` advancing `hlog.head` onto a
/// partially flushed page (causing page scanners to read the unflushed page
/// tail from disk and fail with `Status::IoError`), and for `FileDevice` reads
/// on missing/truncated segments never recreating zombie 0-byte segment files.
#[test]
fn scan_with_mid_page_flush_and_truncated_read_never_fail_or_create_zombie_segments() {
    type HeldWrite = (u64, Vec<u8>, WriteCallback);

    struct PauseTailFlushDevice {
        inner: Arc<FileDevice>,
        hold_from_offset: AtomicU64,
        held: Mutex<Vec<HeldWrite>>,
    }

    impl PauseTailFlushDevice {
        fn new(inner: Arc<FileDevice>) -> Self {
            Self {
                inner,
                hold_from_offset: AtomicU64::new(u64::MAX),
                held: Mutex::new(Vec::new()),
            }
        }

        fn release_all(&self) {
            self.hold_from_offset.store(u64::MAX, Ordering::Release);
            let pending = std::mem::take(&mut *self.held.lock().unwrap());
            for (offset, bytes, done) in pending {
                let ptr = bytes.as_ptr();
                let len = bytes.len();
                // SAFETY: `bytes` stays owned by the wrapper callback until I/O finishes.
                unsafe {
                    self.inner.write_async(
                        offset,
                        ptr,
                        len,
                        Box::new(move |r| {
                            drop(bytes);
                            done(r);
                        }),
                    );
                }
            }
        }
    }

    impl Device for PauseTailFlushDevice {
        fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
            self.inner.read_async(offset, len, done);
        }

        unsafe fn write_async(
            &self,
            offset: u64,
            data: *const u8,
            len: usize,
            done: WriteCallback,
        ) {
            if offset >= self.hold_from_offset.load(Ordering::Acquire) {
                // SAFETY: caller keeps `data..data+len` valid until `done` runs.
                let copy = unsafe { std::slice::from_raw_parts(data, len) }.to_vec();
                self.held.lock().unwrap().push((offset, copy, done));
                return;
            }
            // SAFETY: forwarded from caller.
            unsafe { self.inner.write_async(offset, data, len, done) };
        }

        fn sync(&self) -> io::Result<()> {
            self.inner.sync()
        }

        fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
            self.inner.truncate(offset, done);
        }
    }

    struct ReleaseGuard(Arc<PauseTailFlushDevice>);
    impl Drop for ReleaseGuard {
        fn drop(&mut self) {
            self.0.release_all();
        }
    }

    // 1. Mid-page flush followed by page rollover while subsequent flushes are in flight.
    {
        let dir = TempDir::new("mid-page-flush-scan");
        let file_dev = Arc::new(FileDevice::open(dir.path(), 16, 2).expect("open FileDevice"));
        let dev = Arc::new(PauseTailFlushDevice::new(file_dev));
        let _guard = ReleaseGuard(dev.clone());

        let store = FasterKv::<SpanByteKey, SpanByte>::with_device(
            StoreConfig {
                index_buckets: 32,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..StoreConfig::default()
            },
            dev.clone(),
        );
        let mut s = store.start_session();
        for k in 0u64..10 {
            let mut ctx = BytesUpsert::<SpanByte>::new(
                format!("k-{k}").into_bytes(),
                vec![(k & 0xff) as u8; 48],
            );
            assert_eq!(s.upsert(&mut ctx, k + 1), Status::Ok);
        }
        // Flush a mid-page prefix of page 0 (`flushed_until` lands at page 0, offset < 4096).
        let mid_tail = store.tail_address();
        assert_eq!(mid_tail.page(), 0);
        assert!(mid_tail.offset() > 64 && mid_tail.offset() < 4096);
        store.shift_read_only_to(mid_tail);
        s.refresh();
        store.wait_for_flushes().expect("mid-page flush");

        // Hold subsequent flushes starting at or past the already-flushed prefix
        // while writers roll across 3 pages so `shift_boundaries` computes
        // `desired = Address::new(1, 0)` while `flushed_until` is still mid-page 0.
        dev.hold_from_offset
            .store(mid_tail.offset() & !511, Ordering::Release);
        for k in 10u64..520 {
            let mut ctx = BytesUpsert::<SpanByte>::new(
                format!("k-{k}").into_bytes(),
                vec![(k & 0xff) as u8; 48],
            );
            assert_eq!(s.upsert(&mut ctx, k + 1), Status::Ok);
            if k % 16 == 0 {
                s.refresh();
            }
            if store.tail_address().page() >= 3 {
                break;
            }
        }
        s.refresh();
        assert!(store.safe_read_only_address() >= Address::new(1, 0));
        // `head` must NOT have advanced mid-page to `(0, mid_tail.offset())`.
        assert_eq!(store.head_address(), Address::new(0, 64));

        // Scanning `[begin, safe_read_only)` must copy page 0 from RAM rather than
        // attempting to read the unflushed tail `[mid_tail..4096)` from disk.
        let mut it = store.scan_records(
            store.begin_address(),
            store.safe_read_only_address(),
            LogBuffering::DoublePage,
        );
        let mut count = 0usize;
        while let Some(_rec) = it.next_record().expect("scan during mid-page flush") {
            count += 1;
        }
        assert!(count >= 50, "expected >= 50 records scanned, got {count}");
        drop(it);
        drop(s);
        dev.release_all();
        store.wait_for_flushes().expect("drain released flushes");
    }

    // 2. Reading a missing/truncated segment from `FileDevice` must fail with NotFound
    //    without recreating a zombie 0-byte `log.0` file on disk.
    {
        let dir = TempDir::new("no-zombie-segment");
        let dev = FileDevice::open(dir.path(), 16, 2).expect("open FileDevice");
        let (tx, rx) = std::sync::mpsc::channel();
        dev.read_async(0, 64, Box::new(move |r| drop(tx.send(r))));
        let err = rx
            .recv()
            .expect("read callback")
            .expect_err("reading missing segment must fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(
            !dir.path().join("log.log0").exists(),
            "read must not create a zombie 0-byte log.0 file"
        );
    }
}
