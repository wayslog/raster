//! Corruption-injection tests for Issue #38 / ADR-0006.
//!
//! Verifies that single-bit flips, trailing bytes, forged huge counts,
//! torn mid-page zeroed headers, and cyclic/forward `previous` chains are
//! deterministically rejected with `Status::Corruption` without OOM or loops.

use rasterkv::{
    Address, CheckpointDirs, F2Config, F2Kv, FasterKv, Guid, Key, KeyContext, LogConfig,
    LogMetadata, ReadContext, RmwContext, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

fn copy_dir_all(src: &Path, dst: &Path) {
    use std::io::{Read, Write};
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let target = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else if entry.file_name() == "ofb.dat" {
            // Preserve sparse 64 MiB `ofb.dat` slabs without writing 64 MiB of zeroes per test copy.
            let mut src_f = std::fs::File::open(entry.path()).unwrap();
            let total_len = src_f.metadata().unwrap().len();
            let prefix_len = total_len.min(65_536) as usize;
            let mut buf = vec![0u8; prefix_len];
            src_f.read_exact(&mut buf).unwrap();
            let mut dst_f = std::fs::File::create(&target).unwrap();
            dst_f.write_all(&buf).unwrap();
            dst_f.set_len(total_len).unwrap();
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn flip_bit(path: &Path, offset: usize) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let len = f.metadata().unwrap().len();
    assert!(
        (offset as u64) < len,
        "offset {offset} out of bounds for {} (len {len})",
        path.display(),
    );
    f.seek(SeekFrom::Start(offset as u64)).unwrap();
    let mut b = [0u8; 1];
    f.read_exact(&mut b).unwrap();
    b[0] ^= 0x01;
    f.seek(SeekFrom::Start(offset as u64)).unwrap();
    f.write_all(&b).unwrap();
}

#[derive(Clone)]
struct U64Op {
    key: u64,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl U64Op {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: Rc::default(),
        }
    }
}

// SAFETY: fixed-size u64 key.
unsafe impl KeyContext<u64> for U64Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for U64Op {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Relaxed);
    }
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size AtomicU64 value.
unsafe impl UpsertContext<u64, AtomicU64> for U64Op {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: fixed-size AtomicU64 value.
unsafe impl RmwContext<u64, AtomicU64> for U64Op {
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

/// Key type that maps every key to the same hash so disk records form a single
/// `previous` hash-collision chain for deterministic corruption testing.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CollidingKey(u64);

// SAFETY: plain `#[repr(C)]` integer wrapper with stable fixed size and alignment <= 8.
unsafe impl Key for CollidingKey {
    fn hash(&self) -> u64 {
        0x0001_0000_0000_0001
    }
}

#[derive(Clone)]
struct CollidingOp {
    key: CollidingKey,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl CollidingOp {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key: CollidingKey(key),
            value,
            out: Rc::default(),
        }
    }
}

// SAFETY: fixed-size CollidingKey.
unsafe impl KeyContext<CollidingKey> for CollidingOp {
    fn key(&self) -> &CollidingKey {
        &self.key
    }
}

impl ReadContext<CollidingKey, u64> for CollidingOp {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size u64 value.
unsafe impl UpsertContext<CollidingKey, u64> for CollidingOp {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }
    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }
}

// SAFETY: fixed-size u64 value.
unsafe impl RmwContext<CollidingKey, u64> for CollidingOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }
    fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
        slot.write(*old + self.value);
    }
    fn rmw_atomic(&mut self, _: &u64) -> bool {
        false
    }
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

fn store_config(root: &Path, index_buckets: u64) -> StoreConfig {
    StoreConfig {
        index_buckets,
        filepath: Some(root.join("log")),
        checkpoint_dir: Some(root.join("checkpoints")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    }
}

#[test]
fn single_bit_flip_in_every_checkpoint_artifact_returns_corruption() {
    let base = std::env::temp_dir().join(format!("raster-corrupt-ckpt-{}", Guid::new()));
    let config = store_config(&base, 4);
    let token = {
        let store = FasterKv::<u64, AtomicU64>::open(config.clone()).unwrap();
        let mut session = store.start_session();
        // Enough distinct keys in a 4-bucket table to guarantee overflow buckets (`ofb.0.dat`).
        for k in 1..=200u64 {
            let mut op = U64Op::new(k, k * 10);
            assert_eq!(session.upsert(&mut op, k), Status::Ok);
        }
        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Rest {
            session.complete_pending(false);
        }
        token
    };

    let dirs = CheckpointDirs {
        root: base.join("checkpoints"),
    };
    let log_meta = LogMetadata::read(&dirs.log(token)).unwrap();
    assert_eq!(log_meta.sessions.len(), 1);
    let sid = log_meta.sessions[0];

    // Confirm the pristine copy recovers cleanly.
    let mut pristine = FasterKv::<u64, AtomicU64>::open(config).unwrap();
    pristine.recover(token, token).unwrap();
    drop(pristine);

    type Mutation = (&'static str, Box<dyn FnOnce(&Path)>);
    // Every single checkpoint artifact must reject bit flips or trailing bytes as Corruption.
    let mut mutations: Vec<Mutation> = vec![
        (
            "index_info_bitflip",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .index(token)
                .join("info.dat");
                flip_bit(&p, 8);
            }),
        ),
        (
            "log_info_bitflip",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .log(token)
                .join("info.dat");
                flip_bit(&p, 8);
            }),
        ),
        (
            "session_record_bitflip",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .log(token)
                .join(format!("{sid}.dat"));
                flip_bit(&p, 12);
            }),
        ),
        (
            "ht_body_bitflip",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .index(token)
                .join("ht.dat");
                flip_bit(&p, 0);
            }),
        ),
        (
            "ht_trailing_bytes",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .index(token)
                .join("ht.dat");
                let mut bytes = std::fs::read(&p).unwrap();
                bytes.extend_from_slice(&[0u8; 8]);
                std::fs::write(&p, bytes).unwrap();
            }),
        ),
        (
            "ofb_null_slot_bitflip",
            Box::new(move |root| {
                let dir = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .index(token);
                flip_bit(&dir.join("ofb.dat"), 0);
                assert!(!rasterkv::inspect_path(&dir).unwrap().valid);
            }),
        ),
        (
            "ofb_body_bitflip",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .index(token)
                .join("ofb.dat");
                assert!(std::fs::metadata(&p).unwrap().len() >= 128);
                flip_bit(&p, 64);
            }),
        ),
        (
            "ofb_truncated_below_ofb_count",
            Box::new(move |root| {
                let p = CheckpointDirs {
                    root: root.join("checkpoints"),
                }
                .index(token)
                .join("ofb.dat");
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&p)
                    .unwrap()
                    .set_len(64)
                    .unwrap();
            }),
        ),
    ];

    for (name, mutate) in mutations.drain(..) {
        let copy = std::env::temp_dir().join(format!("raster-corrupt-{name}-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        mutate(&copy);
        let mut store = FasterKv::<u64, AtomicU64>::open(store_config(&copy, 4)).unwrap();
        let err = store.recover(token, token).unwrap_err();
        assert_eq!(
            err,
            Status::Corruption,
            "mutation `{name}` must return Status::Corruption"
        );
        std::fs::remove_dir_all(&copy).unwrap();
    }

    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn corrupt_f2_catalog_and_cold_index_token_return_corruption() {
    let base = std::env::temp_dir().join(format!("raster-corrupt-f2-{}", Guid::new()));
    let make_cfg = |root: &Path| {
        let small = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        F2Config {
            hot_index_buckets: 16,
            cold_index_buckets: 16,
            hot_log: small,
            cold_log: small,
            cold_index_log: small,
            ..F2Config::new(root)
        }
    };

    let token = {
        let mut store = F2Kv::<u64, AtomicU64>::open(make_cfg(&base)).unwrap();
        {
            let mut session = store.start_session();
            for k in 1..=64u64 {
                let mut op = U64Op::new(k, k + 100);
                assert_eq!(session.upsert(&mut op, k), Status::Ok);
            }
        }
        store.checkpoint().unwrap()
    };

    // Pristine F2 recovery succeeds.
    {
        let mut store = F2Kv::<u64, AtomicU64>::open(make_cfg(&base)).unwrap();
        store.recover(token).unwrap();
    }

    // 1. Bit flip in `f2-checkpoints` catalog must fail with Corruption.
    {
        let copy = std::env::temp_dir().join(format!("raster-corrupt-f2-cat-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        flip_bit(&copy.join("f2-checkpoints"), 24);
        let mut store = F2Kv::<u64, AtomicU64>::open(make_cfg(&copy)).unwrap();
        assert_eq!(store.recover(token).unwrap_err(), Status::Corruption);
        std::fs::remove_dir_all(&copy).unwrap();
    }

    // 2. Corrupt `cold-index-token` override file must fail with Corruption.
    {
        let copy = std::env::temp_dir().join(format!("raster-corrupt-f2-cit-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        let cold_index_root = copy.join("cold").join("index-checkpoints");
        let entry = std::fs::read_dir(&cold_index_root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let token_file = entry.path().join("cold-index-token");
        std::fs::write(&token_file, b"corrupt-cold-index-token").unwrap();
        let mut store = F2Kv::<u64, AtomicU64>::open(make_cfg(&copy)).unwrap();
        assert_eq!(store.recover(token).unwrap_err(), Status::Corruption);
        std::fs::remove_dir_all(&copy).unwrap();
    }

    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn mid_page_zero_header_rejected_in_restore_and_replay() {
    let base = std::env::temp_dir().join(format!("raster-corrupt-zero-{}", Guid::new()));
    let cfg = |root: &Path| store_config(root, 32);

    // Case A: zero out the first record header on page 0 (resident page validated by restore_hybrid_log).
    let token_a = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg(&base)).unwrap();
        let mut s = store.start_session();
        for k in 1..=10u64 {
            let mut op = U64Op::new(k, k * 3);
            assert_eq!(s.upsert(&mut op, k), Status::Ok);
        }
        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Rest {
            s.complete_pending(false);
        }
        token
    };
    {
        let copy = std::env::temp_dir().join(format!("raster-corrupt-zero-a-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        let seg0 = copy.join("log").join("log.log0");
        let mut bytes = std::fs::read(&seg0).unwrap();
        // Zero out the 8-byte header of the first record at FIRST_VALID_OFFSET (64)
        // while subsequent records remain non-zero.
        bytes[64..72].fill(0);
        std::fs::write(&seg0, bytes).unwrap();
        let mut store = FasterKv::<u64, AtomicU64>::open(cfg(&copy)).unwrap();
        assert_eq!(
            store.recover(token_a, token_a).unwrap_err(),
            Status::Corruption
        );
        std::fs::remove_dir_all(&copy).unwrap();
    }
    std::fs::remove_dir_all(&base).unwrap();

    // Case B: zero out a record header inside `[checkpoint_start, final_address)` replayed by recover_page.
    let base_b = std::env::temp_dir().join(format!("raster-corrupt-zero-b-{}", Guid::new()));
    let (token_b, replay_start_offset) = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg(&base_b)).unwrap();
        let mut s1 = store.start_session();
        let mut s2 = store.start_session();
        let mut seed = U64Op::new(1, 10);
        assert_eq!(s1.upsert(&mut seed, 1), Status::Ok);
        let replay_start = store.tail_address().offset() as usize;

        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Prepare {
            s1.refresh();
            s2.refresh();
        }
        // Write two records during Prepare so `[checkpoint_start, final_address)` is non-empty.
        for k in 2..=4u64 {
            let mut op = U64Op::new(k, k * 10);
            assert_eq!(s1.upsert(&mut op, k), Status::Ok);
        }
        while store.system_state().phase != rasterkv::Phase::Rest {
            s1.complete_pending(false);
            s2.complete_pending(false);
        }
        (token, replay_start)
    };
    {
        let seg0 = base_b.join("log").join("log.log0");
        let mut bytes = std::fs::read(&seg0).unwrap();
        bytes[replay_start_offset..replay_start_offset + 8].fill(0);
        std::fs::write(&seg0, bytes).unwrap();
        let mut store = FasterKv::<u64, AtomicU64>::open(cfg(&base_b)).unwrap();
        assert_eq!(
            store.recover(token_b, token_b).unwrap_err(),
            Status::Corruption
        );
    }
    std::fs::remove_dir_all(&base_b).unwrap();
}

#[test]
fn cyclic_previous_pointer_on_disk_returns_corruption_for_read_rmw_compact_and_recovery() {
    let base = std::env::temp_dir().join(format!("raster-corrupt-cycle-{}", Guid::new()));
    let cfg = |root: &Path| StoreConfig {
        index_buckets: 16,
        filepath: Some(root.join("log")),
        checkpoint_dir: Some(root.join("checkpoints")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    };

    // Insert enough colliding keys so early keys (including keys 1 and 2 on page 0)
    // are evicted to disk, then checkpoint.
    let (token, head_before_close) = {
        let store = FasterKv::<CollidingKey, u64>::open(cfg(&base)).unwrap();
        let mut s = store.start_session();
        // Each record is 24 bytes; 4096 / 24 = 170 records per page.
        // 800 colliding keys fills ~4.7 pages, evicting page 0 to disk.
        for k in 1..=800u64 {
            let mut op = CollidingOp::new(k, k * 10);
            assert_eq!(s.upsert(&mut op, k), Status::Ok);
        }
        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Rest {
            s.complete_pending(false);
        }
        (token, store.head_address())
    };
    assert!(head_before_close.page() >= 1, "page 0 must be on disk");

    // Corrupt the `previous` field of the second record on page 0 (offset 64 + 24 = 88)
    // so it points to itself (`previous == Address::new(0, 88)`), forming a cycle on disk.
    // With `memory_pages = 4` (`frames - 4 = 0`, clamped to 1 resident page), only the last
    // page is loaded into memory during recovery, leaving page 0 on disk for runtime reads.
    let corrupt_page0_cycle = |root: &Path| {
        let seg0 = root.join("log").join("log.log0");
        let mut bytes = std::fs::read(&seg0).unwrap();
        let target_offset = 64usize + 24;
        let orig = u64::from_le_bytes(bytes[target_offset..target_offset + 8].try_into().unwrap());
        let self_addr = Address::new(0, target_offset as u64).control();
        let patched = (orig & !((1u64 << 48) - 1)) | self_addr;
        bytes[target_offset..target_offset + 8].copy_from_slice(&patched.to_le_bytes());
        std::fs::write(&seg0, bytes).unwrap();
    };

    // 1. PendingRead hitting the cyclic disk record must return Status::Corruption.
    {
        let copy = std::env::temp_dir().join(format!("raster-corrupt-cycle-read-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        corrupt_page0_cycle(&copy);
        let mut store = FasterKv::<CollidingKey, u64>::open(cfg(&copy)).unwrap();
        store.recover(token, token).unwrap();
        let mut s = store.start_session();
        // Reading key 1 walks the chain back through offset 88 (key 2) on disk.
        let mut read = CollidingOp::new(1, 0);
        let status = s.read(&mut read, 1);
        assert_eq!(status, Status::Pending);
        assert!(s.complete_pending(true));
        assert_eq!(read.out.get(), Some((Status::Corruption, 0)));
        std::fs::remove_dir_all(&copy).unwrap();
    }

    // 2. PendingRmw hitting the cyclic disk record must return Status::Corruption.
    {
        let copy = std::env::temp_dir().join(format!("raster-corrupt-cycle-rmw-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        corrupt_page0_cycle(&copy);
        let mut store = FasterKv::<CollidingKey, u64>::open(cfg(&copy)).unwrap();
        store.recover(token, token).unwrap();
        let mut s = store.start_session();
        let mut rmw = CollidingOp::new(1, 5);
        let status = s.rmw(&mut rmw, 1);
        assert_eq!(status, Status::Pending);
        assert!(s.complete_pending(true));
        assert_eq!(rmw.out.get(), Some((Status::Corruption, 5)));
        std::fs::remove_dir_all(&copy).unwrap();
    }

    // 3. Session::compact hitting the cyclic disk record must return Err(Status::Corruption).
    {
        let copy =
            std::env::temp_dir().join(format!("raster-corrupt-cycle-compact-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        corrupt_page0_cycle(&copy);
        let mut store = FasterKv::<CollidingKey, u64>::open(cfg(&copy)).unwrap();
        store.recover(token, token).unwrap();
        let mut s = store.start_session();
        let res = s.compact(Address::new(1, 0), false, 1, false);
        assert_eq!(res.unwrap_err(), Status::Corruption);
        std::fs::remove_dir_all(&copy).unwrap();
    }

    // 4. Corrupting a resident page's `previous` pointer to a self-loop must be caught
    // immediately by `restore_hybrid_log` during `recover()`.
    {
        let copy =
            std::env::temp_dir().join(format!("raster-corrupt-cycle-restore-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        let dirs = CheckpointDirs {
            root: copy.join("checkpoints"),
        };
        let log_meta = LogMetadata::read(&dirs.log(token)).unwrap();
        let last_page = log_meta.final_address.page();
        let seg0 = copy.join("log").join("log.log0");
        let mut bytes = std::fs::read(&seg0).unwrap();
        let target_offset = (last_page as usize) * 4096;
        let orig = u64::from_le_bytes(bytes[target_offset..target_offset + 8].try_into().unwrap());
        let self_addr = Address::new(last_page, 0).control();
        let patched = (orig & !((1u64 << 48) - 1)) | self_addr;
        bytes[target_offset..target_offset + 8].copy_from_slice(&patched.to_le_bytes());
        std::fs::write(&seg0, bytes).unwrap();
        let mut store = FasterKv::<CollidingKey, u64>::open(cfg(&copy)).unwrap();
        assert_eq!(store.recover(token, token).unwrap_err(), Status::Corruption);
        std::fs::remove_dir_all(&copy).unwrap();
    }

    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn recover_page_rejects_corrupt_previous_on_v_and_v_plus_one_records() {
    let base = std::env::temp_dir().join(format!("raster-corrupt-replay-prev-{}", Guid::new()));
    let cfg = |root: &Path| store_config(root, 32);

    // Produce a checkpoint with BOTH a `v` record and a `v+1` rollback record
    // inside `[checkpoint_start_address, final_address)`.
    let (token, v_offset, v_next_offset) = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg(&base)).unwrap();
        let mut s1 = store.start_session();
        let mut s2 = store.start_session();
        let mut seed = U64Op::new(1, 10);
        assert_eq!(s1.upsert(&mut seed, 1), Status::Ok);

        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Prepare {
            s1.refresh();
            s2.refresh();
        }
        // Write a `v` record while in Prepare.
        let v_off = store.tail_address().offset() as usize;
        let mut op_v = U64Op::new(2, 20);
        assert_eq!(s1.upsert(&mut op_v, 2), Status::Ok);

        // Advance to InProgress so `s1` shifts to `v+1` while `s2` keeps the barrier open.
        while store.system_state().phase != rasterkv::Phase::InProgress {
            s1.refresh();
            s2.refresh();
        }
        s1.refresh();
        let v_next_off = store.tail_address().offset() as usize;
        let mut op_v_next = U64Op::new(1, 999);
        assert_eq!(s1.upsert(&mut op_v_next, 3), Status::Ok);

        while store.system_state().phase != rasterkv::Phase::Rest {
            s1.complete_pending(false);
            s2.complete_pending(false);
        }
        (token, v_off, v_next_off)
    };

    for (label, target_offset) in [
        ("v_record", v_offset),
        ("v_plus_one_rollback", v_next_offset),
    ] {
        let copy =
            std::env::temp_dir().join(format!("raster-corrupt-replay-{label}-{}", Guid::new()));
        copy_dir_all(&base, &copy);
        let seg0 = copy.join("log").join("log.log0");
        let mut bytes = std::fs::read(&seg0).unwrap();
        let orig = u64::from_le_bytes(bytes[target_offset..target_offset + 8].try_into().unwrap());
        // Patch `previous` to point forward (`target_offset + 24 > target_offset`).
        let forward_addr = Address::new(0, (target_offset + 24) as u64).control();
        let patched = (orig & !((1u64 << 48) - 1)) | forward_addr;
        bytes[target_offset..target_offset + 8].copy_from_slice(&patched.to_le_bytes());
        std::fs::write(&seg0, bytes).unwrap();
        let mut store = FasterKv::<u64, AtomicU64>::open(cfg(&copy)).unwrap();
        assert_eq!(
            store.recover(token, token).unwrap_err(),
            Status::Corruption,
            "recover_page must reject corrupt previous on {label}"
        );
        std::fs::remove_dir_all(&copy).unwrap();
    }

    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn mid_page_zero_sector_on_disk_rejected_by_scanner_and_compaction() {
    let base = std::env::temp_dir().join(format!("raster-corrupt-scan-zero-{}", Guid::new()));
    let cfg = |root: &Path| store_config(root, 32);

    // Fill multiple pages so page 0 is flushed to disk below `start_page` on recovery.
    let token = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg(&base)).unwrap();
        let mut s = store.start_session();
        for k in 1..=800u64 {
            let mut op = U64Op::new(k, k * 7);
            assert_eq!(s.upsert(&mut op, k), Status::Ok);
        }
        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Rest {
            s.complete_pending(false);
        }
        token
    };

    // Zero out a record header in the middle of page 0 (leaving later records non-zero).
    let seg0 = base.join("log").join("log.log0");
    let mut bytes = std::fs::read(&seg0).unwrap();
    bytes[64 + 24..64 + 32].fill(0);
    std::fs::write(&seg0, bytes).unwrap();

    // Recovery succeeds (page 0 is outside the resident window), then scanning and
    // compaction must detect the torn zeroed header as Corruption rather than
    // silently truncating the rest of page 0.
    let mut store = FasterKv::<u64, AtomicU64>::open(cfg(&base)).unwrap();
    store.recover(token, token).unwrap();

    // 1. LogRecordIterator must return Err(Status::Corruption).
    let mut iter = store.scan_records(
        Address::new(0, 64),
        Address::new(1, 0),
        rasterkv::scan::LogBuffering::SinglePage,
    );
    let mut saw_corruption = false;
    loop {
        match iter.next_record() {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(status) => {
                assert_eq!(status, Status::Corruption);
                saw_corruption = true;
                break;
            }
        }
    }
    assert!(
        saw_corruption,
        "LogRecordIterator must detect mid-page zeroed header"
    );
    drop(iter);

    // 2. Session::compact must fail with Err(Status::Corruption) and NOT shift begin.
    let begin_before = store.begin_address();
    let mut session = store.start_session();
    assert_eq!(
        session
            .compact(Address::new(1, 0), true, 1, false)
            .unwrap_err(),
        Status::Corruption
    );
    assert_eq!(store.begin_address(), begin_before);

    std::fs::remove_dir_all(&base).unwrap();
}
