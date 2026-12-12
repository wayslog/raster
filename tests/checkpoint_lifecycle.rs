//! Integration tests for Issue #42:
//! - Carrying forward un-resumed recovered sessions across F2 quiescent & concurrent checkpoints
//! - Configurable `F2Config::max_completed_sessions` and eviction telemetry
//! - Automatic cleanup of failed single-store `FasterKv` & standalone `ColdStore` checkpoint dirs
//! - Explicit `prune_checkpoints_except` on `FasterKv` and `ColdStore` (including in-flight safety)

use rasterkv::device::{Device, ReadCallback, WriteCallback};
use rasterkv::{
    ColdStore, DEFAULT_MAX_COMPLETED_SESSIONS, DeleteContext, F2Config, F2Kv, FasterKv, Guid,
    KeyContext, LogConfig, ReadContext, RmwContext, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "raster_ckpt_lifecycle_{name}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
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

#[derive(Clone)]
struct KvOp {
    key: u64,
    value: u64,
    out: Option<u64>,
}

impl KvOp {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: None,
        }
    }
}

// SAFETY: `u64` is a fixed-size key with stable bytes.
unsafe impl KeyContext<u64> for KvOp {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for KvOp {
    fn get(&mut self, value: &AtomicU64) {
        self.out = Some(value.load(Ordering::Relaxed));
    }
}

// SAFETY: writes a complete `AtomicU64`.
unsafe impl UpsertContext<u64, AtomicU64> for KvOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: writes a complete `AtomicU64`.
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
}

// SAFETY: `KvOp` owns a complete `u64` key.
unsafe impl DeleteContext<u64> for KvOp {}

fn small_log() -> LogConfig {
    LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    }
}

fn small_f2_config(root: &Path, max_completed_sessions: usize) -> F2Config {
    let mut cfg = F2Config::new(root);
    cfg.hot_index_buckets = 256;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = small_log();
    cfg.cold_log = small_log();
    cfg.cold_index_log = small_log();
    cfg.device.segment_bits = 14;
    cfg.device.io_threads = 2;
    cfg.max_completed_sessions = max_completed_sessions;
    cfg
}

fn count_guid_dirs(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| {
            e.file_type().is_ok_and(|k| k.is_dir())
                && e.file_name()
                    .to_str()
                    .and_then(Guid::parse)
                    .is_some_and(|g| g.to_string() == e.file_name().to_string_lossy())
        })
        .count()
}

/// In-memory controllable device supporting failure injection and write gating.
#[derive(Default)]
struct GatedMemoryDevice {
    data: Mutex<Vec<u8>>,
    fail_write: AtomicBool,
    fail_sync: AtomicBool,
    gate_writes: AtomicBool,
    gate_state: (Mutex<(bool, bool)>, Condvar), // (entered, released)
}

impl GatedMemoryDevice {
    fn arm_write_gate(&self) {
        let mut st = self.gate_state.0.lock().unwrap();
        *st = (false, false);
        self.gate_writes.store(true, Ordering::Release);
    }

    fn wait_until_write_gated(&self) {
        let mut st = self.gate_state.0.lock().unwrap();
        while !st.0 {
            st = self.gate_state.1.wait(st).unwrap();
        }
    }

    fn release_write_gate(&self) {
        self.gate_writes.store(false, Ordering::Release);
        let mut st = self.gate_state.0.lock().unwrap();
        st.1 = true;
        self.gate_state.1.notify_all();
    }
}

impl Device for GatedMemoryDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        if self.fail_write.load(Ordering::Acquire) {
            done(Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "injected write failure",
            )));
            return;
        }
        // SAFETY: caller guarantees `data..data + len` is valid until `done` runs.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) }.to_vec();
        {
            let mut buf = self.data.lock().unwrap();
            let end = offset as usize + len;
            if buf.len() < end {
                buf.resize(end, 0);
            }
            buf[offset as usize..end].copy_from_slice(&bytes);
        }
        if self.gate_writes.load(Ordering::Acquire) {
            let mut st = self.gate_state.0.lock().unwrap();
            st.0 = true;
            self.gate_state.1.notify_all();
            while !st.1 && self.gate_writes.load(Ordering::Acquire) {
                st = self.gate_state.1.wait(st).unwrap();
            }
        }
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let buf = self.data.lock().unwrap();
        let start = offset as usize;
        let mut out = vec![0u8; len];
        if start < buf.len() {
            let avail = (buf.len() - start).min(len);
            out[..avail].copy_from_slice(&buf[start..start + avail]);
        }
        done(Ok(out));
    }

    fn sync(&self) -> io::Result<()> {
        if self.fail_sync.load(Ordering::Acquire) {
            Err(io::Error::other("injected sync failure"))
        } else {
            Ok(())
        }
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        done(offset);
    }
}

#[test]
fn f2_unresumed_recovered_sessions_survive_quiescent_and_concurrent_checkpoints() {
    let dir = TempDir::new("f2_resumable_carry");
    let guid_a = Guid::new();
    let guid_b = Guid::new();
    let guid_c = Guid::new();
    let guid_d = Guid::new();

    // Generation 1: create sessions A (serial 10), B (serial 20), C (serial 30).
    let tok1 = {
        let mut store = F2Kv::<u64, AtomicU64>::open(small_f2_config(dir.path(), 16)).unwrap();
        for (guid, key, serial) in [(guid_a, 1, 10), (guid_b, 2, 20), (guid_c, 3, 30)] {
            let mut s = store.try_start_session_with_guid(guid).unwrap();
            let mut op = KvOp::new(key, serial);
            assert_eq!(s.upsert(&mut op, serial), Status::Ok);
        }
        store.checkpoint().unwrap()
    };

    // Recover Gen 1, keep A untouched, resume B -> serial 25, start fresh guid C -> serial 5,
    // run quiescent checkpoint (Gen 2), then concurrent checkpoint_async with active D (serial 40) (Gen 3).
    let (tok2, tok3) = {
        let mut store = F2Kv::<u64, AtomicU64>::open(small_f2_config(dir.path(), 16)).unwrap();
        let recovered = store.recover(tok1).unwrap();
        assert_eq!(recovered.len(), 3);
        assert!(recovered.contains(&guid_a));
        assert!(recovered.contains(&guid_b));
        assert!(recovered.contains(&guid_c));

        // Resume B and advance it to serial 25.
        {
            let (mut sb, serial) = store.continue_session(guid_b).unwrap();
            assert_eq!(serial, 20);
            let mut op = KvOp::new(2, 25);
            assert_eq!(sb.upsert(&mut op, 25), Status::Ok);
        }
        // Start a brand-new session with guid_c (without calling continue_session)
        // at serial 5 so it supersedes stale pre-recovery serial 30.
        {
            let mut sc = store.try_start_session_with_guid(guid_c).unwrap();
            let mut op = KvOp::new(3, 5);
            assert_eq!(sc.upsert(&mut op, 5), Status::Ok);
        }

        // Gen 2: quiescent checkpoint carries forward un-resumed A (10) alongside
        // epoch-completed B (25) and superseded C (5), then clears completed.
        let tok2 = store.checkpoint().unwrap();

        // Gen 3: concurrent checkpoint_async while D is active at serial 40.
        // A is STILL un-resumed and must survive across Gen 3 as well.
        let mut sd = store.try_start_session_with_guid(guid_d).unwrap();
        let mut op = KvOp::new(4, 40);
        assert_eq!(sd.upsert(&mut op, 40), Status::Ok);

        let done = Arc::new(Mutex::new(None));
        let done_cb = done.clone();
        let tok3 = store
            .checkpoint_async(
                false,
                Some(Arc::new(move |status, serial| {
                    *done_cb.lock().unwrap() = Some((status, serial));
                })),
            )
            .unwrap();
        while done.lock().unwrap().is_none() {
            sd.complete_pending(false);
            std::thread::yield_now();
        }
        assert_eq!(*done.lock().unwrap(), Some((Status::Ok, 40)));
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        drop(sd);

        // Even before reopening, A must still be resumable via continue_session on this live store,
        // while C (superseded) must NOT be resumable via continue_session.
        assert!(store.continue_session(guid_c).is_none());
        let (sa, serial_a) = store.continue_session(guid_a).unwrap();
        assert_eq!(serial_a, 10);
        drop(sa);

        (tok2, tok3)
    };

    // Reopen fresh instance from Gen 3 (current): A (carried across Gen 2 & Gen 3) + D (active in Gen 3).
    {
        let mut store = F2Kv::<u64, AtomicU64>::open(small_f2_config(dir.path(), 16)).unwrap();
        assert_eq!(store.latest_checkpoint().unwrap(), tok3);
        let recovered = store.recover(tok3).unwrap();
        assert_eq!(recovered.len(), 2);

        let mut serials = HashMap::new();
        for guid in [guid_a, guid_d] {
            let (s, serial) = store.continue_session(guid).unwrap();
            serials.insert(guid, serial);
            drop(s);
        }
        assert_eq!(serials[&guid_a], 10);
        assert_eq!(serials[&guid_d], 40);
        assert!(store.continue_session(guid_c).is_none());
    }

    // Reopen fresh instance from Gen 2 (retained previous): A (10), B (25), C (5 — superseded 30).
    {
        let mut store = F2Kv::<u64, AtomicU64>::open(small_f2_config(dir.path(), 16)).unwrap();
        let recovered = store.recover(tok2).unwrap();
        assert_eq!(recovered.len(), 3);

        let mut serials = HashMap::new();
        for guid in [guid_a, guid_b, guid_c] {
            let (s, serial) = store.continue_session(guid).unwrap();
            serials.insert(guid, serial);
            drop(s);
        }
        assert_eq!(serials[&guid_a], 10);
        assert_eq!(serials[&guid_b], 25);
        assert_eq!(serials[&guid_c], 5);
    }
}

#[test]
fn f2_max_completed_sessions_and_eviction_telemetry() {
    // Verify TOML default and custom `max_completed_sessions`.
    let base_toml = r#"
[f2]
filepath = "/tmp/f2_max_sess"
[f2.hot]
filepath = "hot"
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
"#;
    let default_cfg = F2Config::from_toml_str(base_toml).unwrap();
    assert_eq!(
        default_cfg.max_completed_sessions,
        DEFAULT_MAX_COMPLETED_SESSIONS
    );
    let custom_cfg =
        F2Config::from_toml_str(&base_toml.replace("[f2]\n", "[f2]\nmax_completed_sessions = 3\n"))
            .unwrap();
    assert_eq!(custom_cfg.max_completed_sessions, 3);

    // Open F2Kv with max_completed_sessions = 3.
    let dir = TempDir::new("f2_evict_telemetry");
    let guids: Vec<Guid> = (0..6).map(|_| Guid::new()).collect();
    let tok = {
        let store = F2Kv::<u64, AtomicU64>::open(small_f2_config(dir.path(), 3)).unwrap();
        assert_eq!(store.session_history_evictions(), 0);

        // Complete 5 short-lived sessions -> 2 oldest evicted during `record()`.
        for (idx, &guid) in guids[..5].iter().enumerate() {
            let mut s = store.try_start_session_with_guid(guid).unwrap();
            let mut op = KvOp::new(idx as u64 + 1, idx as u64 + 100);
            assert_eq!(s.upsert(&mut op, idx as u64 + 1), Status::Ok);
        }
        assert_eq!(store.session_history_evictions(), 2);

        #[cfg(feature = "stats")]
        {
            assert_eq!(store.stats().session_history_evictions, 2);
            // reset_stats() must NOT wipe the unconditional eviction counter.
            store.reset_stats();
            assert_eq!(store.session_history_evictions(), 2);
            assert_eq!(store.stats().session_history_evictions, 2);
        }

        // Start a 6th active session and run concurrent checkpoint_async.
        // Cap is 3: active guids[5] + 2 newest completed (guids[4], guids[3]) survive;
        // guids[2] is evicted at checkpoint publication -> total evictions = 3.
        let mut active = store.try_start_session_with_guid(guids[5]).unwrap();
        let mut op = KvOp::new(6, 106);
        assert_eq!(active.upsert(&mut op, 6), Status::Ok);

        let done = Arc::new(Mutex::new(None));
        let done_cb = done.clone();
        let tok = store
            .checkpoint_async(
                false,
                Some(Arc::new(move |status, serial| {
                    *done_cb.lock().unwrap() = Some((status, serial));
                })),
            )
            .unwrap();
        while done.lock().unwrap().is_none() {
            active.complete_pending(false);
            std::thread::yield_now();
        }
        assert_eq!(*done.lock().unwrap(), Some((Status::Ok, 6)));
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        assert_eq!(store.session_history_evictions(), 3);
        drop(active);
        tok
    };

    // Recover and confirm active guids[5] + newest completed guids[3], guids[4] survived.
    let mut reopened = F2Kv::<u64, AtomicU64>::open(small_f2_config(dir.path(), 3)).unwrap();
    let recovered = reopened.recover(tok).unwrap();
    assert_eq!(recovered.len(), 3);
    assert!(recovered.contains(&guids[5]));
    assert!(recovered.contains(&guids[4]));
    assert!(recovered.contains(&guids[3]));
    assert!(!recovered.contains(&guids[2]));
}

#[test]
fn single_store_failed_checkpoints_cleanup_token_dirs() {
    let dir = TempDir::new("single_failed_cleanup");
    let ckpt_dir = dir.path().join("checkpoints");
    let dev = Arc::new(GatedMemoryDevice::default());

    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 256,
            checkpoint_dir: Some(ckpt_dir.clone()),
            log: small_log(),
            ..StoreConfig::default()
        },
        dev.clone(),
    );

    let mut session = store.start_session();
    for k in 1..=20u64 {
        let mut op = KvOp::new(k, k * 10);
        assert_eq!(session.upsert(&mut op, k), Status::Ok);
    }

    // 1) Sync failure must auto-remove both index-checkpoints/<tok> and cpr-checkpoints/<tok>.
    dev.fail_sync.store(true, Ordering::Release);
    let cb_status = Arc::new(Mutex::new(None));
    let cb_clone = cb_status.clone();
    let fail_tok1 = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *cb_clone.lock().unwrap() = Some(status);
            })),
        )
        .unwrap();
    while cb_status.lock().unwrap().is_none() {
        session.complete_pending(false);
    }
    assert_eq!(*cb_status.lock().unwrap(), Some(Status::IoError));
    assert!(
        !ckpt_dir
            .join("index-checkpoints")
            .join(fail_tok1.to_string())
            .exists(),
        "failed checkpoint index dir must be auto-removed"
    );
    assert!(
        !ckpt_dir
            .join("cpr-checkpoints")
            .join(fail_tok1.to_string())
            .exists(),
        "failed checkpoint log dir must be auto-removed"
    );

    // 2) Hybrid log flush failure must auto-remove both dirs too.
    dev.fail_sync.store(false, Ordering::Release);
    dev.fail_write.store(true, Ordering::Release);
    let mut extra = KvOp::new(999, 999);
    assert_eq!(session.upsert(&mut extra, 21), Status::Ok);

    let cb_status2 = Arc::new(Mutex::new(None));
    let cb_clone2 = cb_status2.clone();
    let fail_tok2 = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *cb_clone2.lock().unwrap() = Some(status);
            })),
        )
        .unwrap();
    while cb_status2.lock().unwrap().is_none() {
        session.complete_pending(false);
    }
    assert_eq!(*cb_status2.lock().unwrap(), Some(Status::IoError));
    assert_eq!(count_guid_dirs(&ckpt_dir.join("index-checkpoints")), 0);
    assert_eq!(count_guid_dirs(&ckpt_dir.join("cpr-checkpoints")), 0);
    assert!(
        !ckpt_dir
            .join("cpr-checkpoints")
            .join(fail_tok2.to_string())
            .exists()
    );

    // 3) Split checkpoint_index creates only index-checkpoints/<tok> (no orphan cpr-checkpoints/<tok>).
    dev.fail_write.store(false, Ordering::Release);
    let idx_status = Arc::new(Mutex::new(None));
    let idx_clone = idx_status.clone();
    let idx_tok = store
        .checkpoint_index(Some(Box::new(move |status| {
            *idx_clone.lock().unwrap() = Some(status);
        })))
        .unwrap();
    while idx_status.lock().unwrap().is_none() {
        session.complete_pending(false);
    }
    assert_eq!(*idx_status.lock().unwrap(), Some(Status::Ok));
    assert!(
        ckpt_dir
            .join("index-checkpoints")
            .join(idx_tok.to_string())
            .is_dir()
    );
    assert!(
        !ckpt_dir
            .join("cpr-checkpoints")
            .join(idx_tok.to_string())
            .exists()
    );

    drop(session);
    drop(store);
}

#[test]
fn split_checkpoint_write_errors_release_the_store_and_only_remove_failed_tokens() {
    use std::time::Duration;

    let dir = TempDir::new("split_checkpoint_failure");
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 256,
            checkpoint_dir: Some(dir.path().to_owned()),
            log: small_log(),
            ..StoreConfig::default()
        },
        Arc::new(GatedMemoryDevice::default()),
    );
    let mut session = store.start_session();
    assert_eq!(session.upsert(&mut KvOp::new(1, 10), 7), Status::Ok);
    let wait = Some(Duration::from_secs(5));
    let previous = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending_wait(wait));
    let index = dir.path().join("index-checkpoints");
    let log = dir.path().join("cpr-checkpoints");
    let results = Arc::new(Mutex::new(Vec::new()));
    let callback = results.clone();
    let token = store
        .checkpoint_index(Some(Box::new(move |status| {
            callback.lock().unwrap().push((status, 0));
        })))
        .unwrap();
    let failed_index = index.join(token.to_string());
    assert_eq!(
        session.compact(store.begin_address(), true, 1, false),
        Err(Status::Aborted)
    );
    std::fs::create_dir(failed_index.join("ht.dat")).unwrap();
    assert!(session.complete_pending_wait(wait));
    assert_eq!(*results.lock().unwrap(), [(Status::IoError, 0)]);
    assert!(!failed_index.exists());

    let callback = results.clone();
    let token = store
        .checkpoint_hybrid_log(Some(Arc::new(move |status, serial| {
            callback.lock().unwrap().push((status, serial));
        })))
        .unwrap();
    let failed_log = log.join(token.to_string());
    std::fs::create_dir(failed_log.join(format!("{}.dat", session.guid()))).unwrap();
    assert!(session.complete_pending_wait(wait));
    assert_eq!(
        *results.lock().unwrap(),
        [(Status::IoError, 0), (Status::IoError, 7)]
    );
    assert!(!failed_log.exists());

    let retry = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending_wait(wait));
    for token in [previous, retry] {
        assert!(index.join(token.to_string()).join("info.dat").is_file());
        assert!(log.join(token.to_string()).join("info.dat").is_file());
    }
}

#[test]
fn single_store_prune_checkpoints_except_and_in_flight_protection() {
    let dir = TempDir::new("single_prune");
    let ckpt_dir = dir.path().join("checkpoints");
    let dev = Arc::new(GatedMemoryDevice::default());

    let store = Arc::new(FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 256,
            checkpoint_dir: Some(ckpt_dir.clone()),
            log: small_log(),
            ..StoreConfig::default()
        },
        dev.clone(),
    ));

    let run_ckpt = |session: &mut rasterkv::Session<'_, u64, AtomicU64>| -> Guid {
        let done = Arc::new(Mutex::new(None));
        let done_cb = done.clone();
        let tok = store
            .checkpoint(
                None,
                Some(Arc::new(move |status, _| {
                    *done_cb.lock().unwrap() = Some(status);
                })),
            )
            .unwrap();
        while done.lock().unwrap().is_none() {
            session.complete_pending(false);
        }
        assert_eq!(*done.lock().unwrap(), Some(Status::Ok));
        tok
    };

    let mut session = store.start_session();
    let mut tokens = Vec::new();
    for round in 1..=3u64 {
        let mut op = KvOp::new(round, round * 100);
        assert_eq!(session.upsert(&mut op, round), Status::Ok);
        tokens.push(run_ckpt(&mut session));
    }

    // Plant non-GUID entries that pruning must ignore.
    let keep_file = ckpt_dir.join("index-checkpoints").join("README.txt");
    let keep_subdir = ckpt_dir.join("cpr-checkpoints").join("not-a-guid");
    std::fs::write(&keep_file, b"keep").unwrap();
    std::fs::create_dir_all(&keep_subdir).unwrap();

    // Prune all except the latest token (tokens[2]).
    let pruned = store.prune_checkpoints_except(&[tokens[2]]).unwrap();
    assert_eq!(pruned, 2);
    assert_eq!(count_guid_dirs(&ckpt_dir.join("index-checkpoints")), 1);
    assert_eq!(count_guid_dirs(&ckpt_dir.join("cpr-checkpoints")), 1);
    assert!(keep_file.exists());
    assert!(keep_subdir.is_dir());

    // Start a 4th checkpoint whose log flush blocks in GatedMemoryDevice, and call
    // `prune_checkpoints_except(&[tokens[2]])` concurrently while tok4 is in flight.
    let mut op4 = KvOp::new(4, 400);
    assert_eq!(session.upsert(&mut op4, 4), Status::Ok);
    dev.arm_write_gate();

    let done4 = Arc::new(Mutex::new(None));
    let done4_cb = done4.clone();
    let tok4 = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *done4_cb.lock().unwrap() = Some(status);
            })),
        )
        .unwrap();

    let pruner_store = store.clone();
    let pruner_dev = dev.clone();
    let keep_tok = tokens[2];
    let pruner = std::thread::spawn(move || {
        pruner_dev.wait_until_write_gated();
        let removed = pruner_store.prune_checkpoints_except(&[keep_tok]).unwrap();
        assert_eq!(removed, 0, "in-flight checkpoint must never be pruned");
        pruner_dev.release_write_gate();
    });

    while done4.lock().unwrap().is_none() {
        session.complete_pending(false);
        std::thread::yield_now();
    }
    pruner.join().unwrap();
    assert_eq!(*done4.lock().unwrap(), Some(Status::Ok));
    assert!(
        ckpt_dir
            .join("cpr-checkpoints")
            .join(tok4.to_string())
            .join("info.dat")
            .exists()
    );

    drop(session);
    drop(store);

    // Recover from tok4 on a fresh store sharing the same in-memory device.
    let mut recovered = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 256,
            checkpoint_dir: Some(ckpt_dir),
            log: small_log(),
            ..StoreConfig::default()
        },
        dev,
    );
    recovered.recover(tok4, tok4).unwrap();
    let mut rs = recovered.start_session();
    let mut r = KvOp::new(4, 0);
    assert_eq!(rs.read(&mut r, 1), Status::Ok);
    assert_eq!(r.out, Some(400));
}

#[test]
fn cold_store_prune_checkpoints_except_and_corrupt_token_guard() {
    let dir = TempDir::new("cold_prune");
    let mut cold = ColdStore::<u64, AtomicU64>::open(
        dir.path(),
        rasterkv::ColdStoreConfig {
            index_buckets: 256,
            index_log: small_log(),
            data_log: small_log(),
            ..Default::default()
        },
    )
    .unwrap();

    let mut tokens = Vec::new();
    for round in 1..=3u64 {
        {
            let mut s = cold.try_start_session().unwrap();
            let mut op = KvOp::new(round, round * 11);
            assert_eq!(s.upsert(&mut op, round), Status::Ok);
            s.complete_pending(true);
        }
        tokens.push(cold.checkpoint().unwrap());
    }

    let data_idx_dir = dir.path().join("index-checkpoints");
    let index_idx_dir = dir.path().join("cold-index/index-checkpoints");
    assert_eq!(count_guid_dirs(&data_idx_dir), 3);
    assert_eq!(count_guid_dirs(&index_idx_dir), 3);

    // Keep only tokens[2]: removes 2 data tokens + 2 paired index tokens = 4.
    let removed = cold.prune_checkpoints_except(&[tokens[2]]).unwrap();
    assert_eq!(removed, 4);
    assert_eq!(count_guid_dirs(&data_idx_dir), 1);
    assert_eq!(count_guid_dirs(&index_idx_dir), 1);

    // Verify kept checkpoint recovers cleanly.
    drop(cold);
    let mut reopened = ColdStore::<u64, AtomicU64>::open(
        dir.path(),
        rasterkv::ColdStoreConfig {
            index_buckets: 256,
            index_log: small_log(),
            data_log: small_log(),
            ..Default::default()
        },
    )
    .unwrap();
    reopened.recover(tokens[2]).unwrap();
    {
        let mut s = reopened.try_start_session().unwrap();
        let mut r = KvOp::new(3, 0);
        assert_eq!(s.read(&mut r, 10), Status::Ok);
        assert_eq!(r.out, Some(33));
    }

    // Corrupting `cold-index-token` OR missing paired cold-index dir must fail pruning
    // with InvalidData BEFORE deleting the kept checkpoint directory.
    let token_file = data_idx_dir
        .join(tokens[2].to_string())
        .join("cold-index-token");
    std::fs::write(&token_file, b"corrupt").unwrap();
    let err = reopened.prune_checkpoints_except(&[tokens[2]]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(count_guid_dirs(&index_idx_dir), 1);

    std::fs::remove_file(&token_file).unwrap();
    let ci_cpr_dir = dir
        .path()
        .join("cold-index/cpr-checkpoints")
        .join(tokens[2].to_string());
    std::fs::remove_dir_all(&ci_cpr_dir).unwrap();
    let err = reopened.prune_checkpoints_except(&[tokens[2]]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(count_guid_dirs(&data_idx_dir), 1);
}
