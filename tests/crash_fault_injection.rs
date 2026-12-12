//! Crash, power-loss, torn-write, subprocess SIGKILL, and decoder fuzz-smoke
//! fault-injection tests (Issue #46).

use rasterkv::device::{Device, ReadCallback, WriteCallback};
use rasterkv::fuzz_support::{
    fuzz_checkpoint_metadata, fuzz_index_ht, fuzz_record_page, fuzz_toml_config,
};
use rasterkv::inspect::inspect_path;
use rasterkv::{
    BytesRead, BytesUpsert, ColdStore, ColdStoreConfig, F2CheckpointPhase, F2Config, F2Kv,
    FasterKv, Guid, KeyContext, LogConfig, ReadContext, SpanByte, SpanByteKey, Status, StoreConfig,
    UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SECTOR_SIZE: usize = 512;

const SMALL_LOG: LogConfig = LogConfig {
    page_bits: 12,
    memory_pages: 4,
    mutable_fraction: 0.5,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("raster-t46-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Ensures spawned worker processes are always killed and reaped on panic or
/// early return (declared AFTER `TempDir` so Windows unlocks files first).
struct KillOnDrop(Option<Child>);

impl KillOnDrop {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn child_mut(&mut self) -> &mut Child {
        self.0.as_mut().expect("child still owned")
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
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

// SAFETY: Fixed-size integer key owned by the context.
unsafe impl KeyContext<u64> for U64Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, u64> for U64Op {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size `u64` value fully initialized in `put`.
unsafe impl UpsertContext<u64, u64> for U64Op {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// ---------------------------------------------------------------------------
// Part A: Deterministic Power-Loss / Reordered / Torn-Write Device Harness
// ---------------------------------------------------------------------------

struct PowerLossState {
    /// Durable 512-byte sectors committed by `sync()`, keyed by sector index.
    durable: BTreeMap<u64, [u8; SECTOR_SIZE]>,
    /// Un-synced volatile sector writes recorded in chronological order.
    volatile: Vec<(u64, [u8; SECTOR_SIZE])>,
}

/// Deterministic write-back block device modeling volatile disk caches,
/// out-of-order sector commits, torn 512-byte sector writes, and write I/O
/// failure injection.
struct PowerLossDevice {
    state: Mutex<PowerLossState>,
    /// When `Some(n)`, `write_async` fails once `writes_seen >= n`.
    fail_after_writes: AtomicUsize,
    writes_seen: AtomicUsize,
}

impl PowerLossDevice {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PowerLossState {
                durable: BTreeMap::new(),
                volatile: Vec::new(),
            }),
            fail_after_writes: AtomicUsize::new(usize::MAX),
            writes_seen: AtomicUsize::new(0),
        })
    }

    fn from_durable(durable: BTreeMap<u64, [u8; SECTOR_SIZE]>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PowerLossState {
                durable,
                volatile: Vec::new(),
            }),
            fail_after_writes: AtomicUsize::new(usize::MAX),
            writes_seen: AtomicUsize::new(0),
        })
    }

    fn set_fail_after_writes(&self, limit: usize) {
        self.writes_seen.store(0, Ordering::Release);
        self.fail_after_writes.store(limit, Ordering::Release);
    }

    fn volatile_len(&self) -> usize {
        self.state.lock().unwrap().volatile.len()
    }

    fn durable_max_sector(&self) -> Option<u64> {
        self.state
            .lock()
            .unwrap()
            .durable
            .keys()
            .next_back()
            .copied()
    }

    /// Simulates power loss that discards every un-synced volatile sector write.
    fn crash_drop_unsynced(&self) -> Arc<Self> {
        let state = self.state.lock().unwrap();
        Self::from_durable(state.durable.clone())
    }

    /// Simulates power loss that commits a deterministic out-of-order subset of
    /// volatile sectors strictly after `min_sector` (e.g. post-checkpoint log
    /// sectors) and drops all other volatile sectors.
    fn crash_reordered_subset(&self, min_sector: u64, seed: u64) -> Arc<Self> {
        let state = self.state.lock().unwrap();
        let mut durable = state.durable.clone();
        let mut rng = seed ^ 0x9E37_79B9_7F4A_7C15;
        for &(sec, bytes) in state.volatile.iter().rev() {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            if sec > min_sector && (rng & 1) == 0 {
                durable.insert(sec, bytes);
            }
        }
        Self::from_durable(durable)
    }

    /// Simulates power loss with a torn 512-byte sector write (first 256 bytes
    /// written, second 256 bytes corrupted with `0xA5`) strictly past
    /// `min_sector`.
    fn crash_torn_sector_after(&self, min_sector: u64) -> Arc<Self> {
        let state = self.state.lock().unwrap();
        let mut durable = state.durable.clone();
        let &(sec, mut bytes) = state
            .volatile
            .iter()
            .find(|&&(sec, _)| sec > min_sector)
            .expect("expected at least one volatile sector strictly past min_sector");
        bytes[256..].fill(0xA5);
        durable.insert(sec, bytes);
        Self::from_durable(durable)
    }

    /// Simulates power loss that truncates the durable log by dropping all
    /// sectors at or above `keep_below_sector` (triggers `UnexpectedEof`).
    fn crash_truncate_durable_at(&self, keep_below_sector: u64) -> Arc<Self> {
        let state = self.state.lock().unwrap();
        let durable = state
            .durable
            .iter()
            .filter(|&(&sec, _)| sec < keep_below_sector)
            .map(|(&sec, &bytes)| (sec, bytes))
            .collect();
        Self::from_durable(durable)
    }

    /// Simulates a torn sector directly inside the durable checkpointed image.
    fn crash_corrupt_durable_sector(&self, sector: u64) -> Arc<Self> {
        let state = self.state.lock().unwrap();
        let mut durable = state.durable.clone();
        let entry = durable.entry(sector).or_insert([0u8; SECTOR_SIZE]);
        entry[256..].fill(0xFF);
        Self::from_durable(durable)
    }

    fn effective_sector(state: &PowerLossState, sec: u64) -> Option<[u8; SECTOR_SIZE]> {
        for &(vsec, bytes) in state.volatile.iter().rev() {
            if vsec == sec {
                return Some(bytes);
            }
        }
        state.durable.get(&sec).copied()
    }

    fn effective_end_byte(state: &PowerLossState) -> u64 {
        let max_durable = state.durable.keys().next_back().copied();
        let max_volatile = state.volatile.iter().map(|&(s, _)| s).max();
        match (max_durable, max_volatile) {
            (Some(a), Some(b)) => a
                .max(b)
                .checked_add(1)
                .and_then(|n| n.checked_mul(SECTOR_SIZE as u64))
                .unwrap_or(u64::MAX),
            (Some(a), None) | (None, Some(a)) => a
                .checked_add(1)
                .and_then(|n| n.checked_mul(SECTOR_SIZE as u64))
                .unwrap_or(u64::MAX),
            (None, None) => 0,
        }
    }
}

impl Device for PowerLossDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        let seen = self.writes_seen.fetch_add(1, Ordering::AcqRel);
        if seen >= self.fail_after_writes.load(Ordering::Acquire) {
            done(Err(io::Error::other("injected power-loss write failure")));
            return;
        }
        if len == 0 {
            done(Ok(()));
            return;
        }
        if offset.checked_add(len as u64).is_none() {
            done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "write offset overflow on PowerLossDevice",
            )));
            return;
        }
        // SAFETY: `len > 0` and caller guarantees `data..data + len` is valid until `done` runs.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        let mut state = self.state.lock().unwrap();
        let mut pos = 0usize;
        while pos < len {
            let abs = offset + pos as u64;
            let sec = abs / SECTOR_SIZE as u64;
            let in_sec = (abs % SECTOR_SIZE as u64) as usize;
            let take = (SECTOR_SIZE - in_sec).min(len - pos);
            let mut sector = Self::effective_sector(&state, sec).unwrap_or([0u8; SECTOR_SIZE]);
            sector[in_sec..in_sec + take].copy_from_slice(&bytes[pos..pos + take]);
            state.volatile.push((sec, sector));
            pos += take;
        }
        drop(state);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let state = self.state.lock().unwrap();
        let end = Self::effective_end_byte(&state);
        if offset.saturating_add(len as u64) > end {
            drop(state);
            done(Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond written sectors on PowerLossDevice",
            )));
            return;
        }
        let mut out = vec![0u8; len];
        let mut pos = 0usize;
        while pos < len {
            let abs = offset + pos as u64;
            let sec = abs / SECTOR_SIZE as u64;
            let in_sec = (abs % SECTOR_SIZE as u64) as usize;
            let take = (SECTOR_SIZE - in_sec).min(len - pos);
            if let Some(sector) = Self::effective_sector(&state, sec) {
                out[pos..pos + take].copy_from_slice(&sector[in_sec..in_sec + take]);
            }
            pos += take;
        }
        drop(state);
        done(Ok(out));
    }

    fn sync(&self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let drained = std::mem::take(&mut state.volatile);
        for (sec, bytes) in drained {
            state.durable.insert(sec, bytes);
        }
        Ok(())
    }
}

fn run_checkpoint_sync<K: rasterkv::Key, V: rasterkv::Value>(
    store: &FasterKv<K, V>,
    session: &mut rasterkv::Session<'_, K, V>,
) -> Result<Guid, Status> {
    let result = Arc::new(Mutex::new(None));
    let out = result.clone();
    let token = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *out.lock().unwrap() = Some(status);
            })),
        )
        .ok_or(Status::Aborted)?;
    assert!(session.complete_pending_wait(Some(Duration::from_secs(10))));
    match result.lock().unwrap().unwrap_or(Status::IoError) {
        Status::Ok => Ok(token),
        err => Err(err),
    }
}

fn read_u64(session: &mut rasterkv::Session<'_, u64, u64>, key: u64, serial: u64) -> (Status, u64) {
    let mut op = U64Op::new(key, 0);
    let out = op.out.clone();
    let st = session.read(&mut op, serial);
    if st == Status::Pending {
        assert!(session.complete_pending_wait(Some(Duration::from_secs(5))));
        out.get().expect("pending read callback")
    } else {
        (st, op.value)
    }
}

#[test]
fn power_loss_drop_unsynced_and_reordered_writes_preserve_checkpoint_u64() {
    let dir = TempDir::new("pl-u64");
    let ckpt_dir = dir.path().join("ckpt");
    let dev = PowerLossDevice::new();
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir.clone()),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        dev.clone(),
    );

    let (token, guid, ckpt_max_sector) = {
        let mut s = store.start_session();
        let guid = s.guid();
        for k in 0..600u64 {
            let mut op = U64Op::new(k, k * 100);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        let token = run_checkpoint_sync(&store, &mut s).expect("checkpoint 1");
        let ckpt_max_sector = dev
            .durable_max_sector()
            .expect("durable sectors after ckpt");

        // Post-checkpoint writes spill into volatile (un-synced) sectors.
        for k in 600..1200u64 {
            let mut op = U64Op::new(k, k * 100);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        assert!(dev.volatile_len() > 0, "expected un-synced volatile writes");
        (token, guid, ckpt_max_sector)
    };
    drop(store);

    // Recover across 3 simulated crash images: drop-all, reordered-subset, torn post-ckpt sector.
    for (label, crashed_dev) in [
        ("drop_unsynced", dev.crash_drop_unsynced()),
        (
            "reordered_subset",
            dev.crash_reordered_subset(ckpt_max_sector, 42),
        ),
        (
            "torn_post_ckpt_sector",
            dev.crash_torn_sector_after(ckpt_max_sector),
        ),
    ] {
        let mut recovered = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                checkpoint_dir: Some(ckpt_dir.clone()),
                index_buckets: 1024,
                log: SMALL_LOG,
                ..StoreConfig::default()
            },
            crashed_dev,
        );
        let info = recovered
            .recover(token, token)
            .unwrap_or_else(|e| panic!("{label}: recovery failed: {e:?}"));
        assert!(info.sessions.contains(&guid));
        let (mut s, persisted_serial) = recovered.continue_session(guid).unwrap();
        assert_eq!(persisted_serial, 600);
        for k in 0..600u64 {
            let (st, val) = read_u64(&mut s, k, 2000 + k);
            assert_eq!((st, val), (Status::Ok, k * 100), "{label}: key {k}");
        }
        // Post-checkpoint un-synced key must not exist.
        let (st, _) = read_u64(&mut s, 1199, 5000);
        assert_eq!(st, Status::NotFound, "{label}: post-ckpt key leaked");
    }
}

#[test]
fn power_loss_torn_post_checkpoint_sector_preserves_variable_length_checkpoint() {
    let dir = TempDir::new("pl-span");
    let ckpt_dir = dir.path().join("ckpt");
    let dev = PowerLossDevice::new();
    let store = FasterKv::<SpanByteKey, SpanByte>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir.clone()),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        dev.clone(),
    );

    let (token, guid, ckpt_max_sector) = {
        let mut s = store.start_session();
        let guid = s.guid();
        for i in 0..300u64 {
            let key = format!("key-{i:04}");
            let val = format!("val-payload-{i:04}-{}", "x".repeat((i % 32) as usize));
            let mut up = BytesUpsert::<SpanByte>::new(key.as_bytes(), val.as_bytes());
            assert_eq!(s.upsert(&mut up, i + 1), Status::Ok);
            if i % 32 == 0 {
                s.refresh();
            }
        }
        let token = run_checkpoint_sync(&store, &mut s).expect("span checkpoint");
        let ckpt_max_sector = dev.durable_max_sector().expect("durable sectors");
        for i in 300..700u64 {
            let key = format!("key-{i:04}");
            let val = format!("unsynced-{i:04}-{}", "y".repeat(40));
            let mut up = BytesUpsert::<SpanByte>::new(key.as_bytes(), val.as_bytes());
            assert_eq!(s.upsert(&mut up, i + 1), Status::Ok);
            if i % 32 == 0 {
                s.refresh();
            }
        }
        (token, guid, ckpt_max_sector)
    };
    drop(store);

    let crashed = dev.crash_torn_sector_after(ckpt_max_sector);
    let mut recovered = FasterKv::<SpanByteKey, SpanByte>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        crashed,
    );
    recovered.recover(token, token).expect("span recover");
    let (mut s, persisted_serial) = recovered.continue_session(guid).unwrap();
    assert_eq!(persisted_serial, 300);
    for i in [0u64, 1, 77, 150, 299] {
        let key = format!("key-{i:04}");
        let expected = format!("val-payload-{i:04}-{}", "x".repeat((i % 32) as usize));
        let mut rd = BytesRead::new(key.as_bytes());
        let st = s.read(&mut rd, 1000 + i);
        let got = if st == Status::Pending {
            assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
            rd.result().expect("pending span read").1
        } else {
            assert_eq!(st, Status::Ok);
            rd.bytes().map(|v| v.to_vec())
        };
        assert_eq!(got.as_deref(), Some(expected.as_bytes()));
    }
}

#[test]
fn power_loss_mid_checkpoint_write_failure_preserves_prior_checkpoint() {
    let dir = TempDir::new("pl-fail-ckpt2");
    let ckpt_dir = dir.path().join("ckpt");
    let dev = PowerLossDevice::new();
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir.clone()),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        dev.clone(),
    );

    let (token1, guid) = {
        let mut s = store.start_session();
        let guid = s.guid();
        for k in 0..400u64 {
            let mut op = U64Op::new(k, k * 5);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        let token1 = run_checkpoint_sync(&store, &mut s).expect("checkpoint 1");

        // Write more keys and inject a device write failure during Checkpoint 2.
        for k in 400..650u64 {
            let mut op = U64Op::new(k, k * 5);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
        }
        dev.set_fail_after_writes(0);
        let err = run_checkpoint_sync(&store, &mut s).unwrap_err();
        assert_eq!(err, Status::IoError);
        (token1, guid)
    };
    drop(store);

    // Offline inspector confirms checkpoint directory has only valid Checkpoint 1.
    let report = inspect_path(&ckpt_dir).unwrap();
    assert!(report.valid, "failed ckpt 2 left corrupt dir: {report:?}");

    // Reopen fresh store on the crashed (unsynced-dropped) device and recover Checkpoint 1.
    let mut recovered = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        dev.crash_drop_unsynced(),
    );
    recovered.recover(token1, token1).expect("recover ckpt 1");
    let (mut s, persisted_serial) = recovered.continue_session(guid).unwrap();
    assert_eq!(persisted_serial, 400);
    for k in [0u64, 10, 200, 399] {
        assert_eq!(read_u64(&mut s, k, 1000 + k), (Status::Ok, k * 5));
    }
}

#[test]
fn power_loss_intra_checkpoint_torn_sector_detected_cleanly() {
    let dir = TempDir::new("pl-intra-torn");
    let ckpt_dir = dir.path().join("ckpt");
    let dev = PowerLossDevice::new();
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir.clone()),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        dev.clone(),
    );
    let token = {
        let mut s = store.start_session();
        for k in 0..450u64 {
            let mut op = U64Op::new(k, k + 1);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        run_checkpoint_sync(&store, &mut s).expect("checkpoint")
    };
    drop(store);

    // 1. Corrupt a sector inside the resident tail page recovered by `validate_page_bytes`.
    let max_sec = dev.durable_max_sector().expect("durable sectors");
    let target_sec = max_sec.saturating_sub(1);
    let torn = dev.crash_corrupt_durable_sector(target_sec);
    let mut recovered = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir.clone()),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        torn,
    );
    let err = recovered.recover(token, token).unwrap_err();
    assert!(
        matches!(err, Status::Corruption | Status::IoError),
        "expected clean Corruption/IoError on torn durable sector, got {err:?}"
    );

    // 2. Truncate the durable log tail (UnexpectedEof) -> recovery fails cleanly.
    let truncated = dev.crash_truncate_durable_at(max_sec);
    let mut recovered_trunc = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            checkpoint_dir: Some(ckpt_dir),
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        truncated,
    );
    let trunc_err = recovered_trunc.recover(token, token).unwrap_err();
    assert!(
        matches!(trunc_err, Status::Corruption | Status::IoError),
        "expected clean Corruption/IoError on truncated durable log, got {trunc_err:?}"
    );
}

// ---------------------------------------------------------------------------
// Part B: Cross-Platform Subprocess SIGKILL (`Child::kill()`) Recovery Suite
// ---------------------------------------------------------------------------

const WORKER_ENV: &str = "RASTER_CRASH_WORKER";
const WORKER_DIR_ENV: &str = "RASTER_CRASH_DIR";

fn spawn_crash_worker(worker_fn: &str, dir: &Path) -> KillOnDrop {
    let exe = std::env::current_exe().expect("current test exe");
    let child = Command::new(exe)
        .args(["--exact", worker_fn, "--nocapture"])
        .env(WORKER_ENV, worker_fn)
        .env(WORKER_DIR_ENV, dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn crash worker");
    KillOnDrop::new(child)
}

struct WorkerStdout {
    rx: std::sync::mpsc::Receiver<Option<String>>,
}

impl WorkerStdout {
    fn from_pipe(stdout: std::process::ChildStdout) -> Self {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => {
                        let _ = tx.send(None);
                        break;
                    }
                    Ok(_) => {
                        if tx.send(Some(line.clone())).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        Self { rx }
    }

    fn wait_for_prefix(&self, prefix: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let rem = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| panic!("timed out waiting for worker sentinel `{prefix}`"));
            match self.rx.recv_timeout(rem) {
                Ok(Some(line)) => {
                    if let Some(rest) = line.trim().strip_prefix(prefix) {
                        return rest.to_string();
                    }
                }
                Ok(None) => panic!("crash worker exited before emitting `{prefix}` sentinel"),
                Err(_) => panic!("timed out waiting for worker sentinel `{prefix}`"),
            }
        }
    }
}

#[test]
fn sigkill_worker_faster_kv() {
    if std::env::var(WORKER_ENV).ok().as_deref() != Some("sigkill_worker_faster_kv") {
        return;
    }
    let root = PathBuf::from(std::env::var(WORKER_DIR_ENV).unwrap());
    let store = FasterKv::<u64, u64>::open(StoreConfig {
        filepath: Some(root.join("log")),
        checkpoint_dir: Some(root.join("ckpt")),
        index_buckets: 1024,
        log: SMALL_LOG,
        ..StoreConfig::default()
    })
    .unwrap();
    let mut s = store.start_session();
    let guid = s.guid();
    for k in 0..500u64 {
        let mut op = U64Op::new(k, k * 13);
        assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
        if k % 64 == 0 {
            s.refresh();
        }
    }
    let token = run_checkpoint_sync(&store, &mut s).unwrap();
    println!("READY {token} {guid}");
    let _ = io::stdout().flush();

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seq = 500u64;
    while Instant::now() < deadline {
        seq += 1;
        let mut op = U64Op::new(10_000 + (seq % 1000), seq);
        let _ = s.upsert(&mut op, seq);
        if seq.is_multiple_of(64) {
            s.refresh();
        }
    }
}

#[test]
fn sigkill_faster_kv_recovery() {
    let dir = TempDir::new("sigkill-faster");
    let mut worker = spawn_crash_worker("sigkill_worker_faster_kv", dir.path());
    let stdout = WorkerStdout::from_pipe(worker.child_mut().stdout.take().unwrap());
    let payload = stdout.wait_for_prefix("READY ");
    let mut parts = payload.split_whitespace();
    let token = Guid::parse(parts.next().unwrap()).unwrap();
    let guid = Guid::parse(parts.next().unwrap()).unwrap();

    // Let live un-checkpointed writes run, then hard-kill (`SIGKILL` / `TerminateProcess`).
    std::thread::sleep(Duration::from_millis(40));
    worker.kill_and_wait();

    assert!(inspect_path(&dir.path().join("ckpt")).unwrap().valid);
    let mut recovered = FasterKv::<u64, u64>::open(StoreConfig {
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        index_buckets: 1024,
        log: SMALL_LOG,
        ..StoreConfig::default()
    })
    .unwrap();
    recovered.recover(token, token).unwrap();
    let (mut s, persisted_serial) = recovered.continue_session(guid).unwrap();
    assert_eq!(persisted_serial, 500);
    for k in [0u64, 1, 123, 350, 499] {
        assert_eq!(read_u64(&mut s, k, 1000 + k), (Status::Ok, k * 13));
    }
}

#[test]
fn sigkill_worker_cold_store() {
    if std::env::var(WORKER_ENV).ok().as_deref() != Some("sigkill_worker_cold_store") {
        return;
    }
    let root = PathBuf::from(std::env::var(WORKER_DIR_ENV).unwrap());
    let mut cs = ColdStore::<u64, u64>::open(
        &root,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: SMALL_LOG,
            data_log: SMALL_LOG,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut s = cs.try_start_session().unwrap();
        for k in 0..300u64 {
            let mut op = U64Op::new(k, k * 17);
            let _ = s.upsert(&mut op, k + 1);
            if k % 64 == 0 {
                assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
            }
        }
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
    }
    let token = cs.checkpoint().unwrap();
    println!("READY {token}");
    let _ = io::stdout().flush();

    let mut s = cs.try_start_session().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seq = 300u64;
    while Instant::now() < deadline {
        seq += 1;
        let mut op = U64Op::new(10_000 + (seq % 500), seq);
        let _ = s.upsert(&mut op, seq);
        if seq.is_multiple_of(32) {
            s.complete_pending(false);
        }
    }
}

#[test]
fn sigkill_cold_store_recovery() {
    let dir = TempDir::new("sigkill-cold");
    let mut worker = spawn_crash_worker("sigkill_worker_cold_store", dir.path());
    let stdout = WorkerStdout::from_pipe(worker.child_mut().stdout.take().unwrap());
    let token = Guid::parse(&stdout.wait_for_prefix("READY ")).unwrap();

    std::thread::sleep(Duration::from_millis(40));
    worker.kill_and_wait();

    let mut recovered = ColdStore::<u64, u64>::open(
        dir.path(),
        ColdStoreConfig {
            index_buckets: 256,
            index_log: SMALL_LOG,
            data_log: SMALL_LOG,
            ..Default::default()
        },
    )
    .unwrap();
    recovered.recover(token).unwrap();
    let mut s = recovered.try_start_session().unwrap();
    for k in [0u64, 5, 100, 299] {
        let mut op = U64Op::new(k, 0);
        let out = op.out.clone();
        let st = s.read(&mut op, 1000 + k);
        let (st, val) = if st == Status::Pending {
            assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
            out.get().unwrap()
        } else {
            (st, op.value)
        };
        assert_eq!((st, val), (Status::Ok, k * 17));
    }
    // Verify post-recovery writes succeed cleanly on recovered ColdStore.
    let mut post = U64Op::new(999_999, 4242);
    let _ = s.upsert(&mut post, 2000);
    assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
    let mut post_rd = U64Op::new(999_999, 0);
    let out = post_rd.out.clone();
    let st = s.read(&mut post_rd, 2001);
    let (st, val) = if st == Status::Pending {
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
        out.get().unwrap()
    } else {
        (st, post_rd.value)
    };
    assert_eq!((st, val), (Status::Ok, 4242));
}

#[test]
fn sigkill_worker_f2_quiescent() {
    if std::env::var(WORKER_ENV).ok().as_deref() != Some("sigkill_worker_f2_quiescent") {
        return;
    }
    let root = PathBuf::from(std::env::var(WORKER_DIR_ENV).unwrap());
    let mut cfg = F2Config::new(&root);
    cfg.hot_index_buckets = 1024;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = SMALL_LOG;
    cfg.cold_log = SMALL_LOG;
    cfg.cold_index_log = SMALL_LOG;
    let mut f2 = F2Kv::<u64, u64>::open(cfg).unwrap();
    let guid = {
        let mut s = f2.start_session();
        let guid = s.guid();
        for k in 0..900u64 {
            let mut op = U64Op::new(k, k * 19);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        s.refresh();
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
        guid
    };
    let ro = f2.hot_store().safe_read_only_address();
    assert!(ro > f2.hot_store().begin_address());
    let _ = f2.compact_hot(ro, 1).unwrap();
    let token = f2.checkpoint().unwrap();
    println!("READY {token} {guid}");
    let _ = io::stdout().flush();

    let mut s = f2.start_session();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seq = 1000u64;
    while Instant::now() < deadline {
        seq += 1;
        let mut op = U64Op::new(20_000 + (seq % 500), seq);
        let _ = s.upsert(&mut op, seq);
        if seq.is_multiple_of(64) {
            s.refresh();
        }
    }
}

#[test]
fn sigkill_f2_quiescent_recovery() {
    let dir = TempDir::new("sigkill-f2-q");
    let mut worker = spawn_crash_worker("sigkill_worker_f2_quiescent", dir.path());
    let stdout = WorkerStdout::from_pipe(worker.child_mut().stdout.take().unwrap());
    let payload = stdout.wait_for_prefix("READY ");
    let mut parts = payload.split_whitespace();
    let token = Guid::parse(parts.next().unwrap()).unwrap();
    let guid = Guid::parse(parts.next().unwrap()).unwrap();

    std::thread::sleep(Duration::from_millis(40));
    worker.kill_and_wait();

    assert!(inspect_path(dir.path()).unwrap().valid);
    let mut cfg = F2Config::new(dir.path());
    cfg.hot_index_buckets = 1024;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = SMALL_LOG;
    cfg.cold_log = SMALL_LOG;
    cfg.cold_index_log = SMALL_LOG;
    let mut recovered = F2Kv::<u64, u64>::open(cfg).unwrap();
    assert_eq!(recovered.latest_checkpoint().unwrap(), token);
    let sessions = recovered.recover(token).unwrap();
    assert!(sessions.contains(&guid));
    let (mut s, persisted_serial) = recovered.continue_session(guid).unwrap();
    assert_eq!(persisted_serial, 900);
    // Verify both cold-migrated early keys and hot tail keys survived SIGKILL.
    for k in [0u64, 5, 50, 450, 899] {
        let mut op = U64Op::new(k, 0);
        let out = op.out.clone();
        let st = s.read(&mut op, 5000 + k);
        let (st, val) = if st == Status::Pending {
            assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
            out.get().unwrap()
        } else {
            (st, op.value)
        };
        assert_eq!((st, val), (Status::Ok, k * 19), "key {k}");
    }
}

#[test]
fn sigkill_worker_f2_concurrent_checkpoint() {
    if std::env::var(WORKER_ENV).ok().as_deref() != Some("sigkill_worker_f2_concurrent_checkpoint")
    {
        return;
    }
    let root = PathBuf::from(std::env::var(WORKER_DIR_ENV).unwrap());
    let mut cfg = F2Config::new(&root);
    cfg.hot_index_buckets = 1024;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = SMALL_LOG;
    cfg.cold_log = SMALL_LOG;
    cfg.cold_index_log = SMALL_LOG;
    let f2 = F2Kv::<u64, u64>::open(cfg).unwrap();

    // Populate both hot and cold tiers and commit Gen 1 via `checkpoint_async`.
    let mut s = f2.start_session();
    let guid = s.guid();
    for k in 0..900u64 {
        let mut op = U64Op::new(k, k * 23);
        assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
        if k % 64 == 0 {
            s.refresh();
        }
    }
    s.refresh();
    assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
    let ro = f2.hot_store().safe_read_only_address();
    assert!(ro > f2.hot_store().begin_address());
    let _ = f2.compact_hot(ro, 1).unwrap();

    let gen1_done = Arc::new(AtomicBool::new(false));
    let flag = gen1_done.clone();
    let gen1 = f2
        .checkpoint_async(
            false,
            Some(Arc::new(move |st, _| {
                assert_eq!(st, Status::Ok);
                flag.store(true, Ordering::Release);
            })),
        )
        .unwrap();
    while !gen1_done.load(Ordering::Acquire) || f2.checkpoint_phase() != F2CheckpointPhase::Rest {
        s.complete_pending(false);
        s.refresh();
        std::thread::yield_now();
    }
    println!("READY {gen1} {guid}");
    let _ = io::stdout().flush();

    // Launch Gen 2 concurrently with a 200ms lazy wait window + active writes,
    // then announce `STARTED <gen2>` so the parent kills us mid-Gen-2!
    let gen2 = f2
        .checkpoint_async_with_wait(Duration::from_millis(200), None)
        .unwrap();
    println!("STARTED {gen2}");
    let _ = io::stdout().flush();

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seq = 1000u64;
    while Instant::now() < deadline {
        seq += 1;
        let mut op = U64Op::new(30_000 + (seq % 500), seq);
        let _ = s.upsert(&mut op, seq);
        if seq.is_multiple_of(32) {
            s.complete_pending(false);
            s.refresh();
        }
    }
}

#[test]
fn sigkill_f2_concurrent_checkpoint_recovery() {
    let dir = TempDir::new("sigkill-f2-async");
    let mut worker = spawn_crash_worker("sigkill_worker_f2_concurrent_checkpoint", dir.path());
    let stdout = WorkerStdout::from_pipe(worker.child_mut().stdout.take().unwrap());
    let ready = stdout.wait_for_prefix("READY ");
    let mut parts = ready.split_whitespace();
    let gen1 = Guid::parse(parts.next().unwrap()).unwrap();
    let guid = Guid::parse(parts.next().unwrap()).unwrap();
    let gen2 = Guid::parse(&stdout.wait_for_prefix("STARTED ")).unwrap();

    // Kill right inside Gen 2's 200ms lazy window / concurrent execution!
    std::thread::sleep(Duration::from_millis(50));
    worker.kill_and_wait();

    assert!(inspect_path(dir.path()).unwrap().valid);
    let mut cfg = F2Config::new(dir.path());
    cfg.hot_index_buckets = 1024;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = SMALL_LOG;
    cfg.cold_log = SMALL_LOG;
    cfg.cold_index_log = SMALL_LOG;
    let mut recovered = F2Kv::<u64, u64>::open(cfg).unwrap();
    let latest = recovered.latest_checkpoint().unwrap();
    assert!(
        latest == gen1 || latest == gen2,
        "unexpected catalog token {latest} (gen1={gen1}, gen2={gen2})"
    );
    let sessions = recovered.recover(latest).unwrap();
    assert!(sessions.contains(&guid));
    let (mut s, _persisted_serial) = recovered.continue_session(guid).unwrap();
    for k in [0u64, 7, 120, 600, 899] {
        let mut op = U64Op::new(k, 0);
        let out = op.out.clone();
        let st = s.read(&mut op, 9000 + k);
        let (st, val) = if st == Status::Pending {
            assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
            out.get().unwrap()
        } else {
            (st, op.value)
        };
        assert_eq!((st, val), (Status::Ok, k * 23), "key {k}");
    }
}

// ---------------------------------------------------------------------------
// Part C: Deterministic Seeded Fuzz-Smoke Tests Across All 4 Decoder Surfaces
// ---------------------------------------------------------------------------

#[test]
fn fuzz_decoders_handle_arbitrary_and_malformed_inputs_without_panic() {
    // 1. Curated pathological inputs: empty, all-zero, all-0xFF, huge forged counts,
    //    RASTERHT/RASTERH2 bad headers, huge parts = 1 << 30.
    let mut forged_ht = Vec::new();
    forged_ht.extend_from_slice(&0x5241_5354_4552_4854u64.to_le_bytes()); // RASTERHT
    forged_ht.extend_from_slice(&(1u64 << 30).to_le_bytes()); // buckets
    forged_ht.extend_from_slice(&(1u64 << 30).to_le_bytes()); // parts = 1<<30 (must not OOM!)

    let mut forged_ht_v2 = vec![0u8; 4096 + 64];
    forged_ht_v2[0..8].copy_from_slice(&0x5241_5354_4552_4832u64.to_le_bytes()); // RASTERH2
    forged_ht_v2[8..16].copy_from_slice(&1u64.to_le_bytes());
    forged_ht_v2[16..24].copy_from_slice(&1u64.to_le_bytes());
    forged_ht_v2[4096 + 56..4096 + 64].copy_from_slice(&1u64.to_le_bytes()); // points to missing ofb

    let mut forged_huge_count = vec![0u8; 64];
    forged_huge_count[32..40].copy_from_slice(&u64::MAX.to_le_bytes());

    let curated: [&[u8]; 6] = [
        &[],
        &[0u8; 64],
        &[0xFFu8; 128],
        &forged_ht,
        &forged_ht_v2,
        &forged_huge_count,
    ];
    for sample in curated {
        fuzz_checkpoint_metadata(sample);
        fuzz_index_ht(sample, sample);
        fuzz_record_page(sample);
    }

    for text in [
        "",
        "[faster.hlog]\nin_mem_size_mb = 99999999999999999999\n",
        "[f2.hot]\nin_mem_size_mb = -1\n",
        "[[[[invalid toml",
        "[hlog]\nmutable_fraction = nan\n",
    ] {
        fuzz_toml_config(text);
    }

    // 2. Deterministic xorshift64 seeded pseudo-random smoke inputs.
    let mut state = 0xD1B5_4A32_D192_ED03u64;
    let mut buf = Vec::with_capacity(512);
    for round in 0..400usize {
        buf.clear();
        let len = (round * 13) % 512;
        for _ in 0..len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            buf.push((state & 0xFF) as u8);
        }
        fuzz_checkpoint_metadata(&buf);
        let split = if buf.is_empty() { 0 } else { round % buf.len() };
        fuzz_index_ht(&buf[..split], &buf[split..]);
        fuzz_record_page(&buf);
        if let Ok(s) = std::str::from_utf8(&buf) {
            fuzz_toml_config(s);
        }
    }
}
