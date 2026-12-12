#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use rasterkv::device::{ReadCallback, WriteCallback};
use rasterkv::{
    Address, AtomicSpanByte, BytesDelete, BytesRead, BytesRmw, BytesUpsert, DeleteContext, Device,
    FasterKv, Key, KeyContext, LogBuffering, LogConfig, PausedSession, Phase, ReadCacheConfig,
    ReadContext, RmwContext, Session, SpanByte, SpanByteKey, Status, StoreConfig, UpsertContext,
    Value, ValueSlot,
};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const CHUNK: u64 = 4096;

#[derive(Default)]
struct MemDevice {
    chunks: Mutex<HashMap<u64, Vec<u8>>>,
}

impl MemDevice {
    fn snapshot(&self) -> HashMap<u64, Vec<u8>> {
        self.chunks.lock().unwrap().clone()
    }

    fn from_snapshot(snap: HashMap<u64, Vec<u8>>) -> Self {
        Self {
            chunks: Mutex::new(snap),
        }
    }
}

impl Device for MemDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        // SAFETY: Device contract guarantees `data..data + len` is valid until `done` runs.
        let src = unsafe { std::slice::from_raw_parts(data, len) };
        let mut guard = self.chunks.lock().unwrap();
        let mut pos = 0usize;
        while pos < len {
            let cur = offset + pos as u64;
            let cid = cur / CHUNK;
            let coff = (cur % CHUNK) as usize;
            let take = (len - pos).min((CHUNK as usize) - coff);
            let chunk = guard
                .entry(cid)
                .or_insert_with(|| vec![0u8; CHUNK as usize]);
            chunk[coff..coff + take].copy_from_slice(&src[pos..pos + take]);
            pos += take;
        }
        drop(guard);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let mut out = vec![0u8; len];
        let guard = self.chunks.lock().unwrap();
        let mut pos = 0usize;
        while pos < len {
            let cur = offset + pos as u64;
            let cid = cur / CHUNK;
            let coff = (cur % CHUNK) as usize;
            let take = (len - pos).min((CHUNK as usize) - coff);
            if let Some(chunk) = guard.get(&cid) {
                out[pos..pos + take].copy_from_slice(&chunk[coff..coff + take]);
            }
            pos += take;
        }
        drop(guard);
        done(Ok(out));
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        let aligned = (offset / CHUNK) * CHUNK;
        let cut_chunk = aligned / CHUNK;
        let mut guard = self.chunks.lock().unwrap();
        guard.retain(|&cid, _| cid >= cut_chunk);
        drop(guard);
        done(aligned);
    }
}

/// Key type that deliberately collapses all hashes into 4 buckets / 2 tags to
/// maximize hash-index collision chains, overflow buckets, and GC stress.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CollidingKey(u64);

// SAFETY: `CollidingKey` is `#[repr(C)]` POD (`Copy`, no `Drop`), 8-byte aligned.
unsafe impl Key for CollidingKey {
    fn hash(&self) -> u64 {
        // Only 2 low bucket bits and 2 tag bits vary -> heavy bucket+tag collisions.
        let low = self.0 & 0x3;
        let tag = (self.0 & 0x4) << 46;
        low | tag
    }
}

#[derive(Clone)]
struct CollidingOp {
    key: CollidingKey,
    val: u64,
    out: Arc<AtomicU64>,
    found: Arc<AtomicU64>,
    status: Arc<AtomicU64>,
}

impl CollidingOp {
    fn new(key: u64, val: u64) -> Self {
        Self {
            key: CollidingKey(key),
            val,
            out: Arc::new(AtomicU64::new(0)),
            found: Arc::new(AtomicU64::new(0)),
            status: Arc::new(AtomicU64::new(0)),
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
        self.found.store(1, Ordering::Release);
    }
    fn on_complete(&mut self, status: Status) {
        self.status.store(status as u64 + 1, Ordering::Release);
    }
}

// SAFETY: `put` initializes the entire `AtomicU64` slot and `put_atomic` uses atomic store.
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
        let next = old.load(Ordering::Acquire).wrapping_add(self.val);
        slot.write(AtomicU64::new(next));
    }
    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.val, Ordering::AcqRel);
        true
    }
}

// SAFETY: `AtomicU64` uses fixed size; `DeleteContext` default is sound.
unsafe impl DeleteContext<CollidingKey> for CollidingOp {}

#[derive(Arbitrary, Debug)]
struct FuzzInput {
    mode: u8,
    index_buckets_sel: u8,
    page_bits_sel: u8,
    memory_pages_sel: u8,
    mutable_frac_sel: u8,
    enable_rc: bool,
    rc_pages_sel: u8,
    rc_mutable_sel: u8,
    pre_allocate: bool,
    session_count_sel: u8,
    ops: Vec<Op>,
}

#[derive(Arbitrary, Debug)]
enum Op {
    Upsert {
        sess: u8,
        key: u8,
        val: Vec<u8>,
        min_cap: u8,
    },
    Read {
        sess: u8,
        key: u8,
    },
    Rmw {
        sess: u8,
        key: u8,
        init: Vec<u8>,
        suffix: Vec<u8>,
        min_cap: u8,
    },
    Delete {
        sess: u8,
        key: u8,
    },
    Refresh {
        sess: u8,
    },
    CompletePending {
        sess: u8,
        wait: bool,
    },
    ShiftReadOnly,
    Compact {
        sess: u8,
        shift_begin: bool,
        frac: u8,
    },
    GrowIndex,
    PauseResume {
        sess: u8,
    },
    Scan {
        double_buf: bool,
    },
    CheckpointRecover,
}

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!("raster-fuzz-fk-{}-{}", std::process::id(), n));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn key_bytes(k: u8) -> Vec<u8> {
    // Mix of empty key (k == 0), short keys, and medium keys up to 64 bytes.
    if k == 0 {
        Vec::new()
    } else {
        let len = ((k as usize) % 31) + 1;
        let mut v = Vec::with_capacity(len);
        for i in 0..len {
            v.push(k.wrapping_mul(31).wrapping_add(i as u8));
        }
        v
    }
}

fn clamp_val(v: &[u8]) -> Vec<u8> {
    if v.is_empty() {
        return Vec::new();
    }
    // Expand compact fuzzer payloads into 1..=1024 bytes so 4 KiB pages rapidly
    // fill, flush, and evict to disk even from small libFuzzer inputs.
    let tag = v[0];
    if tag >= 192 {
        let target_len = ((tag - 191) as usize) * 16; // 16..=1024 bytes
        let mut out = Vec::with_capacity(target_len);
        for i in 0..target_len {
            out.push(v[i % v.len()].wrapping_add((i >> 4) as u8));
        }
        out
    } else {
        v.iter().copied().take(512).collect()
    }
}

fn rmw_transform(old: &[u8], suffix: &[u8]) -> Vec<u8> {
    let mut out = old.to_vec();
    for &b in suffix.iter().take(64) {
        if out.len() >= 512 {
            out.remove(0);
        }
        out.push(b);
    }
    out
}

fn make_config(input: &FuzzInput, ckpt_dir: Option<PathBuf>) -> StoreConfig {
    let index_buckets = match input.index_buckets_sel % 3 {
        0 => 16,
        1 => 32,
        _ => 64,
    };
    let page_bits = 12 + (input.page_bits_sel % 2) as u32; // 4 KiB or 8 KiB
    let memory_pages = 2 + (input.memory_pages_sel % 3) as u64; // 2..=4
    let mutable_fraction = match input.mutable_frac_sel % 5 {
        0 => 0.0,
        1 => 0.25,
        2 => 0.5,
        3 => 0.75,
        _ => 0.9,
    };
    let read_cache = if input.enable_rc {
        Some(ReadCacheConfig {
            pre_allocate: input.pre_allocate,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 2 + (input.rc_pages_sel % 2) as u64,
                mutable_fraction: match input.rc_mutable_sel % 3 {
                    0 => 0.25,
                    1 => 0.5,
                    _ => 0.9,
                },
            },
        })
    } else {
        None
    };
    StoreConfig {
        index_buckets,
        log: LogConfig {
            page_bits,
            memory_pages,
            mutable_fraction,
        },
        device: rasterkv::DeviceOptions {
            pre_allocate: input.pre_allocate,
            ..Default::default()
        },
        checkpoint_dir: ckpt_dir,
        read_cache,
        ..StoreConfig::default()
    }
}

fn with_session<'a, K: Key, V: Value, R>(
    paused: &mut [Option<PausedSession<'a, K, V>>],
    sidx: usize,
    f: impl FnOnce(&mut Session<'a, K, V>) -> R,
) -> R {
    let mut s = paused[sidx]
        .take()
        .expect("paused session slot")
        .resume()
        .expect("resume session");
    let out = f(&mut s);
    let _ = s.complete_pending(true);
    paused[sidx] = Some(s.pause().map_err(|(_, st)| st).expect("pause session"));
    out
}

fn with_all_sessions<'a, K: Key, V: Value, R>(
    paused: &mut [Option<PausedSession<'a, K, V>>],
    f: impl FnOnce(&mut [Session<'a, K, V>]) -> R,
) -> R {
    let mut active: Vec<Session<'a, K, V>> = paused
        .iter_mut()
        .map(|slot| {
            slot.take()
                .expect("paused session slot")
                .resume()
                .expect("resume session")
        })
        .collect();
    let out = f(&mut active);
    for (slot, mut s) in paused.iter_mut().zip(active) {
        let _ = s.complete_pending(true);
        *slot = Some(s.pause().map_err(|(_, st)| st).expect("pause session"));
    }
    out
}

fn run_span_byte(input: &FuzzInput) {
    let device = Arc::new(MemDevice::default());
    let mut tmp: Option<TempDir> = None;
    let ckpt_dir = if input.ops.iter().any(|o| matches!(o, Op::CheckpointRecover)) {
        let d = TempDir::new();
        let p = d.0.clone();
        tmp = Some(d);
        Some(p)
    } else {
        None
    };

    let cfg = make_config(input, ckpt_dir.clone());
    let store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg.clone(), device.clone());
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut touched_keys: Vec<u8> = Vec::new();
    let n_sess = 1 + (input.session_count_sel % 3) as usize;
    let mut serials = vec![1u64; n_sess];
    let mut did_ckpt = false;
    let mut grows = 0usize;

    {
        // Keep at most one active session on this thread for single-session
        // operations (FASTER's one-active-session-per-thread epoch contract),
        // while still multiplexing multiple logical sessions via pause/resume
        // and resuming all of them simultaneously for multi-session GrowIndex
        // and CPR checkpoints.
        let mut sessions: Vec<Option<PausedSession<'_, SpanByteKey, SpanByte>>> = (0..n_sess)
            .map(|_| {
                Some(
                    store
                        .start_session()
                        .pause()
                        .map_err(|(_, st)| st)
                        .expect("initial pause"),
                )
            })
            .collect();

        for op in input.ops.iter().take(96) {
            match op {
                Op::Upsert { sess, key, val, .. } => {
                    let sidx = (*sess as usize) % n_sess;
                    let k = key_bytes(*key % 48);
                    let v = clamp_val(val);
                    touched_keys.push(*key % 48);
                    let mut ctx = BytesUpsert::<SpanByte>::new(k.clone(), v.clone());
                    let st =
                        with_session(&mut sessions, sidx, |s| s.upsert(&mut ctx, serials[sidx]));
                    serials[sidx] += 1;
                    assert_eq!(st, Status::Ok, "upsert failed: {st:?}");
                    oracle.insert(k, v);
                }
                Op::Read { sess, key } => {
                    let sidx = (*sess as usize) % n_sess;
                    let k = key_bytes(*key % 48);
                    let mut ctx = BytesRead::<SpanByte>::new(k.clone());
                    let (final_st, got) = with_session(&mut sessions, sidx, |s| {
                        let st = s.read(&mut ctx, serials[sidx]);
                        if st == Status::Pending {
                            assert!(s.complete_pending(true));
                            ctx.take_result()
                                .expect("pending read must invoke on_complete")
                        } else {
                            (st, ctx.bytes().map(|b| b.to_vec()))
                        }
                    });
                    serials[sidx] += 1;
                    match oracle.get(&k) {
                        Some(expected) => {
                            assert_eq!(final_st, Status::Ok, "expected Ok for key {:?}", k);
                            assert_eq!(got.as_deref(), Some(expected.as_slice()));
                        }
                        None => {
                            assert_eq!(
                                final_st,
                                Status::NotFound,
                                "expected NotFound for key {:?}",
                                k
                            );
                        }
                    }
                }
                Op::Rmw {
                    sess,
                    key,
                    init,
                    suffix,
                    ..
                } => {
                    let sidx = (*sess as usize) % n_sess;
                    let k = key_bytes(*key % 48);
                    let init_v = clamp_val(init);
                    let suf = suffix.iter().copied().take(24).collect::<Vec<u8>>();
                    touched_keys.push(*key % 48);
                    let suf_clone = suf.clone();
                    let mut ctx =
                        BytesRmw::<SpanByte>::new(k.clone(), init_v.clone(), move |old| {
                            rmw_transform(old, &suf_clone)
                        });
                    let final_st = with_session(&mut sessions, sidx, |s| {
                        let st = s.rmw(&mut ctx, serials[sidx]);
                        if st == Status::Pending {
                            assert!(s.complete_pending(true));
                            ctx.status().expect("pending rmw must invoke on_complete")
                        } else {
                            st
                        }
                    });
                    serials[sidx] += 1;
                    assert_eq!(final_st, Status::Ok, "rmw failed: {final_st:?}");
                    let next = match oracle.get(&k) {
                        Some(old) => rmw_transform(old, &suf),
                        None => init_v,
                    };
                    oracle.insert(k, next);
                }
                Op::Delete { sess, key } => {
                    let sidx = (*sess as usize) % n_sess;
                    let k = key_bytes(*key % 48);
                    touched_keys.push(*key % 48);
                    let mut ctx = BytesDelete::new(k.clone());
                    let st =
                        with_session(&mut sessions, sidx, |s| s.delete(&mut ctx, serials[sidx]));
                    serials[sidx] += 1;
                    assert!(
                        matches!(st, Status::Ok | Status::NotFound),
                        "delete failed: {st:?}"
                    );
                    oracle.remove(&k);
                }
                Op::Refresh { sess } => {
                    let sidx = (*sess as usize) % n_sess;
                    with_session(&mut sessions, sidx, |s| s.refresh());
                }
                Op::CompletePending { sess, wait } => {
                    let sidx = (*sess as usize) % n_sess;
                    with_session(&mut sessions, sidx, |s| {
                        let _ = s.complete_pending(*wait);
                    });
                }
                Op::ShiftReadOnly => {
                    store.shift_read_only_to(store.tail_address());
                    with_session(&mut sessions, 0, |s| s.refresh());
                }
                Op::Compact {
                    sess,
                    shift_begin,
                    frac,
                } => {
                    let sidx = (*sess as usize) % n_sess;
                    with_session(&mut sessions, sidx, |s| {
                        s.refresh();
                        let begin = store.begin_address();
                        let safe_ro = store.safe_read_only_address();
                        if safe_ro > begin {
                            let target = if *frac & 1 == 0 && safe_ro.page() > begin.page() {
                                // Page-aligned boundary so compaction executes cleanly.
                                let pages = safe_ro.page() - begin.page();
                                let p = begin.page() + ((pages * u64::from(*frac)) / 255).max(1);
                                Address::new(p.min(safe_ro.page()), 0).min(safe_ro)
                            } else {
                                let span = safe_ro.control() - begin.control();
                                let delta = (span * u64::from(*frac)) / 255;
                                Address::from_control(begin.control() + delta)
                            };
                            let res = s.compact(target, *shift_begin, 1, false);
                            assert!(
                                matches!(
                                    res,
                                    Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                                ),
                                "compact failed unexpectedly: {res:?}"
                            );
                        }
                    });
                }
                Op::GrowIndex => {
                    if grows < 2 && store.system_state().phase == Phase::Rest {
                        with_all_sessions(&mut sessions, |active| {
                            if store.grow_index(None) {
                                grows += 1;
                                for _ in 0..32 {
                                    for s in active.iter_mut() {
                                        s.refresh();
                                    }
                                    if store.system_state().phase == Phase::Rest {
                                        break;
                                    }
                                }
                                assert_eq!(store.system_state().phase, Phase::Rest);
                            }
                        });
                    }
                }
                Op::PauseResume { sess } => {
                    let sidx = (*sess as usize) % n_sess;
                    with_session(&mut sessions, sidx, |s| s.refresh());
                }
                Op::Scan { double_buf } => {
                    let begin = store.begin_address();
                    let until = store.safe_read_only_address();
                    let buf = if *double_buf {
                        LogBuffering::DoublePage
                    } else {
                        LogBuffering::SinglePage
                    };
                    let mut it = store.scan_records(begin, until, buf);
                    loop {
                        match it.next_record() {
                            Ok(Some(rec)) => {
                                let _ = rec.key_bytes().len();
                                let _ = rec.value_bytes().map(<[u8]>::len);
                            }
                            Ok(None) => break,
                            Err(e) => panic!("scan_records failed on healthy store: {e:?}"),
                        }
                    }
                }
                Op::CheckpointRecover => {
                    if !did_ckpt && ckpt_dir.is_some() && store.system_state().phase == Phase::Rest
                    {
                        did_ckpt = true;
                        let tok = with_all_sessions(&mut sessions, |active| {
                            for s in active.iter_mut() {
                                assert!(s.complete_pending(true));
                            }
                            let tok = store.checkpoint(None, None)?;
                            let mut spins = 0;
                            while store.system_state().phase != Phase::Rest {
                                for s in active.iter_mut() {
                                    s.refresh();
                                    let _ = s.complete_pending(false);
                                }
                                spins += 1;
                                assert!(spins < 10_000, "checkpoint failed to reach Rest");
                            }
                            Some(tok)
                        });
                        if let Some(tok) = tok {
                            assert!(store.wait_for_flushes().is_ok());
                            let snap = device.snapshot();
                            let dev2 = Arc::new(MemDevice::from_snapshot(snap));
                            let mut recovered =
                                FasterKv::<SpanByteKey, SpanByte>::with_device(cfg.clone(), dev2);
                            recovered
                                .recover(tok, tok)
                                .expect("recover from committed checkpoint must succeed");
                            let mut rs = recovered.start_session();
                            for &kidx in &touched_keys {
                                let k = key_bytes(kidx);
                                let mut ctx = BytesRead::<SpanByte>::new(k.clone());
                                let st = rs.read(&mut ctx, 1);
                                let (final_st, got) = if st == Status::Pending {
                                    assert!(rs.complete_pending(true));
                                    ctx.take_result().unwrap()
                                } else {
                                    (st, ctx.bytes().map(|b| b.to_vec()))
                                };
                                match oracle.get(&k) {
                                    Some(expected) => {
                                        assert_eq!(final_st, Status::Ok);
                                        assert_eq!(got.as_deref(), Some(expected.as_slice()));
                                    }
                                    None => {
                                        assert_eq!(final_st, Status::NotFound);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // End-of-run full oracle verification.
        with_session(&mut sessions, 0, |s| {
            for kidx in 0u8..48 {
                let k = key_bytes(kidx);
                let mut ctx = BytesRead::<SpanByte>::new(k.clone());
                let st = s.read(&mut ctx, serials[0]);
                serials[0] += 1;
                let (final_st, got) = if st == Status::Pending {
                    assert!(s.complete_pending(true));
                    ctx.take_result().unwrap()
                } else {
                    (st, ctx.bytes().map(|b| b.to_vec()))
                };
                match oracle.get(&k) {
                    Some(expected) => {
                        assert_eq!(final_st, Status::Ok, "final read mismatch for key {kidx}");
                        assert_eq!(got.as_deref(), Some(expected.as_slice()));
                    }
                    None => {
                        assert_eq!(final_st, Status::NotFound, "phantom key {kidx} found");
                    }
                }
            }
        });
    }
    drop(store);
    drop(tmp);
}

fn run_atomic_span_byte(input: &FuzzInput) {
    let device = Arc::new(MemDevice::default());
    let cfg = make_config(input, None);
    let store = FasterKv::<SpanByteKey, AtomicSpanByte>::with_device(cfg, device);
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let n_sess = 1 + (input.session_count_sel % 3) as usize;
    let mut serials = vec![1u64; n_sess];
    let mut grows = 0usize;

    let mut sessions: Vec<Option<PausedSession<'_, SpanByteKey, AtomicSpanByte>>> = (0..n_sess)
        .map(|_| {
            Some(
                store
                    .start_session()
                    .pause()
                    .map_err(|(_, st)| st)
                    .expect("initial pause"),
            )
        })
        .collect();

    for op in input.ops.iter().take(96) {
        match op {
            Op::Upsert {
                sess,
                key,
                val,
                min_cap,
            } => {
                let sidx = (*sess as usize) % n_sess;
                let k = key_bytes(*key % 48);
                let v = clamp_val(val);
                let cap = (*min_cap as usize).min(180);
                let mut ctx =
                    BytesUpsert::<AtomicSpanByte>::new(k.clone(), v.clone()).with_min_capacity(cap);
                let st = with_session(&mut sessions, sidx, |s| s.upsert(&mut ctx, serials[sidx]));
                serials[sidx] += 1;
                assert_eq!(st, Status::Ok);
                oracle.insert(k, v);
            }
            Op::Read { sess, key } => {
                let sidx = (*sess as usize) % n_sess;
                let k = key_bytes(*key % 48);
                let mut ctx = BytesRead::<AtomicSpanByte>::new(k.clone());
                let (final_st, got) = with_session(&mut sessions, sidx, |s| {
                    let st = s.read(&mut ctx, serials[sidx]);
                    if st == Status::Pending {
                        assert!(s.complete_pending(true));
                        ctx.take_result().unwrap()
                    } else {
                        (st, ctx.bytes().map(|b| b.to_vec()))
                    }
                });
                serials[sidx] += 1;
                match oracle.get(&k) {
                    Some(expected) => {
                        assert_eq!(final_st, Status::Ok);
                        assert_eq!(got.as_deref(), Some(expected.as_slice()));
                    }
                    None => assert_eq!(final_st, Status::NotFound),
                }
            }
            Op::Rmw {
                sess,
                key,
                init,
                suffix,
                min_cap,
            } => {
                let sidx = (*sess as usize) % n_sess;
                let k = key_bytes(*key % 48);
                let init_v = clamp_val(init);
                let suf = suffix.iter().copied().take(24).collect::<Vec<u8>>();
                let cap = (*min_cap as usize).min(180);
                let suf_clone = suf.clone();
                let mut ctx =
                    BytesRmw::<AtomicSpanByte>::new(k.clone(), init_v.clone(), move |old| {
                        rmw_transform(old, &suf_clone)
                    })
                    .with_min_capacity(cap);
                let final_st = with_session(&mut sessions, sidx, |s| {
                    let st = s.rmw(&mut ctx, serials[sidx]);
                    if st == Status::Pending {
                        assert!(s.complete_pending(true));
                        ctx.status().unwrap()
                    } else {
                        st
                    }
                });
                serials[sidx] += 1;
                assert_eq!(final_st, Status::Ok);
                let next = match oracle.get(&k) {
                    Some(old) => rmw_transform(old, &suf),
                    None => init_v,
                };
                oracle.insert(k, next);
            }
            Op::Delete { sess, key } => {
                let sidx = (*sess as usize) % n_sess;
                let k = key_bytes(*key % 48);
                let mut ctx = BytesDelete::new(k.clone());
                let st = with_session(&mut sessions, sidx, |s| s.delete(&mut ctx, serials[sidx]));
                serials[sidx] += 1;
                assert!(matches!(st, Status::Ok | Status::NotFound));
                oracle.remove(&k);
            }
            Op::Refresh { sess } => {
                let sidx = (*sess as usize) % n_sess;
                with_session(&mut sessions, sidx, |s| s.refresh());
            }
            Op::CompletePending { sess, wait } => {
                let sidx = (*sess as usize) % n_sess;
                with_session(&mut sessions, sidx, |s| {
                    let _ = s.complete_pending(*wait);
                });
            }
            Op::ShiftReadOnly => {
                store.shift_read_only_to(store.tail_address());
                with_session(&mut sessions, 0, |s| s.refresh());
            }
            Op::Compact {
                sess,
                shift_begin,
                frac,
            } => {
                let sidx = (*sess as usize) % n_sess;
                with_session(&mut sessions, sidx, |s| {
                    s.refresh();
                    let begin = store.begin_address();
                    let safe_ro = store.safe_read_only_address();
                    if safe_ro > begin {
                        let target = if *frac & 1 == 0 && safe_ro.page() > begin.page() {
                            let pages = safe_ro.page() - begin.page();
                            let p = begin.page() + ((pages * u64::from(*frac)) / 255).max(1);
                            Address::new(p.min(safe_ro.page()), 0).min(safe_ro)
                        } else {
                            let span = safe_ro.control() - begin.control();
                            Address::from_control(begin.control() + (span * u64::from(*frac)) / 255)
                        };
                        let res = s.compact(target, *shift_begin, 1, false);
                        assert!(matches!(
                            res,
                            Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                        ));
                    }
                });
            }
            Op::GrowIndex => {
                if grows < 2 && store.system_state().phase == Phase::Rest {
                    with_all_sessions(&mut sessions, |active| {
                        if store.grow_index(None) {
                            grows += 1;
                            for _ in 0..32 {
                                for s in active.iter_mut() {
                                    s.refresh();
                                }
                                if store.system_state().phase == Phase::Rest {
                                    break;
                                }
                            }
                            assert_eq!(store.system_state().phase, Phase::Rest);
                        }
                    });
                }
            }
            Op::PauseResume { sess } => {
                let sidx = (*sess as usize) % n_sess;
                with_session(&mut sessions, sidx, |s| s.refresh());
            }
            Op::Scan { double_buf } => {
                let buf = if *double_buf {
                    LogBuffering::DoublePage
                } else {
                    LogBuffering::SinglePage
                };
                let mut it =
                    store.scan_records(store.begin_address(), store.safe_read_only_address(), buf);
                while let Some(rec) = it.next_record().expect("scan failed") {
                    let _ = rec.key_bytes().len();
                    let _ = rec.value_snapshot().map(|v| v.len());
                }
            }
            Op::CheckpointRecover => {}
        }
    }

    with_session(&mut sessions, 0, |s| {
        for kidx in 0u8..48 {
            let k = key_bytes(kidx);
            let mut ctx = BytesRead::<AtomicSpanByte>::new(k.clone());
            let st = s.read(&mut ctx, serials[0]);
            serials[0] += 1;
            let (final_st, got) = if st == Status::Pending {
                assert!(s.complete_pending(true));
                ctx.take_result().unwrap()
            } else {
                (st, ctx.bytes().map(|b| b.to_vec()))
            };
            match oracle.get(&k) {
                Some(expected) => {
                    assert_eq!(final_st, Status::Ok);
                    assert_eq!(got.as_deref(), Some(expected.as_slice()));
                }
                None => assert_eq!(final_st, Status::NotFound),
            }
        }
    });
}

fn run_colliding(input: &FuzzInput) {
    let device = Arc::new(MemDevice::default());
    let cfg = make_config(input, None);
    let store = FasterKv::<CollidingKey, AtomicU64>::with_device(cfg, device);
    let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
    let mut session = store.start_session();
    let mut serial = 1u64;
    let mut grows = 0usize;

    for op in input.ops.iter().take(128) {
        match op {
            Op::Upsert { key, val, .. } => {
                let k = u64::from(*key % 64);
                let v = val.first().copied().unwrap_or(0) as u64 + 1;
                let mut ctx = CollidingOp::new(k, v);
                assert_eq!(session.upsert(&mut ctx, serial), Status::Ok);
                serial += 1;
                oracle.insert(k, v);
            }
            Op::Read { key, .. } => {
                let k = u64::from(*key % 64);
                let mut ctx = CollidingOp::new(k, 0);
                let st = session.read(&mut ctx, serial);
                serial += 1;
                let final_st = if st == Status::Pending {
                    assert!(session.complete_pending(true));
                    let code = ctx.status.load(Ordering::Acquire);
                    assert!(code > 0);
                    if ctx.found.load(Ordering::Acquire) == 1 {
                        Status::Ok
                    } else {
                        Status::NotFound
                    }
                } else {
                    st
                };
                match oracle.get(&k) {
                    Some(&expected) => {
                        assert_eq!(final_st, Status::Ok);
                        assert_eq!(ctx.out.load(Ordering::Acquire), expected);
                    }
                    None => assert_eq!(final_st, Status::NotFound),
                }
            }
            Op::Rmw { key, init, .. } => {
                let k = u64::from(*key % 64);
                let d = init.first().copied().unwrap_or(1) as u64;
                let mut ctx = CollidingOp::new(k, d);
                let st = session.rmw(&mut ctx, serial);
                serial += 1;
                if st == Status::Pending {
                    assert!(session.complete_pending(true));
                } else {
                    assert_eq!(st, Status::Ok);
                }
                let next = oracle.get(&k).copied().unwrap_or(0).wrapping_add(d);
                oracle.insert(k, next);
            }
            Op::Delete { key, .. } => {
                let k = u64::from(*key % 64);
                let mut ctx = CollidingOp::new(k, 0);
                let st = session.delete(&mut ctx, serial);
                serial += 1;
                assert!(matches!(st, Status::Ok | Status::NotFound));
                oracle.remove(&k);
            }
            Op::ShiftReadOnly => {
                store.shift_read_only_to(store.tail_address());
                session.refresh();
            }
            Op::Compact {
                shift_begin, frac, ..
            } => {
                session.refresh();
                let begin = store.begin_address();
                let safe_ro = store.safe_read_only_address();
                if safe_ro > begin {
                    let target = if *frac & 1 == 0 && safe_ro.page() > begin.page() {
                        let pages = safe_ro.page() - begin.page();
                        let p = begin.page() + ((pages * u64::from(*frac)) / 255).max(1);
                        Address::new(p.min(safe_ro.page()), 0).min(safe_ro)
                    } else {
                        let span = safe_ro.control() - begin.control();
                        Address::from_control(begin.control() + (span * u64::from(*frac)) / 255)
                    };
                    let res = session.compact(target, *shift_begin, 1, false);
                    assert!(matches!(
                        res,
                        Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                    ));
                }
            }
            Op::GrowIndex => {
                if grows < 2 && store.system_state().phase == Phase::Rest && store.grow_index(None)
                {
                    grows += 1;
                    for _ in 0..32 {
                        session.refresh();
                        if store.system_state().phase == Phase::Rest {
                            break;
                        }
                    }
                    assert_eq!(store.system_state().phase, Phase::Rest);
                }
            }
            Op::Refresh { .. } => session.refresh(),
            Op::CompletePending { wait, .. } => {
                let _ = session.complete_pending(*wait);
            }
            Op::PauseResume { .. } => {
                session = match session.pause() {
                    Ok(paused) => paused.resume().expect("resume"),
                    Err((orig, _)) => orig,
                };
            }
            Op::Scan { .. } | Op::CheckpointRecover => {}
        }
    }

    assert!(session.complete_pending(true));
    for k in 0u64..64 {
        let mut ctx = CollidingOp::new(k, 0);
        let st = session.read(&mut ctx, serial);
        serial += 1;
        let final_st = if st == Status::Pending {
            assert!(session.complete_pending(true));
            if ctx.found.load(Ordering::Acquire) == 1 {
                Status::Ok
            } else {
                Status::NotFound
            }
        } else {
            st
        };
        match oracle.get(&k) {
            Some(&expected) => {
                assert_eq!(final_st, Status::Ok, "colliding key {k} missing");
                assert_eq!(ctx.out.load(Ordering::Acquire), expected);
            }
            None => assert_eq!(final_st, Status::NotFound, "colliding phantom key {k}"),
        }
    }
}

fuzz_target!(|input: FuzzInput| {
    match input.mode % 3 {
        0 => run_span_byte(&input),
        1 => run_atomic_span_byte(&input),
        _ => run_colliding(&input),
    }
});
