#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use rasterkv::{
    Address, AtomicSpanByte, BytesDelete, BytesRead, BytesRmw, BytesUpsert, F2CheckpointPhase,
    F2CompactionOptions, F2Config, F2Kv, F2Session, Key, LogConfig, PausedF2Session, Phase,
    ReadCacheConfig, SpanByte, SpanByteKey, Status, Value,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!("raster-fuzz-f2-{}-{}", std::process::id(), n));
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

#[derive(Arbitrary, Debug)]
struct F2FuzzInput {
    use_atomic: bool,
    enable_rc: bool,
    hot_mutable_sel: u8,
    cold_mutable_sel: u8,
    rc_mutable_sel: u8,
    session_count_sel: u8,
    ops: Vec<F2Op>,
}

#[derive(Arbitrary, Debug)]
enum F2Op {
    Upsert {
        sess: u8,
        key: u8,
        val: Vec<u8>,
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
    },
    Delete {
        sess: u8,
        key: u8,
    },
    CompactHot {
        shift_begin: bool,
        frac: u8,
    },
    CompactCold {
        shift_begin: bool,
        frac: u8,
    },
    GrowHotIndex,
    PauseResume {
        sess: u8,
    },
    QuiescentCheckpointRecover,
    ConcurrentCheckpointRecover,
}

fn key_bytes(k: u8) -> Vec<u8> {
    if k == 0 {
        Vec::new()
    } else {
        let len = ((k as usize) % 24) + 1;
        (0..len)
            .map(|i| k.wrapping_mul(17).wrapping_add(i as u8))
            .collect()
    }
}

fn clamp_val(v: &[u8]) -> Vec<u8> {
    if v.is_empty() {
        return Vec::new();
    }
    let tag = v[0];
    if tag >= 192 {
        let target_len = ((tag - 191) as usize) * 16; // 16..=1024 bytes
        let mut out = Vec::with_capacity(target_len);
        for i in 0..target_len {
            out.push(v[i % v.len()].wrapping_add((i >> 4) as u8));
        }
        out
    } else {
        v.iter().copied().take(256).collect()
    }
}

fn rmw_transform(old: &[u8], suffix: &[u8]) -> Vec<u8> {
    let mut out = old.to_vec();
    for &b in suffix.iter().take(16) {
        if out.len() >= 140 {
            out.remove(0);
        }
        out.push(b);
    }
    out
}

fn make_f2_config(root: PathBuf, input: &F2FuzzInput) -> F2Config {
    let mut cfg = F2Config::new(root);
    cfg.hot_index_buckets = 16;
    cfg.cold_index_buckets = 16;
    cfg.hot_log = LogConfig {
        page_bits: 12, // 4 KiB
        memory_pages: 4,
        mutable_fraction: match input.hot_mutable_sel % 4 {
            0 => 0.0,
            1 => 0.25,
            2 => 0.5,
            _ => 0.75,
        },
    };
    cfg.cold_log = LogConfig {
        page_bits: 12, // 4 KiB
        memory_pages: 4,
        mutable_fraction: match input.cold_mutable_sel % 3 {
            0 => 0.0,
            1 => 0.5,
            _ => 0.75,
        },
    };
    cfg.cold_index_log = LogConfig {
        page_bits: 12, // 4 KiB
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    cfg.device.segment_bits = 14; // 16 KiB segments -> rapid truncation
    cfg.device.io_threads = 1;
    cfg.hot_read_cache = if input.enable_rc {
        Some(ReadCacheConfig {
            pre_allocate: false,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: match input.rc_mutable_sel % 2 {
                    0 => 0.5,
                    _ => 0.9,
                },
            },
        })
    } else {
        None
    };
    cfg
}

fn verify_all_span(
    store: &F2Kv<SpanByteKey, SpanByte>,
    oracle: &BTreeMap<Vec<u8>, Vec<u8>>,
    max_key: u8,
) {
    let mut s = store.start_session();
    let mut serial = 10_000u64;
    for kidx in 0..max_key {
        let k = key_bytes(kidx);
        let mut ctx = BytesRead::<SpanByte>::new(k.clone());
        let st = s.read(&mut ctx, serial);
        serial += 1;
        let (final_st, got) = if st == Status::Pending {
            assert!(s.complete_pending(true));
            ctx.take_result().expect("pending f2 read must complete")
        } else {
            (st, ctx.bytes().map(|b| b.to_vec()))
        };
        match oracle.get(&k) {
            Some(expected) => {
                assert_eq!(final_st, Status::Ok, "F2 missing key {kidx}");
                assert_eq!(
                    got.as_deref(),
                    Some(expected.as_slice()),
                    "F2 value mismatch for key {kidx}"
                );
            }
            None => {
                assert_eq!(
                    final_st,
                    Status::NotFound,
                    "F2 phantom/resurrected key {kidx}"
                );
            }
        }
    }
}

fn with_f2_session<'a, K: Key, V: Value, R>(
    paused: &mut [Option<PausedF2Session<'a, K, V>>],
    sidx: usize,
    f: impl FnOnce(&mut F2Session<'a, K, V>) -> R,
) -> R {
    let mut s = paused[sidx]
        .take()
        .expect("paused F2 session slot")
        .resume()
        .expect("resume F2 session");
    let out = f(&mut s);
    let _ = s.complete_pending(true);
    paused[sidx] = Some(s.pause().map_err(|(_, st)| st).expect("pause F2 session"));
    out
}

fn with_all_f2_sessions<'a, K: Key, V: Value, R>(
    paused: &mut [Option<PausedF2Session<'a, K, V>>],
    f: impl FnOnce(&mut [F2Session<'a, K, V>]) -> R,
) -> R {
    let mut active: Vec<F2Session<'a, K, V>> = paused
        .iter_mut()
        .map(|slot| {
            slot.take()
                .expect("paused F2 session slot")
                .resume()
                .expect("resume F2 session")
        })
        .collect();
    let out = f(&mut active);
    for (slot, mut s) in paused.iter_mut().zip(active) {
        let _ = s.complete_pending(true);
        *slot = Some(s.pause().map_err(|(_, st)| st).expect("pause F2 session"));
    }
    out
}

fn run_f2_span(input: &F2FuzzInput) {
    let dir = TempDir::new();
    let cfg = make_f2_config(dir.0.clone(), input);
    let mut store = F2Kv::<SpanByteKey, SpanByte>::open(cfg.clone()).expect("open F2");
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let n_sess = 1 + (input.session_count_sel % 2) as usize;
    let mut serials = vec![1u64; n_sess];
    let mut grows = 0usize;
    let mut ckpts = 0usize;
    const MAX_KEYS: u8 = 32;

    let mut idx = 0usize;
    let ops_slice = &input.ops[..input.ops.len().min(56)];
    while idx < ops_slice.len() {
        let mut quiescent_trigger = false;
        {
            // Keep at most one active F2Session on this thread for single-session
            // ops and pause all sessions during compact_hot / compact_cold so
            // internal compaction sessions never contend with a pinned epoch on
            // the same thread.
            let mut sessions: Vec<Option<PausedF2Session<'_, SpanByteKey, SpanByte>>> = (0..n_sess)
                .map(|_| {
                    Some(
                        store
                            .start_session()
                            .pause()
                            .map_err(|(_, st)| st)
                            .expect("initial F2 pause"),
                    )
                })
                .collect();
            while idx < ops_slice.len() {
                let op = &ops_slice[idx];
                idx += 1;
                match op {
                    F2Op::Upsert { sess, key, val } => {
                        let sidx = (*sess as usize) % n_sess;
                        let k = key_bytes(*key % MAX_KEYS);
                        let v = clamp_val(val);
                        let mut ctx = BytesUpsert::<SpanByte>::new(k.clone(), v.clone());
                        let st = with_f2_session(&mut sessions, sidx, |s| {
                            s.upsert(&mut ctx, serials[sidx])
                        });
                        serials[sidx] += 1;
                        assert_eq!(st, Status::Ok);
                        oracle.insert(k, v);
                    }
                    F2Op::Read { sess, key } => {
                        let sidx = (*sess as usize) % n_sess;
                        let k = key_bytes(*key % MAX_KEYS);
                        let mut ctx = BytesRead::<SpanByte>::new(k.clone());
                        let (final_st, got) = with_f2_session(&mut sessions, sidx, |s| {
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
                                assert_eq!(
                                    final_st,
                                    Status::Ok,
                                    "F2 read missing key {}",
                                    *key % MAX_KEYS
                                );
                                assert_eq!(got.as_deref(), Some(expected.as_slice()));
                            }
                            None => {
                                assert_eq!(
                                    final_st,
                                    Status::NotFound,
                                    "F2 read phantom key {}",
                                    *key % MAX_KEYS
                                );
                            }
                        }
                    }
                    F2Op::Rmw {
                        sess,
                        key,
                        init,
                        suffix,
                    } => {
                        let sidx = (*sess as usize) % n_sess;
                        let k = key_bytes(*key % MAX_KEYS);
                        let init_v = clamp_val(init);
                        let suf = suffix.iter().copied().take(16).collect::<Vec<u8>>();
                        let suf_clone = suf.clone();
                        let mut ctx =
                            BytesRmw::<SpanByte>::new(k.clone(), init_v.clone(), move |old| {
                                rmw_transform(old, &suf_clone)
                            });
                        let final_st = with_f2_session(&mut sessions, sidx, |s| {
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
                    F2Op::Delete { sess, key } => {
                        let sidx = (*sess as usize) % n_sess;
                        let k = key_bytes(*key % MAX_KEYS);
                        let mut ctx = BytesDelete::new(k.clone());
                        let st = with_f2_session(&mut sessions, sidx, |s| {
                            s.delete(&mut ctx, serials[sidx])
                        });
                        serials[sidx] += 1;
                        assert!(matches!(st, Status::Ok | Status::NotFound));
                        oracle.remove(&k);
                    }
                    F2Op::CompactHot { shift_begin, frac } => {
                        store
                            .hot_store()
                            .shift_read_only_to(store.hot_store().tail_address());
                        with_f2_session(&mut sessions, 0, |s| s.refresh());
                        let begin = store.hot_store().begin_address();
                        let limit = store.hot_read_only_compaction_limit();
                        if limit > begin {
                            let span = limit.control() - begin.control();
                            let target = Address::from_control(
                                begin.control() + (span * u64::from(*frac)) / 255,
                            );
                            let res = store.compact_hot_with_options(
                                target,
                                F2CompactionOptions {
                                    shift_begin: *shift_begin,
                                    threads: 1,
                                },
                            );
                            assert!(
                                matches!(
                                    res,
                                    Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                                ),
                                "compact_hot failed: {res:?}"
                            );
                        }
                    }
                    F2Op::CompactCold { shift_begin, frac } => {
                        with_f2_session(&mut sessions, 0, |s| s.refresh());
                        let limit = store.cold_read_only_compaction_limit();
                        if limit > Address::INVALID {
                            let target = Address::from_control(
                                (limit.control() * u64::from(*frac).max(1)) / 255,
                            );
                            let res = store.compact_cold_with_options(
                                target,
                                F2CompactionOptions {
                                    shift_begin: *shift_begin,
                                    threads: 1,
                                },
                            );
                            assert!(
                                matches!(
                                    res,
                                    Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                                ),
                                "compact_cold failed: {res:?}"
                            );
                        }
                    }
                    F2Op::GrowHotIndex => {
                        if grows < 2 && store.hot_store().system_state().phase == Phase::Rest {
                            with_all_f2_sessions(&mut sessions, |active| {
                                if store.hot_store().grow_index(None) {
                                    grows += 1;
                                    for _ in 0..32 {
                                        for s in active.iter_mut() {
                                            s.refresh();
                                        }
                                        if store.hot_store().system_state().phase == Phase::Rest {
                                            break;
                                        }
                                    }
                                    assert_eq!(store.hot_store().system_state().phase, Phase::Rest);
                                }
                            });
                        }
                    }
                    F2Op::PauseResume { sess } => {
                        let sidx = (*sess as usize) % n_sess;
                        with_f2_session(&mut sessions, sidx, |s| s.refresh());
                    }
                    F2Op::QuiescentCheckpointRecover => {
                        if ckpts < 2 {
                            quiescent_trigger = true;
                            break;
                        }
                    }
                    F2Op::ConcurrentCheckpointRecover => {
                        if ckpts < 2 && store.checkpoint_phase() == F2CheckpointPhase::Rest {
                            ckpts += 1;
                            let tok = with_all_f2_sessions(&mut sessions, |active| {
                                for s in active.iter_mut() {
                                    assert!(s.complete_pending(true));
                                }
                                let tok = store
                                    .checkpoint_async_with_wait(Duration::ZERO, None)
                                    .ok()?;
                                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                                while store.checkpoint_phase() != F2CheckpointPhase::Rest {
                                    for s in active.iter_mut() {
                                        s.refresh();
                                        let _ = s.complete_pending(false);
                                    }
                                    std::thread::sleep(Duration::from_micros(200));
                                    assert!(
                                        std::time::Instant::now() < deadline,
                                        "concurrent F2 checkpoint hung for >10s"
                                    );
                                }
                                Some(tok)
                            });
                            if let Some(tok) = tok {
                                store
                                    .wait_for_checkpoint()
                                    .expect("concurrent F2 checkpoint failed");
                                let mut reopened = F2Kv::<SpanByteKey, SpanByte>::open(cfg.clone())
                                    .expect("reopen F2");
                                reopened
                                    .recover(tok)
                                    .expect("recover concurrent F2 checkpoint");
                                verify_all_span(&reopened, &oracle, MAX_KEYS);
                            }
                        }
                    }
                }
            }
        }

        if quiescent_trigger {
            ckpts += 1;
            let tok = store.checkpoint().expect("quiescent F2 checkpoint");
            let mut reopened = F2Kv::<SpanByteKey, SpanByte>::open(cfg.clone()).expect("reopen F2");
            reopened
                .recover(tok)
                .expect("recover quiescent F2 checkpoint");
            verify_all_span(&reopened, &oracle, MAX_KEYS);
        }
    }

    verify_all_span(&store, &oracle, MAX_KEYS);
}

fn run_f2_atomic(input: &F2FuzzInput) {
    let dir = TempDir::new();
    let cfg = make_f2_config(dir.0.clone(), input);
    let store = F2Kv::<SpanByteKey, AtomicSpanByte>::open(cfg).expect("open F2 atomic");
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut s = store.start_session();
    let mut serial = 1u64;
    const MAX_KEYS: u8 = 24;

    for op in input.ops.iter().take(48) {
        match op {
            F2Op::Upsert { key, val, .. } => {
                let k = key_bytes(*key % MAX_KEYS);
                let v = clamp_val(val);
                let mut ctx =
                    BytesUpsert::<AtomicSpanByte>::new(k.clone(), v.clone()).with_min_capacity(32);
                assert_eq!(s.upsert(&mut ctx, serial), Status::Ok);
                serial += 1;
                oracle.insert(k, v);
            }
            F2Op::Read { key, .. } => {
                let k = key_bytes(*key % MAX_KEYS);
                let mut ctx = BytesRead::<AtomicSpanByte>::new(k.clone());
                let st = s.read(&mut ctx, serial);
                serial += 1;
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
            F2Op::Rmw {
                key, init, suffix, ..
            } => {
                let k = key_bytes(*key % MAX_KEYS);
                let init_v = clamp_val(init);
                let suf = suffix.iter().copied().take(16).collect::<Vec<u8>>();
                let suf_clone = suf.clone();
                let mut ctx =
                    BytesRmw::<AtomicSpanByte>::new(k.clone(), init_v.clone(), move |old| {
                        rmw_transform(old, &suf_clone)
                    })
                    .with_min_capacity(32);
                let st = s.rmw(&mut ctx, serial);
                serial += 1;
                let final_st = if st == Status::Pending {
                    assert!(s.complete_pending(true));
                    ctx.status().unwrap()
                } else {
                    st
                };
                assert_eq!(final_st, Status::Ok);
                let next = match oracle.get(&k) {
                    Some(old) => rmw_transform(old, &suf),
                    None => init_v,
                };
                oracle.insert(k, next);
            }
            F2Op::Delete { key, .. } => {
                let k = key_bytes(*key % MAX_KEYS);
                let mut ctx = BytesDelete::new(k.clone());
                let st = s.delete(&mut ctx, serial);
                serial += 1;
                assert!(matches!(st, Status::Ok | Status::NotFound));
                oracle.remove(&k);
            }
            F2Op::CompactHot { shift_begin, frac } => {
                store
                    .hot_store()
                    .shift_read_only_to(store.hot_store().tail_address());
                s.refresh();
                let paused = s
                    .pause()
                    .map_err(|(_, st)| st)
                    .expect("pause before compact_hot");
                let begin = store.hot_store().begin_address();
                let limit = store.hot_read_only_compaction_limit();
                if limit > begin {
                    let span = limit.control() - begin.control();
                    let target =
                        Address::from_control(begin.control() + (span * u64::from(*frac)) / 255);
                    let res = store.compact_hot_with_options(
                        target,
                        F2CompactionOptions {
                            shift_begin: *shift_begin,
                            threads: 1,
                        },
                    );
                    assert!(matches!(
                        res,
                        Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                    ));
                }
                s = paused.resume().expect("resume after compact_hot");
            }
            F2Op::CompactCold { shift_begin, frac } => {
                s.refresh();
                let paused = s
                    .pause()
                    .map_err(|(_, st)| st)
                    .expect("pause before compact_cold");
                let limit = store.cold_read_only_compaction_limit();
                if limit > Address::INVALID {
                    let target =
                        Address::from_control((limit.control() * u64::from(*frac).max(1)) / 255);
                    let res = store.compact_cold_with_options(
                        target,
                        F2CompactionOptions {
                            shift_begin: *shift_begin,
                            threads: 1,
                        },
                    );
                    assert!(matches!(
                        res,
                        Ok(_) | Err(Status::Aborted | Status::InvalidArgument)
                    ));
                }
                s = paused.resume().expect("resume after compact_cold");
            }
            _ => {}
        }
    }

    assert!(s.complete_pending(true));
    for kidx in 0..MAX_KEYS {
        let k = key_bytes(kidx);
        let mut ctx = BytesRead::<AtomicSpanByte>::new(k.clone());
        let st = s.read(&mut ctx, serial);
        serial += 1;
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
}

fuzz_target!(|input: F2FuzzInput| {
    if input.use_atomic {
        run_f2_atomic(&input);
    } else {
        run_f2_span(&input);
    }
});
