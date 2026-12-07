#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use raster::core::device::{ReadCallback, WriteCallback};
use raster::core::{
    Address, BytesDelete, BytesRead, BytesRmw, BytesUpsert, Device, FasterKv, LogBuffering,
    LogConfig, Phase, ReadCacheConfig, SpanByte, SpanByteKey, Status, StoreConfig,
};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const CHUNK: u64 = 4096;

struct FaultDevice {
    chunks: Mutex<HashMap<u64, Vec<u8>>>,
    write_fail_mask: u64,
    read_fail_mask: u64,
    read_corrupt_mask: u64,
    corrupt_byte_xor: u8,
    corrupt_zero: bool,
    short_read_mask: u64,
    fail_sync: bool,
    writes: AtomicU64,
    reads: AtomicU64,
}

impl FaultDevice {
    fn from_input(input: &FaultInput) -> Self {
        Self {
            chunks: Mutex::new(HashMap::new()),
            write_fail_mask: input.write_fail_mask,
            read_fail_mask: input.read_fail_mask,
            read_corrupt_mask: input.read_corrupt_mask,
            corrupt_byte_xor: input.corrupt_byte_xor | 1,
            corrupt_zero: input.corrupt_zero,
            short_read_mask: input.short_read_mask,
            fail_sync: input.fail_sync,
            writes: AtomicU64::new(0),
            reads: AtomicU64::new(0),
        }
    }
}

impl Device for FaultDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        let n = self.writes.fetch_add(1, Ordering::Relaxed);
        if n < 64 && ((self.write_fail_mask >> n) & 1) == 1 {
            done(Err(io::Error::new(
                io::ErrorKind::Other,
                "injected write error",
            )));
            return;
        }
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
        let n = self.reads.fetch_add(1, Ordering::Relaxed);
        if n < 64 && ((self.read_fail_mask >> n) & 1) == 1 {
            done(Err(io::Error::new(
                io::ErrorKind::Other,
                "injected read error",
            )));
            return;
        }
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
        if n < 64 && ((self.short_read_mask >> n) & 1) == 1 && !out.is_empty() {
            out.truncate(out.len() / 2);
            done(Ok(out));
            return;
        }
        if n < 64 && ((self.read_corrupt_mask >> n) & 1) == 1 && !out.is_empty() {
            let idx = (n as usize * 13) % out.len();
            if self.corrupt_zero {
                let end = (idx + 16).min(out.len());
                out[idx..end].fill(0);
            } else {
                out[idx] ^= self.corrupt_byte_xor;
            }
        }
        done(Ok(out));
    }

    fn sync(&self) -> io::Result<()> {
        if self.fail_sync {
            Err(io::Error::new(io::ErrorKind::Other, "injected sync error"))
        } else {
            Ok(())
        }
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        let aligned = (offset / CHUNK) * CHUNK;
        let cut = aligned / CHUNK;
        self.chunks.lock().unwrap().retain(|&cid, _| cid >= cut);
        done(aligned);
    }
}

#[derive(Arbitrary, Debug)]
struct FaultInput {
    write_fail_mask: u64,
    read_fail_mask: u64,
    read_corrupt_mask: u64,
    corrupt_byte_xor: u8,
    corrupt_zero: bool,
    short_read_mask: u64,
    fail_sync: bool,
    enable_rc: bool,
    mutable_sel: u8,
    ops: Vec<FaultOp>,
}

#[derive(Arbitrary, Debug)]
enum FaultOp {
    Upsert {
        key: u8,
        val: Vec<u8>,
    },
    Read {
        key: u8,
    },
    Rmw {
        key: u8,
        init: Vec<u8>,
        suf: Vec<u8>,
    },
    Delete {
        key: u8,
    },
    ShiftReadOnly,
    WaitFlushes,
    Compact {
        shift_begin: bool,
        frac: u8,
    },
    GrowIndex,
    Scan {
        double_buf: bool,
    },
}

fn expand_fault_val(v: &[u8]) -> Vec<u8> {
    if v.is_empty() {
        return Vec::new();
    }
    let tag = v[0];
    if tag == 255 {
        // Push right up near the 4096-byte page boundary (staying within valid record size).
        let target_len = 3800 + (v.get(1).copied().unwrap_or(0) as usize % 200);
        (0..target_len).map(|i| v[i % v.len()]).collect()
    } else if tag >= 160 {
        let target_len = ((tag - 159) as usize) * 16;
        (0..target_len).map(|i| v[i % v.len()]).collect()
    } else {
        v.iter().copied().take(256).collect()
    }
}

fn key_bytes(k: u8) -> Vec<u8> {
    vec![k; ((k as usize) % 16) + 1]
}

fuzz_target!(|input: FaultInput| {
    let device = Arc::new(FaultDevice::from_input(&input));
    let cfg = StoreConfig {
        index_buckets: 16,
        log: LogConfig {
            page_bits: 12, // 4 KiB
            memory_pages: 2,
            mutable_fraction: match input.mutable_sel % 3 {
                0 => 0.0,
                1 => 0.5,
                _ => 0.75,
            },
        },
        read_cache: if input.enable_rc {
            Some(ReadCacheConfig {
                pre_allocate: false,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 2,
                    mutable_fraction: 0.5,
                },
            })
        } else {
            None
        },
        ..StoreConfig::default()
    };

    let store = FasterKv::<SpanByteKey, SpanByte>::with_device(cfg, device);
    let mut s = store.start_session();
    let mut serial = 1u64;
    let mut grows = 0usize;

    for op in input.ops.iter().take(64) {
        match op {
            FaultOp::Upsert { key, val } => {
                let k = key_bytes(*key % 24);
                let v = expand_fault_val(val);
                let mut ctx = BytesUpsert::<SpanByte>::new(k, v);
                let st = s.upsert(&mut ctx, serial);
                serial += 1;
                let _ = st;
            }
            FaultOp::Read { key } => {
                let k = key_bytes(*key % 24);
                let mut ctx = BytesRead::<SpanByte>::new(k);
                let st = s.read(&mut ctx, serial);
                serial += 1;
                if st == Status::Pending {
                    let _ = s.complete_pending(true);
                }
            }
            FaultOp::Rmw { key, init, suf } => {
                let k = key_bytes(*key % 24);
                let init_v: Vec<u8> = init.iter().copied().take(120).collect();
                let suf_v: Vec<u8> = suf.iter().copied().take(16).collect();
                let mut ctx = BytesRmw::<SpanByte>::new(k, init_v, move |old| {
                    let mut out = old.to_vec();
                    out.extend_from_slice(&suf_v);
                    out.truncate(140);
                    out
                });
                let st = s.rmw(&mut ctx, serial);
                serial += 1;
                if st == Status::Pending {
                    let _ = s.complete_pending(true);
                }
            }
            FaultOp::Delete { key } => {
                let k = key_bytes(*key % 24);
                let mut ctx = BytesDelete::new(k);
                let _ = s.delete(&mut ctx, serial);
                serial += 1;
            }
            FaultOp::ShiftReadOnly => {
                store.shift_read_only_to(store.tail_address());
                s.refresh();
            }
            FaultOp::WaitFlushes => {
                // Refresh our session so our own epoch does not pin safe_read_only;
                // then wait_for_flushes must NEVER hang even when writes failed!
                s.refresh();
                let _ = store.wait_for_flushes();
            }
            FaultOp::Compact { shift_begin, frac } => {
                s.refresh();
                let begin = store.begin_address();
                let safe_ro = store.safe_read_only_address();
                if safe_ro > begin {
                    let span = safe_ro.control() - begin.control();
                    let target =
                        Address::from_control(begin.control() + (span * u64::from(*frac)) / 255);
                    let _ = s.compact(target, *shift_begin, 1, false);
                }
            }
            FaultOp::GrowIndex => {
                if grows < 2 && store.system_state().phase == Phase::Rest && store.grow_index(None)
                {
                    grows += 1;
                    for _ in 0..32 {
                        s.refresh();
                        if store.system_state().phase == Phase::Rest {
                            break;
                        }
                    }
                }
            }
            FaultOp::Scan { double_buf } => {
                let buf = if *double_buf {
                    LogBuffering::DoublePage
                } else {
                    LogBuffering::SinglePage
                };
                let mut it =
                    store.scan_records(store.begin_address(), store.safe_read_only_address(), buf);
                while let Ok(Some(rec)) = it.next_record() {
                    let _ = rec.key_bytes().len();
                    let _ = rec.value_bytes().map(<[u8]>::len);
                }
            }
        }
    }

    let _ = s.complete_pending(true);
    s.refresh();
    drop(s);
    let _ = store.wait_for_flushes();
    drop(store);
});
