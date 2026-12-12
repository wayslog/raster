//! End-to-end zero-step bidirectional binary compatibility integration tests
//! against unmodified upstream C++ FASTER (`FASTER/cc` single-tier `FasterKv`
//! fixed-size & variable-length and multi-tier `F2Kv` hot + cold + `ColdIndex`).

#![cfg(unix)]

use rasterkv::inspect::inspect_path;
use rasterkv::{
    BytesDelete, BytesRead, BytesUpsert, DeleteContext, F2Config, F2Kv, FasterKv, Guid, KeyContext,
    LogConfig, ReadContext, RmwContext, SpanByte, SpanByteKey, Status, StoreConfig, UpsertContext,
    ValueSlot, faster_hash_u64,
};
use std::cell::Cell;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::rc::Rc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const TABLE_SIZE: u64 = 2048;

fn cpp_standard_log() -> LogConfig {
    // Upstream C++ FASTER `PersistentMemoryMalloc` compiles with `kPageSize = 32 MiB` (`page_bits = 25`)
    // and requires at least `kNumHeadPages + 2 = 6` pages (`256 MiB` = 8 pages).
    LogConfig {
        page_bits: 25,
        memory_pages: 8,
        mutable_fraction: 0.5,
    }
}

fn locate_faster_cpp_root() -> Option<PathBuf> {
    if let Some(val) = std::env::var_os("FASTER_CPP_ROOT") {
        let p = PathBuf::from(val);
        if p.join("cc/src/core/faster.h").is_file() {
            return Some(p);
        }
        if p.join("src/core/faster.h").is_file() {
            return p.parent().map(Path::to_path_buf);
        }
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if let Some(parent) = manifest.parent() {
        let sibling = parent.join("FASTER");
        if sibling.join("cc/src/core/faster.h").is_file() {
            return Some(sibling);
        }
    }
    None
}

fn cpp_driver_binary() -> Option<&'static Path> {
    static DRIVER: OnceLock<Option<PathBuf>> = OnceLock::new();
    DRIVER
        .get_or_init(|| {
            let Some(faster_root) = locate_faster_cpp_root() else {
                if std::env::var_os("FASTER_CPP_REQUIRED").is_some() {
                    panic!(
                        "FASTER_CPP_REQUIRED is set, but FASTER_CPP_ROOT could not be found"
                    );
                }
                eprintln!(
                    "skipping C++ interop test: upstream FASTER/cc not found (set FASTER_CPP_ROOT)"
                );
                return None;
            };

            let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            let out_bin = std::env::temp_dir().join(format!(
                "raster-cpp-interop-driver-{}",
                std::process::id()
            ));
            let cxx = std::env::var("CXX").unwrap_or_else(|_| {
                if cfg!(target_os = "macos") {
                    "clang++".into()
                } else {
                    "g++".into()
                }
            });

            let mut cmd = Command::new(&cxx);
            cmd.args(["-std=c++17", "-O2", "-DNDEBUG", "-pthread", "-Wno-switch"]);
            if cfg!(target_os = "macos") {
                cmd.arg("-Wno-non-pod-varargs");
                cmd.arg(format!(
                    "-I{}",
                    manifest.join("tests/cpp_interop/macos_shim").display()
                ));
            }
            cmd.arg(format!("-I{}", faster_root.join("cc/src").display()));
            cmd.arg(manifest.join("tests/cpp_interop/driver.cc"));
            cmd.arg(faster_root.join("cc/src/core/address.cc"));
            cmd.arg(faster_root.join("cc/src/core/lss_allocator.cc"));
            cmd.arg(faster_root.join("cc/src/core/thread.cc"));
            if cfg!(target_os = "linux") {
                cmd.arg(faster_root.join("cc/src/environment/file_linux.cc"));
                cmd.args(["-laio", "-luuid", "-ltbb", "-lstdc++fs"]);
            }
            cmd.arg("-o").arg(&out_bin);

            let output = cmd
                .output()
                .unwrap_or_else(|e| panic!("failed to invoke C++ compiler `{cxx}`: {e}"));
            if !output.status.success() {
                panic!(
                    "failed to compile tests/cpp_interop/driver.cc with `{cxx}`:\nstdout:\n{}\nstderr:\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            Some(out_bin)
        })
        .as_deref()
}

fn run_cpp_driver(bin: &Path, args: &[&str]) -> (Guid, Guid, u64) {
    let output = Command::new(bin)
        .args(args)
        .output()
        .expect("spawn cpp_interop driver");
    if !output.status.success() {
        panic!(
            "cpp_interop driver {:?} failed (status {:?}):\nstdout:\n{}\nstderr:\n{}",
            args,
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }
    let line = String::from_utf8(output.stdout).expect("utf8 stdout");
    let parts: Vec<&str> = line.split_whitespace().collect();
    assert_eq!(
        parts.len(),
        3,
        "expected `<token> <guid> <serial>` from cpp_interop driver, got: {line:?}"
    );
    let token = Guid::parse(parts[0]).expect("parse C++ token Guid");
    let guid = Guid::parse(parts[1]).expect("parse C++ session Guid");
    let serial: u64 = parts[2].parse().expect("parse C++ serial");
    (token, guid, serial)
}

fn bucket7_collision_keys(table_size: u64, count: usize) -> Vec<u64> {
    let mut out = Vec::with_capacity(count);
    let mut cand = 1_000_000u64;
    while out.len() < count {
        if (faster_hash_u64(cand) & (table_size - 1)) == 7 {
            out.push(cand);
        }
        cand += 1;
    }
    out
}

#[derive(Clone)]
struct U64Op {
    key: u64,
    value: u64,
    done: Rc<Cell<Option<(Status, u64)>>>,
}

impl U64Op {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            done: Rc::default(),
        }
    }
}

// SAFETY: fixed-size `u64` key.
unsafe impl KeyContext<u64> for U64Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for U64Op {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Relaxed);
    }
    fn get_atomic(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Acquire);
    }
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size `AtomicU64` value.
unsafe impl UpsertContext<u64, AtomicU64> for U64Op {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Release);
        true
    }
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size `AtomicU64` value.
unsafe impl DeleteContext<u64> for U64Op {
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, 0)));
    }
}

// SAFETY: fixed-size `AtomicU64` value.
unsafe impl RmwContext<u64, AtomicU64> for U64Op {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }
    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.value));
    }
    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.value, Ordering::AcqRel);
        true
    }
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, self.value)));
    }
}

struct TempInteropDir(PathBuf);

impl TempInteropDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("raster-{prefix}-{}", Guid::new()));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempInteropDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn make_var_key(k: u64) -> String {
    let ch = char::from(b'a' + (k % 26) as u8);
    let tail: String = std::iter::repeat_n(ch, (k % 37) as usize).collect();
    format!("varlen-key-{k}-{tail}")
}

fn make_var_val(k: u64, tag: u64) -> String {
    let extra = ((k * 13 + tag) % 240) as usize;
    let ch = char::from(b'A' + (k % 26) as u8);
    let tail: String = std::iter::repeat_n(ch, extra).collect();
    format!("val:{k}:{tag}:{tail}")
}

#[test]
fn cpp_to_rust_to_cpp_to_rust_single_tier_fixed_u64_with_overflow_and_sessions() {
    let Some(bin) = cpp_driver_binary() else {
        return;
    };
    let dir = TempInteropDir::new("cpp-single-fixed");
    let dir_str = dir.0.to_str().unwrap();

    // Round 1 (C++): create store, write 1000 base keys + RMW + deletes + 20-key overflow chain, checkpoint.
    let (tok1, session_guid, serial1) =
        run_cpp_driver(bin, &["single-fixed-create", dir_str, "2048"]);
    assert!(dir.0.join("log.log0").is_file());
    assert!(
        dir.0
            .join("index-checkpoints")
            .join(tok1.to_string())
            .join("ofb.dat")
            .is_file()
    );
    let report1 = inspect_path(&dir.0).unwrap();
    assert!(
        report1.valid,
        "Rust inspect_path must validate C++ FasterKv root: {report1:?}"
    );

    let store_cfg = StoreConfig {
        index_buckets: TABLE_SIZE,
        filepath: Some(dir.0.clone()),
        checkpoint_dir: None,
        log: cpp_standard_log(),
        ..StoreConfig::default()
    };

    // Round 2 (Rust): open directly with zero conversion, recover, continue_session, verify, mutate, checkpoint.
    let (tok2, serial2) = {
        let mut store = FasterKv::<u64, AtomicU64>::open(store_cfg.clone()).unwrap();
        let info = store.recover(tok1, tok1).unwrap();
        assert!(info.sessions.contains(&session_guid));
        let (mut session, cont_serial) = store.continue_session(session_guid).unwrap();
        assert_eq!(cont_serial, serial1);
        let mut serial = cont_serial;

        for k in 0..1000u64 {
            serial += 1;
            let mut op = U64Op::new(k, 0);
            let st = session.read(&mut op, serial);
            let (st, val) = if st == Status::Pending {
                assert!(session.complete_pending(true));
                op.done.take().unwrap()
            } else {
                (st, op.value)
            };
            if k < 50 {
                assert_eq!((st, val), (Status::Ok, k * 17 + 3 + 1000));
            } else if (100..130).contains(&k) {
                assert_eq!(st, Status::NotFound);
            } else {
                assert_eq!((st, val), (Status::Ok, k * 17 + 3));
            }
        }

        let collisions = bucket7_collision_keys(TABLE_SIZE, 20);
        for (i, &ck) in collisions.iter().enumerate() {
            serial += 1;
            let mut op = U64Op::new(ck, 0);
            let st = session.read(&mut op, serial);
            let (st, val) = if st == Status::Pending {
                assert!(session.complete_pending(true));
                op.done.take().unwrap()
            } else {
                (st, op.value)
            };
            assert_eq!((st, val), (Status::Ok, 900_000 + i as u64));
        }

        // Mutate in Rust before handing back to C++:
        for k in 0..50u64 {
            serial += 1;
            let mut op = U64Op::new(k, 2000);
            assert_eq!(session.rmw(&mut op, serial), Status::Ok);
        }
        for k in 100..110u64 {
            serial += 1;
            let mut op = U64Op::new(k, k * 100);
            assert_eq!(session.upsert(&mut op, serial), Status::Ok);
        }
        for k in 130..150u64 {
            serial += 1;
            let op = U64Op::new(k, 0);
            assert_eq!(session.delete(&op, serial), Status::Ok);
        }
        for k in 2000..2200u64 {
            serial += 1;
            let mut op = U64Op::new(k, k * 31 + 7);
            assert_eq!(session.upsert(&mut op, serial), Status::Ok);
        }
        for &ck in &collisions {
            serial += 1;
            let mut op = U64Op::new(ck, 55);
            assert_eq!(session.rmw(&mut op, serial), Status::Ok);
        }

        let tok2 = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Rest {
            session.complete_pending(false);
        }
        (tok2, serial)
    };

    // Round 3 (C++): open Rust's checkpoint directly, continue session, verify Rust's mutations, mutate & checkpoint.
    let (tok3, guid3, serial3) = run_cpp_driver(
        bin,
        &[
            "single-fixed-recover-mutate",
            dir_str,
            "2048",
            &tok2.to_string(),
            &session_guid.to_string(),
            &serial2.to_string(),
        ],
    );
    assert_eq!(guid3, session_guid);

    // Round 4 (Rust): open C++'s round-3 checkpoint directly and verify!
    let mut store = FasterKv::<u64, AtomicU64>::open(store_cfg).unwrap();
    store.recover(tok3, tok3).unwrap();
    let (mut session, cont_serial3) = store.continue_session(session_guid).unwrap();
    assert_eq!(cont_serial3, serial3);
    let mut serial = cont_serial3;
    for k in 2000..2050u64 {
        serial += 1;
        let mut op = U64Op::new(k, 0);
        let st = session.read(&mut op, serial);
        let (st, val) = if st == Status::Pending {
            assert!(session.complete_pending(true));
            op.done.take().unwrap()
        } else {
            (st, op.value)
        };
        assert_eq!((st, val), (Status::Ok, k * 31 + 7 + 500));
    }
    for k in 2050..2070u64 {
        serial += 1;
        let mut op = U64Op::new(k, 0);
        let st = session.read(&mut op, serial);
        let st = if st == Status::Pending {
            assert!(session.complete_pending(true));
            op.done.take().unwrap().0
        } else {
            st
        };
        assert_eq!(st, Status::NotFound);
    }
    for k in 3000..3100u64 {
        serial += 1;
        let mut op = U64Op::new(k, 0);
        let st = session.read(&mut op, serial);
        let (st, val) = if st == Status::Pending {
            assert!(session.complete_pending(true));
            op.done.take().unwrap()
        } else {
            (st, op.value)
        };
        assert_eq!((st, val), (Status::Ok, k * 41 + 9));
    }
}

#[test]
fn rust_to_cpp_to_rust_single_tier_varlen_span_byte_roundtrip() {
    let Some(bin) = cpp_driver_binary() else {
        return;
    };
    let dir = TempInteropDir::new("cpp-single-varlen");
    let dir_str = dir.0.to_str().unwrap();

    let store_cfg = StoreConfig {
        index_buckets: TABLE_SIZE,
        filepath: Some(dir.0.clone()),
        checkpoint_dir: None,
        log: cpp_standard_log(),
        ..StoreConfig::default()
    };

    // Round 1 (Rust): create variable-length SpanByteKey -> SpanByte store, checkpoint.
    let (tok1, session_guid, serial1) = {
        let store = FasterKv::<SpanByteKey, SpanByte>::open(store_cfg.clone()).unwrap();
        let mut session = store.start_session();
        let guid = session.guid();
        let mut serial = 0u64;

        for k in 0..300u64 {
            serial += 1;
            let key_s = make_var_key(k);
            let val_s = if k == 0 {
                String::new()
            } else {
                make_var_val(k, 1)
            };
            let mut up = BytesUpsert::<SpanByte>::new(key_s.as_bytes(), val_s.as_bytes());
            assert_eq!(session.upsert(&mut up, serial), Status::Ok);
        }
        for k in 50..70u64 {
            serial += 1;
            let key_s = make_var_key(k);
            let del = BytesDelete::new(key_s.as_bytes());
            assert_eq!(session.delete(&del, serial), Status::Ok);
        }

        let tok1 = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != rasterkv::Phase::Rest {
            session.complete_pending(false);
        }
        (tok1, guid, serial)
    };

    // Round 2 (C++): open Rust varlen store, continue session, verify, mutate & checkpoint.
    let (tok2, guid2, serial2) = run_cpp_driver(
        bin,
        &[
            "single-varlen-recover-mutate",
            dir_str,
            "2048",
            &tok1.to_string(),
            &session_guid.to_string(),
            &serial1.to_string(),
        ],
    );
    assert_eq!(guid2, session_guid);

    // Round 3 (Rust): open C++ varlen checkpoint, continue session, verify all variable-length payloads!
    let mut store = FasterKv::<SpanByteKey, SpanByte>::open(store_cfg).unwrap();
    store.recover(tok2, tok2).unwrap();
    let (mut session, cont_serial) = store.continue_session(session_guid).unwrap();
    assert_eq!(cont_serial, serial2);
    let mut serial = cont_serial;

    for k in 0..360u64 {
        serial += 1;
        let key_s = make_var_key(k);
        let mut rd = BytesRead::<SpanByte>::new(key_s.as_bytes());
        let st = session.read(&mut rd, serial);
        let (final_st, got_bytes) = if st == Status::Pending {
            assert!(session.complete_pending(true));
            rd.take_result().expect("pending BytesRead result")
        } else {
            (st, rd.bytes().map(<[u8]>::to_vec))
        };
        if (50..80).contains(&k) {
            assert_eq!(final_st, Status::NotFound);
        } else if k == 0 {
            assert_eq!(final_st, Status::Ok);
            assert_eq!(got_bytes.as_deref(), Some(&b""[..]));
        } else if !(30..300).contains(&k) {
            let expected = make_var_val(k, 2);
            assert_eq!(final_st, Status::Ok);
            assert_eq!(got_bytes.as_deref(), Some(expected.as_bytes()));
        } else {
            let expected = make_var_val(k, 1);
            assert_eq!(final_st, Status::Ok);
            assert_eq!(got_bytes.as_deref(), Some(expected.as_bytes()));
        }
    }
}

#[test]
fn cpp_to_rust_to_cpp_f2_multitier_hot_cold_compaction_and_sessions() {
    let Some(bin) = cpp_driver_binary() else {
        return;
    };
    let root = TempInteropDir::new("cpp-f2-roundtrip");
    let hot_dir = root.0.join("hot");
    let cold_dir = root.0.join("cold");

    // Round 1 (C++): create F2Kv store (NO f2-checkpoints catalog!), compact 0..600 to cold,
    // write hot updates/RMWs/tombstones/new keys, and checkpoint!
    let (tok1, session_guid, serial1) = run_cpp_driver(
        bin,
        &[
            "f2-create",
            hot_dir.to_str().unwrap(),
            cold_dir.to_str().unwrap(),
            "2048",
            "2048",
        ],
    );
    assert!(!root.0.join("f2-checkpoints").exists());
    assert!(cold_dir.join("cold-index/log.log0").is_file());
    let report = inspect_path(&root.0).unwrap();
    assert!(
        report.valid,
        "Rust inspect_path must validate catalog-less C++ F2 directory: {report:?}"
    );

    let f2_cfg = F2Config {
        hot_index_buckets: TABLE_SIZE,
        cold_index_buckets: TABLE_SIZE,
        hot_log: cpp_standard_log(),
        cold_log: cpp_standard_log(),
        cold_index_log: cpp_standard_log(),
        ..F2Config::new(&root.0)
    };

    // Round 2 (Rust): open C++ F2 directory directly, auto-discover `latest_checkpoint()`,
    // recover, continue_session, verify cold + ColdIndex + hot + tombstones, mutate, compact_hot, checkpoint!
    let (tok2, serial2) = {
        let mut f2 = F2Kv::<u64, AtomicU64>::open(f2_cfg).unwrap();
        assert_eq!(f2.latest_checkpoint(), Ok(tok1));
        let sessions = f2.recover(tok1).unwrap();
        assert!(sessions.contains(&session_guid));

        let (mut s, cont_serial) = f2.continue_session(session_guid).unwrap();
        assert_eq!(cont_serial, serial1);
        let mut serial = cont_serial;

        let read_f2 = |s: &mut rasterkv::F2Session<'_, u64, AtomicU64>, k: u64, ser: &mut u64| {
            *ser += 1;
            let mut op = U64Op::new(k, 0);
            let st = s.read(&mut op, *ser);
            if st == Status::Pending {
                assert!(s.complete_pending(true));
                op.done.take().unwrap()
            } else {
                (st, op.value)
            }
        };

        for k in 0..800u64 {
            let (st, val) = read_f2(&mut s, k, &mut serial);
            if k < 40 {
                assert_eq!((st, val), (Status::Ok, k * 100 + 7));
            } else if k < 80 {
                assert_eq!((st, val), (Status::Ok, k * 10 + 501));
            } else if k < 110 {
                assert_eq!(st, Status::NotFound);
            } else if k < 600 {
                assert_eq!((st, val), (Status::Ok, k * 10 + 1));
            } else {
                assert_eq!((st, val), (Status::Ok, k * 20 + 3));
            }
        }

        // Mutate in Rust:
        for k in 80..90u64 {
            serial += 1;
            let mut op = U64Op::new(k, k * 1000);
            let st = s.upsert(&mut op, serial);
            if st == Status::Pending {
                assert!(s.complete_pending(true));
            }
        }
        for k in 110..130u64 {
            serial += 1;
            let op = U64Op::new(k, 0);
            let st = s.delete(&op, serial);
            if st == Status::Pending {
                assert!(s.complete_pending(true));
            }
        }
        for k in 130..200u64 {
            serial += 1;
            let mut op = U64Op::new(k, 777);
            let st = s.rmw(&mut op, serial);
            if st == Status::Pending {
                assert!(s.complete_pending(true));
            }
        }
        drop(s);

        // Quiescent checkpoint shifts hot safe_read_only to tail, allowing immediate hot->cold compaction!
        let _mid_tok = f2.checkpoint().unwrap();
        let cut = f2.hot_read_only_compaction_limit();
        assert!(cut > f2.hot_store().begin_address());
        assert_eq!(f2.compact_hot(cut, 2).unwrap().begin_address, cut);

        // Start a session with the same GUID and add fresh hot keys 800..950 after compact_hot!
        let mut s2 = f2.start_session_with_guid(session_guid);
        for k in 800..950u64 {
            serial += 1;
            let mut op = U64Op::new(k, k * 30 + 9);
            assert_eq!(s2.upsert(&mut op, serial), Status::Ok);
        }
        drop(s2);

        let tok2 = f2.checkpoint().unwrap();
        (tok2, serial)
    };

    // Round 3 (C++): open Rust's F2 checkpoint (both cold-compacted & hot keys + ColdIndex chunks),
    // continue session across BOTH hot_store and cold_store, and verify all 950 keys!
    let (_tok_out, guid_out, _ser_out) = run_cpp_driver(
        bin,
        &[
            "f2-recover-mutate",
            hot_dir.to_str().unwrap(),
            cold_dir.to_str().unwrap(),
            "2048",
            "2048",
            &tok2.to_string(),
            &session_guid.to_string(),
            &serial2.to_string(),
            "verify-after-rust-round1",
        ],
    );
    assert_eq!(guid_out, session_guid);
}

#[test]
fn rust_to_cpp_to_rust_f2_multitier_concurrent_checkpoint_and_cpp_toml() {
    let Some(bin) = cpp_driver_binary() else {
        return;
    };
    let root = TempInteropDir::new("rust-f2-origin");
    let hot_dir = root.0.join("hot");
    let cold_dir = root.0.join("cold");

    // Parse a pure C++-style `[f2.hot]` / `[f2.cold]` TOML config WITHOUT `f2.filepath`!
    let toml_text = format!(
        r#"
[f2.hot]
filepath = '{}'
[f2.hot.hlog]
in_mem_size_mb = 256
mutable_fraction = 0.5
[f2.hot.index]
table_size = 2048

[f2.cold]
filepath = '{}'
[f2.cold.hlog]
in_mem_size_mb = 256
mutable_fraction = 0.5
[f2.cold.index]
table_size = 2048
in_mem_size_mb = 256
mutable_fraction = 0.5
"#,
        hot_dir.display(),
        cold_dir.display()
    );
    let toml_cfg = F2Config::from_toml_str(&toml_text).unwrap();
    assert!(toml_cfg.root.as_os_str().is_empty());

    // Round 1 (Rust): populate F2Kv, compact 0..500 to cold, write hot keys 500..700,
    // and checkpoint via non-blocking `checkpoint_async`!
    let (tok1, session_guid, serial1) = {
        let mut f2 = F2Kv::<u64, AtomicU64>::open(toml_cfg.clone()).unwrap();
        let mut s = f2.start_session();
        let guid = s.guid();
        let mut serial = 0u64;

        for k in 0..500u64 {
            serial += 1;
            let mut op = U64Op::new(k, k * 13 + 5);
            assert_eq!(s.upsert(&mut op, serial), Status::Ok);
        }
        for k in 0..30u64 {
            serial += 1;
            let mut op = U64Op::new(k, 200);
            assert_eq!(s.rmw(&mut op, serial), Status::Ok);
        }
        for k in 50..70u64 {
            serial += 1;
            let op = U64Op::new(k, 0);
            assert_eq!(s.delete(&op, serial), Status::Ok);
        }
        drop(s);

        // Shift hot read-only via checkpoint, then compact 0..500 into ColdStore + ColdIndex!
        let _prep = f2.checkpoint().unwrap();
        let cut = f2.hot_read_only_compaction_limit();
        assert!(cut > f2.hot_store().begin_address());
        assert_eq!(f2.compact_hot(cut, 2).unwrap().begin_address, cut);

        // Start session with the same GUID, write hot keys 500..700, and run concurrent `checkpoint_async`!
        let mut s = f2.start_session_with_guid(guid);
        for k in 500..700u64 {
            serial += 1;
            let mut op = U64Op::new(k, k * 19 + 2);
            assert_eq!(s.upsert(&mut op, serial), Status::Ok);
        }
        let tok1 = f2.checkpoint_async_with_wait(Duration::ZERO, None).unwrap();
        while f2.checkpoint_phase() != rasterkv::F2CheckpointPhase::Rest {
            s.refresh();
            s.complete_pending(false);
            std::thread::yield_now();
        }
        f2.wait_for_checkpoint().unwrap();
        drop(s);
        (tok1, guid, serial)
    };

    // Round 2 (C++): open Rust's `checkpoint_async` F2 store, verify cold + hot,
    // mutate + CompactHotLog + Checkpoint in C++!
    let (tok2, guid2, serial2) = run_cpp_driver(
        bin,
        &[
            "f2-recover-mutate",
            hot_dir.to_str().unwrap(),
            cold_dir.to_str().unwrap(),
            "2048",
            "2048",
            &tok1.to_string(),
            &session_guid.to_string(),
            &serial1.to_string(),
            "mutate-from-rust-origin",
        ],
    );
    assert_eq!(guid2, session_guid);
    assert_ne!(tok2, tok1);

    // Round 3 (Rust): reopen via BOTH C++-style TOML AND `F2Config::new(&root.0)` (verify
    // `latest_checkpoint()` discovers C++'s newer `tok2`!), recover, continue_session, and verify!
    let mut f2 = F2Kv::<u64, AtomicU64>::open(F2Config {
        hot_index_buckets: TABLE_SIZE,
        cold_index_buckets: TABLE_SIZE,
        hot_log: cpp_standard_log(),
        cold_log: cpp_standard_log(),
        cold_index_log: cpp_standard_log(),
        ..F2Config::new(&root.0)
    })
    .unwrap();
    assert_eq!(f2.latest_checkpoint(), Ok(tok2));
    let sessions = f2.recover(tok2).unwrap();
    assert!(sessions.contains(&session_guid));
    let (mut s, cont_serial) = f2.continue_session(session_guid).unwrap();
    assert_eq!(cont_serial, serial2);
    let mut serial = cont_serial;

    for k in 0..900u64 {
        serial += 1;
        let mut op = U64Op::new(k, 0);
        let st = s.read(&mut op, serial);
        let (st, val) = if st == Status::Pending {
            assert!(s.complete_pending(true));
            op.done.take().unwrap()
        } else {
            (st, op.value)
        };
        if k < 30 {
            assert_eq!((st, val), (Status::Ok, k * 13 + 205));
        } else if (50..70).contains(&k) || (130..145).contains(&k) {
            assert_eq!(st, Status::NotFound);
        } else if (100..130).contains(&k) {
            assert_eq!((st, val), (Status::Ok, k * 13 + 905));
        } else if k < 500 {
            assert_eq!((st, val), (Status::Ok, k * 13 + 5));
        } else if k < 700 {
            assert_eq!((st, val), (Status::Ok, k * 19 + 2));
        } else if k < 850 {
            assert_eq!((st, val), (Status::Ok, k * 23 + 11));
        } else {
            assert_eq!((st, val), (Status::Ok, k * 29 + 4));
        }
    }
}
