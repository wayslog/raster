//! Two-tier hot/cold `F2Kv` workflow with TOML configuration, hot-to-cold
//! migration, cross-tier RMW promotion, and concurrent joint checkpoints:
//! `cargo run --example f2_tiered`
//!
//! Demonstrates:
//! - Parsing `[f2]`, `[f2.hot]` (with `read_cache`), and `[f2.cold]` via `F2Config::from_toml_str`.
//! - Compacting older hot-tier pages into the cold store and disk-backed `ColdIndex` (`compact_hot`).
//! - Cross-tier read caching (`in_cold_hlog`), hot tombstones masking cold keys, and
//!   cross-tier `BytesRmw` promoting updated cold records back into hot.
//! - Non-blocking concurrent joint checkpoint (`F2Kv::checkpoint_async`) alongside an active session.
//! - Offline `inspect_path` verification and full `latest_checkpoint` + `recover` + `continue_session`.

use rasterkv::{
    F2CheckpointPhase, F2Config, F2Kv, F2Session,
    inspect::{ArtifactKind, inspect_path},
    prelude::*,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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

fn build_f2_config(root: &Path) -> F2Config {
    let toml_text = format!(
        r#"
[f2]
filepath = '{}'
io_threads = 2

[f2.hot]
filepath = "hot"

[f2.hot.index]
table_size = 256

[f2.hot.hlog]
in_mem_size_mb = 128
mutable_fraction = 0.5

[f2.hot.read_cache]
enabled = true
in_mem_size_mb = 128
mutable_fraction = 0.75

[f2.cold]
filepath = "cold"

[f2.cold.index]
table_size = 256
in_mem_size_mb = 128
mutable_fraction = 0.5

[f2.cold.hlog]
in_mem_size_mb = 128
mutable_fraction = 0.5
"#,
        root.display(),
    );

    let mut config = F2Config::from_toml_str(&toml_text).expect("valid F2 TOML config");
    // Use compact 4 KiB pages so hot-to-cold migration triggers with ~120 records.
    let small_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    config.hot_log = small_log;
    config.cold_log = small_log;
    config.cold_index_log = small_log;
    if let Some(rc) = &mut config.hot_read_cache {
        rc.log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.75,
        };
    }
    config
}

fn f2_read(
    session: &mut F2Session<'_, SpanByteKey, SpanByte>,
    key: &[u8],
    serial: u64,
) -> Option<Vec<u8>> {
    let mut read = BytesRead::<SpanByte>::new(key);
    match session.read(&mut read, serial) {
        Status::Ok => read.bytes().map(<[u8]>::to_vec),
        Status::NotFound => None,
        Status::Pending => {
            assert!(session.complete_pending(true));
            let (status, bytes) = read.take_result().expect("pending F2 read result");
            match status {
                Status::Ok => bytes,
                Status::NotFound => None,
                other => panic!("unexpected pending F2 read status: {other:?}"),
            }
        }
        other => panic!("unexpected F2 read status: {other:?}"),
    }
}

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-f2-tiered");
    let config = build_f2_config(dir.path());

    // 1. Open F2, populate hot records, migrate older pages to cold, and run cross-tier ops.
    let (joint_token, session_guid, final_serial) = {
        let store = F2Kv::<SpanByteKey, SpanByte>::open(config.clone()).expect("open F2Kv");
        let mut session = store.start_session();
        let guid = session.guid();
        let mut serial = 1u64;

        for id in 0..280u32 {
            let key = format!("doc:{id:04}");
            let val = format!("cold-v1-{id:04}-{}", "p".repeat(64));
            let mut put = BytesUpsert::<SpanByte>::new(key.into_bytes(), val.into_bytes());
            let st = session.upsert(&mut put, serial);
            if st == Status::Pending {
                assert!(session.complete_pending(true));
            } else {
                assert_eq!(st, Status::Ok);
            }
            serial += 1;
            if id % 16 == 15 {
                session.refresh();
            }
        }
        session.refresh();
        store.wait_for_flushes().expect("hot flushes finish");

        // Migrate flushed hot pages into `ColdStore` + `ColdIndex`.
        let hot_limit = store.hot_compaction_limit();
        let migrated = store
            .compact_hot(hot_limit, 2)
            .expect("hot -> cold compaction succeeds");
        println!(
            "migrated hot up to {:?}: hot_log={} B, cold_log={} B",
            migrated.until,
            store.hot_log_size(),
            store.cold_log_size()
        );
        assert!(
            store.cold_log_size() > 0,
            "cold tier now holds migrated records"
        );

        // Cold read populates hot ReadCache (`in_cold_hlog`), so the repeat read is synchronous.
        let expected_0 = format!("cold-v1-0000-{}", "p".repeat(64)).into_bytes();
        assert_eq!(
            f2_read(&mut session, b"doc:0000", serial),
            Some(expected_0.clone())
        );
        serial += 1;
        let mut cached = BytesRead::<SpanByte>::new(b"doc:0000");
        assert_eq!(session.read(&mut cached, serial), Status::Ok);
        assert_eq!(cached.bytes(), Some(expected_0.as_slice()));
        serial += 1;

        // Cross-tier RMW reads `doc:0001` from cold and promotes the updated value into hot.
        let mut promote = BytesRmw::<SpanByte>::new(b"doc:0001", b"init", |old| {
            let mut out = old.to_vec();
            out.extend_from_slice(b":promoted-to-hot");
            out
        });
        let st = session.rmw(&mut promote, serial);
        if st == Status::Pending {
            assert!(session.complete_pending(true));
            assert_eq!(promote.status(), Some(Status::Ok));
        } else {
            assert_eq!(st, Status::Ok);
        }
        serial += 1;

        // Hot tombstone masks `doc:0002` in cold without rewriting cold storage.
        let del = BytesDelete::new(b"doc:0002");
        let st = session.delete(&del, serial);
        if st == Status::Pending {
            assert!(session.complete_pending(true));
        } else {
            assert_eq!(st, Status::Ok);
        }
        serial += 1;

        // 2. Concurrent non-blocking F2 joint checkpoint while `session` remains active.
        let callback_serial = Arc::new(AtomicU64::new(0));
        let cb_out = Arc::clone(&callback_serial);
        let token = store
            .checkpoint_async(
                false,
                Some(Arc::new(move |status, persisted| {
                    assert_eq!(status, Status::Ok);
                    cb_out.store(persisted, Ordering::Release);
                })),
            )
            .expect("start concurrent F2 joint checkpoint");

        // Active F2Session drives hot & cold CPR phases until the checkpoint returns to Rest.
        while store.checkpoint_phase() != F2CheckpointPhase::Rest {
            session.complete_pending(false);
            std::thread::yield_now();
        }
        store
            .wait_for_checkpoint()
            .expect("concurrent F2 checkpoint committed");
        session.complete_pending(true);

        let persisted = callback_serial.load(Ordering::Acquire);
        assert_eq!(persisted, serial - 1);
        println!("published concurrent F2 checkpoint token={token} (persisted serial={persisted})");
        (token, guid, persisted)
    };

    // 3. Offline inspection verifies the F2 catalog, cold-index token, and 3-store metadata.
    let report = inspect_path(dir.path()).expect("inspect F2 root");
    assert!(report.valid, "offline F2 inspection failed: {report:#?}");
    assert!(
        report
            .artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::F2Catalog && a.valid)
    );
    println!(
        "offline inspect verified {} F2 artifacts",
        report.artifacts.len()
    );

    // 4. Reopen F2, discover `latest_checkpoint`, recover, and verify cross-tier state.
    let mut reopened = F2Kv::<SpanByteKey, SpanByte>::open(config).expect("reopen F2Kv");
    let latest = reopened
        .latest_checkpoint()
        .expect("discover latest F2 token");
    assert_eq!(latest, joint_token);
    let recovered_guids = reopened.recover(latest).expect("recover F2 checkpoint");
    assert!(recovered_guids.contains(&session_guid));

    let (mut session, resumed_serial) = reopened
        .continue_session(session_guid)
        .expect("continue recovered F2 session");
    assert_eq!(resumed_serial, final_serial);

    assert_eq!(
        f2_read(&mut session, b"doc:0000", resumed_serial + 1),
        Some(format!("cold-v1-0000-{}", "p".repeat(64)).into_bytes())
    );
    assert_eq!(
        f2_read(&mut session, b"doc:0001", resumed_serial + 2),
        Some(format!("cold-v1-0001-{}:promoted-to-hot", "p".repeat(64)).into_bytes())
    );
    assert_eq!(f2_read(&mut session, b"doc:0002", resumed_serial + 3), None);
    println!(
        "recovered F2 token={latest}, resumed serial={resumed_serial}, verified cold + promoted + deleted keys"
    );
}
