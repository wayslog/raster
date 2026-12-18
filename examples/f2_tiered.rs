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

mod example_support;

use example_support::{TempDir, read_f2_bytes, toml_path};
use rasterkv::{
    F2Config, F2Kv,
    inspect::{ArtifactKind, inspect_path},
    prelude::*,
    tier::F2CheckpointPhase,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

fn build_f2_config(root: &Path) -> F2Config {
    let toml_text = format!(
        r#"
[f2]
filepath = {}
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
        toml_path(root),
    );

    let mut config = F2Config::from_toml_str(&toml_text).expect("valid F2 TOML config");
    // Use compact 4 KiB pages so hot-to-cold migration triggers with ~280 records.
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

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-f2-tiered");
    let config = build_f2_config(dir.path());

    // 1. Open F2, populate hot records, migrate older pages to cold, and run cross-tier ops.
    let (joint_token, setup_guid, setup_serial, active_guid, active_serial) = {
        let store = F2Kv::<SpanByteKey, SpanByte>::open(config.clone()).expect("open F2Kv");
        let (setup_guid, setup_serial) = {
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
                    assert_eq!(put.status(), Some(Status::Ok));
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
                read_f2_bytes(&mut session, b"doc:0000", serial),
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
                assert_eq!(del.status(), Some(Status::Ok));
            } else {
                assert_eq!(st, Status::Ok);
            }
            session.complete_pending(true);
            (guid, serial)
        };

        // 2. Concurrent non-blocking F2 joint checkpoint:
        //    A dedicated worker thread drives its active `F2Session` while the
        //    session-free coordinator thread calls `checkpoint_async` + `wait_for_checkpoint`.
        let worker_ready = AtomicBool::new(false);
        let ckpt_done = AtomicBool::new(false);
        let callback_serial = Arc::new(AtomicU64::new(0));

        let (token, active_guid, active_persisted) = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let mut active = store.start_session();
                let guid = active.guid();
                let mut put =
                    BytesUpsert::<SpanByte>::new(b"doc:live", b"written-by-active-worker");
                let st = active.upsert(&mut put, 77);
                if st == Status::Pending {
                    assert!(active.complete_pending(true));
                    assert_eq!(put.status(), Some(Status::Ok));
                } else {
                    assert_eq!(st, Status::Ok);
                }
                worker_ready.store(true, Ordering::Release);
                while !ckpt_done.load(Ordering::Acquire)
                    || store.checkpoint_phase() != F2CheckpointPhase::Rest
                {
                    active.complete_pending(false);
                    std::thread::yield_now();
                }
                active.complete_pending(true);
                guid
            });

            while !worker_ready.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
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

            // Coordinator holds no F2Session, so `wait_for_checkpoint` blocks safely.
            store
                .wait_for_checkpoint()
                .expect("concurrent F2 checkpoint committed");
            ckpt_done.store(true, Ordering::Release);

            let active_guid = worker.join().expect("active F2 worker finishes");
            let persisted = callback_serial.load(Ordering::Acquire);
            assert_eq!(persisted, 77);
            (token, active_guid, persisted)
        });

        println!(
            "published concurrent F2 checkpoint token={token} (active serial={active_persisted}, history serial={setup_serial})"
        );
        (
            token,
            setup_guid,
            setup_serial,
            active_guid,
            active_persisted,
        )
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
    assert!(recovered_guids.contains(&setup_guid));
    assert!(recovered_guids.contains(&active_guid));

    let (dropped_setup, resumed_setup_serial) = reopened
        .continue_session(setup_guid)
        .expect("continue completed session from SessionHistory");
    assert_eq!(resumed_setup_serial, setup_serial);
    drop(dropped_setup);

    let (mut session, resumed_serial) = reopened
        .continue_session(active_guid)
        .expect("continue active recovered F2 session");
    assert_eq!(resumed_serial, active_serial);

    assert_eq!(
        read_f2_bytes(&mut session, b"doc:0000", resumed_serial + 1),
        Some(format!("cold-v1-0000-{}", "p".repeat(64)).into_bytes())
    );
    assert_eq!(
        read_f2_bytes(&mut session, b"doc:0001", resumed_serial + 2),
        Some(format!("cold-v1-0001-{}:promoted-to-hot", "p".repeat(64)).into_bytes())
    );
    assert_eq!(
        read_f2_bytes(&mut session, b"doc:0002", resumed_serial + 3),
        None
    );
    assert_eq!(
        read_f2_bytes(&mut session, b"doc:live", resumed_serial + 4).as_deref(),
        Some(b"written-by-active-worker".as_slice())
    );
    println!(
        "recovered F2 token={latest}, resumed serials (history={resumed_setup_serial}, active={resumed_serial}), verified cold + promoted + deleted + live keys"
    );
}
