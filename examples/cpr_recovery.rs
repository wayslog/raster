//! Concurrent CPR checkpoints, offline inspection, recovery, and session continuation:
//! `cargo run --example cpr_recovery`
//!
//! Demonstrates:
//! - Parsing single-store configuration via `StoreConfig::from_toml_str`.
//! - Multi-session writes with monotonic per-session serial numbers.
//! - Non-blocking CPR fold-over `FasterKv::checkpoint` with index and log callbacks.
//! - Uncommitted post-checkpoint (`v + 1`) write rollback on recovery.
//! - Offline checkpoint verification via `rasterkv::inspect::inspect_path`.
//! - Reopening, `recover(token, token)`, `continue_session(guid)`, and pruning old tokens.

use rasterkv::{
    Phase,
    inspect::{ArtifactKind, inspect_path},
    prelude::*,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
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

fn build_config(root: &Path) -> StoreConfig {
    let toml_text = format!(
        r#"
[faster]
filepath = '{}'
checkpoint_dir = '{}'
io_threads = 2

[faster.index]
table_size = 256

[faster.hlog]
in_mem_size_mb = 128
mutable_fraction = 0.5
"#,
        root.join("hlog").display(),
        root.join("checkpoints").display(),
    );
    let mut config = StoreConfig::from_toml_str(&toml_text).expect("valid TOML store config");
    // Shrink pages to 4 KiB so the example flushes and recovers in milliseconds.
    config.log = LogConfig {
        page_bits: 12,
        memory_pages: 6,
        mutable_fraction: 0.5,
    };
    config
}

fn read_bytes(
    session: &mut Session<'_, SpanByteKey, SpanByte>,
    key: &[u8],
    serial: u64,
) -> Option<Vec<u8>> {
    let mut read = BytesRead::<SpanByte>::new(key);
    match session.read(&mut read, serial) {
        Status::Ok => read.bytes().map(<[u8]>::to_vec),
        Status::NotFound => None,
        Status::Pending => {
            assert!(session.complete_pending(true));
            let (status, bytes) = read.take_result().expect("pending read result");
            match status {
                Status::Ok => bytes,
                Status::NotFound => None,
                other => panic!("unexpected pending read status: {other:?}"),
            }
        }
        other => panic!("unexpected read status: {other:?}"),
    }
}

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-cpr-recovery");
    let config = build_config(dir.path());
    let checkpoint_root = config.checkpoint_dir.clone().unwrap();

    // 1. Open store, write across two sessions, and take a CPR checkpoint.
    let (token, guid_a, guid_b) = {
        let store = FasterKv::<SpanByteKey, SpanByte>::open(config.clone()).expect("open store");
        let mut session_a = store.start_session();
        let mut session_b = store.start_session();
        let (guid_a, guid_b) = (session_a.guid(), session_b.guid());

        for i in 1..=25u64 {
            let mut put_a = BytesUpsert::<SpanByte>::new(
                format!("acct:a:{i:02}"),
                format!("balance-a-{}", i * 10),
            );
            assert_eq!(session_a.upsert(&mut put_a, i), Status::Ok);

            let mut put_b = BytesUpsert::<SpanByte>::new(
                format!("acct:b:{i:02}"),
                format!("balance-b-{}", i * 100),
            );
            assert_eq!(session_b.upsert(&mut put_b, 100 + i), Status::Ok);
        }

        let index_done = Arc::new(AtomicBool::new(false));
        let persisted_serials = Arc::new(Mutex::new(Vec::<u64>::new()));

        let index_flag = Arc::clone(&index_done);
        let serials_out = Arc::clone(&persisted_serials);
        let token = store
            .checkpoint(
                Some(Box::new(move |status| {
                    assert_eq!(status, Status::Ok);
                    index_flag.store(true, Ordering::Release);
                })),
                Some(Arc::new(move |status, serial| {
                    assert_eq!(status, Status::Ok);
                    serials_out.lock().unwrap().push(serial);
                })),
            )
            .expect("start CPR checkpoint");

        // Active sessions drive CPR phases forward via `refresh` / `complete_pending`.
        while !index_done.load(Ordering::Acquire)
            || persisted_serials.lock().unwrap().len() < 2
            || store.system_state().phase != Phase::Rest
        {
            session_a.complete_pending(false);
            session_b.complete_pending(false);
            std::thread::yield_now();
        }

        let mut recorded = persisted_serials.lock().unwrap().clone();
        recorded.sort_unstable();
        assert_eq!(recorded, vec![25, 125]);

        // Write an uncommitted v+1 update AFTER the checkpoint cut, then crash/drop.
        let mut uncommitted =
            BytesUpsert::<SpanByte>::new(b"acct:uncommitted", b"should-roll-back");
        assert_eq!(session_a.upsert(&mut uncommitted, 26), Status::Ok);

        println!("published CPR checkpoint token={token} (persisted serials: {recorded:?})");
        (token, guid_a, guid_b)
    };

    // 2. Offline verification of on-disk C++-compatible checkpoint artifacts.
    let report = inspect_path(&checkpoint_root).expect("inspect checkpoint directory");
    assert!(report.valid, "offline inspection must pass: {report:#?}");
    assert!(
        report
            .artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::IndexCheckpointDir && a.valid)
    );
    assert!(
        report
            .artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::CprCheckpointDir && a.valid)
    );
    let session_file = checkpoint_root
        .join("cpr-checkpoints")
        .join(token.to_string())
        .join(format!("{guid_a}.dat"));
    let session_report = inspect_path(&session_file).expect("inspect session record file");
    assert!(session_report.valid);
    assert_eq!(
        session_report.artifacts[0].kind,
        ArtifactKind::SessionRecord
    );
    println!(
        "offline inspect verified {} checkpoint dirs + session record ({})",
        report.artifacts.len(),
        session_report.artifacts[0].summary
    );

    // 3. Reopen into a fresh store, recover `token`, and continue sessions from persisted serials.
    let mut reopened = FasterKv::<SpanByteKey, SpanByte>::open(config).expect("reopen store");
    let info = reopened
        .recover(token, token)
        .expect("recover CPR checkpoint");
    assert_eq!(info.sessions.len(), 2);

    let (mut resumed_a, serial_a) = reopened
        .continue_session(guid_a)
        .expect("continue session a");
    let (resumed_b, serial_b) = reopened
        .continue_session(guid_b)
        .expect("continue session b");
    assert_eq!((serial_a, serial_b), (25, 125));
    drop(resumed_b);

    assert_eq!(
        read_bytes(&mut resumed_a, b"acct:a:25", serial_a + 1).as_deref(),
        Some(b"balance-a-250".as_slice())
    );
    assert_eq!(
        read_bytes(&mut resumed_a, b"acct:b:25", serial_a + 2).as_deref(),
        Some(b"balance-b-2500".as_slice())
    );
    // Post-checkpoint v+1 mutation was rolled back cleanly.
    assert_eq!(
        read_bytes(&mut resumed_a, b"acct:uncommitted", serial_a + 3),
        None
    );

    // 4. Write a new record on `resumed_a`, take a second checkpoint, and prune
    //    the retired first checkpoint directory.
    let next_serial = serial_a + 4;
    let mut put_next = BytesUpsert::<SpanByte>::new(b"acct:a:26", b"balance-a-260");
    assert_eq!(resumed_a.upsert(&mut put_next, next_serial), Status::Ok);

    let index_done = Arc::new(AtomicBool::new(false));
    let log_done = Arc::new(AtomicBool::new(false));
    let (idx_flag, log_flag) = (Arc::clone(&index_done), Arc::clone(&log_done));
    let next_token = reopened
        .checkpoint(
            Some(Box::new(move |s| {
                assert_eq!(s, Status::Ok);
                idx_flag.store(true, Ordering::Release);
            })),
            Some(Arc::new(move |s, serial| {
                assert_eq!(s, Status::Ok);
                assert_eq!(serial, next_serial);
                log_flag.store(true, Ordering::Release);
            })),
        )
        .expect("start second checkpoint");
    while !index_done.load(Ordering::Acquire)
        || !log_done.load(Ordering::Acquire)
        || reopened.system_state().phase != Phase::Rest
    {
        resumed_a.complete_pending(false);
        std::thread::yield_now();
    }
    drop(resumed_a);
    let pruned = reopened
        .prune_checkpoints_except(&[next_token])
        .expect("prune retired checkpoints");
    assert_eq!(pruned, 1); // 1 retired checkpoint token (`index-checkpoints` + `cpr-checkpoints`)
    println!(
        "recovered version={}, verified session serials (a={serial_a}, b={serial_b}), pruned {pruned} retired token",
        info.version
    );
}
