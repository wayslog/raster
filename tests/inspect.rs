mod common;

use common::varlen::TestDirectory;
use rasterkv::inspect::cli::run_with_args;
use rasterkv::{
    Address, ArtifactKind, CheckpointDirs, FasterKv, Guid, IndexMetadata, LogConfig, LogMetadata,
    SessionRecord, Status, StoreConfig, inspect_path,
};
use std::fs;
use std::path::Path;

fn check_failure(path: &Path, kind: ArtifactKind, message: &str) {
    let report = inspect_path(path).unwrap();
    assert!(!report.valid, "{report:?}");
    let [artifact] = report.artifacts.as_slice() else {
        panic!("expected one artifact, got {report:?}");
    };
    assert_eq!(artifact.kind, kind);
    assert!(!artifact.valid);
    let error = artifact.error.as_deref().unwrap();
    assert!(error.contains(message), "{path:?}: {error}");
    let (mut out, mut err) = (Vec::new(), Vec::new());
    assert_eq!(run_with_args([path], &mut out, &mut err), 1);
    assert!(err.is_empty());
    let output = String::from_utf8(out).unwrap();
    assert!(output.contains("[INVALID]") && output.contains(error));
}

fn empty_index() -> IndexMetadata {
    IndexMetadata {
        version: 7,
        table_size: 1,
        num_ht_bytes: 64,
        num_ofb_bytes: 64,
        ofb_count: 1,
        log_begin_address: Address::new(0, 64),
        checkpoint_start_address: Address::new(0, 64),
    }
}

fn empty_checkpoint(dir: &TestDirectory) -> (CheckpointDirs, Guid) {
    let dirs = CheckpointDirs {
        root: dir.0.join("checkpoints"),
    };
    let token = Guid::new();
    dirs.create(token).unwrap();
    let index = dirs.index(token);
    empty_index().write(&index).unwrap();
    fs::write(index.join("ht.dat"), [0; 64]).unwrap();
    fs::write(index.join("ofb.dat"), [0; 64]).unwrap();
    LogMetadata {
        version: 7,
        final_address: Address::new(0, 64),
        ..Default::default()
    }
    .write(&dirs.log(token))
    .unwrap();
    (dirs, token)
}

fn recovery_store(dirs: &CheckpointDirs) -> FasterKv<u64, u64> {
    FasterKv::new(StoreConfig {
        checkpoint_dir: Some(dirs.root.clone()),
        index_buckets: 1,
        log: LogConfig {
            page_bits: 12,
            ..Default::default()
        },
        ..Default::default()
    })
}

#[test]
fn standalone_index_accepts_native_and_sector_padded_metadata() {
    let dir = TestDirectory::new("inspect-index");
    let info = dir.0.join("info.dat");
    let outer = IndexMetadata {
        num_ht_bytes: 0,
        num_ofb_bytes: 0,
        ofb_count: 0,
        ..empty_index()
    };
    outer.write(&dir.0).unwrap();
    for len in [512, 56, 4096] {
        fs::OpenOptions::new()
            .write(true)
            .open(&info)
            .unwrap()
            .set_len(len)
            .unwrap();
        for (path, kind) in [
            (&info, ArtifactKind::IndexMetadata),
            (&dir.0, ArtifactKind::IndexCheckpointDir),
        ] {
            let report = inspect_path(path).unwrap();
            assert!(report.valid, "{report:?}");
            assert_eq!(report.artifacts[0].kind, kind);
        }
    }
    for name in ["ofb.dat", "ht.dat"] {
        let file = dir.0.join(name);
        fs::write(&file, [0; 64]).unwrap();
        check_failure(
            &dir.0,
            ArtifactKind::IndexCheckpointDir,
            &format!("unexpected {name}"),
        );
        fs::remove_file(file).unwrap();
    }
}

#[test]
fn damaged_artifacts_report_their_cause_through_the_cli() {
    let dir = TestDirectory::new("inspect-files");
    for (name, len, kind, error) in [
        (
            "ht.dat",
            63,
            ArtifactKind::IndexHashTable,
            "64-byte aligned",
        ),
        ("ht.dat", 192, ArtifactKind::IndexHashTable, "power of two"),
        ("info.dat", 23, ArtifactKind::Unknown, "size 23"),
        ("backup.dat", 8, ArtifactKind::Unknown, "unrecognized file"),
        (
            "f2-checkpoints",
            4,
            ArtifactKind::F2Catalog,
            "shorter than 8",
        ),
        ("f2-checkpoints", 32, ArtifactKind::F2Catalog, "checksum"),
        (
            "cold-index-token",
            8,
            ArtifactKind::ColdIndexToken,
            "truncated",
        ),
    ] {
        let path = dir.0.join(name);
        fs::write(&path, vec![0; len]).unwrap();
        check_failure(&path, kind, error);
        fs::remove_file(path).unwrap();
    }
    for (name, kind) in [
        ("f2-checkpoints", ArtifactKind::F2Catalog),
        ("cold-index-token", ArtifactKind::ColdIndexToken),
        ("info.dat", ArtifactKind::Unknown),
    ] {
        let path = dir.0.join(name);
        fs::File::create(&path).unwrap().set_len(17 << 20).unwrap();
        check_failure(&path, kind, "byte limit");
        if name == "f2-checkpoints" {
            check_failure(&dir.0, kind, "byte limit");
        }
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn checkpoint_directories_preserve_foreign_files_and_report_unusable_parents() {
    let dir = TestDirectory::new("partial-checkpoint");
    let dirs = CheckpointDirs {
        root: dir.0.join("checkpoints"),
    };
    assert_eq!(dirs.prune_except(&[]).unwrap(), 0);
    fs::create_dir_all(&dirs.root).unwrap();
    let index_parent = dirs.root.join("index-checkpoints");
    let log_parent = dirs.root.join("cpr-checkpoints");
    let token = Guid::new();
    fs::write(&log_parent, b"preserve").unwrap();
    assert!(dirs.create(token).is_err());
    assert_eq!(
        dirs.prune_except(&[token]).unwrap_err().kind(),
        std::io::ErrorKind::NotADirectory
    );
    assert_eq!(fs::read(&log_parent).unwrap(), b"preserve");
    fs::remove_file(&log_parent).unwrap();
    let upper = token.to_string().to_ascii_uppercase();
    fs::rename(dirs.index(token), index_parent.join(&upper)).unwrap();
    fs::create_dir_all(log_parent.join(&upper)).unwrap();
    fs::write(dirs.index(token).join("info.dat"), b"index").unwrap();
    fs::write(dirs.log(token).join("info.dat"), b"log").unwrap();
    let foreign = log_parent.join("notes");
    fs::create_dir(&foreign).unwrap();
    fs::write(foreign.join("info.dat"), b"notes").unwrap();
    let file = index_parent.join(Guid::new().to_string());
    fs::write(&file, b"file").unwrap();
    assert_eq!(dirs.prune_except(&[token]).unwrap(), 0);
    assert_eq!(
        fs::read(index_parent.join(&upper).join("info.dat")).unwrap(),
        b"index"
    );
    assert_eq!(
        fs::read(log_parent.join(&upper).join("info.dat")).unwrap(),
        b"log"
    );
    assert_eq!(dirs.prune_except(&[]).unwrap(), 1);
    assert!(!dirs.index(token).exists());
    assert!(!dirs.log(token).exists());
    assert_eq!(fs::read(foreign.join("info.dat")).unwrap(), b"notes");
    assert_eq!(fs::read(file).unwrap(), b"file");
}

#[test]
#[cfg(unix)]
fn inspection_rejects_a_socket_before_opening_it() {
    let dir = TestDirectory::new("inspect-socket");
    let path = dir.0.join("ipc");
    let _listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let err = inspect_path(&path).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        err.to_string()
            .contains("neither a regular file nor a directory")
    );
}

#[test]
fn inspection_distinguishes_incomplete_roots_from_bad_files() {
    let dir = TestDirectory::new("inspect-roots");
    let (dirs, token) = empty_checkpoint(&dir);
    let index = dirs.index(token);
    fs::remove_file(index.join("ht.dat")).unwrap();
    let report = inspect_path(&index).unwrap();
    assert!(!report.valid);
    assert_eq!(report.artifacts[0].kind, ArtifactKind::IndexCheckpointDir);
    fs::write(index.join("ht.dat"), [0; 128]).unwrap();
    check_failure(&index, ArtifactKind::IndexCheckpointDir, "bucket count 2");
    fs::remove_dir_all(dirs.root.join("index-checkpoints")).unwrap();
    let report = inspect_path(&dir.0).unwrap();
    assert!(report.valid);
    assert_eq!(report.artifacts.len(), 1);
    assert_eq!(report.artifacts[0].kind, ArtifactKind::CprCheckpointDir);
    fs::write(dirs.root.join("index-checkpoints"), []).unwrap();
    assert_eq!(
        inspect_path(&dirs.root).unwrap_err().kind(),
        std::io::ErrorKind::NotADirectory
    );
}

#[test]
fn catalog_disagreements_block_recovery_until_components_are_repaired() {
    use rasterkv::{F2Config, F2Kv};
    let dir = TestDirectory::new("inspect-catalog");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cfg = F2Config {
        hot_dir: "primary".into(),
        cold_dir: "archive".into(),
        hot_index_buckets: 64,
        cold_index_buckets: 256,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        ..F2Config::new(&dir.0)
    };
    let token = F2Kv::<u64, u64>::open(cfg.clone())
        .unwrap()
        .checkpoint()
        .unwrap();
    let dirs = CheckpointDirs {
        root: dir.0.join(&cfg.hot_dir),
    };
    let (index, cpr) = (dirs.index(token), dirs.log(token));
    let mut store = F2Kv::<u64, u64>::open(cfg).unwrap();
    let original = IndexMetadata::read(&index).unwrap();
    let log = LogMetadata::read(&cpr).unwrap();
    let mut rejected = |messages: &[&str]| {
        let report = inspect_path(&dir.0).unwrap();
        assert!(!report.valid);
        for message in messages {
            assert!(
                report.artifacts.iter().any(
                    |a| !a.valid && a.error.as_deref().is_some_and(|err| err.contains(message))
                ),
                "{message}: {report:?}"
            );
        }
        assert_eq!(store.recover(token), Err(Status::Corruption));
    };
    let next = Address::new(0, 128);
    IndexMetadata {
        checkpoint_start_address: next,
        ..original
    }
    .write(&index)
    .unwrap();
    rejected(&["exceeds final_address"]);
    IndexMetadata {
        log_begin_address: next,
        checkpoint_start_address: next,
        ..original
    }
    .write(&index)
    .unwrap();
    LogMetadata {
        final_address: next,
        ..log.clone()
    }
    .write(&cpr)
    .unwrap();
    rejected(&["!= catalog begin", "!= catalog end"]);
    IndexMetadata {
        version: original.version + 1,
        ..original
    }
    .write(&index)
    .unwrap();
    LogMetadata {
        version: log.version + 1,
        ..log.clone()
    }
    .write(&cpr)
    .unwrap();
    rejected(&["!= catalog version"]);
    original.write(&index).unwrap();
    log.write(&cpr).unwrap();
    assert!(inspect_path(&dir.0).unwrap().valid);
    assert_eq!(store.recover(token).unwrap(), []);
}

#[test]
fn invalid_metadata_reports_the_field_and_allows_recovery_after_repair() {
    let dir = TestDirectory::new("inspect-metadata");
    let (dirs, token) = empty_checkpoint(&dir);
    let mut store = recovery_store(&dirs);
    let index_info = dirs.index(token).join("info.dat");
    let log_info = dirs.log(token).join("info.dat");
    let index = fs::read(&index_info).unwrap();
    let log = fs::read(&log_info).unwrap();
    for (offset, value, error) in [
        (8, 3u64, "table_size"),
        (16, 128, "num_ht_bytes"),
        (16, 0, "outer cold-index"),
        (24, 63, "64-byte aligned"),
        (32, 0, "null-slot minimum"),
        (32, 1 << 48, "48-bit"),
        (40, 0, "precedes first valid offset"),
        (40, 128, "exceeds checkpoint_start_address"),
        (48, 1 << 47, "47-bit"),
        (56, 1, "non-zero sector padding"),
    ] {
        let mut bytes = index.clone();
        bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        fs::write(&index_info, &bytes).unwrap();
        check_failure(&index_info, ArtifactKind::IndexMetadata, error);
        assert_eq!(store.recover(token, token).unwrap_err(), Status::Corruption);
    }
    fs::write(&index_info, index).unwrap();
    for (offset, value, error) in [
        (0, 2u64, "use_snapshot_file"),
        (8, 1, "non-null session GUID count"),
        (8, 97, "file size"),
        (8, u32::MAX as u64, "MAX_CONFIGURABLE_SLOTS"),
        (24, 0, "precedes first valid offset"),
    ] {
        let mut bytes = log.clone();
        bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        fs::write(&log_info, &bytes).unwrap();
        check_failure(&log_info, ArtifactKind::LogMetadata, error);
        assert_eq!(store.recover(token, token).unwrap_err(), Status::Corruption);
    }
    fs::write(&log_info, log).unwrap();
    assert!(inspect_path(&dirs.root).unwrap().valid);
    assert_eq!(store.recover(token, token).unwrap().version, 7);
}

#[test]
fn inconsistent_overflow_chains_prevent_use_after_partial_index_loading() {
    let dir = TestDirectory::new("inspect-overflow");
    let (dirs, token) = empty_checkpoint(&dir);
    let index = dirs.index(token);
    let mut ht = [0; 64];
    ht[56..].copy_from_slice(&1u64.to_le_bytes());
    fs::write(index.join("ht.dat"), ht).unwrap();
    for (slots, count, next, error) in [
        (1, 1, 0u64, "exceeds ofb.dat file bounds"),
        (2, 3, 0, "ofb.dat size"),
        (2, 1, 0, "highest referenced slot"),
        (2, 2, 1, "cycle or shared link"),
    ] {
        IndexMetadata {
            num_ofb_bytes: count * 64,
            ofb_count: count,
            ..empty_index()
        }
        .write(&index)
        .unwrap();
        let mut overflow = vec![0; slots * 64];
        if slots > 1 {
            overflow[120..].copy_from_slice(&next.to_le_bytes());
        }
        fs::write(index.join("ofb.dat"), overflow).unwrap();
        check_failure(&index, ArtifactKind::IndexCheckpointDir, error);
        let mut store = recovery_store(&dirs);
        assert_eq!(store.recover(token, token).unwrap_err(), Status::Corruption);
        assert!(store.try_start_session().is_none());
        assert_eq!(store.recover(token, token).unwrap_err(), Status::Aborted);
    }
    fs::write(index.join("ofb.dat"), [0; 128]).unwrap();
    assert!(inspect_path(&index).unwrap().valid);
    recovery_store(&dirs).recover(token, token).unwrap();
}

#[test]
fn session_and_snapshot_errors_are_retryable_before_index_loading() {
    let dir = TestDirectory::new("inspect-recovery");
    let (dirs, token) = empty_checkpoint(&dir);
    let cpr = dirs.log(token);
    let guid = Guid(123);
    let mut log = LogMetadata {
        version: 7,
        final_address: Address::new(0, 64),
        sessions: vec![guid],
        ..Default::default()
    };
    log.write(&cpr).unwrap();
    let mut store = recovery_store(&dirs);
    let mut rejected = || {
        assert_eq!(store.recover(token, token).unwrap_err(), Status::Corruption);
        assert!(store.continue_session(guid).is_none());
    };
    let session_path = cpr.join(format!("{guid}.dat"));
    let mut record = SessionRecord {
        guid: Guid(456),
        version: 7,
        serial: 51,
    };
    record.write(&cpr).unwrap();
    fs::rename(cpr.join(format!("{}.dat", record.guid)), &session_path).unwrap();
    check_failure(
        &session_path,
        ArtifactKind::SessionRecord,
        "does not match filename",
    );
    rejected();
    fs::write(&session_path, [0; 31]).unwrap();
    check_failure(&session_path, ArtifactKind::SessionRecord, "file size");
    rejected();
    record.guid = guid;
    record.version = 6;
    record.write(&cpr).unwrap();
    check_failure(&cpr, ArtifactKind::CprCheckpointDir, "version 6");
    rejected();
    record.version = 7;
    record.write(&cpr).unwrap();
    log.use_snapshot_file = true;
    log.flushed_address = Address::new(1, 0);
    log.write(&cpr).unwrap();
    check_failure(
        &cpr.join("info.dat"),
        ArtifactKind::LogMetadata,
        "exceeds final_address",
    );
    check_failure(
        &cpr,
        ArtifactKind::CprCheckpointDir,
        "exceeds final_address",
    );
    rejected();
    log.flushed_address = log.final_address;
    log.write(&cpr).unwrap();
    check_failure(&cpr, ArtifactKind::CprCheckpointDir, "without snapshot.dat");
    rejected();
    fs::write(cpr.join("snapshot.dat"), []).unwrap();
    assert!(inspect_path(&dir.0).unwrap().valid);
    assert_eq!(store.recover(token, token).unwrap().sessions, [guid]);
    let (session, serial) = store.continue_session(guid).unwrap();
    assert_eq!((session.guid(), session.serial(), serial), (guid, 51, 51));
}

#[test]
fn standalone_cpr_with_a_sector_aligned_session_list_is_recognized() {
    let dir = TestDirectory::new("inspect-extended-cpr");
    let log = LogMetadata {
        version: 7,
        final_address: Address::new(2, 128),
        sessions: (1..=110).map(Guid).collect(),
        ..Default::default()
    };
    log.write(&dir.0).unwrap();
    for &guid in &log.sessions {
        SessionRecord {
            guid,
            version: 7,
            serial: 42,
        }
        .write(&dir.0)
        .unwrap();
    }
    for (path, kind) in [
        (dir.0.join("info.dat"), ArtifactKind::LogMetadata),
        (dir.0.clone(), ArtifactKind::CprCheckpointDir),
    ] {
        let report = inspect_path(&path).unwrap();
        assert!(report.valid, "{report:?}");
        assert_eq!(report.artifacts[0].kind, kind);
        assert!(
            report.artifacts[0]
                .details
                .contains(&("session_count".into(), "110".into()))
        );
    }
}
