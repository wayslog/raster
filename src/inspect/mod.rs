//! Offline checkpoint inspection and CRC32C verification (FASTER
//! `checkpoint_state.h`, `file_system_disk.h`):
//!
//! ```text
//! <root>/index-checkpoints/<token>/{info.dat, ht.dat, ofb.<part>.dat ...}
//! <root>/cpr-checkpoints/<token>/{info.dat, <session-guid>.dat ...}
//! ```
//!
//! Files are little-endian fixed fields after a magic word, written to a
//! temporary name, synced and renamed so a crash never leaves a torn file.

pub mod cli;
pub mod format;

#[cfg(test)]
pub(crate) use crate::codec::write_cold_index_token;
pub(crate) use crate::codec::{
    COLD_TOKEN_MAGIC, F2_CATALOG_MAGIC, F2Catalog, F2Component, F2Generation, INDEX_MAGIC,
    LOG_MAGIC, SESSION_MAGIC, decode_cold_index_token, invalid, peek_magic, read_bounded_metadata,
    read_cold_index_token,
};
pub use crate::codec::{IndexMetadata, LogMetadata, SessionRecord};
use crate::index::checkpoint::stream::verify_ht_file;
use crate::index::checkpoint::{
    CHECKPOINT_MAGIC as HT_MAGIC_V1, CHECKPOINT_MAGIC_V2 as HT_MAGIC_V2,
};
pub use crate::store::checkpoint_dirs::CheckpointDirs;
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::record::FIRST_VALID_OFFSET;
use std::collections::{BTreeSet, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Classification of an inspected checkpoint artifact.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArtifactKind {
    IndexMetadata,
    LogMetadata,
    SessionRecord,
    ColdIndexToken,
    F2Catalog,
    IndexHashTable,
    IndexCheckpointDir,
    CprCheckpointDir,
    StoreRoot,
    F2Root,
    Unknown,
}

impl ArtifactKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IndexMetadata => "index_metadata",
            Self::LogMetadata => "log_metadata",
            Self::SessionRecord => "session_record",
            Self::ColdIndexToken => "cold_index_token",
            Self::F2Catalog => "f2_catalog",
            Self::IndexHashTable => "index_hash_table",
            Self::IndexCheckpointDir => "index_checkpoint_dir",
            Self::CprCheckpointDir => "cpr_checkpoint_dir",
            Self::StoreRoot => "store_root",
            Self::F2Root => "f2_root",
            Self::Unknown => "unknown",
        }
    }
}

/// Offline inspection result for one checkpoint file or directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactReport {
    pub path: PathBuf,
    pub kind: ArtifactKind,
    pub valid: bool,
    pub summary: String,
    pub error: Option<String>,
    pub details: Vec<(String, String)>,
}

/// Aggregate offline inspection result returned by [`inspect_path`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InspectReport {
    pub target: PathBuf,
    pub valid: bool,
    pub artifacts: Vec<ArtifactReport>,
}

fn format_f2_catalog_report(
    path: &Path,
    result: io::Result<F2Catalog>,
) -> (ArtifactReport, Option<F2Catalog>) {
    match result {
        Ok(catalog) => {
            let mut details = vec![
                ("current_token".into(), catalog.current.token.to_string()),
                (
                    "current_hot_token".into(),
                    catalog.current.hot.token.to_string(),
                ),
                (
                    "current_cold_token".into(),
                    catalog.current.cold.token.to_string(),
                ),
                (
                    "current_index_token".into(),
                    catalog.current.index.token.to_string(),
                ),
                (
                    "current_sessions".into(),
                    catalog.current.sessions.len().to_string(),
                ),
            ];
            if let Some(prev) = &catalog.previous {
                details.push(("previous_token".into(), prev.token.to_string()));
                details.push(("previous_hot_token".into(), prev.hot.token.to_string()));
                details.push(("previous_cold_token".into(), prev.cold.token.to_string()));
                details.push(("previous_index_token".into(), prev.index.token.to_string()));
                details.push(("previous_sessions".into(), prev.sessions.len().to_string()));
            }
            let report = ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::F2Catalog,
                valid: true,
                summary: format!(
                    "F2 catalog ({} generation(s), current={})",
                    if catalog.previous.is_some() { 2 } else { 1 },
                    catalog.current.token
                ),
                error: None,
                details,
            };
            (report, Some(catalog))
        }
        Err(err) => (
            ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::F2Catalog,
                valid: false,
                summary: "corrupt F2 catalog".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
            None,
        ),
    }
}

fn inspect_file(path: &Path) -> ArtifactReport {
    let magic = match peek_magic(path) {
        Ok(m) => m,
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            return ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::Unknown,
                valid: false,
                summary: "truncated checkpoint file".into(),
                error: Some("file shorter than 8-byte magic header".into()),
                details: Vec::new(),
            };
        }
        Err(err) => {
            return ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::Unknown,
                valid: false,
                summary: "failed to read file".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            };
        }
    };
    if magic == HT_MAGIC_V1 || magic == HT_MAGIC_V2 {
        return match verify_ht_file(path, None) {
            Ok(ht) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::IndexHashTable,
                valid: true,
                summary: format!(
                    "index hash table {} (buckets={}, parts={}, crc=0x{:08x})",
                    ht.format, ht.buckets, ht.parts, ht.ht_crc
                ),
                error: None,
                details: vec![
                    ("format".into(), ht.format.into()),
                    ("buckets".into(), ht.buckets.to_string()),
                    ("parts".into(), ht.parts.to_string()),
                    ("ht_crc".into(), format!("0x{:08x}", ht.ht_crc)),
                ],
            },
            Err(err) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::IndexHashTable,
                valid: false,
                summary: "corrupt index hash table".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
        };
    }

    let kind = match magic {
        INDEX_MAGIC => ArtifactKind::IndexMetadata,
        LOG_MAGIC => ArtifactKind::LogMetadata,
        SESSION_MAGIC => ArtifactKind::SessionRecord,
        COLD_TOKEN_MAGIC => ArtifactKind::ColdIndexToken,
        F2_CATALOG_MAGIC => ArtifactKind::F2Catalog,
        _ => {
            return ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::Unknown,
                valid: false,
                summary: "unrecognized checkpoint file format".into(),
                error: Some(format!("unknown magic 0x{magic:016x}")),
                details: Vec::new(),
            };
        }
    };

    let bytes = match read_bounded_metadata(path) {
        Ok(b) => b,
        Err(err) => {
            return ArtifactReport {
                path: path.to_path_buf(),
                kind,
                valid: false,
                summary: "failed to read metadata file".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            };
        }
    };

    match magic {
        INDEX_MAGIC => match IndexMetadata::decode_bytes(&bytes) {
            Ok(meta) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::IndexMetadata,
                valid: true,
                summary: format!(
                    "index metadata v{} (buckets={}, ofb={})",
                    meta.version, meta.table_size, meta.ofb_count
                ),
                error: None,
                details: vec![
                    ("version".into(), meta.version.to_string()),
                    ("table_size".into(), meta.table_size.to_string()),
                    ("ofb_count".into(), meta.ofb_count.to_string()),
                    (
                        "log_begin_address".into(),
                        format!("{:?}", meta.log_begin_address),
                    ),
                    (
                        "checkpoint_start_address".into(),
                        format!("{:?}", meta.checkpoint_start_address),
                    ),
                    ("ht_crc".into(), format!("0x{:08x}", meta.ht_crc)),
                    ("ofb_crc".into(), format!("0x{:08x}", meta.ofb_crc)),
                ],
            },
            Err(err) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::IndexMetadata,
                valid: false,
                summary: "corrupt index metadata".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
        },
        LOG_MAGIC => match LogMetadata::decode_bytes(&bytes) {
            Ok(meta) => {
                let valid = !meta.use_snapshot_file && meta.flushed_address >= meta.final_address;
                let error = if meta.use_snapshot_file {
                    Some("unsupported snapshot checkpoint file flag".into())
                } else if meta.flushed_address < meta.final_address {
                    Some("flushed_address precedes final_address".into())
                } else {
                    None
                };
                ArtifactReport {
                    path: path.to_path_buf(),
                    kind: ArtifactKind::LogMetadata,
                    valid,
                    summary: format!(
                        "log metadata v{} (sessions={})",
                        meta.version,
                        meta.sessions.len()
                    ),
                    error,
                    details: vec![
                        ("version".into(), meta.version.to_string()),
                        (
                            "flushed_address".into(),
                            format!("{:?}", meta.flushed_address),
                        ),
                        ("final_address".into(), format!("{:?}", meta.final_address)),
                        ("session_count".into(), meta.sessions.len().to_string()),
                    ],
                }
            }
            Err(err) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::LogMetadata,
                valid: false,
                summary: "corrupt log metadata".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
        },
        SESSION_MAGIC => match SessionRecord::decode_bytes(&bytes) {
            Ok(rec) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::SessionRecord,
                valid: true,
                summary: format!(
                    "session {} (serial={}, v{})",
                    rec.guid, rec.serial, rec.version
                ),
                error: None,
                details: vec![
                    ("guid".into(), rec.guid.to_string()),
                    ("serial".into(), rec.serial.to_string()),
                    ("version".into(), rec.version.to_string()),
                ],
            },
            Err(err) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::SessionRecord,
                valid: false,
                summary: "corrupt session record".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
        },
        COLD_TOKEN_MAGIC => match decode_cold_index_token(&bytes) {
            Ok(token) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::ColdIndexToken,
                valid: true,
                summary: format!("cold-index-token {token}"),
                error: None,
                details: vec![("cold_index_token".into(), token.to_string())],
            },
            Err(err) => ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::ColdIndexToken,
                valid: false,
                summary: "corrupt cold-index-token".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
        },
        F2_CATALOG_MAGIC => format_f2_catalog_report(path, F2Catalog::decode_bytes(&bytes)).0,
        _ => unreachable!(),
    }
}

fn inspect_index_checkpoint_dir(dir: &Path) -> ArtifactReport {
    let meta = match IndexMetadata::read(dir) {
        Ok(m) => m,
        Err(err) => {
            return ArtifactReport {
                path: dir.to_path_buf(),
                kind: ArtifactKind::IndexCheckpointDir,
                valid: false,
                summary: "invalid index checkpoint metadata".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            };
        }
    };
    let ht_path = dir.join("ht.dat");
    let verified = match verify_ht_file(&ht_path, Some(dir)) {
        Ok(v) => v,
        Err(err) => {
            return ArtifactReport {
                path: dir.to_path_buf(),
                kind: ArtifactKind::IndexCheckpointDir,
                valid: false,
                summary: "invalid index checkpoint data".into(),
                error: Some(err.to_string()),
                details: vec![("version".into(), meta.version.to_string())],
            };
        }
    };

    let mut errors = Vec::new();
    if verified.buckets != meta.table_size {
        errors.push(format!(
            "ht.dat bucket count {} != info.dat table_size {}",
            verified.buckets, meta.table_size
        ));
    }
    if verified.ofb_count != meta.ofb_count {
        errors.push(format!(
            "ofb bucket count {} != info.dat ofb_count {}",
            verified.ofb_count, meta.ofb_count
        ));
    }
    if verified.ht_crc != meta.ht_crc {
        errors.push(format!(
            "ht.dat crc 0x{:08x} != info.dat ht_crc 0x{:08x}",
            verified.ht_crc, meta.ht_crc
        ));
    }
    if verified.ofb_crc != meta.ofb_crc {
        errors.push(format!(
            "ofb crc 0x{:08x} != info.dat ofb_crc 0x{:08x}",
            verified.ofb_crc, meta.ofb_crc
        ));
    }

    let mut details = vec![
        ("version".into(), meta.version.to_string()),
        ("format".into(), verified.format.into()),
        ("table_size".into(), meta.table_size.to_string()),
        ("parts".into(), verified.parts.to_string()),
        ("ofb_count".into(), meta.ofb_count.to_string()),
        (
            "log_begin_address".into(),
            format!("{:?}", meta.log_begin_address),
        ),
        (
            "checkpoint_start_address".into(),
            format!("{:?}", meta.checkpoint_start_address),
        ),
        ("ht_crc".into(), format!("0x{:08x}", meta.ht_crc)),
        ("ofb_crc".into(), format!("0x{:08x}", meta.ofb_crc)),
    ];

    let cold_tok_path = dir.join("cold-index-token");
    if cold_tok_path.exists() {
        match read_cold_index_token(&cold_tok_path) {
            Ok(tok) => details.push(("cold_index_token".into(), tok.to_string())),
            Err(err) => errors.push(format!("corrupt cold-index-token: {err}")),
        }
    }

    let valid = errors.is_empty();
    ArtifactReport {
        path: dir.to_path_buf(),
        kind: ArtifactKind::IndexCheckpointDir,
        valid,
        summary: if valid {
            format!(
                "index checkpoint v{} {} (buckets={}, ofb={}, crc ok)",
                meta.version, verified.format, meta.table_size, meta.ofb_count
            )
        } else {
            "index checkpoint verification failed".into()
        },
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
        details,
    }
}

fn inspect_cpr_checkpoint_dir(dir: &Path) -> ArtifactReport {
    let meta = match LogMetadata::read(dir) {
        Ok(m) => m,
        Err(err) => {
            return ArtifactReport {
                path: dir.to_path_buf(),
                kind: ArtifactKind::CprCheckpointDir,
                valid: false,
                summary: "invalid CPR log checkpoint metadata".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            };
        }
    };
    let mut errors = Vec::new();
    if meta.use_snapshot_file {
        errors.push("unsupported snapshot checkpoint flag".into());
    }
    if meta.flushed_address < meta.final_address {
        errors.push("flushed_address precedes final_address".into());
    }
    let mut seen_sessions = HashSet::with_capacity(meta.sessions.len());
    for &guid in &meta.sessions {
        if !seen_sessions.insert(guid) {
            errors.push(format!("duplicate session GUID {guid} in log metadata"));
            continue;
        }
        match SessionRecord::read(dir, guid) {
            Ok(rec) => {
                if rec.version != meta.version {
                    errors.push(format!(
                        "session {guid} version {} != log metadata version {}",
                        rec.version, meta.version
                    ));
                }
            }
            Err(err) => errors.push(format!("session {guid}: {err}")),
        }
    }

    let valid = errors.is_empty();
    ArtifactReport {
        path: dir.to_path_buf(),
        kind: ArtifactKind::CprCheckpointDir,
        valid,
        summary: if valid {
            format!(
                "CPR checkpoint v{} (sessions={}, final={:?})",
                meta.version,
                meta.sessions.len(),
                meta.final_address
            )
        } else {
            "CPR checkpoint verification failed".into()
        },
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
        details: vec![
            ("version".into(), meta.version.to_string()),
            (
                "flushed_address".into(),
                format!("{:?}", meta.flushed_address),
            ),
            ("final_address".into(), format!("{:?}", meta.final_address)),
            ("session_count".into(), meta.sessions.len().to_string()),
        ],
    }
}

fn sorted_child_dirs(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(paths),
        Err(err) => return Err(err),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            paths.push(entry.path());
        }
    }
    paths.sort();
    Ok(paths)
}

fn inspect_store_root(root: &Path, artifacts: &mut Vec<ArtifactReport>) -> io::Result<()> {
    let index_dirs = sorted_child_dirs(&root.join("index-checkpoints"))?;
    let cpr_dirs = sorted_child_dirs(&root.join("cpr-checkpoints"))?;
    for dir in &index_dirs {
        artifacts.push(inspect_index_checkpoint_dir(dir));
    }
    for dir in &cpr_dirs {
        artifacts.push(inspect_cpr_checkpoint_dir(dir));
    }
    if index_dirs.is_empty() && cpr_dirs.is_empty() {
        artifacts.push(ArtifactReport {
            path: root.to_path_buf(),
            kind: ArtifactKind::StoreRoot,
            valid: true,
            summary: "store checkpoint root (no checkpoints present)".into(),
            error: None,
            details: Vec::new(),
        });
    }
    Ok(())
}

fn append_artifact_error(report: &mut ArtifactReport, msg: String) {
    report.valid = false;
    match report.error.as_mut() {
        Some(existing) => {
            existing.push_str("; ");
            existing.push_str(&msg);
        }
        None => report.error = Some(msg),
    }
}

/// Enforces the cross-metadata invariants checked by `FasterKv::recover` on a
/// paired `(index_dir, cpr_dir)` of the same store component.
fn verify_paired_index_and_cpr(
    label: &str,
    idx_dir: &Path,
    cpr_dir: &Path,
    idx_report: &mut ArtifactReport,
    cpr_report: &mut ArtifactReport,
) {
    if !idx_report.valid || !cpr_report.valid {
        return;
    }
    let (Ok(index_meta), Ok(log_meta)) = (IndexMetadata::read(idx_dir), LogMetadata::read(cpr_dir))
    else {
        return;
    };
    if index_meta.version != log_meta.version {
        append_artifact_error(
            cpr_report,
            format!(
                "{label} log version {} != index version {}",
                log_meta.version, index_meta.version
            ),
        );
    }
    let begin = index_meta.log_begin_address;
    let start = index_meta.checkpoint_start_address;
    let end = log_meta.final_address;
    if begin < Address::new(0, FIRST_VALID_OFFSET) {
        append_artifact_error(
            idx_report,
            format!("{label} log_begin_address {begin:?} precedes first valid offset"),
        );
    }
    if begin > start {
        append_artifact_error(
            idx_report,
            format!(
                "{label} log_begin_address {begin:?} exceeds checkpoint_start_address {start:?}"
            ),
        );
    }
    if start > end {
        append_artifact_error(
            cpr_report,
            format!("{label} checkpoint_start_address {start:?} exceeds final_address {end:?}"),
        );
    }
}

fn inspect_cold_store_root(root: &Path, artifacts: &mut Vec<ArtifactReport>) -> io::Result<()> {
    let data_root = root.join("data/checkpoints");
    let index_root = root.join("index/checkpoints");
    if !data_root.is_dir() {
        artifacts.push(ArtifactReport {
            path: data_root.clone(),
            kind: ArtifactKind::StoreRoot,
            valid: false,
            summary: "missing cold store data checkpoint root".into(),
            error: Some("expected data/checkpoints directory".into()),
            details: Vec::new(),
        });
    }
    if !index_root.is_dir() {
        artifacts.push(ArtifactReport {
            path: index_root.clone(),
            kind: ArtifactKind::StoreRoot,
            valid: false,
            summary: "missing cold store index checkpoint root".into(),
            error: Some("expected index/checkpoints directory".into()),
            details: Vec::new(),
        });
    }

    let data_idx_dirs = sorted_child_dirs(&data_root.join("index-checkpoints"))?;
    let data_cpr_dirs = sorted_child_dirs(&data_root.join("cpr-checkpoints"))?;
    let mut data_tokens: BTreeSet<OsString> = BTreeSet::new();
    for dir in data_idx_dirs.iter().chain(data_cpr_dirs.iter()) {
        if let Some(name) = dir.file_name() {
            data_tokens.insert(name.to_os_string());
        }
    }

    let mut verified_index_tokens: HashSet<OsString> = HashSet::new();
    for token_name in &data_tokens {
        let data_idx_dir = data_root.join("index-checkpoints").join(token_name);
        let data_cpr_dir = data_root.join("cpr-checkpoints").join(token_name);

        let mut idx_report = inspect_index_checkpoint_dir(&data_idx_dir);
        let mut cpr_report = inspect_cpr_checkpoint_dir(&data_cpr_dir);
        verify_paired_index_and_cpr(
            "cold-data",
            &data_idx_dir,
            &data_cpr_dir,
            &mut idx_report,
            &mut cpr_report,
        );
        let pair_path = data_idx_dir.join("cold-index-token");
        let paired_token = match read_cold_index_token(&pair_path) {
            Ok(tok) => Some(tok),
            Err(err) => {
                append_artifact_error(&mut idx_report, format!("cold-index-token error: {err}"));
                None
            }
        };
        artifacts.push(idx_report);
        artifacts.push(cpr_report);

        if let Some(idx_tok) = paired_token {
            let idx_name = OsString::from(idx_tok.to_string());
            if verified_index_tokens.insert(idx_name.clone()) {
                let ci_idx_dir = index_root.join("index-checkpoints").join(&idx_name);
                let ci_cpr_dir = index_root.join("cpr-checkpoints").join(&idx_name);
                let mut ci_idx_report = inspect_index_checkpoint_dir(&ci_idx_dir);
                let mut ci_cpr_report = inspect_cpr_checkpoint_dir(&ci_cpr_dir);
                verify_paired_index_and_cpr(
                    "cold-index",
                    &ci_idx_dir,
                    &ci_cpr_dir,
                    &mut ci_idx_report,
                    &mut ci_cpr_report,
                );
                artifacts.push(ci_idx_report);
                artifacts.push(ci_cpr_report);
            }
        }
    }

    let extra_idx_dirs = sorted_child_dirs(&index_root.join("index-checkpoints"))?;
    let extra_cpr_dirs = sorted_child_dirs(&index_root.join("cpr-checkpoints"))?;
    let mut extra_tokens: BTreeSet<OsString> = BTreeSet::new();
    for dir in extra_idx_dirs.iter().chain(extra_cpr_dirs.iter()) {
        if let Some(name) = dir.file_name()
            && !verified_index_tokens.contains(name)
        {
            extra_tokens.insert(name.to_os_string());
        }
    }
    if data_tokens.is_empty() && !extra_tokens.is_empty() {
        artifacts.push(ArtifactReport {
            path: data_root.clone(),
            kind: ArtifactKind::StoreRoot,
            valid: false,
            summary: "cold store has index checkpoints without data checkpoints".into(),
            error: Some(
                "found cold index checkpoints under index/checkpoints but no data checkpoints under data/checkpoints"
                    .into(),
            ),
            details: Vec::new(),
        });
    }
    for token_name in &extra_tokens {
        let ci_idx_dir = index_root.join("index-checkpoints").join(token_name);
        let ci_cpr_dir = index_root.join("cpr-checkpoints").join(token_name);
        let mut ci_idx_report = inspect_index_checkpoint_dir(&ci_idx_dir);
        let mut ci_cpr_report = inspect_cpr_checkpoint_dir(&ci_cpr_dir);
        verify_paired_index_and_cpr(
            "cold-index",
            &ci_idx_dir,
            &ci_cpr_dir,
            &mut ci_idx_report,
            &mut ci_cpr_report,
        );
        artifacts.push(ci_idx_report);
        artifacts.push(ci_cpr_report);
    }

    if data_root.is_dir()
        && index_root.is_dir()
        && data_tokens.is_empty()
        && extra_tokens.is_empty()
    {
        artifacts.push(ArtifactReport {
            path: root.to_path_buf(),
            kind: ArtifactKind::StoreRoot,
            valid: true,
            summary: "cold store checkpoint root (no checkpoints present)".into(),
            error: None,
            details: Vec::new(),
        });
    }
    Ok(())
}

fn verify_f2_component_dirs(
    label: &str,
    dirs: &CheckpointDirs,
    comp: F2Component,
    expected_paired_index: Option<Guid>,
    artifacts: &mut Vec<ArtifactReport>,
) {
    let idx_dir = dirs.index(comp.token);
    let mut idx_report = inspect_index_checkpoint_dir(&idx_dir);
    let cpr_dir = dirs.log(comp.token);
    let mut cpr_report = inspect_cpr_checkpoint_dir(&cpr_dir);

    verify_paired_index_and_cpr(label, &idx_dir, &cpr_dir, &mut idx_report, &mut cpr_report);

    let append_error = append_artifact_error;

    if idx_report.valid
        && let Ok(meta) = IndexMetadata::read(&idx_dir)
    {
        idx_report
            .details
            .push(("page_bits".into(), comp.page_bits.to_string()));
        if u64::from(meta.version) != comp.version {
            append_error(
                &mut idx_report,
                format!(
                    "{label} index version {} != catalog version {}",
                    meta.version, comp.version
                ),
            );
        } else if meta.log_begin_address != comp.begin {
            append_error(
                &mut idx_report,
                format!(
                    "{label} log_begin_address {:?} != catalog begin {:?}",
                    meta.log_begin_address, comp.begin
                ),
            );
        }
    }
    if let Some(expected_index) = expected_paired_index {
        let pair_path = idx_dir.join("cold-index-token");
        match read_cold_index_token(&pair_path) {
            Ok(actual) if actual == expected_index => {}
            Ok(actual) => append_error(
                &mut idx_report,
                format!(
                    "{label} cold-index-token {actual} != catalog index token {expected_index}"
                ),
            ),
            Err(err) => append_error(
                &mut idx_report,
                format!("{label} cold-index-token error: {err}"),
            ),
        }
    }
    if cpr_report.valid
        && let Ok(meta) = LogMetadata::read(&cpr_dir)
    {
        if u64::from(meta.version) != comp.version {
            append_error(
                &mut cpr_report,
                format!(
                    "{label} log version {} != catalog version {}",
                    meta.version, comp.version
                ),
            );
        } else if meta.final_address != comp.end {
            append_error(
                &mut cpr_report,
                format!(
                    "{label} final_address {:?} != catalog end {:?}",
                    meta.final_address, comp.end
                ),
            );
        }
    }

    artifacts.push(idx_report);
    artifacts.push(cpr_report);
}

fn find_f2_component_checkpoint_root(root: &Path, default_rel: &Path, token: Guid) -> PathBuf {
    let default = root.join(default_rel);
    if default
        .join("index-checkpoints")
        .join(token.to_string())
        .exists()
    {
        return default;
    }
    // Search up to two directory levels for custom `hot_dir` / `cold_dir` names.
    if let Ok(entries) = fs::read_dir(root) {
        for entry in entries.flatten() {
            let p = entry.path();
            if !p.is_dir() {
                continue;
            }
            for cand in [
                p.join("checkpoints"),
                p.join("data").join("checkpoints"),
                p.join("index").join("checkpoints"),
            ] {
                if cand
                    .join("index-checkpoints")
                    .join(token.to_string())
                    .exists()
                {
                    return cand;
                }
            }
        }
    }
    default
}

fn inspect_f2_root(root: &Path, artifacts: &mut Vec<ArtifactReport>) {
    let catalog_path = root.join("f2-checkpoints");
    let (catalog_report, catalog) = match read_bounded_metadata(&catalog_path) {
        Ok(bytes) => format_f2_catalog_report(&catalog_path, F2Catalog::decode_bytes(&bytes)),
        Err(err) => (
            ArtifactReport {
                path: catalog_path.clone(),
                kind: ArtifactKind::F2Catalog,
                valid: false,
                summary: "failed to read F2 catalog".into(),
                error: Some(err.to_string()),
                details: Vec::new(),
            },
            None,
        ),
    };
    artifacts.push(catalog_report);
    let Some(catalog) = catalog else {
        return;
    };
    let generations: Vec<(&str, &F2Generation)> = std::iter::once(("current", &catalog.current))
        .chain(catalog.previous.iter().map(|g| ("previous", g)))
        .collect();
    for (gen_label, generation) in generations {
        let hot_dirs = CheckpointDirs {
            root: find_f2_component_checkpoint_root(
                root,
                Path::new("hot/checkpoints"),
                generation.hot.token,
            ),
        };
        let cold_dirs = CheckpointDirs {
            root: find_f2_component_checkpoint_root(
                root,
                Path::new("cold/data/checkpoints"),
                generation.cold.token,
            ),
        };
        let index_dirs = CheckpointDirs {
            root: find_f2_component_checkpoint_root(
                root,
                Path::new("cold/index/checkpoints"),
                generation.index.token,
            ),
        };
        verify_f2_component_dirs(
            &format!("{gen_label}/hot"),
            &hot_dirs,
            generation.hot,
            None,
            artifacts,
        );
        verify_f2_component_dirs(
            &format!("{gen_label}/cold"),
            &cold_dirs,
            generation.cold,
            Some(generation.index.token),
            artifacts,
        );
        verify_f2_component_dirs(
            &format!("{gen_label}/cold-index"),
            &index_dirs,
            generation.index,
            None,
            artifacts,
        );
    }
}

/// Inspects and CRC32C-verifies a Raster checkpoint file, checkpoint token
/// directory, store checkpoint root, or F2 root directory.
pub fn inspect_path(path: &Path) -> io::Result<InspectReport> {
    let metadata = fs::metadata(path)?;
    let mut artifacts = Vec::new();

    if metadata.is_file() {
        artifacts.push(inspect_file(path));
    } else if metadata.is_dir() {
        if path.join("f2-checkpoints").is_file() {
            inspect_f2_root(path, &mut artifacts);
        } else if path.join("index-checkpoints").is_dir() || path.join("cpr-checkpoints").is_dir() {
            inspect_store_root(path, &mut artifacts)?;
        } else if path.join("checkpoints").is_dir()
            && (path.join("checkpoints/index-checkpoints").is_dir()
                || path.join("checkpoints/cpr-checkpoints").is_dir())
        {
            inspect_store_root(&path.join("checkpoints"), &mut artifacts)?;
        } else if (path.join("data/checkpoints").is_dir()
            && (path.join("data/checkpoints/index-checkpoints").is_dir()
                || path.join("data/checkpoints/cpr-checkpoints").is_dir()))
            || (path.join("index/checkpoints").is_dir()
                && (path.join("index/checkpoints/index-checkpoints").is_dir()
                    || path.join("index/checkpoints/cpr-checkpoints").is_dir()))
        {
            inspect_cold_store_root(path, &mut artifacts)?;
        } else if path.join("ht.dat").is_file() {
            artifacts.push(inspect_index_checkpoint_dir(path));
        } else if path.join("info.dat").is_file() {
            let info_path = path.join("info.dat");
            match peek_magic(&info_path) {
                Ok(INDEX_MAGIC) => artifacts.push(inspect_index_checkpoint_dir(path)),
                Ok(LOG_MAGIC) => artifacts.push(inspect_cpr_checkpoint_dir(path)),
                _ => artifacts.push(inspect_file(&info_path)),
            }
        } else {
            artifacts.push(ArtifactReport {
                path: path.to_path_buf(),
                kind: ArtifactKind::Unknown,
                valid: false,
                summary: "no Raster checkpoint artifacts found in directory".into(),
                error: Some(
                    "expected f2-checkpoints, index-checkpoints, cpr-checkpoints, or info.dat"
                        .into(),
                ),
                details: Vec::new(),
            });
        }
    } else {
        return Err(invalid(
            "target path is neither a regular file nor a directory",
        ));
    }

    let valid = !artifacts.is_empty() && artifacts.iter().all(|a| a.valid);
    Ok(InspectReport {
        target: path.to_path_buf(),
        valid,
        artifacts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{Encoder, write_durable};

    #[test]
    fn metadata_round_trips_and_rejects_corruption() {
        let dirs = CheckpointDirs {
            root: std::env::temp_dir().join(format!("raster-ckpt-meta-{}", std::process::id())),
        };
        let token = Guid::new();
        dirs.create(token).unwrap();
        let index = IndexMetadata {
            version: 3,
            table_size: 1024,
            ofb_count: 9,
            log_begin_address: Address::new(0, 64),
            checkpoint_start_address: Address::new(7, 128),
            ht_crc: 0x1234_5678,
            ofb_crc: 0x9ABC_DEF0,
        };
        index.write(&dirs.index(token)).unwrap();
        assert_eq!(IndexMetadata::read(&dirs.index(token)).unwrap(), index);
        let session = SessionRecord {
            guid: Guid::new(),
            serial: 42,
            version: 3,
        };
        let log = LogMetadata {
            use_snapshot_file: false,
            version: 3,
            flushed_address: Address::new(5, 0),
            final_address: Address::new(9, 72),
            sessions: vec![session.guid],
        };
        log.write(&dirs.log(token)).unwrap();
        session.write(&dirs.log(token)).unwrap();
        assert_eq!(LogMetadata::read(&dirs.log(token)).unwrap(), log);
        assert_eq!(
            SessionRecord::read(&dirs.log(token), session.guid).unwrap(),
            session
        );
        let info = dirs.log(token).join("info.dat");
        let mut bytes = fs::read(&info).unwrap();
        bytes.pop();
        fs::write(&info, bytes).unwrap();
        assert!(LogMetadata::read(&dirs.log(token)).is_err());

        // Forged huge session count with a valid CRC32C must fail cleanly without OOM.
        let forged = Encoder::new(LOG_MAGIC)
            .u64(0)
            .u64(1)
            .u64(64)
            .u64(64)
            .u64(u64::MAX / 16);
        write_durable(
            &dirs.log(token).join("info.dat"),
            &forged.into_checked_bytes(),
        )
        .unwrap();
        let err = LogMetadata::read(&dirs.log(token)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Cold-index-token round-trip and bit-flip rejection.
        let tok_path = dirs.index(token).join("cold-index-token");
        let cold_tok = Guid::new();
        write_cold_index_token(&tok_path, cold_tok).unwrap();
        assert_eq!(read_cold_index_token(&tok_path).unwrap(), cold_tok);
        let mut raw = fs::read(&tok_path).unwrap();
        raw[10] ^= 0x80;
        fs::write(&tok_path, raw).unwrap();
        assert_eq!(
            read_cold_index_token(&tok_path).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        fs::remove_dir_all(&dirs.root).unwrap();
    }

    #[test]
    fn inspect_path_handles_custom_f2_dirs_mismatch_and_standalone_cold_store() {
        use crate::log::LogConfig;
        use crate::tier::{ColdStore, ColdStoreConfig, F2Config, F2Kv};

        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };

        // 1. Standalone two-generation ColdStore root inspection + missing pairing/index/mismatch checks.
        let cs_root = std::env::temp_dir().join(format!("raster-inspect-cs-{}", Guid::new()));
        let (tok1, tok2) = {
            let mut cs = ColdStore::<u64, u64>::open(
                &cs_root,
                ColdStoreConfig {
                    index_buckets: 32,
                    index_log: log,
                    data_log: log,
                    ..Default::default()
                },
            )
            .unwrap();
            let t1 = cs.checkpoint().unwrap();
            let t2 = cs.checkpoint().unwrap();
            (t1, t2)
        };
        let cs_report = inspect_path(&cs_root).unwrap();
        assert!(
            cs_report.valid,
            "standalone ColdStore root should be valid: {cs_report:?}"
        );
        assert!(cs_report.artifacts.len() >= 8);

        // Replacing generation 2's data CPR dir with generation 1's valid CPR dir (keeping tok2 name)
        // must fail inspection because index/log versions diverge (matching ColdStore::recover).
        let cpr1_dir = cs_root
            .join("data/checkpoints/cpr-checkpoints")
            .join(tok1.to_string());
        let cpr2_dir = cs_root
            .join("data/checkpoints/cpr-checkpoints")
            .join(tok2.to_string());
        let cpr2_backup = cs_root.join("cpr2_backup");
        fs::rename(&cpr2_dir, &cpr2_backup).unwrap();
        fs::create_dir_all(&cpr2_dir).unwrap();
        for entry in fs::read_dir(&cpr1_dir).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), cpr2_dir.join(entry.file_name())).unwrap();
        }
        let mismatched_cpr = inspect_path(&cs_root).unwrap();
        assert!(
            !mismatched_cpr.valid,
            "swapped-generation data CPR dir must fail inspection: {mismatched_cpr:?}"
        );
        assert!(mismatched_cpr.artifacts.iter().any(|a| {
            a.error
                .as_deref()
                .is_some_and(|e| e.contains("log version") && e.contains("index version"))
        }));
        fs::remove_dir_all(&cpr2_dir).unwrap();
        fs::rename(&cpr2_backup, &cpr2_dir).unwrap();

        // Removing one data generation's `cold-index-token` must fail inspection.
        let pair_file = cs_root
            .join("data/checkpoints/index-checkpoints")
            .join(tok1.to_string())
            .join("cold-index-token");
        let saved_pair = fs::read(&pair_file).unwrap();
        fs::remove_file(&pair_file).unwrap();
        let missing_pair = inspect_path(&cs_root).unwrap();
        assert!(
            !missing_pair.valid,
            "missing cold-index-token must fail inspection: {missing_pair:?}"
        );
        assert!(missing_pair.artifacts.iter().any(|a| {
            a.error
                .as_deref()
                .is_some_and(|e| e.contains("cold-index-token"))
        }));
        fs::write(&pair_file, &saved_pair).unwrap();

        // Removing one data generation's CPR directory must fail inspection.
        let cpr_backup = cs_root.join("cpr_backup");
        fs::rename(&cpr1_dir, &cpr_backup).unwrap();
        let missing_cpr = inspect_path(&cs_root).unwrap();
        assert!(
            !missing_cpr.valid,
            "missing data CPR checkpoint dir must fail inspection: {missing_cpr:?}"
        );
        fs::rename(&cpr_backup, &cpr1_dir).unwrap();

        // Keeping `data/checkpoints/{index,cpr}-checkpoints` empty while index checkpoints exist
        // must fail inspection (unrecoverable backup missing all data generations).
        let data_idx_backup = cs_root.join("data_idx_backup");
        let data_cpr_backup = cs_root.join("data_cpr_backup");
        fs::rename(
            cs_root.join("data/checkpoints/index-checkpoints"),
            &data_idx_backup,
        )
        .unwrap();
        fs::rename(
            cs_root.join("data/checkpoints/cpr-checkpoints"),
            &data_cpr_backup,
        )
        .unwrap();
        fs::create_dir_all(cs_root.join("data/checkpoints/index-checkpoints")).unwrap();
        fs::create_dir_all(cs_root.join("data/checkpoints/cpr-checkpoints")).unwrap();
        let index_only = inspect_path(&cs_root).unwrap();
        assert!(
            !index_only.valid,
            "cold store with index checkpoints but no data checkpoints must fail inspection: {index_only:?}"
        );
        fs::remove_dir_all(cs_root.join("data/checkpoints/index-checkpoints")).unwrap();
        fs::remove_dir_all(cs_root.join("data/checkpoints/cpr-checkpoints")).unwrap();
        fs::rename(
            &data_idx_backup,
            cs_root.join("data/checkpoints/index-checkpoints"),
        )
        .unwrap();
        fs::rename(
            &data_cpr_backup,
            cs_root.join("data/checkpoints/cpr-checkpoints"),
        )
        .unwrap();

        // Removing the entire cold index directory must fail inspection.
        fs::remove_dir_all(cs_root.join("index")).unwrap();
        let missing_index = inspect_path(&cs_root).unwrap();
        assert!(
            !missing_index.valid,
            "deleted cold index dir must fail inspection: {missing_index:?}"
        );
        fs::remove_dir_all(&cs_root).unwrap();

        // Empty ColdStore root with both checkpoint trees present and empty stays valid.
        let empty_cs =
            std::env::temp_dir().join(format!("raster-inspect-cs-empty-{}", Guid::new()));
        fs::create_dir_all(empty_cs.join("data/checkpoints/index-checkpoints")).unwrap();
        fs::create_dir_all(empty_cs.join("data/checkpoints/cpr-checkpoints")).unwrap();
        fs::create_dir_all(empty_cs.join("index/checkpoints/index-checkpoints")).unwrap();
        fs::create_dir_all(empty_cs.join("index/checkpoints/cpr-checkpoints")).unwrap();
        assert!(inspect_path(&empty_cs).unwrap().valid);
        fs::remove_dir_all(&empty_cs).unwrap();

        // 2. Custom hot_dir / cold_dir two-generation F2 root & version mismatch detection.
        let f2_root = std::env::temp_dir().join(format!("raster-inspect-f2-{}", Guid::new()));
        let mut cfg = F2Config::new(&f2_root);
        cfg.hot_dir = PathBuf::from("custom_hot");
        cfg.cold_dir = PathBuf::from("custom_cold");
        cfg.hot_index_buckets = 32;
        cfg.cold_index_buckets = 32;
        cfg.hot_log = log;
        cfg.cold_log = log;
        cfg.cold_index_log = log;
        {
            let mut f2 = F2Kv::<u64, u64>::open(cfg).unwrap();
            let _g1 = f2.checkpoint().unwrap();
            let _g2 = f2.checkpoint().unwrap();
        }
        let ok_report = inspect_path(&f2_root).unwrap();
        assert!(
            ok_report.valid,
            "two-gen custom-dir F2 should be valid: {ok_report:?}"
        );
        assert_eq!(
            ok_report
                .artifacts
                .iter()
                .filter(|a| a.kind == ArtifactKind::F2Catalog)
                .count(),
            1
        );

        // Corrupt catalog's previous hot version and verify inspect_path catches mismatch.
        let cat_path = f2_root.join("f2-checkpoints");
        let mut cat = F2Catalog::decode_bytes(&fs::read(&cat_path).unwrap()).unwrap();
        cat.previous.as_mut().unwrap().hot.version += 77;
        cat.write(&cat_path).unwrap();
        let bad_report = inspect_path(&f2_root).unwrap();
        assert!(!bad_report.valid);
        assert!(
            bad_report
                .artifacts
                .iter()
                .any(|a| a.error.as_deref().is_some_and(|e| e.contains("version")))
        );

        fs::remove_dir_all(&f2_root).unwrap();
    }
}
