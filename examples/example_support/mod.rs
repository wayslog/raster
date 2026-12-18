//! Shared temporary-directory guard, TOML path escaping, and sync/pending read
//! helpers used across the runnable tutorial examples.

#![allow(dead_code)]

use rasterkv::{F2Session, prelude::*};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct TempDir {
    path: PathBuf,
    cleanup: bool,
}

impl TempDir {
    pub fn from_args_or_temp(prefix: &str) -> Self {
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

    pub fn path(&self) -> &Path {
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

/// Formats a filesystem path as a properly escaped TOML string literal.
pub fn toml_path(path: &Path) -> String {
    toml::Value::String(path.to_string_lossy().into_owned()).to_string()
}

/// Reads a `SpanByteKey` from a single-store `Session`, transparently handling
/// both synchronous (`Status::Ok`) and asynchronous (`Status::Pending`) completions.
pub fn read_session_bytes<V>(
    session: &mut Session<'_, SpanByteKey, V>,
    key: &[u8],
    serial: u64,
) -> Option<Vec<u8>>
where
    V: rasterkv::types::Value,
    BytesRead<V>: ReadContext<SpanByteKey, V>,
{
    let mut read = BytesRead::<V>::new(key);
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

/// Reads a `SpanByteKey` from a two-tier `F2Session`, transparently handling
/// both synchronous (`Status::Ok`) and asynchronous (`Status::Pending`) completions.
pub fn read_f2_bytes<V>(
    session: &mut F2Session<'_, SpanByteKey, V>,
    key: &[u8],
    serial: u64,
) -> Option<Vec<u8>>
where
    V: rasterkv::types::Value,
    BytesRead<V>: ReadContext<SpanByteKey, V>,
{
    let mut read = BytesRead::<V>::new(key);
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
