//! Checkpoint artifacts and layout (FASTER `checkpoint_state.h`,
//! `file_system_disk.h`):
//!
//! ```text
//! <root>/index-checkpoints/<token>/{info.dat, ht.dat, ofb.dat}
//! <root>/cpr-checkpoints/<token>/{info.dat, <session-guid>.dat ...}
//! ```
//!
//! Files are little-endian fixed fields after a magic word, written to a
//! temporary name, synced and renamed so a crash never leaves a torn file.
use super::address::Address;
use super::guid::Guid;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const INDEX_MAGIC: u64 = 0x5241_5354_4552_4932; // "RASTERI2"
const LOG_MAGIC: u64 = 0x5241_5354_4552_4C32; // "RASTERL2"
const SESSION_MAGIC: u64 = 0x5241_5354_4552_5332; // "RASTERS2"
const COLD_TOKEN_MAGIC: u64 = 0x5241_5354_4552_4332; // "RASTERC2"

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexMetadata {
    pub version: u32,
    pub table_size: u64,
    pub ofb_count: u64,
    pub log_begin_address: Address,
    pub checkpoint_start_address: Address,
    pub ht_crc: u32,
    pub ofb_crc: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogMetadata {
    pub use_snapshot_file: bool,
    pub version: u32,
    pub flushed_address: Address,
    pub final_address: Address,
    pub sessions: Vec<Guid>,
}

/// Persisted state of one session: its serial at the version switch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionRecord {
    pub guid: Guid,
    pub serial: u64,
    pub version: u32,
}

#[derive(Clone, Debug)]
pub struct CheckpointDirs {
    pub root: PathBuf,
}

impl CheckpointDirs {
    pub fn index(&self, token: Guid) -> PathBuf {
        self.root.join("index-checkpoints").join(token.to_string())
    }
    pub fn log(&self, token: Guid) -> PathBuf {
        self.root.join("cpr-checkpoints").join(token.to_string())
    }
    /// Creates fresh, empty directories for `token` and syncs parent entries.
    pub fn create(&self, token: Guid) -> io::Result<()> {
        self.create_for(token, true, true)
    }

    /// Creates fresh, empty subdirectories for `token` according to which
    /// checkpoint artifacts (`index`, `log`) will be written, then syncs parent
    /// directory metadata.
    pub(crate) fn create_for(&self, token: Guid, index: bool, log: bool) -> io::Result<()> {
        if index {
            let dir = self.index(token);
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir)?;
        }
        if log {
            let dir = self.log(token);
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir)?;
        }
        self.sync_parents()?;
        Ok(())
    }

    /// Removes the `index-checkpoints/<token>` and/or `cpr-checkpoints/<token>`
    /// directories if present (ignoring missing directories).
    pub(crate) fn remove_for(&self, token: Guid, index: bool, log: bool) {
        if index {
            let _ = fs::remove_dir_all(self.index(token));
        }
        if log {
            let _ = fs::remove_dir_all(self.log(token));
        }
    }

    /// Removes both index and log checkpoint directories for `token` if present.
    pub fn remove(&self, token: Guid) {
        self.remove_for(token, true, true);
    }

    /// Removes all canonical `<Guid>` checkpoint subdirectories under
    /// `index-checkpoints` and `cpr-checkpoints` whose token is not in `keep`.
    /// Non-GUID entries are left untouched. Returns the number of unique
    /// checkpoint tokens pruned.
    pub fn prune_except(&self, keep: &[Guid]) -> io::Result<usize> {
        let keep_set: std::collections::HashSet<Guid> = keep.iter().copied().collect();
        let mut pruned_tokens = std::collections::HashSet::new();
        for child in ["index-checkpoints", "cpr-checkpoints"] {
            let dir = self.root.join(child);
            let entries = match fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            for entry in entries {
                let entry = entry?;
                if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                    continue;
                }
                let file_name = entry.file_name();
                let Some(name) = file_name.to_str() else {
                    continue;
                };
                let Some(token) = Guid::parse(name) else {
                    continue;
                };
                if name != token.to_string() || keep_set.contains(&token) {
                    continue;
                }
                match fs::remove_dir_all(entry.path()) {
                    Ok(()) => {
                        pruned_tokens.insert(token);
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
            }
        }
        if !pruned_tokens.is_empty() {
            let _ = self.sync_parents();
        }
        Ok(pruned_tokens.len())
    }

    /// Flushes the root, `index-checkpoints`, and `cpr-checkpoints` directory
    /// metadata so newly created token subdirectories survive power loss.
    pub fn sync_parents(&self) -> io::Result<()> {
        let root = if self.root.as_os_str().is_empty() {
            Path::new(".")
        } else {
            self.root.as_path()
        };
        if root.parent().is_some() {
            super::file_io::sync_dir(super::file_io::parent_dir(root))?;
        }
        super::file_io::sync_dir(root)?;
        for sub in ["index-checkpoints", "cpr-checkpoints"] {
            let dir = root.join(sub);
            if dir.exists() {
                super::file_io::sync_dir(&dir)?;
            }
        }
        Ok(())
    }
}

pub(crate) struct Encoder(Vec<u8>);
impl Encoder {
    pub(crate) fn new(magic: u64) -> Self {
        Self(magic.to_le_bytes().to_vec())
    }
    pub(crate) fn u64(mut self, v: u64) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub(crate) fn u128(mut self, v: u128) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }

    pub(crate) fn into_checked_bytes(mut self) -> Vec<u8> {
        let crc = super::checksum::crc32c(&self.0);
        self.0
            .extend_from_slice(&super::checksum::checksum_word(crc).to_le_bytes());
        self.0
    }
}

pub(crate) struct Decoder<'a>(&'a [u8]);
impl<'a> Decoder<'a> {
    pub(crate) fn new_checked(bytes: &'a [u8]) -> io::Result<Self> {
        if bytes.len() < 16 {
            return Err(invalid("truncated checkpoint file"));
        }
        let (payload, trailer) = bytes.split_at(bytes.len() - 8);
        let stored = u64::from_le_bytes(trailer.try_into().expect("8 bytes"));
        let expected = super::checksum::checksum_word(super::checksum::crc32c(payload));
        if stored != expected {
            return Err(invalid("checkpoint file checksum mismatch"));
        }
        Ok(Self(payload))
    }

    pub(crate) fn remaining(&self) -> usize {
        self.0.len()
    }

    fn take<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        if self.0.len() < N {
            return Err(invalid("truncated checkpoint file"));
        }
        let (head, rest) = self.0.split_at(N);
        self.0 = rest;
        Ok(head.try_into().expect("length checked"))
    }
    pub(crate) fn u64(&mut self) -> io::Result<u64> {
        self.take::<8>().map(u64::from_le_bytes)
    }
    pub(crate) fn u128(&mut self) -> io::Result<u128> {
        self.take::<16>().map(u128::from_le_bytes)
    }
    pub(crate) fn u32_from_u64(&mut self) -> io::Result<u32> {
        u32::try_from(self.u64()?).map_err(|_| invalid("checkpoint field overflows u32"))
    }
    pub(crate) fn magic(&mut self, magic: u64) -> io::Result<()> {
        if self.u64()? == magic {
            Ok(())
        } else {
            Err(invalid("unexpected checkpoint file type"))
        }
    }
    pub(crate) fn finish(self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid("trailing bytes in checkpoint file"))
        }
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

/// Writes `bytes` to `path` atomically and durably.
pub fn write_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = fs::File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path)?;
    super::file_io::sync_dir(super::file_io::parent_dir(path))?;
    Ok(())
}

/// Writes a checksummed `cold-index-token` pairing file atomically and durably.
pub(crate) fn write_cold_index_token(path: &Path, token: Guid) -> io::Result<()> {
    let bytes = Encoder::new(COLD_TOKEN_MAGIC)
        .u128(token.0)
        .into_checked_bytes();
    write_durable(path, &bytes)
}

/// Reads and verifies a checksummed `cold-index-token` pairing file.
pub(crate) fn read_cold_index_token(path: &Path) -> io::Result<Guid> {
    let bytes = fs::read(path)?;
    let mut d = Decoder::new_checked(&bytes)?;
    d.magic(COLD_TOKEN_MAGIC)?;
    let token = Guid(d.u128()?);
    d.finish()?;
    Ok(token)
}

impl IndexMetadata {
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        let bytes = Encoder::new(INDEX_MAGIC)
            .u64(self.version as u64)
            .u64(self.table_size)
            .u64(self.ofb_count)
            .u64(self.log_begin_address.control())
            .u64(self.checkpoint_start_address.control())
            .u64(self.ht_crc as u64)
            .u64(self.ofb_crc as u64)
            .into_checked_bytes();
        write_durable(&dir.join("info.dat"), &bytes)
    }
    pub fn read(dir: &Path) -> io::Result<Self> {
        let bytes = fs::read(dir.join("info.dat"))?;
        let mut d = Decoder::new_checked(&bytes)?;
        d.magic(INDEX_MAGIC)?;
        let decode_addr = |d: &mut Decoder<'_>| -> io::Result<Address> {
            let raw = d.u64()?;
            if raw > Address::MAX.control() {
                return Err(invalid("address exceeds 48-bit range"));
            }
            Ok(Address::from_control(raw))
        };
        let meta = Self {
            version: d.u32_from_u64()?,
            table_size: d.u64()?,
            ofb_count: d.u64()?,
            log_begin_address: decode_addr(&mut d)?,
            checkpoint_start_address: decode_addr(&mut d)?,
            ht_crc: d.u32_from_u64()?,
            ofb_crc: d.u32_from_u64()?,
        };
        d.finish()?;
        Ok(meta)
    }
}

impl LogMetadata {
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        let mut e = Encoder::new(LOG_MAGIC)
            .u64(self.use_snapshot_file as u64)
            .u64(self.version as u64)
            .u64(self.flushed_address.control())
            .u64(self.final_address.control())
            .u64(self.sessions.len() as u64);
        for guid in &self.sessions {
            e = e.u128(guid.0);
        }
        write_durable(&dir.join("info.dat"), &e.into_checked_bytes())
    }
    pub fn read(dir: &Path) -> io::Result<Self> {
        let bytes = fs::read(dir.join("info.dat"))?;
        let mut d = Decoder::new_checked(&bytes)?;
        d.magic(LOG_MAGIC)?;
        let decode_addr = |d: &mut Decoder<'_>| -> io::Result<Address> {
            let raw = d.u64()?;
            if raw > Address::MAX.control() {
                return Err(invalid("address exceeds 48-bit range"));
            }
            Ok(Address::from_control(raw))
        };
        let use_snapshot_file = d.u64()? != 0;
        let version = d.u32_from_u64()?;
        let flushed_address = decode_addr(&mut d)?;
        let final_address = decode_addr(&mut d)?;
        let count = d.u64()?;
        if count > (d.remaining() / 16) as u64 {
            return Err(invalid("session count exceeds checkpoint file length"));
        }
        let mut sessions = Vec::with_capacity(count as usize);
        for _ in 0..count {
            sessions.push(Guid(d.u128()?));
        }
        d.finish()?;
        Ok(Self {
            use_snapshot_file,
            version,
            flushed_address,
            final_address,
            sessions,
        })
    }
}

impl SessionRecord {
    fn path(dir: &Path, guid: Guid) -> PathBuf {
        dir.join(format!("{guid}.dat"))
    }
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        let bytes = Encoder::new(SESSION_MAGIC)
            .u128(self.guid.0)
            .u64(self.serial)
            .u64(self.version as u64)
            .into_checked_bytes();
        write_durable(&Self::path(dir, self.guid), &bytes)
    }
    pub fn read(dir: &Path, guid: Guid) -> io::Result<Self> {
        let bytes = fs::read(Self::path(dir, guid))?;
        let mut d = Decoder::new_checked(&bytes)?;
        d.magic(SESSION_MAGIC)?;
        let record = Self {
            guid: Guid(d.u128()?),
            serial: d.u64()?,
            version: d.u32_from_u64()?,
        };
        d.finish()?;
        if record.guid != guid {
            return Err(invalid("session file belongs to another session"));
        }
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
