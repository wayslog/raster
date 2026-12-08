//! Codecs for single-store CPR checkpoint metadata files:
//! `RASTERI2` (`IndexMetadata`), `RASTERL2` (`LogMetadata`), and `RASTERS2` (`SessionRecord`).

use super::wire::{Decoder, Encoder, invalid, read_bounded_metadata, write_durable};
use crate::types::address::Address;
use crate::types::guid::Guid;
use std::io;
use std::path::{Path, PathBuf};

pub(crate) const INDEX_MAGIC: u64 = 0x5241_5354_4552_4932; // "RASTERI2"
pub(crate) const LOG_MAGIC: u64 = 0x5241_5354_4552_4C32; // "RASTERL2"
pub(crate) const SESSION_MAGIC: u64 = 0x5241_5354_4552_5332; // "RASTERS2"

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

impl IndexMetadata {
    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        Encoder::new(INDEX_MAGIC)
            .u64(self.version as u64)
            .u64(self.table_size)
            .u64(self.ofb_count)
            .u64(self.log_begin_address.control())
            .u64(self.checkpoint_start_address.control())
            .u64(self.ht_crc as u64)
            .u64(self.ofb_crc as u64)
            .into_checked_bytes()
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut d = Decoder::new_checked(bytes)?;
        d.magic(INDEX_MAGIC)?;
        let meta = Self {
            version: d.u32_from_u64()?,
            table_size: d.u64()?,
            ofb_count: d.u64()?,
            log_begin_address: d.address()?,
            checkpoint_start_address: d.address()?,
            ht_crc: d.u32_from_u64()?,
            ofb_crc: d.u32_from_u64()?,
        };
        d.finish()?;
        Ok(meta)
    }

    pub fn write(&self, dir: &Path) -> io::Result<()> {
        write_durable(&dir.join("info.dat"), &self.encode_bytes())
    }

    pub fn read(dir: &Path) -> io::Result<Self> {
        let bytes = read_bounded_metadata(&dir.join("info.dat"))?;
        Self::decode_bytes(&bytes)
    }
}

impl LogMetadata {
    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        let mut e = Encoder::new(LOG_MAGIC)
            .u64(self.use_snapshot_file as u64)
            .u64(self.version as u64)
            .u64(self.flushed_address.control())
            .u64(self.final_address.control())
            .u64(self.sessions.len() as u64);
        for guid in &self.sessions {
            e = e.u128(guid.0);
        }
        e.into_checked_bytes()
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut d = Decoder::new_checked(bytes)?;
        d.magic(LOG_MAGIC)?;
        let use_snapshot_file = d.u64()? != 0;
        let version = d.u32_from_u64()?;
        let flushed_address = d.address()?;
        let final_address = d.address()?;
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

    pub fn write(&self, dir: &Path) -> io::Result<()> {
        write_durable(&dir.join("info.dat"), &self.encode_bytes())
    }

    pub fn read(dir: &Path) -> io::Result<Self> {
        let bytes = read_bounded_metadata(&dir.join("info.dat"))?;
        Self::decode_bytes(&bytes)
    }
}

impl SessionRecord {
    fn path(dir: &Path, guid: Guid) -> PathBuf {
        dir.join(format!("{guid}.dat"))
    }

    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        Encoder::new(SESSION_MAGIC)
            .u128(self.guid.0)
            .u64(self.serial)
            .u64(self.version as u64)
            .into_checked_bytes()
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut d = Decoder::new_checked(bytes)?;
        d.magic(SESSION_MAGIC)?;
        let record = Self {
            guid: Guid(d.u128()?),
            serial: d.u64()?,
            version: d.u32_from_u64()?,
        };
        d.finish()?;
        Ok(record)
    }

    pub fn write(&self, dir: &Path) -> io::Result<()> {
        write_durable(&Self::path(dir, self.guid), &self.encode_bytes())
    }

    pub fn read(dir: &Path, guid: Guid) -> io::Result<Self> {
        let bytes = read_bounded_metadata(&Self::path(dir, guid))?;
        let record = Self::decode_bytes(&bytes)?;
        if record.guid != guid {
            return Err(invalid("session file belongs to another session"));
        }
        Ok(record)
    }
}
