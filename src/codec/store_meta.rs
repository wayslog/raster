//! Codecs for single-store CPR checkpoint metadata files, 100% binary-compatible
//! with C++ FASTER (`cc/src/core/checkpoint_state.h`, `cc/src/index/index.h`,
//! `cc/src/core/internal_contexts.h`, and `cc/src/core/faster.h`):
//!
//! - `index-checkpoints/<token>/info.dat`: `IndexMetadata` (56-byte C++ struct,
//!   zero-padded to 512-byte device sector alignment).
//! - `cpr-checkpoints/<token>/info.dat`: `LogMetadata` (exact 2,336-byte C++
//!   struct for `<= 96` sessions; extended by `(N - 96) * 16` bytes only when
//!   Rust `max_sessions > 96` checkpoints `> 96` active sessions).
//! - `cpr-checkpoints/<token>/<guid>.dat`: `PersistentExecContext` (`SessionRecord`,
//!   exact 32-byte C++ struct with `Guid` at byte offset 12..28).

use super::wire::{invalid, read_bounded_metadata, write_durable};
use crate::common::epoch::MAX_CONFIGURABLE_SLOTS;
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::record::FIRST_VALID_OFFSET;
use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};

/// `sizeof(FASTER::core::IndexMetadata)` in C++ (`checkpoint_state.h:72`).
pub const CPP_INDEX_METADATA_STRUCT_BYTES: usize = 56;
/// Default sector-aligned file size written for `index-checkpoints/<token>/info.dat`
/// (`file.alignment() == 512` on Linux and 512e Windows; 4096 on 4Kn Windows).
pub const CPP_INDEX_METADATA_FILE_BYTES: usize = 512;
/// `FASTER::core::Thread::kMaxNumThreads` (`thread.h:24`).
pub const CPP_MAX_NUM_THREADS: usize = 96;
/// `sizeof(FASTER::core::LogMetadata)` in C++ (`32 + 24 * 96 == 2336`).
pub const CPP_LOG_METADATA_FILE_BYTES: usize = 32 + 24 * CPP_MAX_NUM_THREADS;
/// `sizeof(FASTER::core::PersistentExecContext)` in C++ (`internal_contexts.h:832`).
pub const CPP_SESSION_RECORD_FILE_BYTES: usize = 32;

const FIXED_PAGE_ADDRESS_MAX: u64 = (1u64 << 48) - 1;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexMetadata {
    pub version: u32,
    pub table_size: u64,
    pub num_ht_bytes: u64,
    pub num_ofb_bytes: u64,
    pub ofb_count: u64,
    pub log_begin_address: Address,
    pub checkpoint_start_address: Address,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogMetadata {
    pub use_snapshot_file: bool,
    pub version: u32,
    pub flushed_address: Address,
    pub final_address: Address,
    pub sessions: Vec<Guid>,
}

impl Default for LogMetadata {
    fn default() -> Self {
        Self {
            use_snapshot_file: false,
            version: 0,
            // C++ FASTER passes `Address::kInvalidAddress` (1) when
            // `fold_over_snapshot == true` (`faster.h:3373, 3427`).
            flushed_address: Address::INVALID,
            final_address: Address::default(),
            sessions: Vec::new(),
        }
    }
}

/// Persisted state of one session (`FASTER::core::PersistentExecContext`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionRecord {
    pub guid: Guid,
    pub serial: u64,
    pub version: u32,
}

#[inline]
fn read_u32_le(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("4 bytes"))
}

#[inline]
fn read_u64_le(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("8 bytes"))
}

#[inline]
fn decode_address_47(raw: u64, field: &str) -> io::Result<Address> {
    if raw > Address::MAX.control() {
        return Err(invalid(&format!(
            "{field} exceeds 47-bit HLog address range"
        )));
    }
    Ok(Address::from_control(raw))
}

impl IndexMetadata {
    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        let mut buf = vec![0u8; CPP_INDEX_METADATA_FILE_BYTES];
        buf[0..4].copy_from_slice(&self.version.to_le_bytes());
        // bytes 4..8: zeroed C++ struct alignment padding
        buf[8..16].copy_from_slice(&self.table_size.to_le_bytes());
        buf[16..24].copy_from_slice(&self.num_ht_bytes.to_le_bytes());
        buf[24..32].copy_from_slice(&self.num_ofb_bytes.to_le_bytes());
        buf[32..40].copy_from_slice(&self.ofb_count.to_le_bytes());
        buf[40..48].copy_from_slice(&self.log_begin_address.control().to_le_bytes());
        buf[48..56].copy_from_slice(&self.checkpoint_start_address.control().to_le_bytes());
        // bytes 56..512: zero-padded sector tail matching `IHashIndex::WriteCheckpointMetadata`
        buf
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < CPP_INDEX_METADATA_STRUCT_BYTES {
            return Err(invalid("truncated index checkpoint metadata"));
        }
        if bytes.len() != CPP_INDEX_METADATA_STRUCT_BYTES
            && (bytes.len() > 65536 || !bytes.len().is_multiple_of(CPP_INDEX_METADATA_FILE_BYTES))
        {
            return Err(invalid("invalid index checkpoint metadata file size"));
        }
        // C++ `IHashIndex::WriteCheckpointMetadata` explicitly `memset`s the sector
        // buffer to zero before copying the 56-byte struct; non-zero sector tail
        // bytes indicate corruption or a non-IndexMetadata file. (Bytes 4..8 are
        // C++ compiler struct padding and may be non-zero in C++-written files.)
        if bytes[CPP_INDEX_METADATA_STRUCT_BYTES..]
            .iter()
            .any(|&b| b != 0)
        {
            return Err(invalid(
                "non-zero sector padding in index checkpoint metadata",
            ));
        }

        let version = read_u32_le(bytes, 0);
        let table_size = read_u64_le(bytes, 8);
        let num_ht_bytes = read_u64_le(bytes, 16);
        let num_ofb_bytes = read_u64_le(bytes, 24);
        let ofb_count = read_u64_le(bytes, 32);
        let log_begin_address = decode_address_47(read_u64_le(bytes, 40), "log_begin_address")?;
        let checkpoint_start_address =
            decode_address_47(read_u64_le(bytes, 48), "checkpoint_start_address")?;

        if table_size == 0 || !table_size.is_power_of_two() || table_size > i32::MAX as u64 {
            return Err(invalid("invalid index metadata table_size"));
        }
        let expected_ht_bytes = table_size
            .checked_mul(64)
            .ok_or_else(|| invalid("index metadata num_ht_bytes overflow"))?;
        if num_ht_bytes != 0 && num_ht_bytes != expected_ht_bytes {
            return Err(invalid(
                "index metadata num_ht_bytes does not match table_size",
            ));
        }
        if ofb_count > FIXED_PAGE_ADDRESS_MAX {
            return Err(invalid(
                "index metadata ofb_count exceeds 48-bit FixedPageAddress",
            ));
        }
        if !num_ofb_bytes.is_multiple_of(64) {
            return Err(invalid(
                "index metadata num_ofb_bytes is not 64-byte aligned",
            ));
        }
        if num_ht_bytes == 0 {
            // Outer `ColdIndex` checkpoint metadata (`cold_index.h:229`): no `ht.dat` or `ofb.dat`.
            if num_ofb_bytes != 0 || ofb_count != 0 {
                return Err(invalid(
                    "outer cold-index metadata must have zero num_ofb_bytes and ofb_count",
                ));
            }
        } else {
            // `MemHashIndex`: slot 0 is the reserved null overflow bucket (`count >= 1`).
            if num_ofb_bytes < 64 || ofb_count < num_ofb_bytes / 64 {
                return Err(invalid(
                    "index metadata ofb_count / num_ofb_bytes below null-slot minimum",
                ));
            }
        }
        if log_begin_address < Address::new(0, FIRST_VALID_OFFSET) {
            return Err(invalid(
                "index metadata log_begin_address precedes first valid offset",
            ));
        }
        if log_begin_address > checkpoint_start_address {
            return Err(invalid(
                "index metadata log_begin_address exceeds checkpoint_start_address",
            ));
        }

        Ok(Self {
            version,
            table_size,
            num_ht_bytes,
            num_ofb_bytes,
            ofb_count,
            log_begin_address,
            checkpoint_start_address,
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

impl LogMetadata {
    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        let extra = self.sessions.len().saturating_sub(CPP_MAX_NUM_THREADS);
        let mut buf = vec![0u8; CPP_LOG_METADATA_FILE_BYTES + extra * 16];
        buf[0] = u8::from(self.use_snapshot_file);
        // bytes 1..4: zeroed C++ alignment padding
        buf[4..8].copy_from_slice(&self.version.to_le_bytes());
        buf[8..12].copy_from_slice(&(self.sessions.len() as u32).to_le_bytes());
        // bytes 12..16: zeroed C++ alignment padding
        buf[16..24].copy_from_slice(&self.flushed_address.control().to_le_bytes());
        buf[24..32].copy_from_slice(&self.final_address.control().to_le_bytes());
        // bytes 32..800: `monotonic_serial_nums[96]` (all zero in C++ FASTER)
        let guids_base = 32 + 8 * CPP_MAX_NUM_THREADS; // 800
        for (i, guid) in self.sessions.iter().enumerate() {
            let off = guids_base + i * 16;
            buf[off..off + 16].copy_from_slice(&guid.to_cpp_bytes());
        }
        buf
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < CPP_LOG_METADATA_FILE_BYTES {
            return Err(invalid("truncated log checkpoint metadata"));
        }
        let use_snapshot_raw = bytes[0];
        if use_snapshot_raw > 1 {
            return Err(invalid("invalid use_snapshot_file byte in log metadata"));
        }
        let use_snapshot_file = use_snapshot_raw != 0;
        let version = read_u32_le(bytes, 4);
        let num_threads = read_u32_le(bytes, 8) as usize;
        if num_threads > MAX_CONFIGURABLE_SLOTS {
            return Err(invalid("session count exceeds MAX_CONFIGURABLE_SLOTS"));
        }
        let expected_len = if num_threads <= CPP_MAX_NUM_THREADS {
            CPP_LOG_METADATA_FILE_BYTES
        } else {
            CPP_LOG_METADATA_FILE_BYTES + (num_threads - CPP_MAX_NUM_THREADS) * 16
        };
        if bytes.len() != expected_len {
            return Err(invalid("unexpected log checkpoint metadata file size"));
        }

        let flushed_address = decode_address_47(read_u64_le(bytes, 16), "flushed_address")?;
        let final_address = decode_address_47(read_u64_le(bytes, 24), "final_address")?;
        if final_address < Address::new(0, FIRST_VALID_OFFSET) {
            return Err(invalid(
                "log metadata final_address precedes first valid offset",
            ));
        }

        let guids_base = 32 + 8 * CPP_MAX_NUM_THREADS; // 800
        let total_slots = num_threads.max(CPP_MAX_NUM_THREADS);
        let mut sessions = Vec::with_capacity(num_threads);
        let mut seen = HashSet::with_capacity(num_threads);
        for slot in 0..total_slots {
            let off = guids_base + slot * 16;
            let raw: [u8; 16] = bytes[off..off + 16].try_into().expect("16 bytes");
            if raw == [0u8; 16] {
                continue;
            }
            let guid = Guid::from_cpp_bytes(raw);
            if !seen.insert(guid) {
                return Err(invalid("duplicate session GUID in log metadata"));
            }
            sessions.push(guid);
        }
        if sessions.len() != num_threads {
            return Err(invalid(
                "non-null session GUID count does not match num_threads in log metadata",
            ));
        }

        Ok(Self {
            use_snapshot_file,
            version,
            flushed_address,
            final_address,
            sessions,
        })
    }

    pub fn write(&self, dir: &Path) -> io::Result<()> {
        if self.sessions.len() > MAX_CONFIGURABLE_SLOTS {
            return Err(invalid("session count exceeds MAX_CONFIGURABLE_SLOTS"));
        }
        write_durable(&dir.join("info.dat"), &self.encode_bytes())
    }

    pub fn read(dir: &Path) -> io::Result<Self> {
        let bytes = read_bounded_metadata(&dir.join("info.dat"))?;
        Self::decode_bytes(&bytes)
    }

    pub(crate) fn session_serials(
        &self,
        dir: &Path,
    ) -> impl Iterator<Item = io::Result<(Guid, u64)>> {
        self.sessions.iter().map(move |&guid| {
            let record = SessionRecord::read(dir, guid)?;
            if record.version != self.version {
                return Err(invalid("session version does not match log metadata"));
            }
            Ok((guid, record.serial))
        })
    }
}

impl SessionRecord {
    fn path(dir: &Path, guid: Guid) -> PathBuf {
        #[cfg(windows)]
        {
            dir.join(format!("{}.dat", guid.to_string().to_ascii_uppercase()))
        }
        #[cfg(not(windows))]
        {
            dir.join(format!("{guid}.dat"))
        }
    }

    fn read_file_bytes(dir: &Path, guid: Guid) -> io::Result<Vec<u8>> {
        let primary = dir.join(format!("{guid}.dat"));
        match read_bounded_metadata(&primary) {
            Ok(bytes) => Ok(bytes),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let upper = dir.join(format!("{}.dat", guid.to_string().to_ascii_uppercase()));
                read_bounded_metadata(&upper)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        let mut buf = vec![0u8; CPP_SESSION_RECORD_FILE_BYTES];
        buf[0..8].copy_from_slice(&self.serial.to_le_bytes());
        buf[8..12].copy_from_slice(&self.version.to_le_bytes());
        // Notice: `Guid` in C++ has alignof 1 (Linux `uuid_t`) or 4 (Win32 `GUID`),
        // so it sits directly at bytes 12..28 with 4 bytes of trailing padding at 28..32.
        buf[12..28].copy_from_slice(&self.guid.to_cpp_bytes());
        buf
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != CPP_SESSION_RECORD_FILE_BYTES {
            return Err(invalid("unexpected session record file size"));
        }
        let serial = read_u64_le(bytes, 0);
        let version = read_u32_le(bytes, 8);
        let raw_guid: [u8; 16] = bytes[12..28].try_into().expect("16 bytes");
        let guid = Guid::from_cpp_bytes(raw_guid);
        if guid.is_null() {
            return Err(invalid("null session GUID in session record"));
        }
        Ok(Self {
            guid,
            serial,
            version,
        })
    }

    pub fn write(&self, dir: &Path) -> io::Result<()> {
        write_durable(&Self::path(dir, self.guid), &self.encode_bytes())
    }

    /// Writes and `fsync`s `<guid>.dat` without syncing `dir` (used when batching
    /// `extra_sessions` into a newly created checkpoint directory whose parent
    /// entry table is synced immediately afterwards by `LogMetadata::write`).
    pub(crate) fn write_file_synced(&self, dir: &Path) -> io::Result<()> {
        use std::io::Write;
        let path = Self::path(dir, self.guid);
        let mut file = std::fs::File::create(path)?;
        file.write_all(&self.encode_bytes())?;
        file.sync_all()
    }

    pub fn read(dir: &Path, guid: Guid) -> io::Result<Self> {
        let bytes = Self::read_file_bytes(dir, guid)?;
        let record = Self::decode_bytes(&bytes)?;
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
    fn log_metadata_enforces_symmetric_max_configurable_slots_cap() {
        let dir = std::env::temp_dir().join(format!("raster-logmeta-cap-{}", Guid::new()));
        std::fs::create_dir_all(&dir).unwrap();

        let at_cap = LogMetadata {
            use_snapshot_file: false,
            version: 7,
            flushed_address: Address::INVALID,
            final_address: Address::new(0, 128),
            sessions: (0..MAX_CONFIGURABLE_SLOTS).map(|_| Guid::new()).collect(),
        };
        at_cap.write(&dir).unwrap();
        let decoded = LogMetadata::read(&dir).unwrap();
        assert_eq!(decoded, at_cap);

        let over_cap = LogMetadata {
            sessions: (0..=MAX_CONFIGURABLE_SLOTS).map(|_| Guid::new()).collect(),
            ..at_cap
        };
        let err = over_cap.write(&dir).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        std::fs::remove_dir_all(dir).unwrap();
    }
}
