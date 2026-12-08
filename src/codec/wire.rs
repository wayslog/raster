//! Low-level little-endian wire framing (`Encoder` / `Decoder`) with CRC32C
//! trailer verification, bounded metadata reads, and crash-safe atomic writes.

use crate::common::checksum::{checksum_word, crc32c};
use crate::device::segment_cache::{parent_dir, sync_dir};
use crate::types::address::Address;
use std::fs;
use std::io::{self, Read, Write};
use std::path::Path;

/// Upper bound on in-memory reads of metadata/catalog files so malformed or
/// sparse files cannot trigger OOM allocations.
pub(crate) const MAX_METADATA_FILE_BYTES: u64 = 16 * 1024 * 1024;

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
        let crc = crc32c(&self.0);
        self.0.extend_from_slice(&checksum_word(crc).to_le_bytes());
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
        let expected = checksum_word(crc32c(payload));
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

    pub(crate) fn address(&mut self) -> io::Result<Address> {
        let raw = self.u64()?;
        if raw > Address::MAX.control() {
            return Err(invalid("address exceeds 48-bit range"));
        }
        Ok(Address::from_control(raw))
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

pub(crate) fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

/// Writes `bytes` to `path` atomically (write `.tmp`, `sync_all`, `rename`,
/// `sync_dir`) so a crash never leaves a torn metadata file.
pub(crate) fn write_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = fs::File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path)?;
    sync_dir(parent_dir(path))?;
    Ok(())
}

/// Reads the first 8 bytes of `path` as a little-endian magic word without
/// loading the whole file.
pub(crate) fn peek_magic(path: &Path) -> io::Result<u64> {
    let mut file = fs::File::open(path)?;
    let mut buf = [0u8; 8];
    file.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

/// Reads a metadata/catalog file up to [`MAX_METADATA_FILE_BYTES`], rejecting
/// oversized inputs before allocating unbounded memory.
pub(crate) fn read_bounded_metadata(path: &Path) -> io::Result<Vec<u8>> {
    let file = fs::File::open(path)?;
    let len = file.metadata()?.len();
    if len > MAX_METADATA_FILE_BYTES {
        return Err(invalid(&format!(
            "metadata file exceeds {} byte limit ({} bytes)",
            MAX_METADATA_FILE_BYTES, len
        )));
    }
    let mut buf = Vec::with_capacity(len as usize);
    file.take(MAX_METADATA_FILE_BYTES + 1)
        .read_to_end(&mut buf)?;
    if buf.len() as u64 > MAX_METADATA_FILE_BYTES {
        return Err(invalid("metadata file grew past safety limit during read"));
    }
    Ok(buf)
}
