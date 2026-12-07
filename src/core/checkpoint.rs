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
use super::checksum::Crc32c;
use super::guid::Guid;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const INDEX_MAGIC: u64 = 0x5241_5354_4552_4932; // "RASTERI2"
const LOG_MAGIC: u64 = 0x5241_5354_4552_4C32; // "RASTERL2"
const SESSION_MAGIC: u64 = 0x5241_5354_4552_5332; // "RASTERS2"
const COLD_TOKEN_MAGIC: u64 = 0x5241_5354_4552_4332; // "RASTERC2"
const F2_CATALOG_MAGIC: u64 = 0x5241_5354_4552_4632; // "RASTERF2"
const F2_CATALOG_FORMAT: u64 = 2;
const HT_MAGIC_V1: u64 = 0x5241_5354_4552_4854; // "RASTERHT"
const HT_MAGIC_V2: u64 = 0x5241_5354_4552_4832; // "RASTERH2"
const HT_HEADER_SIZE_V2: usize = 4096;
/// Upper bound on in-memory reads of metadata/catalog files during offline
/// inspection so malformed or sparse files cannot trigger OOM allocations.
const MAX_METADATA_FILE_BYTES: u64 = 16 * 1024 * 1024;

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
    let bytes = read_bounded_metadata(path)?;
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
        let bytes = read_bounded_metadata(&dir.join("info.dat"))?;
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
        let bytes = read_bounded_metadata(&dir.join("info.dat"))?;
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
        let bytes = read_bounded_metadata(&Self::path(dir, guid))?;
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

#[derive(Clone, Copy, Debug)]
struct InspectedF2Component {
    token: Guid,
    version: u64,
    page_bits: u64,
    begin: Address,
    end: Address,
}

#[derive(Clone, Debug)]
struct InspectedF2Generation {
    token: Guid,
    hot: InspectedF2Component,
    cold: InspectedF2Component,
    index: InspectedF2Component,
    sessions: BTreeMap<Guid, u64>,
}

pub(crate) struct InspectedF2Catalog {
    current: InspectedF2Generation,
    previous: Option<InspectedF2Generation>,
}

fn decode_f2_component(input: &mut Decoder<'_>) -> io::Result<InspectedF2Component> {
    let token = Guid(input.u128()?);
    let version = input.u64()?;
    let page_bits = input.u64()?;
    let begin = input.u64()?;
    let end = input.u64()?;
    if begin > end || end > Address::MAX.control() || page_bits > 48 {
        return Err(invalid("invalid F2 component address range or page_bits"));
    }
    Ok(InspectedF2Component {
        token,
        version,
        page_bits,
        begin: Address::from_control(begin),
        end: Address::from_control(end),
    })
}

fn decode_f2_generation(input: &mut Decoder<'_>) -> io::Result<InspectedF2Generation> {
    let token = Guid(input.u128()?);
    let hot = decode_f2_component(input)?;
    let cold = decode_f2_component(input)?;
    let index = decode_f2_component(input)?;
    let count = input.u64()?;
    if count > (input.remaining() / 24) as u64 {
        return Err(invalid("F2 generation session count exceeds file length"));
    }
    let mut sessions = BTreeMap::new();
    for _ in 0..count {
        if sessions.insert(Guid(input.u128()?), input.u64()?).is_some() {
            return Err(invalid("duplicate session GUID in F2 generation"));
        }
    }
    Ok(InspectedF2Generation {
        token,
        hot,
        cold,
        index,
        sessions,
    })
}

pub(crate) fn decode_f2_catalog_bytes(bytes: &[u8]) -> io::Result<InspectedF2Catalog> {
    let mut input = Decoder::new_checked(bytes)?;
    input.magic(F2_CATALOG_MAGIC)?;
    if input.u64()? != F2_CATALOG_FORMAT {
        return Err(invalid("unsupported F2 catalog format"));
    }
    let count = input.u64()?;
    if !(1..=2).contains(&count) {
        return Err(invalid("invalid F2 catalog generation count"));
    }
    let current = decode_f2_generation(&mut input)?;
    let previous = if count == 2 {
        Some(decode_f2_generation(&mut input)?)
    } else {
        None
    };
    input.finish()?;
    Ok(InspectedF2Catalog { current, previous })
}

fn part_bucket_range(buckets: u64, part: usize, parts: usize) -> std::ops::Range<u64> {
    let len = buckets as u128;
    let parts = parts as u128;
    let start = (len * part as u128 / parts) as u64;
    let end = (len * (part as u128 + 1) / parts) as u64;
    start..end
}

struct VerifiedHashTable {
    format: &'static str,
    buckets: u64,
    parts: usize,
    ht_crc: u32,
    ofb_count: u64,
    ofb_crc: u32,
}

fn verify_ht_file(ht_path: &Path, verify_ofb_dir: Option<&Path>) -> io::Result<VerifiedHashTable> {
    let ht = fs::File::open(ht_path)?;
    let actual_len = ht.metadata()?.len();
    let ht_reader = io::BufReader::with_capacity(1 << 20, ht);
    verify_ht_stream(ht_reader, actual_len, verify_ofb_dir.is_some(), |part| {
        let Some(dir) = verify_ofb_dir else {
            return Ok(None);
        };
        let ofb_path = dir.join(format!("ofb.{part}.dat"));
        let file = fs::File::open(&ofb_path)?;
        let len = file.metadata()?.len();
        if !len.is_multiple_of(64) {
            return Err(invalid(
                "overflow bucket file length is not 64-byte aligned",
            ));
        }
        if len == 0 {
            Ok(None)
        } else {
            Ok(Some(
                Box::new(io::BufReader::with_capacity(1 << 20, file)) as Box<dyn Read>
            ))
        }
    })
}

pub(crate) fn verify_ht_in_memory(ht_bytes: &[u8], ofb_bytes: Option<&[u8]>) -> io::Result<()> {
    verify_ht_stream(
        io::Cursor::new(ht_bytes),
        ht_bytes.len() as u64,
        ofb_bytes.is_some(),
        |part| {
            let Some(ofb) = ofb_bytes else {
                return Ok(None);
            };
            if part > 0 {
                return Err(invalid("multi-part overflow fuzz input not provided"));
            }
            if !ofb.len().is_multiple_of(64) {
                return Err(invalid(
                    "overflow bucket file length is not 64-byte aligned",
                ));
            }
            if ofb.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Box::new(io::Cursor::new(ofb)) as Box<dyn Read + '_>))
            }
        },
    )
    .map(|_| ())
}

fn verify_ht_stream<'a, R, F>(
    mut ht: R,
    actual_len: u64,
    verify_ofb: bool,
    mut open_ofb: F,
) -> io::Result<VerifiedHashTable>
where
    R: Read,
    F: FnMut(usize) -> io::Result<Option<Box<dyn Read + 'a>>>,
{
    let mut header = [0u8; 24];
    ht.read_exact(&mut header)?;
    let word = |bytes: &[u8], i: usize| {
        u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
    };
    let magic = word(&header, 0);
    let (format, header_size) = if magic == HT_MAGIC_V2 {
        let mut pad = [0u8; HT_HEADER_SIZE_V2 - 24];
        ht.read_exact(&mut pad)?;
        if pad.iter().any(|&b| b != 0) {
            return Err(invalid("non-zero v2 index checkpoint header padding"));
        }
        ("v2 (RASTERH2)", HT_HEADER_SIZE_V2 as u64)
    } else if magic == HT_MAGIC_V1 {
        ("v1 (RASTERHT)", 24u64)
    } else {
        return Err(invalid("not an index hash table checkpoint"));
    };
    let buckets = word(&header, 1);
    if buckets == 0 || !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
        return Err(invalid("invalid index checkpoint bucket count"));
    }
    let parts = usize::try_from(word(&header, 2))
        .map_err(|_| invalid("invalid index checkpoint part count"))?;
    if parts == 0 || (parts as u64) > buckets {
        return Err(invalid("invalid index checkpoint part count"));
    }
    let expected_len = buckets
        .checked_mul(64)
        .and_then(|n| n.checked_add(header_size))
        .ok_or_else(|| invalid("index checkpoint size overflow"))?;
    if actual_len < expected_len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated index checkpoint",
        ));
    }
    if actual_len > expected_len {
        return Err(invalid("index checkpoint has trailing bytes"));
    }

    let mut bucket_buf = [0u8; 64];
    let mut ofb_buf = [0u8; 64];
    let mut ht_combined_crc = Crc32c::new();
    let mut ofb_combined_crc = Crc32c::new();
    let mut ofb_total = 0u64;

    for part in 0..parts {
        let mut ofb_reader = if verify_ofb { open_ofb(part)? } else { None };
        let mut part_ht_crc = Crc32c::new();
        let mut part_ofb_crc = Crc32c::new();
        let range = part_bucket_range(buckets, part, parts);
        for _ in range {
            ht.read_exact(&mut bucket_buf)?;
            part_ht_crc.update(&bucket_buf);
            if verify_ofb {
                let mut has_next = word(&bucket_buf, 7) != 0;
                while has_next {
                    let Some(reader) = ofb_reader.as_mut() else {
                        return Err(invalid("missing overflow bucket"));
                    };
                    reader
                        .read_exact(&mut ofb_buf)
                        .map_err(|_| invalid("missing overflow bucket"))?;
                    part_ofb_crc.update(&ofb_buf);
                    ofb_total += 1;
                    has_next = word(&ofb_buf, 7) != 0;
                }
            }
        }
        if let Some(reader) = ofb_reader.as_mut() {
            let mut extra = [0u8; 1];
            if reader.read(&mut extra)? != 0 {
                return Err(invalid("trailing bytes in overflow bucket file"));
            }
        }
        ht_combined_crc.update(&part_ht_crc.finalize().to_le_bytes());
        if verify_ofb {
            ofb_combined_crc.update(&part_ofb_crc.finalize().to_le_bytes());
        }
    }

    Ok(VerifiedHashTable {
        format,
        buckets,
        parts,
        ht_crc: ht_combined_crc.finalize(),
        ofb_count: ofb_total,
        ofb_crc: if verify_ofb {
            ofb_combined_crc.finalize()
        } else {
            0
        },
    })
}

fn peek_magic(path: &Path) -> io::Result<u64> {
    let mut file = fs::File::open(path)?;
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic)?;
    Ok(u64::from_le_bytes(magic))
}

pub(crate) fn read_bounded_metadata(path: &Path) -> io::Result<Vec<u8>> {
    let file = fs::File::open(path)?;
    let len = file.metadata()?.len();
    if len > MAX_METADATA_FILE_BYTES {
        return Err(invalid(
            "checkpoint metadata file exceeds maximum allowed size",
        ));
    }
    let mut buf = Vec::with_capacity(len.min(MAX_METADATA_FILE_BYTES) as usize);
    file.take(MAX_METADATA_FILE_BYTES + 1)
        .read_to_end(&mut buf)?;
    if buf.len() as u64 > MAX_METADATA_FILE_BYTES {
        return Err(invalid(
            "checkpoint metadata file exceeds maximum allowed size",
        ));
    }
    Ok(buf)
}

fn format_f2_catalog_report(
    path: &Path,
    result: io::Result<InspectedF2Catalog>,
) -> (ArtifactReport, Option<InspectedF2Catalog>) {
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
        INDEX_MAGIC => match inspect_index_metadata_bytes(&bytes) {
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
        LOG_MAGIC => match inspect_log_metadata_bytes(&bytes) {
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
        SESSION_MAGIC => match inspect_session_record_bytes(&bytes) {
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
        COLD_TOKEN_MAGIC => match inspect_cold_token_bytes(&bytes) {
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
        F2_CATALOG_MAGIC => format_f2_catalog_report(path, decode_f2_catalog_bytes(&bytes)).0,
        _ => unreachable!(),
    }
}

pub(crate) fn inspect_cold_token_bytes(bytes: &[u8]) -> io::Result<Guid> {
    let mut d = Decoder::new_checked(bytes)?;
    d.magic(COLD_TOKEN_MAGIC)?;
    let token = Guid(d.u128()?);
    d.finish()?;
    Ok(token)
}

pub(crate) fn inspect_index_metadata_bytes(bytes: &[u8]) -> io::Result<IndexMetadata> {
    let mut d = Decoder::new_checked(bytes)?;
    d.magic(INDEX_MAGIC)?;
    let decode_addr = |d: &mut Decoder<'_>| -> io::Result<Address> {
        let raw = d.u64()?;
        if raw > Address::MAX.control() {
            return Err(invalid("address exceeds 48-bit range"));
        }
        Ok(Address::from_control(raw))
    };
    let meta = IndexMetadata {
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

pub(crate) fn inspect_log_metadata_bytes(bytes: &[u8]) -> io::Result<LogMetadata> {
    let mut d = Decoder::new_checked(bytes)?;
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
    Ok(LogMetadata {
        use_snapshot_file,
        version,
        flushed_address,
        final_address,
        sessions,
    })
}

pub(crate) fn inspect_session_record_bytes(bytes: &[u8]) -> io::Result<SessionRecord> {
    let mut d = Decoder::new_checked(bytes)?;
    d.magic(SESSION_MAGIC)?;
    let rec = SessionRecord {
        guid: Guid(d.u128()?),
        serial: d.u64()?,
        version: d.u32_from_u64()?,
    };
    d.finish()?;
    Ok(rec)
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

fn verify_f2_component_dirs(
    label: &str,
    dirs: &CheckpointDirs,
    comp: InspectedF2Component,
    expected_paired_index: Option<Guid>,
    artifacts: &mut Vec<ArtifactReport>,
) {
    let idx_dir = dirs.index(comp.token);
    let mut idx_report = inspect_index_checkpoint_dir(&idx_dir);
    let cpr_dir = dirs.log(comp.token);
    let mut cpr_report = inspect_cpr_checkpoint_dir(&cpr_dir);

    let append_error = |report: &mut ArtifactReport, msg: String| {
        report.valid = false;
        match report.error.as_mut() {
            Some(existing) => {
                existing.push_str("; ");
                existing.push_str(&msg);
            }
            None => report.error = Some(msg),
        }
    };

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
        Ok(bytes) => format_f2_catalog_report(&catalog_path, decode_f2_catalog_bytes(&bytes)),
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
    let generations: Vec<(&str, &InspectedF2Generation)> =
        std::iter::once(("current", &catalog.current))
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
