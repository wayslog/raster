//! Streaming `RASTERHT`/`RASTERH2` and `ofb.<p>.dat` verifier shared by
//! offline checkpoint inspection (`inspect_path`) and fuzz targets.

use super::{HtHeader, part_bucket_range};
use crate::codec::invalid;
use crate::common::checksum::Crc32c;
use std::fs;
use std::io::{self, Read};
use std::path::Path;

pub(crate) struct VerifiedHashTable {
    pub(crate) format: &'static str,
    pub(crate) buckets: u64,
    pub(crate) parts: usize,
    pub(crate) ht_crc: u32,
    pub(crate) ofb_count: u64,
    pub(crate) ofb_crc: u32,
}

pub(crate) fn verify_ht_file(
    ht_path: &Path,
    verify_ofb_dir: Option<&Path>,
) -> io::Result<VerifiedHashTable> {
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

pub(crate) fn verify_ht_stream<'a, R, F>(
    mut ht: R,
    actual_len: u64,
    verify_ofb: bool,
    mut open_ofb: F,
) -> io::Result<VerifiedHashTable>
where
    R: Read,
    F: FnMut(usize) -> io::Result<Option<Box<dyn Read + 'a>>>,
{
    let hdr = HtHeader::decode(&mut ht, actual_len)?;
    let word = |bytes: &[u8], i: usize| {
        u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
    };

    let mut bucket_buf = [0u8; 64];
    let mut ofb_buf = [0u8; 64];
    let mut ht_combined_crc = Crc32c::new();
    let mut ofb_combined_crc = Crc32c::new();
    let mut ofb_total = 0u64;

    for part in 0..hdr.parts {
        let mut ofb_reader = if verify_ofb { open_ofb(part)? } else { None };
        let mut part_ht_crc = Crc32c::new();
        let mut part_ofb_crc = Crc32c::new();
        let range = part_bucket_range(hdr.buckets, part, hdr.parts);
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
        format: hdr.format,
        buckets: hdr.buckets,
        parts: hdr.parts,
        ht_crc: ht_combined_crc.finalize(),
        ofb_count: ofb_total,
        ofb_crc: if verify_ofb {
            ofb_combined_crc.finalize()
        } else {
            0
        },
    })
}
