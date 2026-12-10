//! Offline verifier for C++ FASTER-compatible headerless `ht.dat` and single
//! sparse `ofb.dat` checkpoint files, shared by `inspect_path` and fuzz targets.

use super::{
    FIXED_PAGE_ADDRESS_MASK, IndexBucketFormat, validate_cold8_entry, validate_loaded_entry,
};
use crate::codec::invalid;
use crate::device::segment_cache::read_exact_at;
use crate::index::bucket::ENTRIES;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::Path;

pub(crate) struct VerifiedHashTable {
    pub(crate) format: &'static str,
    pub(crate) buckets: u64,
    /// Active overflow bucket high-water count including null slot 0 (`>= 1`).
    pub(crate) ofb_used_slots: u64,
    /// Number of overflow buckets actually reachable from `ht.dat`.
    pub(crate) ofb_reachable: u64,
}

fn validate_ht_len(actual_len: u64) -> io::Result<u64> {
    if actual_len == 0 || !actual_len.is_multiple_of(64) {
        return Err(invalid(
            "ht.dat file length is empty or not 64-byte aligned",
        ));
    }
    let buckets = actual_len / 64;
    if !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
        return Err(invalid(
            "ht.dat bucket count must be a non-zero power of two <= i32::MAX",
        ));
    }
    Ok(buckets)
}

pub(crate) fn verify_ht_file(
    ht_path: &Path,
    verify_ofb_dir: Option<&Path>,
    bucket_format: IndexBucketFormat,
) -> io::Result<VerifiedHashTable> {
    let ht = fs::File::open(ht_path)?;
    let actual_len = ht.metadata()?.len();
    let buckets = validate_ht_len(actual_len)?;
    let mut ht_reader = io::BufReader::with_capacity(1 << 20, ht);

    let ofb_file: Option<(File, u64)> = if let Some(dir) = verify_ofb_dir {
        let ofb_path = dir.join("ofb.dat");
        let file = fs::File::open(&ofb_path)?;
        let len = file.metadata()?.len();
        if len < 64 || !len.is_multiple_of(64) {
            return Err(invalid(
                "overflow bucket file length is < 64 or not 64-byte aligned",
            ));
        }
        // Slot 0 is the reserved null pointer in `MallocFixedPageSize`.
        let mut slot0 = [0u8; 64];
        read_exact_at(&file, &mut slot0, 0)?;
        if slot0.iter().any(|&b| b != 0) {
            return Err(invalid("ofb.dat null slot 0 must be all zeroes"));
        }
        Some((file, len / 64))
    } else {
        None
    };

    let word = |bytes: &[u8], i: usize| {
        u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
    };

    let mut bucket_buf = [0u8; 64];
    let mut ofb_buf = [0u8; 64];

    match bucket_format {
        IndexBucketFormat::Cold8NoOverflow => {
            for _ in 0..buckets {
                ht_reader.read_exact(&mut bucket_buf)?;
                for i in 0..8 {
                    let _ = validate_cold8_entry(word(&bucket_buf, i), None)?;
                }
            }
            Ok(VerifiedHashTable {
                format: "cpp-cold-ht",
                buckets,
                ofb_used_slots: 1,
                ofb_reachable: 0,
            })
        }
        IndexBucketFormat::Hot7PlusOverflow => {
            let mut visited = HashSet::new();
            let mut max_slot = 0u64;
            for _ in 0..buckets {
                ht_reader.read_exact(&mut bucket_buf)?;
                for i in 0..ENTRIES {
                    let _ = validate_loaded_entry(word(&bucket_buf, i), None)?;
                }
                let mut next_addr = word(&bucket_buf, ENTRIES) & FIXED_PAGE_ADDRESS_MASK;
                if let Some((ref file, total_slots)) = ofb_file {
                    while next_addr != 0 {
                        if next_addr >= total_slots {
                            return Err(invalid(
                                "overflow FixedPageAddress exceeds ofb.dat file bounds",
                            ));
                        }
                        if !visited.insert(next_addr) {
                            return Err(invalid(
                                "cycle or shared link in overflow bucket FixedPageAddress chain",
                            ));
                        }
                        max_slot = max_slot.max(next_addr);
                        read_exact_at(file, &mut ofb_buf, next_addr * 64)?;
                        for i in 0..ENTRIES {
                            let _ = validate_loaded_entry(word(&ofb_buf, i), None)?;
                        }
                        next_addr = word(&ofb_buf, ENTRIES) & FIXED_PAGE_ADDRESS_MASK;
                    }
                }
            }
            Ok(VerifiedHashTable {
                format: "cpp-ht",
                buckets,
                ofb_used_slots: max_slot + 1,
                ofb_reachable: visited.len() as u64,
            })
        }
    }
}

pub(crate) fn verify_ht_in_memory(ht_bytes: &[u8], ofb_bytes: Option<&[u8]>) -> io::Result<()> {
    let buckets = validate_ht_len(ht_bytes.len() as u64)?;
    if let Some(ofb) = ofb_bytes {
        if ofb.len() < 64 || !ofb.len().is_multiple_of(64) {
            return Err(invalid(
                "overflow bucket buffer length is < 64 or not 64-byte aligned",
            ));
        }
        if ofb[..64].iter().any(|&b| b != 0) {
            return Err(invalid("ofb.dat null slot 0 must be all zeroes"));
        }
    }
    let word = |bytes: &[u8], i: usize| {
        u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
    };
    let mut visited = HashSet::new();
    for b in 0..buckets as usize {
        let bucket_buf = &ht_bytes[b * 64..(b + 1) * 64];
        for i in 0..ENTRIES {
            let _ = validate_loaded_entry(word(bucket_buf, i), None)?;
        }
        let mut next_addr = word(bucket_buf, ENTRIES) & FIXED_PAGE_ADDRESS_MASK;
        if let Some(ofb) = ofb_bytes {
            let total_slots = (ofb.len() / 64) as u64;
            while next_addr != 0 {
                if next_addr >= total_slots {
                    return Err(invalid(
                        "overflow FixedPageAddress exceeds ofb buffer bounds",
                    ));
                }
                if !visited.insert(next_addr) {
                    return Err(invalid(
                        "cycle or shared link in overflow FixedPageAddress chain",
                    ));
                }
                let start = (next_addr as usize) * 64;
                let ofb_buf = &ofb[start..start + 64];
                for i in 0..ENTRIES {
                    let _ = validate_loaded_entry(word(ofb_buf, i), None)?;
                }
                next_addr = word(ofb_buf, ENTRIES) & FIXED_PAGE_ADDRESS_MASK;
            }
        }
    }
    Ok(())
}
