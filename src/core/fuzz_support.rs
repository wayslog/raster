//! Hidden pure-in-memory fuzzing entry points used by `fuzz/` targets and
//! deterministic corruption smoke tests.

use super::address::Address;
use super::bytes::{AtomicSpanByte, SpanByte, SpanByteKey};
use super::checkpoint::{
    decode_f2_catalog_bytes, inspect_cold_token_bytes, inspect_index_metadata_bytes,
    inspect_log_metadata_bytes, inspect_session_record_bytes, verify_ht_in_memory,
};
use super::checksum::{checksum_word, crc32c};
use super::f2::F2Config;
use super::recovery::validate_page_bytes_raw;
use super::scan::fuzz_decode_page_bytes_with;
use super::store::StoreConfig;

const METADATA_MAGICS: [u64; 5] = [
    0x5241_5354_4552_4932, // RASTERI2
    0x5241_5354_4552_4C32, // RASTERL2
    0x5241_5354_4552_5332, // RASTERS2
    0x5241_5354_4552_4332, // RASTERC2
    0x5241_5354_4552_4632, // RASTERF2
];

fn run_all_metadata_decoders(bytes: &[u8]) {
    let _ = inspect_index_metadata_bytes(bytes);
    let _ = inspect_log_metadata_bytes(bytes);
    let _ = inspect_session_record_bytes(bytes);
    let _ = inspect_cold_token_bytes(bytes);
    let _ = decode_f2_catalog_bytes(bytes);
}

fn wrap_with_crc(magic: Option<u64>, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(payload.len() + 16);
    if let Some(m) = magic {
        buf.extend_from_slice(&m.to_le_bytes());
    }
    buf.extend_from_slice(payload);
    let trailer = checksum_word(crc32c(&buf));
    buf.extend_from_slice(&trailer.to_le_bytes());
    buf
}

/// Fuzzes all `RASTER*` v2 metadata/catalog decoders both on raw `bytes` and on
/// CRC32C-wrapped payloads with each known magic header so fuzzers exercise
/// field bounds and overflow checks past the checksum gate.
pub fn fuzz_checkpoint_metadata(bytes: &[u8]) {
    run_all_metadata_decoders(bytes);
    if bytes.len() <= 64 * 1024 {
        let checked = wrap_with_crc(None, bytes);
        run_all_metadata_decoders(&checked);
        for magic in METADATA_MAGICS {
            let framed = wrap_with_crc(Some(magic), bytes);
            run_all_metadata_decoders(&framed);
        }
    }
}

/// Fuzzes streaming `ht.dat` (`RASTERHT` / `RASTERH2`) and `ofb.0.dat`
/// verification purely in memory with O(1) stack CRC accumulators.
pub fn fuzz_index_ht(ht_bytes: &[u8], ofb_bytes: &[u8]) {
    let _ = verify_ht_in_memory(ht_bytes, None);
    let _ = verify_ht_in_memory(ht_bytes, Some(ofb_bytes));
}

/// Fuzzes variable-length (`SpanByteKey`/`SpanByte`) and fixed-size (`u64`/`u64`)
/// log page scanning and recovery page validation over arbitrary byte images.
pub fn fuzz_record_page(page_bytes: &[u8]) {
    let _ = fuzz_decode_page_bytes_with::<SpanByteKey, SpanByte>(page_bytes, |rec| {
        let _ = rec.key_bytes().len();
        let _ = rec.value_bytes().map(<[u8]>::len);
    });
    let _ = fuzz_decode_page_bytes_with::<SpanByteKey, AtomicSpanByte>(page_bytes, |rec| {
        let _ = rec.key_bytes().len();
        let _ = rec.value_snapshot().map(|v| v.len());
    });
    let _ = fuzz_decode_page_bytes_with::<u64, u64>(page_bytes, |rec| {
        let _ = rec.size();
    });
    let len = page_bytes.len().min(64 * 1024);
    if len > 0 {
        let mut owned = page_bytes[..len].to_vec();
        let _ = validate_page_bytes_raw::<SpanByteKey, SpanByte>(1, 0, &mut owned, |prev, addr| {
            prev == Address::INVALID || prev < addr
        });
        let _ = validate_page_bytes_raw::<SpanByteKey, AtomicSpanByte>(
            1,
            0,
            &mut owned,
            |prev, addr| prev == Address::INVALID || prev < addr,
        );
        let _ = validate_page_bytes_raw::<u64, u64>(1, 0, &mut owned, |prev, addr| {
            prev == Address::INVALID || prev < addr
        });
    }
}

/// Fuzzes `StoreConfig::from_toml_str` and `F2Config::from_toml_str`.
pub fn fuzz_toml_config(text: &str) {
    let _ = StoreConfig::from_toml_str(text);
    let _ = F2Config::from_toml_str(text);
}
