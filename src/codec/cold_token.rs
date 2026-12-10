//! Single-source-of-truth codec for `RASTERC2` (`cold-index-token` pairing files).

use super::wire::{Decoder, Encoder, read_bounded_metadata, write_durable};
use crate::types::guid::Guid;
use std::io;
use std::path::Path;

pub(crate) const COLD_TOKEN_MAGIC: u64 = 0x5241_5354_4552_4332; // "RASTERC2"

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn encode_cold_index_token(token: Guid) -> Vec<u8> {
    Encoder::new(COLD_TOKEN_MAGIC)
        .u128(token.0)
        .into_checked_bytes()
}

pub(crate) fn decode_cold_index_token(bytes: &[u8]) -> io::Result<Guid> {
    let mut d = Decoder::new_checked(bytes)?;
    d.magic(COLD_TOKEN_MAGIC)?;
    let token = Guid(d.u128()?);
    d.finish()?;
    Ok(token)
}

/// Writes a checksummed `cold-index-token` pairing file atomically and durably.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn write_cold_index_token(path: &Path, token: Guid) -> io::Result<()> {
    write_durable(path, &encode_cold_index_token(token))
}

/// Reads and verifies a checksummed `cold-index-token` pairing file.
pub(crate) fn read_cold_index_token(path: &Path) -> io::Result<Guid> {
    let bytes = read_bounded_metadata(path)?;
    decode_cold_index_token(&bytes)
}
