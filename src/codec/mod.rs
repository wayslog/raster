//! Single-source-of-truth binary codecs for RasterKV's self-describing
//! little-endian CRC32C-verified `RASTER*` v2 checkpoint metadata artifacts.

pub(crate) mod cold_token;
pub(crate) mod f2_catalog;
pub(crate) mod store_meta;
pub(crate) mod wire;

pub(crate) use cold_token::{
    COLD_TOKEN_MAGIC, decode_cold_index_token, read_cold_index_token, write_cold_index_token,
};
#[cfg(test)]
pub(crate) use f2_catalog::F2_CATALOG_FORMAT;
pub(crate) use f2_catalog::{F2_CATALOG_MAGIC, F2Catalog, F2Component, F2Generation};
pub(crate) use store_meta::{INDEX_MAGIC, LOG_MAGIC, SESSION_MAGIC};
pub use store_meta::{IndexMetadata, LogMetadata, SessionRecord};
#[cfg(test)]
pub(crate) use wire::{Encoder, write_durable};
pub(crate) use wire::{invalid, peek_magic, read_bounded_metadata};
