//! Single-source-of-truth binary codecs for C++ FASTER-compatible checkpoint
//! metadata artifacts (`IndexMetadata`, `LogMetadata`, `SessionRecord`) and
//! optional F2 two-generation catalog helpers.

pub(crate) mod cold_chunk;
pub(crate) mod cold_token;
pub(crate) mod f2_catalog;
pub(crate) mod store_meta;
pub(crate) mod wire;

#[allow(unused_imports)]
pub(crate) use cold_token::{
    COLD_TOKEN_MAGIC, decode_cold_index_token, read_cold_index_token, write_cold_index_token,
};
#[cfg(test)]
pub(crate) use f2_catalog::F2_CATALOG_FORMAT;
pub(crate) use f2_catalog::{F2_CATALOG_MAGIC, F2Catalog, F2Component, F2Generation};
pub use store_meta::{
    CPP_INDEX_METADATA_FILE_BYTES, CPP_INDEX_METADATA_STRUCT_BYTES, CPP_LOG_METADATA_FILE_BYTES,
    CPP_SESSION_RECORD_FILE_BYTES, IndexMetadata, LogMetadata, SessionRecord,
};
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use wire::{Encoder, write_durable};
pub(crate) use wire::{invalid, peek_magic, read_bounded_metadata};
