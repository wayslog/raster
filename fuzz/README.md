# RasterKV Fuzz Targets

This standalone crate provides `cargo-fuzz` (`libFuzzer`) targets for RasterKV's
untrusted on-disk and configuration decoding boundaries:

- `checkpoint-decode`: Fuzzes `RASTERI2`, `RASTERL2`, `RASTERS2`, `RASTERC2`,
  and `RASTERF2` metadata/catalog decoders (both raw bytes and CRC32C-wrapped
  payloads).
- `index-ht-decode`: Fuzzes `ht.dat` (`RASTERHT` / `RASTERH2`) and `ofb.0.dat`
  streaming verification without unbounded allocations.
- `record-scan`: Fuzzes variable-length `SpanByteKey` / `SpanByte` page
  validation and log-record scanning over arbitrary page images.
- `toml-config`: Fuzzes `StoreConfig::from_toml_str` and
  `F2Config::from_toml_str`.

## Running

```bash
cargo install cargo-fuzz
RUSTUP_TOOLCHAIN=nightly cargo fuzz run checkpoint-decode
RUSTUP_TOOLCHAIN=nightly cargo fuzz run index-ht-decode
RUSTUP_TOOLCHAIN=nightly cargo fuzz run record-scan
RUSTUP_TOOLCHAIN=nightly cargo fuzz run toml-config
```
