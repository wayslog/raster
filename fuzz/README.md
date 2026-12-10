# RasterKV Fuzz Targets

This standalone crate provides `cargo-fuzz` (`libFuzzer`) targets for RasterKV's
untrusted on-disk and configuration decoding boundaries:

- `checkpoint-decode`: Fuzzes C++ FASTER-compatible `IndexMetadata`,
  `LogMetadata`, and `SessionRecord` decoders alongside `RASTERC2` and
  `RASTERF2` catalog decoders.
- `index-ht-decode`: Fuzzes C++ FASTER-compatible headerless `ht.dat` and
  `ofb.dat` streaming verification without unbounded allocations.
- `record-scan`: Fuzzes variable-length `SpanByteKey` / `SpanByte` / `AtomicSpanByte`
  page validation and log-record scanning over arbitrary page images.
- `toml-config`: Fuzzes `StoreConfig::from_toml_str` and
  `F2Config::from_toml_str`.
- `stateful-faster-kv`: Stateful differential fuzzer for `FasterKv` across
  `SpanByte`, `AtomicSpanByte`, and hash-colliding keys against a `BTreeMap`
  oracle (upsert, read, RMW, delete, read cache, compaction, index growth,
  pause/resume, scan, checkpoint/recover).
- `stateful-f2-kv`: Stateful differential fuzzer for two-tier `F2Kv` across
  hot/cold logs, `ColdIndex`, hot `ReadCache`, `compact_hot`, `compact_cold`,
  quiescent and concurrent checkpoints, and recovery against a `BTreeMap` oracle.
- `stateful-fault-injection`: Stateful fault-injection fuzzer exercising
  injected read/write/sync errors, short reads, and bit-flipped/zeroed disk
  reads to verify panic-free, deadlock-free error handling.

## Running

```bash
cargo install cargo-fuzz
RUSTUP_TOOLCHAIN=nightly cargo fuzz run checkpoint-decode
RUSTUP_TOOLCHAIN=nightly cargo fuzz run index-ht-decode
RUSTUP_TOOLCHAIN=nightly cargo fuzz run record-scan
RUSTUP_TOOLCHAIN=nightly cargo fuzz run toml-config
RUSTUP_TOOLCHAIN=nightly cargo fuzz run stateful-faster-kv
RUSTUP_TOOLCHAIN=nightly cargo fuzz run stateful-f2-kv
RUSTUP_TOOLCHAIN=nightly cargo fuzz run stateful-fault-injection
```
