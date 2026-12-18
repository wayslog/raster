//! Multi-threaded sessions, structural & epoch diagnostics, and opt-in runtime
//! telemetry (`--features stats`):
//! - Always-on diagnostics: `cargo run --example observability`
//! - Full latency/I/O stats: `cargo run --features stats --example observability`
//!
//! Demonstrates:
//! - Installing a store-wide `set_refresh_callback` heartbeat monitor.
//! - Multi-threaded mixed read/upsert/RMW/delete workload across `AtomicSpanByte`.
//! - Inspecting hybrid-log address boundaries, `index_stats()`, `index_distribution()`,
//!   and `epoch_diagnostics(min_lag)`.
//! - Snapshot, `serde::Serialize` (TOML), and percentile reporting of `StoreStats`,
//!   `LatencyHistogram`, `ReadCacheStats`, `HashIndexOpStats`, and `IoStats` when
//!   `--features stats` is enabled.

mod example_support;

use example_support::TempDir;
use rasterkv::{ReadCacheConfig, prelude::*};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-observability");

    let store = FasterKv::<SpanByteKey, AtomicSpanByte>::open(StoreConfig {
        index_buckets: 128,
        filepath: Some(dir.path().join("hlog")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        read_cache: Some(ReadCacheConfig {
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.75,
            },
            pre_allocate: true,
        }),
        ..StoreConfig::default()
    })
    .expect("open FasterKv");

    #[cfg(feature = "stats")]
    store.enable_stats_collection();

    // Track session epoch refreshes across all worker threads.
    let refresh_events = Arc::new(AtomicU64::new(0));
    let refresh_counter = Arc::clone(&refresh_events);
    store.set_refresh_callback(Some(Arc::new(move || {
        refresh_counter.fetch_add(1, Ordering::Relaxed);
    })));

    // Pre-populate 200 keys so early pages spill to disk and exercise ReadCache + device I/O.
    {
        let mut loader = store.start_session();
        for id in 0..200u64 {
            let key = format!("user:{id:04}");
            let val = format!("hits=0;pad={}", "x".repeat(48));
            let mut put = BytesUpsert::<AtomicSpanByte>::new(key.into_bytes(), val.into_bytes())
                .with_min_capacity(80);
            assert_eq!(loader.upsert(&mut put, id + 1), Status::Ok);
            if id % 16 == 15 {
                loader.refresh();
            }
        }
        loader.complete_pending(true);
    }
    store.wait_for_flushes().expect("flushes complete");

    // Run a 4-thread mixed workload (reads, in-place RMWs, upserts, and deletes).
    std::thread::scope(|scope| {
        for tid in 0..4u64 {
            let store = &store;
            scope.spawn(move || {
                let mut session = store.start_session();
                for step in 0..120u64 {
                    let key_id = (tid * 53 + step * 7) % 200;
                    let key = format!("user:{key_id:04}").into_bytes();
                    let serial = step + 1;
                    match step % 8 {
                        0..=3 => {
                            let mut read = BytesRead::<AtomicSpanByte>::new(key);
                            let st = session.read(&mut read, serial);
                            assert!(matches!(
                                st,
                                Status::Ok | Status::NotFound | Status::Pending
                            ));
                        }
                        4 => {
                            let val = format!("hits={step};pad={}", "u".repeat(48)).into_bytes();
                            let mut put =
                                BytesUpsert::<AtomicSpanByte>::new(key, val).with_min_capacity(80);
                            let st = session.upsert(&mut put, serial);
                            assert!(matches!(st, Status::Ok | Status::Pending));
                        }
                        5 | 6 => {
                            let mut rmw = BytesRmw::<AtomicSpanByte>::new(key, b"hits=1", |old| {
                                let mut next = old.to_vec();
                                if next.len() < 76 {
                                    next.push(b'+');
                                }
                                next
                            })
                            .with_min_capacity(80);
                            let st = session.rmw(&mut rmw, serial);
                            assert!(matches!(st, Status::Ok | Status::Pending));
                        }
                        _ => {
                            let del = BytesDelete::new(key);
                            let st = session.delete(&del, serial);
                            assert!(matches!(
                                st,
                                Status::Ok | Status::NotFound | Status::Pending
                            ));
                        }
                    }
                    if step % 16 == 15 {
                        session.complete_pending(false);
                    }
                }
                session.complete_pending(true);
            });
        }
    });

    // 1. Always-available hybrid-log, hash-index, and light-epoch diagnostics.
    let idx_stats = store.index_stats().expect("index stats");
    let distribution = store.index_distribution().expect("bucket distribution");
    let epoch_diag = store.epoch_diagnostics(0);

    println!("=== Structural & Epoch Diagnostics ===");
    println!(
        "hlog boundaries: begin={:?} head={:?} safe_ro={:?} flushed={:?} tail={:?} ({} B)",
        store.begin_address(),
        store.head_address(),
        store.safe_read_only_address(),
        store.flushed_until_address(),
        store.tail_address(),
        store.log_size()
    );
    println!(
        "index: primary_buckets={} overflow_buckets={} reclaimed_overflow={} occupancy_histogram={distribution:?}",
        idx_stats.primary_buckets, idx_stats.overflow_buckets, idx_stats.reclaimed_overflow_buckets
    );
    println!(
        "epoch: current={} safe_to_reclaim={} active_sessions={}/{} max_lag={} refresh_callbacks={}",
        epoch_diag.current_epoch,
        epoch_diag.safe_to_reclaim_epoch,
        epoch_diag.active_user_sessions,
        epoch_diag.user_slot_capacity,
        epoch_diag.max_epoch_lag,
        refresh_events.load(Ordering::Relaxed)
    );

    // 2. Opt-in `--features stats` operational telemetry and microsecond latency histogram.
    #[cfg(feature = "stats")]
    {
        let stats = store.stats();
        assert!(stats.reads.total > 0 && stats.upserts.total > 200);
        println!("=== Runtime Telemetry (--features stats) ===");
        println!(
            "ops: reads={} (sync={}, pending={}) upserts={} rmws={} deletes={}",
            stats.reads.total,
            stats.reads.sync,
            stats.reads.pending,
            stats.upserts.total,
            stats.rmws.total,
            stats.deletes.total
        );
        println!(
            "latency: samples={} p50<={}us p95<={}us p99<={}us",
            stats.latency.count(),
            stats.latency.p50_us(),
            stats.latency.p95_us(),
            stats.latency.p99_us()
        );
        println!(
            "hash_index_ops: find={} (hits={}) find_or_create={} try_update={} (ok={})",
            stats.hash_index.find_entry_calls,
            stats.hash_index.find_entry_success_count,
            stats.hash_index.find_or_create_entry_calls,
            stats.hash_index.try_update_entry_calls,
            stats.hash_index.try_update_entry_success_count
        );
        if let Some(rc) = stats.read_cache {
            println!(
                "read_cache: lookups={} hits={} inserts={}",
                rc.read_calls, rc.read_success_count, rc.try_insert_success_count
            );
        }
        if let Some(io) = stats.io {
            println!(
                "device_io: writes={} ({} B) reads={} ({} B)",
                io.write_count, io.bytes_written, io.read_count, io.bytes_read
            );
        }
        // All snapshot types derive `serde::Serialize` for structured export.
        let serialized_toml = toml::to_string(&stats).expect("StoreStats serializes to TOML");
        assert!(serialized_toml.contains("[reads]") && serialized_toml.contains("[hash_index]"));
        println!(
            "serialized StoreStats via serde ({} bytes of TOML)",
            serialized_toml.len()
        );
    }

    #[cfg(not(feature = "stats"))]
    println!(
        "tip: re-run with `cargo run --features stats --example observability` for latency histograms & I/O counters"
    );
}
