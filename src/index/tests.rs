#[cfg(test)]
mod unit_tests {
    use crate::index::bucket::{Bucket, TAG_SHIFT};
    use crate::index::*;
    use std::sync::Arc;

    #[cfg(all(test, not(feature = "stats")))]
    const _: () = {
        assert!(std::mem::size_of::<Bucket>() == 64);
        assert!(std::mem::size_of::<Slot<'_>>() == 16);
    };

    #[test]
    fn bucket_is_one_cache_line() {
        assert_eq!(size_of::<Bucket>(), 64);
    }

    #[test]
    fn overflow_buffers_reject_missing_shared_and_cyclic_links() {
        use crate::index::checkpoint::stream::verify_ht_in_memory;
        let mut ht = [0u8; 128];
        let mut ofb = [0u8; 192];
        ht[56..64].copy_from_slice(&1u64.to_le_bytes());
        ofb[120..128].copy_from_slice(&2u64.to_le_bytes());
        assert!(verify_ht_in_memory(&ht, Some(&ofb)).is_ok());
        assert!(verify_ht_in_memory(&ht, Some(&ofb[..128])).is_err());
        ht[120..].copy_from_slice(&2u64.to_le_bytes());
        assert!(verify_ht_in_memory(&ht, Some(&ofb)).is_err());
        ht[120..].fill(0);
        ofb[184..].copy_from_slice(&1u64.to_le_bytes());
        assert!(verify_ht_in_memory(&ht, Some(&ofb)).is_err());
    }

    #[test]
    fn create_update_find_with_overflow() {
        let index = HashIndex::new(1);
        // Same bucket, twenty distinct tags: forces two overflow buckets.
        for tag in 0..20u64 {
            let hash = tag << TAG_SHIFT;
            let slot = index.find_or_create(hash);
            assert_eq!(slot.entry.address(), Address::INVALID);
            assert!(slot.try_update(Address::new(1, 64 + tag * 8)));
        }
        for tag in 0..20u64 {
            let slot = index.find(tag << TAG_SHIFT).unwrap();
            assert_eq!(slot.entry.address(), Address::new(1, 64 + tag * 8));
        }
        assert!(index.find(99 << TAG_SHIFT).is_none());
    }

    #[test]
    fn concurrent_creation_yields_one_entry_per_tag() {
        let index = Arc::new(HashIndex::new(1));
        let threads: Vec<_> = (0..4)
            .map(|t| {
                let index = index.clone();
                std::thread::spawn(move || {
                    for tag in 0..64u64 {
                        let slot = index.find_or_create(tag << TAG_SHIFT);
                        slot.try_update(Address::new(1, 64 + t * 8));
                    }
                })
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        let mut seen = std::collections::HashMap::new();
        let mut bucket = Some(&index.table().buckets[0]);
        while let Some(b) = bucket {
            for atomic in &b.entries {
                let entry = Entry(atomic.load(Ordering::Acquire));
                if !entry.unused() {
                    *seen.entry(entry.tag()).or_insert(0) += 1;
                }
            }
            bucket = Table::next(b);
        }
        assert_eq!(seen.len(), 64);
        assert!(seen.values().all(|&n| n == 1));
    }

    #[test]
    fn try_clear_removes_slot_and_rejects_stale_snapshot() {
        let index = HashIndex::new(4);
        let hash = 7u64 << TAG_SHIFT | 1;
        let slot = index.find_or_create(hash);
        let rc = Address::new(1, 64).to_read_cache();
        assert!(slot.try_update(rc));
        let stale = slot;
        let current = index.find(hash).unwrap();
        assert_eq!(current.entry.address(), rc);
        assert!(!stale.try_clear());
        assert!(current.try_clear());
        assert!(index.find(hash).is_none());
        let recreated = index.find_or_create(hash);
        assert_eq!(recreated.entry.address(), Address::INVALID);
    }

    #[test]
    fn checkpoint_and_split_drop_cold_only_read_cache_entries() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-cold-rc-{}",
            crate::types::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(2);
        let live_hash = 3u64 << TAG_SHIFT;
        let cold_hash = 5u64 << TAG_SHIFT;
        let live_addr = Address::new(2, 64);
        let cold_rc = Address::new(1, 64).to_read_cache();
        assert!(index.find_or_create(live_hash).try_update(live_addr));
        assert!(index.find_or_create(cold_hash).try_update(cold_rc));

        let resolve = |address: Address| {
            if address == cold_rc {
                Address::INVALID
            } else {
                address
            }
        };
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        index.write_checkpoint(&ht, &ofb, &resolve).unwrap();
        let restored = HashIndex::new(2);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        assert_eq!(restored.find(live_hash).unwrap().entry.address(), live_addr);
        assert!(restored.find(cold_hash).is_none());

        let grown = Table::new(4);
        index.table().split_chunk(
            &grown,
            0,
            &|address| {
                assert_eq!(address, live_addr);
                Route::Side {
                    upper: false,
                    other: None,
                }
            },
            &resolve,
        );
        assert_eq!(grown.find(live_hash).unwrap().entry.address(), live_addr);
        assert!(grown.find(cold_hash).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn count_linked_overflow_buckets(table: &Table) -> u64 {
        let mut count = 0u64;
        for primary in &table.buckets {
            let mut next = Table::next(primary);
            while let Some(bucket) = next {
                count += 1;
                next = Table::next(bucket);
            }
        }
        count
    }

    #[test]
    fn gc_reclaims_all_empty_overflow_buckets_via_epoch() {
        let index = HashIndex::new(1);
        let epoch = LightEpoch::new();
        let reader = epoch.reserve().unwrap();
        epoch.protect(&reader);

        // 28 distinct tags in 1 primary bucket => primary + 3 overflow buckets.
        for tag in 0..28u64 {
            let hash = tag << TAG_SHIFT;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(1, 64 + tag * 8))
            );
        }
        assert_eq!(index.overflow_bucket_count(), 3);
        assert_eq!(count_linked_overflow_buckets(index.table()), 3);

        let mut retired = RetiredBuckets::default();
        index.garbage_collect_chunk(0, Address::new(2, 0), &|a| a, &mut retired);
        assert_eq!(retired.len(), 3);
        assert_eq!(index.overflow_bucket_count(), 0);
        assert_eq!(count_linked_overflow_buckets(index.table()), 0);

        index.retire_buckets(&epoch, retired);
        let stats = index.stats();
        assert_eq!(stats.primary_buckets, 1);
        assert_eq!(stats.overflow_buckets, 0);
        assert_eq!(stats.pending_reclaim_overflow_buckets, 3);
        assert_eq!(stats.reclaimed_overflow_buckets, 0);

        // Advancing the reader past the retirement epoch frees the buckets.
        epoch.protect_and_drain(&reader);
        let stats = index.stats();
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert_eq!(stats.reclaimed_overflow_buckets, 3);
        epoch.release(reader);
    }

    #[test]
    fn gc_unlinks_empty_middle_and_tail_buckets_preserving_live_entries() {
        let index = HashIndex::new(1);
        let begin = Address::new(5, 0);
        // 35 distinct tags across primary + 4 overflow buckets (B1..B4).
        // Keep primary (0..7), B2 (14..21), and B4 (28..35) live; expire B1 (7..14) and B3 (21..28).
        for tag in 0..35u64 {
            let live = tag < 7 || (14..21).contains(&tag) || tag >= 28;
            let addr = if live {
                Address::new(5, 64 + tag * 8)
            } else {
                Address::new(1, 64 + tag * 8)
            };
            assert!(index.find_or_create(tag << TAG_SHIFT).try_update(addr));
        }
        assert_eq!(index.overflow_bucket_count(), 4);
        assert_eq!(count_linked_overflow_buckets(index.table()), 4);

        let mut retired = RetiredBuckets::default();
        index.garbage_collect_chunk(0, begin, &|a| a, &mut retired);
        assert_eq!(retired.len(), 2);
        assert_eq!(index.overflow_bucket_count(), 2);
        assert_eq!(count_linked_overflow_buckets(index.table()), 2);
        drop(retired);

        for tag in 0..35u64 {
            let live = tag < 7 || (14..21).contains(&tag) || tag >= 28;
            let found = index.find(tag << TAG_SHIFT).map(|s| s.entry.address());
            if live {
                assert_eq!(found, Some(Address::new(5, 64 + tag * 8)));
            } else {
                assert_eq!(found, None);
            }
        }
    }

    #[test]
    fn concurrent_find_create_append_and_gc_reclamation_with_tag_zero() {
        use std::sync::atomic::AtomicBool;

        let index = Arc::new(HashIndex::new(2));
        let epoch = Arc::new(LightEpoch::new());
        let done = Arc::new(AtomicBool::new(false));
        let live_begin = Address::new(10, 0);

        // Seed live keys (including tag == 0 in bucket 0) that must never be lost.
        for bucket in 0..2u64 {
            for tag in [0u64, 1, 2] {
                let hash = (tag << TAG_SHIFT) | bucket;
                assert!(
                    index
                        .find_or_create(hash)
                        .try_update(Address::new(10, 64 + (tag * 2 + bucket) * 8))
                );
            }
        }
        // Pre-seed enough expired entries in bucket 0 (with tags disjoint from
        // churners' `10..=73` and `200..=201`) so at least one overflow bucket
        // is guaranteed to exist before `gc_thread` begins reclaiming.
        for i in 0..8u64 {
            let tag = 300 + i;
            let hash = tag << TAG_SHIFT;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(1, 64 + i * 8))
            );
        }

        let gc_thread = {
            let index = index.clone();
            let epoch = epoch.clone();
            let done = done.clone();
            std::thread::spawn(move || {
                let slot = epoch.reserve().unwrap();
                while !done.load(Ordering::Acquire) {
                    epoch.protect_and_drain(&slot);
                    let mut retired = RetiredBuckets::default();
                    index.garbage_collect_chunk(0, live_begin, &|a| a, &mut retired);
                    index.retire_buckets(&epoch, retired);
                    std::thread::yield_now();
                }
                epoch.release(slot);
            })
        };

        let churners: Vec<_> = (0..2u64)
            .map(|tid| {
                let index = index.clone();
                let epoch = epoch.clone();
                std::thread::spawn(move || {
                    let slot = epoch.reserve().unwrap();
                    for round in 0..12u64 {
                        epoch.protect_and_drain(&slot);
                        // Mix expired tags (cleared by GC) and tag == 0 lookups/updates.
                        for i in 0..16u64 {
                            let tag = 10 + tid * 32 + i + (round % 2) * 16;
                            let hash = (tag << TAG_SHIFT) | (i & 1);
                            let s = index.find_or_create(hash);
                            let _ = s.try_update(Address::new(1, 64 + i * 8));
                        }
                        // Exercise tag == 0 (shares tag bits with RETIRED_SLOT).
                        let zero_hash = tid & 1;
                        let found = index.find(zero_hash).expect("live tag 0 present");
                        assert_eq!(found.entry.address(), Address::new(10, 64 + (tid & 1) * 8));
                        // Also exercise create + try_clear under concurrent GC.
                        let scratch = index.find_or_create((200 + tid) << TAG_SHIFT);
                        let _ = scratch.try_clear();
                    }
                    epoch.release(slot);
                })
            })
            .collect();

        for t in churners {
            t.join().unwrap();
        }
        done.store(true, Ordering::Release);
        gc_thread.join().unwrap();

        // Final GC pass clears all remaining expired entries and reclaims emptied buckets.
        let slot = epoch.reserve().unwrap();
        epoch.protect_and_drain(&slot);
        let mut retired = RetiredBuckets::default();
        index.garbage_collect_chunk(0, live_begin, &|a| a, &mut retired);
        index.retire_buckets(&epoch, retired);
        epoch.protect_and_drain(&slot);
        epoch.release(slot);
        epoch.drain_all();

        let stats = index.stats();
        assert_eq!(
            stats.overflow_buckets,
            count_linked_overflow_buckets(index.table())
        );
        assert_eq!(stats.overflow_buckets, 0);
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert!(stats.reclaimed_overflow_buckets > 0);
        // Every seeded live key (including tag == 0) is still intact.
        for bucket in 0..2u64 {
            for tag in [0u64, 1, 2] {
                let hash = (tag << TAG_SHIFT) | bucket;
                assert_eq!(
                    index.find(hash).map(|s| s.entry.address()),
                    Some(Address::new(10, 64 + (tag * 2 + bucket) * 8))
                );
            }
        }
    }

    #[test]
    fn concurrent_gc_threads_on_same_chunk_retire_each_bucket_once() {
        use std::sync::Barrier;

        let index = Arc::new(HashIndex::new(1));
        let epoch = Arc::new(LightEpoch::new());
        for tag in 0..35u64 {
            assert!(
                index
                    .find_or_create(tag << TAG_SHIFT)
                    .try_update(Address::new(1, 64 + tag * 8))
            );
        }
        assert_eq!(index.overflow_bucket_count(), 4);

        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let index = index.clone();
                let epoch = epoch.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let slot = epoch.reserve().unwrap();
                    epoch.protect_and_drain(&slot);
                    barrier.wait();
                    let mut retired = RetiredBuckets::default();
                    index.garbage_collect_chunk(0, Address::new(2, 0), &|a| a, &mut retired);
                    let count = retired.len();
                    index.retire_buckets(&epoch, retired);
                    epoch.release(slot);
                    count
                })
            })
            .collect();
        let total_retired: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
        epoch.drain_all();

        assert_eq!(total_retired, 4);
        assert_eq!(index.overflow_bucket_count(), 0);
        assert_eq!(count_linked_overflow_buckets(index.table()), 0);
        let stats = index.stats();
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert_eq!(stats.reclaimed_overflow_buckets, 4);
    }

    #[test]
    fn split_chunk_tracks_overflow_bucket_count() {
        let index = HashIndex::new(1);
        for tag in 0..20u64 {
            assert!(
                index
                    .find_or_create(tag << TAG_SHIFT)
                    .try_update(Address::new(2, 64 + tag * 8))
            );
        }
        assert_eq!(index.overflow_bucket_count(), 2);

        let grown = Table::new(2);
        index.table().split_chunk(
            &grown,
            0,
            &|address| Route::Side {
                upper: (address.offset() / 8) % 2 == 1,
                other: None,
            },
            &|a| a,
        );
        // 10 entries in lower (1 overflow) + 10 entries in upper (1 overflow) = 2 overflow buckets.
        assert_eq!(grown.overflow_bucket_count(), 2);
        assert_eq!(count_linked_overflow_buckets(&grown), 2);
    }

    #[cfg(feature = "stats")]
    #[test]
    fn op_stats_track_find_create_update_clear_reload_and_store() {
        let index = HashIndex::new(4);
        assert_eq!(index.op_stats(), crate::stats::HashIndexOpStats::default());

        let h1 = 1u64 << TAG_SHIFT;
        let h2 = 2u64 << TAG_SHIFT | 1;
        assert!(index.find(h1).is_none());

        let s1 = index.find_or_create(h1);
        assert!(s1.try_update(Address::new(1, 64)));
        // Stale update fails and counts as a failed try_update call.
        assert!(!s1.try_update(Address::new(1, 128)));

        // Reload preserves stats tracking.
        let reloaded = s1.reload();
        assert_eq!(reloaded.entry.address(), Address::new(1, 64));
        assert!(reloaded.try_update(Address::new(1, 192)));
        let found = index.find(h1).unwrap();
        assert!(found.try_clear());

        // Recovery store increments update_entry_calls.
        let s2 = index.find_or_create(h2);
        s2.store(Address::new(2, 64));

        let stats = index.op_stats();
        assert_eq!(stats.find_entry_calls, 2);
        assert_eq!(stats.find_entry_success_count, 1);
        assert_eq!(stats.find_or_create_entry_calls, 2);
        assert_eq!(stats.try_update_entry_calls, 4);
        assert_eq!(stats.try_update_entry_success_count, 3);
        assert_eq!(stats.update_entry_calls, 1);

        index.disable_stats_collection();
        let _ = index.find(h2);
        let _ = index.find_or_create(3u64 << TAG_SHIFT);
        s2.store(Address::new(2, 128));
        assert_eq!(index.op_stats(), stats);

        index.enable_stats_collection();
        index.reset_op_stats();
        assert_eq!(index.op_stats(), crate::stats::HashIndexOpStats::default());
    }
}

#[cfg(test)]
mod checkpoint_tests {
    use crate::index::bucket::{RESERVED_BIT, RETIRED_SLOT, TAG_SHIFT};
    use crate::index::checkpoint::OFB_SLAB_BYTES;
    use crate::index::*;

    #[test]
    fn recovered_bucket_mask_preserves_overflow_and_publishes_new_entries() {
        let dir = std::env::temp_dir().join(format!("raster-index-mask-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        for count in [32, 128] {
            let source = HashIndex::new(count);
            let bucket = count - 1;
            for tag in 1..=8 {
                let hash = tag << TAG_SHIFT | bucket;
                assert!(
                    source
                        .find_or_create(hash)
                        .try_update(Address::new(1, tag * 64))
                );
            }
            // A synchronous checkpoint can retain just the overflow link.
            for entry in &source.table().buckets[bucket as usize].entries {
                entry.store(0, Ordering::Relaxed);
            }
            source.write_checkpoint(&ht, &ofb, &|a| a).unwrap();
            let restored = HashIndex::new(1);
            restored.read_checkpoint(&ht, &ofb).unwrap();
            let present = 8 << TAG_SHIFT | bucket;
            assert_eq!(
                restored
                    .find_for_read::<true>(present)
                    .unwrap()
                    .entry
                    .address(),
                Address::new(1, 512)
            );
            let absent = 1 << TAG_SHIFT | (count + 5);
            assert!(restored.find_for_read::<true>(absent).is_none());
            assert_eq!(
                restored.table().occupied.load(Ordering::Relaxed) & (1 << 5),
                0
            );
            std::thread::scope(|scope| {
                for slot in 0..8 {
                    let index = &restored;
                    scope.spawn(move || {
                        let hash = absent + slot;
                        let value = Address::new(2, 64 + slot * 8);
                        assert!(index.find_or_create(hash).try_update(value));
                        assert_eq!(
                            index.find_for_read::<true>(hash).unwrap().entry.address(),
                            value
                        );
                    });
                }
            });
            for slot in 0..8 {
                assert!(restored.find_for_read::<true>(absent + slot).is_some());
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn checkpoint_round_trip_with_overflow_and_tentative_entries() {
        let dir = std::env::temp_dir().join(format!("raster-index-ckpt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(2);
        for tag in 0..40u64 {
            let slot = index.find_or_create(tag << TAG_SHIFT | (tag & 1));
            slot.try_update(Address::new(3, 64 + tag * 24));
        }
        // A leftover tentative entry must not survive recovery.
        index.table().buckets[0].entries[0]
            .store(Entry::new(Address::INVALID, 99, true).0, Ordering::Release);
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        assert!(index.write_checkpoint(&ht, &ofb, &|a| a).unwrap() > 0);
        let restored = HashIndex::new(2);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        for tag in 1..40u64 {
            let slot = restored.find(tag << TAG_SHIFT | (tag & 1)).unwrap();
            assert_eq!(slot.entry.address(), Address::new(3, 64 + tag * 24));
        }
        assert!(restored.find(99 << TAG_SHIFT).is_none());
        // A different configured size is replaced by the checkpoint's size.
        let resized = HashIndex::new(4);
        resized.read_checkpoint(&ht, &ofb).unwrap();
        assert_eq!(resized.buckets(), 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn direct_checkpoint_round_trip_small_and_fallback() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-direct-small-{}",
            crate::types::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // buckets < 64 uses buffered C++ headerless `ht.dat` + 64 MiB sparse `ofb.dat`.
        let small = HashIndex::new(16);
        let small_hash = 5u64 << TAG_SHIFT | 3;
        let small_addr = Address::new(2, 64);
        assert!(small.find_or_create(small_hash).try_update(small_addr));
        let (ht_small, ofb_small) = (dir.join("small_ht.dat"), dir.join("small_ofb.dat"));
        let small_summary = small
            .write_checkpoint_with_direct(&ht_small, &ofb_small, None, true)
            .unwrap();
        assert_eq!(small_summary.num_ht_bytes, 16 * 64);
        assert_eq!(small_summary.num_ofb_bytes, 64);
        assert_eq!(small_summary.ofb_count, 1);
        assert_eq!(std::fs::metadata(&ht_small).unwrap().len(), 16 * 64);
        assert_eq!(std::fs::metadata(&ofb_small).unwrap().len(), OFB_SLAB_BYTES);
        let restored_small = HashIndex::new(16);
        restored_small
            .read_checkpoint(&ht_small, &ofb_small)
            .unwrap();
        assert_eq!(
            restored_small.find(small_hash).unwrap().entry.address(),
            small_addr
        );

        // buckets == 64: exercises `write_checkpoint_with_direct(..., true)` with overflow & read-cache.
        let index = HashIndex::new(64);
        let cold_rc = Address::new(1, 64).to_read_cache();
        let live_rc = Address::new(1, 128).to_read_cache();
        let live_log = Address::new(4, 256);
        for tag in 0..20u64 {
            let hash = (tag << TAG_SHIFT) | 7;
            let addr = Address::new(3, 64 + tag * 24);
            assert!(index.find_or_create(hash).try_update(addr));
        }
        let rc_hash = 30u64 << TAG_SHIFT | 7;
        let cold_hash = 31u64 << TAG_SHIFT | 7;
        assert!(index.find_or_create(rc_hash).try_update(live_rc));
        assert!(index.find_or_create(cold_hash).try_update(cold_rc));

        let resolve = |addr: Address| {
            if addr == live_rc {
                live_log
            } else if addr == cold_rc {
                Address::INVALID
            } else {
                addr
            }
        };

        let (ht_direct, ofb_direct) = (dir.join("direct_ht.dat"), dir.join("direct_ofb.dat"));
        let summary = index
            .write_checkpoint_with_direct(&ht_direct, &ofb_direct, Some(&resolve), true)
            .unwrap();
        assert!(summary.ofb_count > 1);
        assert_eq!(summary.num_ht_bytes, 64 * 64);
        assert_eq!(summary.num_ofb_bytes, summary.ofb_count * 64);
        assert_eq!(std::fs::metadata(&ht_direct).unwrap().len(), 64 * 64);
        assert_eq!(
            std::fs::metadata(&ofb_direct).unwrap().len(),
            OFB_SLAB_BYTES
        );
        let restored = HashIndex::new(8);
        restored.read_checkpoint(&ht_direct, &ofb_direct).unwrap();
        assert_eq!(restored.buckets(), 64);
        for tag in 0..20u64 {
            assert_eq!(
                restored
                    .find((tag << TAG_SHIFT) | 7)
                    .unwrap()
                    .entry
                    .address(),
                Address::new(3, 64 + tag * 24)
            );
        }
        assert_eq!(restored.find(rc_hash).unwrap().entry.address(), live_log);
        assert!(restored.find(cold_hash).is_none());

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cold8_no_overflow_checkpoint_round_trip() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-cold8-{}",
            crate::types::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::with_format(16, IndexBucketFormat::Cold8NoOverflow);
        // Populate all 8 3-bit tags (0..8) in bucket 5 (8th spills to overflow in RAM,
        // packs into 8-slot `ColdLogIndexHashBucket` on disk!).
        for tag in 0..8u64 {
            let hash = (tag << TAG_SHIFT) | 5;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(2, 64 + tag * 320))
            );
        }
        let cached = Address::new(1, 64).to_read_cache();
        assert!(index.find(5).unwrap().try_update(cached));
        let resolve = |addr| {
            assert_eq!(addr, cached);
            Address::new(2, 64)
        };
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        let summary = index
            .write_checkpoint_with_direct(&ht, &ofb, Some(&resolve), false)
            .unwrap();
        assert_eq!(summary.num_ht_bytes, 16 * 64);
        assert_eq!(summary.num_ofb_bytes, 64);
        assert_eq!(summary.ofb_count, 1);

        let restored = HashIndex::with_format(16, IndexBucketFormat::Cold8NoOverflow);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        for tag in 0..8u64 {
            assert_eq!(
                restored
                    .find((tag << TAG_SHIFT) | 5)
                    .unwrap()
                    .entry
                    .address(),
                Address::new(2, 64 + tag * 320)
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_checkpoint_rejects_unaligned_cycle_and_out_of_bounds_ofb() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-invalid-{}",
            crate::types::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let ofb = dir.join("ofb.dat");
        std::fs::write(&ofb, vec![0u8; 128]).unwrap();

        // Non-64B-aligned `ht.dat` must fail before resizing.
        let ht_bad = dir.join("bad_ht.dat");
        std::fs::write(&ht_bad, vec![0u8; 100]).unwrap();
        let small = HashIndex::new(8);
        let err = small.read_checkpoint(&ht_bad, &ofb).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(small.buckets(), 8);

        // Non-power-of-two bucket count (3 * 64 = 192 bytes) must fail before resizing.
        let ht_np2 = dir.join("np2_ht.dat");
        std::fs::write(&ht_np2, vec![0u8; 192]).unwrap();
        let err = small.read_checkpoint(&ht_np2, &ofb).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(small.buckets(), 8);

        // Self-loop cycle in `ofb.dat` (`slot 1 -> slot 1`) must be rejected.
        let ht_cycle = dir.join("cycle_ht.dat");
        let mut ht_bytes = vec![0u8; 64];
        ht_bytes[56..64].copy_from_slice(&1u64.to_le_bytes());
        std::fs::write(&ht_cycle, &ht_bytes).unwrap();
        let mut ofb_cycle = vec![0u8; 128];
        ofb_cycle[64 + 56..128].copy_from_slice(&1u64.to_le_bytes());
        std::fs::write(&ofb, &ofb_cycle).unwrap();
        let err = HashIndex::new(1)
            .read_checkpoint(&ht_cycle, &ofb)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_checkpoint_verified_checks_entries_retired_slots_and_invalid_addr() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-verify-entries-{}",
            crate::types::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let valid_boundary =
            |a: Address| !a.in_read_cache() && a.offset() < 4096 && a.offset().is_multiple_of(8);
        let final_address = Address::new(2, 128);

        // Valid checkpoint containing: live address, non-tentative Address::INVALID
        // (left by find_or_create before CAS), and RETIRED_SLOT (tentative + bit 62).
        let index = HashIndex::new(4);
        let live_hash = 1u64 << TAG_SHIFT;
        let empty_hash = 2u64 << TAG_SHIFT;
        assert!(
            index
                .find_or_create(live_hash)
                .try_update(Address::new(1, 64))
        );
        let _ = index.find_or_create(empty_hash); // clears tentative, leaves Address::INVALID
        index.table().buckets[0].entries[2].store(RETIRED_SLOT, Ordering::Release);

        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        let summary = index
            .write_checkpoint_with_direct(&ht, &ofb, None, false)
            .unwrap();
        let verify = CheckpointVerify {
            expected_table_size: 4,
            expected_num_ht_bytes: summary.num_ht_bytes,
            expected_num_ofb_bytes: summary.num_ofb_bytes,
            expected_ofb_count: summary.ofb_count,
            final_address,
            valid_record_boundary: &valid_boundary,
        };
        let restored = HashIndex::new(4);
        restored
            .read_checkpoint_verified(&ht, &ofb, &verify)
            .unwrap();
        assert_eq!(
            restored.find(live_hash).unwrap().entry.address(),
            Address::new(1, 64)
        );
        assert_eq!(
            restored.find(empty_hash).unwrap().entry.address(),
            Address::INVALID
        );
        assert_eq!(
            restored.table().buckets[0].entries[2].load(Ordering::Relaxed),
            0
        );

        // Upstream C++ `HotLogIndexBucketEntryDef` compiled by GCC leaves bit 62
        // (`RESERVED_BIT`) uninitialized on disk; loading must accept and strip it.
        {
            let gcc_cpp_index = HashIndex::new(4);
            let gcc_word = Entry::new(Address::new(1, 64), 3, false).0 | RESERVED_BIT;
            gcc_cpp_index.table().buckets[0].entries[0].store(gcc_word, Ordering::Release);
            let (ght, gofb) = (dir.join("gcc_ht.dat"), dir.join("gcc_ofb.dat"));
            let gsummary = gcc_cpp_index
                .write_checkpoint_with_direct(&ght, &gofb, None, false)
                .unwrap();
            let gverify = CheckpointVerify {
                expected_table_size: 4,
                expected_num_ht_bytes: gsummary.num_ht_bytes,
                expected_num_ofb_bytes: gsummary.num_ofb_bytes,
                expected_ofb_count: gsummary.ofb_count,
                final_address,
                valid_record_boundary: &valid_boundary,
            };
            let grestored = HashIndex::new(4);
            grestored
                .read_checkpoint_verified(&ght, &gofb, &gverify)
                .unwrap();
            assert_eq!(
                grestored.table().buckets[0].entries[0].load(Ordering::Relaxed),
                Entry::new(Address::new(1, 64), 3, false).0
            );
        }

        // Each corrupt non-tentative entry must be rejected.
        let bad_entries = [
            Entry::new(final_address, 3, false).0,       // == final_address
            Entry::new(Address::new(1, 65), 3, false).0, // unaligned offset
            Entry::new(Address::new(1, 64).to_read_cache(), 3, false).0, // read-cache bit
            Entry::new(Address::new(0, 32), 3, false).0, // < FIRST_VALID_OFFSET
            RESERVED_BIT,                                // zero address with stray bit 62
        ];
        for (i, bad_word) in bad_entries.into_iter().enumerate() {
            let bad_index = HashIndex::new(4);
            bad_index.table().buckets[0].entries[0].store(bad_word, Ordering::Release);
            let (bht, bofb) = (
                dir.join(format!("bad_{i}_ht.dat")),
                dir.join(format!("bad_{i}_ofb.dat")),
            );
            let bad_summary = bad_index
                .write_checkpoint_with_direct(&bht, &bofb, None, false)
                .unwrap();
            let bad_verify = CheckpointVerify {
                expected_table_size: 4,
                expected_num_ht_bytes: bad_summary.num_ht_bytes,
                expected_num_ofb_bytes: bad_summary.num_ofb_bytes,
                expected_ofb_count: bad_summary.ofb_count,
                final_address,
                valid_record_boundary: &valid_boundary,
            };
            let err = HashIndex::new(4)
                .read_checkpoint_verified(&bht, &bofb, &bad_verify)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "bad entry case {i}");
        }

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn index_checkpoint_cpp_headerless_and_sparse_ofb_round_trip() {
        use crate::index::checkpoint::OFB_SLAB_BYTES;

        let dir = std::env::temp_dir().join(format!(
            "raster-ckpt-cpp-compat-{}",
            crate::types::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(64);
        let live_rc = Address::new(1, 64).to_read_cache();
        let live_log = Address::new(4, 128);
        let cold_rc = Address::new(1, 192).to_read_cache();

        for tag in 0..20u64 {
            let hash = (tag << 48) | 5;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(2, 64 + tag * 24))
            );
        }
        let live_rc_hash = (30u64 << 48) | 5;
        let cold_rc_hash = (31u64 << 48) | 5;
        assert!(index.find_or_create(live_rc_hash).try_update(live_rc));
        assert!(index.find_or_create(cold_rc_hash).try_update(cold_rc));

        let (ht_path, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        let ofb_count = index
            .write_checkpoint(&ht_path, &ofb, &|addr| {
                if addr == live_rc {
                    live_log
                } else if addr == cold_rc {
                    Address::INVALID
                } else {
                    addr
                }
            })
            .unwrap();
        assert!(ofb_count > 0);
        assert_eq!(std::fs::metadata(&ht_path).unwrap().len(), 64 * 64);
        assert_eq!(std::fs::metadata(&ofb).unwrap().len(), OFB_SLAB_BYTES);

        let restored = HashIndex::new(8);
        restored.read_checkpoint(&ht_path, &ofb).unwrap();
        assert_eq!(restored.buckets(), 64);
        for tag in 0..20u64 {
            assert_eq!(
                restored.find((tag << 48) | 5).unwrap().entry.address(),
                Address::new(2, 64 + tag * 24)
            );
        }
        assert_eq!(
            restored.find(live_rc_hash).unwrap().entry.address(),
            live_log
        );
        assert!(restored.find(cold_rc_hash).is_none());

        // Truncated `ht.dat` (power-of-two 8 buckets < expected 64 buckets when verified).
        let ht_trunc = dir.join("trunc_ht.dat");
        std::fs::write(&ht_trunc, vec![0u8; 300]).unwrap();
        let untouched = HashIndex::new(8);
        let bad_err = untouched.read_checkpoint(&ht_trunc, &ofb).unwrap_err();
        assert_eq!(bad_err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(untouched.buckets(), 8);

        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod parallel_checkpoint_tests {
    use crate::index::bucket::TAG_SHIFT;
    use crate::index::*;

    #[test]
    fn multi_part_checkpoint_round_trips_overflow_in_every_part() {
        let dir = std::env::temp_dir().join(format!("raster-index-parts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(1 << 17);
        assert_eq!(index.table().checkpoint_parts(), 2);
        // Twenty tags in a bucket of each part force overflow chains in both.
        let buckets = [5u64, (1 << 16) + 9];
        for &bucket in &buckets {
            for tag in 0..20u64 {
                let slot = index.find_or_create(tag << TAG_SHIFT | bucket);
                slot.try_update(Address::new(2, 64 + tag * 24 + bucket));
            }
        }
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        assert_eq!(index.write_checkpoint(&ht, &ofb, &|a| a).unwrap(), 4);
        let restored = HashIndex::new(1 << 17);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        for &bucket in &buckets {
            for tag in 0..20u64 {
                let slot = restored.find(tag << TAG_SHIFT | bucket).unwrap();
                assert_eq!(
                    slot.entry.address(),
                    Address::new(2, 64 + tag * 24 + bucket)
                );
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod checkpoint_timing {
    use crate::index::*;

    /// `cargo test --release --lib checkpoint_timing -- --ignored --nocapture`
    #[test]
    #[ignore = "timing only"]
    fn time_large_index_checkpoint() {
        let dir = std::env::temp_dir().join(format!("raster-index-time-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(1 << 22);
        for key in 0..4_000_000u64 {
            let hash = key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            index.find_or_create(hash).try_update(Address::new(1, 64));
        }
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        for _ in 0..3 {
            let started = std::time::Instant::now();
            index.write_checkpoint(&ht, &ofb, &|a| a).unwrap();
            eprintln!("write_checkpoint: {:?}", started.elapsed());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
