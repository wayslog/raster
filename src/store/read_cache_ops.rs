//! Read cache (FASTER `read_cache.h`): copies of records read from the device,
//! kept in a second in-memory log in front of the hash chains.
//!
//! An index entry may point at a read-cache record (address bit 47); that
//! record's `previous` is the hybrid-log chain head, so at most one cached
//! record sits in front of each chain. Reads check it first. Writers skip it,
//! invalidating it if it holds their key, and link new records to the log
//! address behind it. Before the cache log's head passes a page, eviction
//! points every entry still referring to a record there back at the log.
#[cfg(test)]
use super::FasterKv;
use super::FasterKvCore;
use crate::index::Slot;
use crate::log::Allocation;
pub(crate) use crate::log::read_cache::ReadCache;
#[cfg(test)]
use crate::log::read_cache::ReadCacheConfig;
use crate::types::address::Address;
use crate::types::kv::{Key, KeyContext, ReadContext, Value};
use crate::types::record::page_frame::{RawFrameStep, decode_raw_frame};
use crate::types::record::{Layout, Record, RecordInfo, ReservationGuard};
use crate::types::status::Status;
use std::sync::PoisonError;

impl<K: Key, V: Value> FasterKvCore<K, V> {
    #[inline(always)]
    fn cache(&self) -> &ReadCache {
        self.read_cache
            .as_ref()
            .expect("read-cache addresses only exist with a read cache")
    }

    /// The cache record behind an index-entry address with the cache bit.
    #[inline(always)]
    fn cache_record(&self, entry: Address) -> Record<K, V> {
        // SAFETY: an entry is unlinked before its cache page closes, and the
        // caller loaded it under epoch protection, so the frame is still live.
        unsafe { Record::from_ptr(self.cache().log.get(entry.read_cache_address())) }
    }

    /// The hybrid-log address an entry address leads to (FASTER `Skip`).
    #[inline(always)]
    pub(crate) fn skip_read_cache(&self, entry: Address) -> Address {
        if entry.in_read_cache() {
            self.cache_record(entry).info().previous()
        } else {
            entry
        }
    }

    /// Like `FasterKvCore::skip_read_cache`, also invalidating the cache record
    /// if it holds `key`, before a writer replaces it (FASTER `SkipAndInvalidate`).
    #[inline(always)]
    pub(crate) fn skip_and_invalidate<C: KeyContext<K>>(&self, entry: Address, ctx: &C) -> Address {
        if entry.in_read_cache() {
            self.invalidate_cached(entry, ctx)
        } else {
            entry
        }
    }

    #[cold]
    #[inline(never)]
    fn invalidate_cached<C: KeyContext<K>>(&self, entry: Address, ctx: &C) -> Address {
        let record = self.cache_record(entry);
        // SAFETY: cache records are fully written before being linked.
        if unsafe { ctx.key_equals_ptr(record.key_ptr()) } {
            record.set_invalid();
        }
        record.info().previous()
    }

    /// Answers a read from the cache record at `entry` (FASTER
    /// `ReadCache::Read`); otherwise returns the log address to continue at.
    #[inline(never)]
    pub(crate) fn read_cached<C: ReadContext<K, V>>(
        &self,
        ctx: &mut C,
        slot: Slot<'_>,
        entry: Address,
    ) -> Result<Status, Address> {
        let cache = self.cache();
        #[cfg(feature = "stats")]
        let collect = cache.stats.enabled();
        let record = self.cache_record(entry);
        let info = record.info();
        let previous = info.previous();
        // SAFETY: cache records are fully written before being linked.
        let matches = unsafe { ctx.key_equals_ptr(record.key_ptr()) };
        // A copy of a truncated hot record must not outlive the truncation;
        // cold-originated cache entries (`in_cold_hlog`) remain valid across
        // hot-log begin shifts and carry `Address::INVALID` when no hot chain exists.
        if !matches || info.invalid() || (!info.in_cold_hlog() && previous < self.hlog.begin.load())
        {
            #[cfg(feature = "stats")]
            if collect {
                cache.stats.record_read(false);
            }
            return Err(previous);
        }
        // SAFETY: as above; cache records are never updated in place. Use
        // `get_from_log` to preserve full-record provenance under Stacked Borrows.
        unsafe { ctx.get_from_log(record.value_ptr(), false) };
        #[cfg(feature = "stats")]
        if collect {
            cache.stats.record_read(true);
        }
        if entry.read_cache_address() < cache.log.read_only.load() {
            let copied = self.insert_cached(slot.entry.address(), &record, info.in_cold_hlog());
            #[cfg(feature = "stats")]
            if collect {
                cache.stats.record_copy_to_tail(copied);
            }
            if copied {
                // Copied to the cache tail; this copy is now unreachable.
                record.set_invalid();
            }
        }
        Ok(Status::Ok)
    }

    /// Caches `source`, the newest record of its key on the log chain behind
    /// `observed`, if the index entry still holds `observed` (FASTER
    /// `TryInsert`). Best effort: gives up rather than wait for space.
    pub(crate) fn insert_cached(
        &self,
        observed: Address,
        source: &Record<K, V>,
        in_cold_hlog: bool,
    ) -> bool {
        let Some(cache) = self.read_cache.as_ref() else {
            return false;
        };
        #[cfg(feature = "stats")]
        let collect = cache.stats.enabled();
        let ok = (|| {
            // SAFETY: `source` is a complete record.
            let hash = unsafe { K::hash_ptr(source.key_ptr()) };
            let Some(slot) = self.index.find(hash) else {
                return false;
            };
            if slot.entry.address() != observed {
                return false;
            }
            // Still linked, so a cache record at `observed` is not evicted yet.
            let mut previous = self.skip_read_cache(observed);
            if in_cold_hlog && previous != Address::INVALID && previous < self.hlog.begin.load() {
                previous = Address::INVALID;
            }
            // SAFETY: the source is complete and immutable.
            let size = unsafe { source.size() };
            if size as u64 > cache.log.page_size() {
                return false;
            }
            let address = match cache.log.allocate(size as u64) {
                Allocation::Ok(address) => address,
                Allocation::PageFull(page) | Allocation::Retry(page) => {
                    // Best-effort cache page rollover; `NewPageResult::Exhausted`
                    // (at `Address::MAX_PAGE`) cleanly skips cache insertion.
                    let _ = cache
                        .log
                        .new_page_with(page, |from, to| self.evict_cached(from, to));
                    return false;
                }
            };
            // SAFETY: the frame of a freshly allocated address is live.
            let record = unsafe { Record::<K, V>::from_ptr(cache.log.get(address)) };
            // SAFETY: freshly allocated and not yet linked.
            let guard = unsafe { ReservationGuard::new(record, size) };
            // SAFETY: freshly allocated and not yet linked.
            unsafe {
                record.initialize_copy(RecordInfo::new_cached(previous, in_cold_hlog), source)
            };
            guard.disarm();
            if slot.try_update(address.to_read_cache()) {
                true
            } else {
                record.set_invalid();
                false
            }
        })();
        #[cfg(feature = "stats")]
        if collect {
            cache.stats.record_try_insert(ok);
        }
        ok
    }

    /// Caches a cold-store record (`in_cold_hlog = true`) in the hot read cache
    /// if the hot index slot still holds `expected` and `hot.hlog.begin` has
    /// not advanced past `orig_safe_read_only`. Best effort.
    ///
    /// # Safety
    /// - The caller must hold hot-store epoch protection.
    /// - `value` must be properly aligned for `V`, point to a complete,
    ///   immutable, initialized `V` for the duration of this call, and carry
    ///   valid read/write provenance if `V` contains `UnsafeCell` (e.g., from
    ///   `as_mut_ptr()` on owned aligned storage) so forming `&V` to query
    ///   `Value::size` is sound under Stacked Borrows.
    pub(crate) unsafe fn insert_cold_cached<C: KeyContext<K>>(
        &self,
        ctx: &C,
        value: *const V,
        expected: Address,
        orig_safe_read_only: Address,
    ) -> bool {
        let Some(cache) = self.read_cache.as_ref() else {
            return false;
        };
        #[cfg(feature = "stats")]
        let collect = cache.stats.enabled();
        let ok = (|| {
            let begin = self.hlog.begin.load();
            if begin > orig_safe_read_only {
                return false;
            }
            let hash = ctx.key_hash();
            let current = self
                .index
                .find(hash)
                .map_or(Address::INVALID, |slot| slot.entry.address());
            if current != expected {
                return false;
            }
            // Still linked under epoch protection, so a cache record at `expected`
            // is not evicted yet.
            let mut previous = self.skip_read_cache(expected);
            if previous != Address::INVALID && previous < begin {
                previous = Address::INVALID;
            }
            // SAFETY: `value` points to a complete, initialized `V` per contract.
            let value_size = unsafe { V::size_ptr(value) };
            let size = Layout::<K, V>::size(ctx.key_size(), value_size);
            if size as u64 > cache.log.page_size() {
                return false;
            }
            let address = match cache.log.allocate(size as u64) {
                Allocation::Ok(address) => address,
                Allocation::PageFull(page) | Allocation::Retry(page) => {
                    // Best-effort cache page rollover; `NewPageResult::Exhausted`
                    // (at `Address::MAX_PAGE`) cleanly skips cache insertion.
                    let _ = cache
                        .log
                        .new_page_with(page, |from, to| self.evict_cached(from, to));
                    return false;
                }
            };
            // SAFETY: the frame of a freshly allocated address is live.
            let record = unsafe { Record::<K, V>::from_ptr(cache.log.get(address)) };
            // SAFETY: freshly allocated and unpublished.
            let guard = unsafe { ReservationGuard::new(record, size) };
            // SAFETY: freshly allocated and unpublished; `ctx` writes a complete
            // key and `value` holds `value_size` initialized bytes in a disjoint buffer.
            unsafe {
                let mut value_slot = record.initialize_key(ctx, value_size);
                std::ptr::copy_nonoverlapping(
                    value.cast::<u8>(),
                    value_slot.as_mut_ptr().cast::<u8>(),
                    value_size as usize,
                );
                record.publish(RecordInfo::new_cached(previous, true));
            }
            guard.disarm();
            let slot = if expected == Address::INVALID {
                self.index.find_or_create(hash)
            } else {
                let Some(slot) = self.index.find(hash) else {
                    record.set_invalid();
                    return false;
                };
                slot
            };
            if slot.entry.address() == expected && slot.try_update(address.to_read_cache()) {
                true
            } else {
                record.set_invalid();
                false
            }
        })();
        #[cfg(feature = "stats")]
        if collect {
            cache.stats.record_try_insert(ok);
        }
        ok
    }

    /// Points every index entry that refers to a cache record in
    /// `[from, to)` back at the log (FASTER `ReadCache::Evict`). Runs before
    /// the cache head passes `to`; concurrent callers wait for each other.
    #[cold]
    fn evict_cached(&self, from: Address, to: Address) {
        let cache = self.cache();
        let mut evicted = cache
            .evicted_to
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        debug_assert!(*evicted >= from);
        let page_size = cache.log.page_size() as usize;
        let mut address = *evicted;
        while address < to {
            let page = address.page();
            let page_end = if page == to.page() {
                to.offset() as usize
            } else {
                page_size
            };
            let base_ptr = cache.log.get(Address::new(page, 0));
            let mut offset = address.offset() as usize;
            while offset < page_end {
                // SAFETY: the cache head has not passed `to` yet, `base_ptr` is
                // page-aligned, and `offset` stays aligned to `RECORD_ALIGN`.
                match unsafe { decode_raw_frame::<K, V>(base_ptr, page_end, &mut offset) } {
                    RawFrameStep::Skip { .. } => continue,
                    RawFrameStep::Record {
                        offset: rec_offset,
                        info,
                        record,
                        ..
                    } => {
                        #[cfg(feature = "stats")]
                        cache.stats.record_evicted(info.invalid());
                        // Invalid records may still be linked (a writer invalidates
                        // before its own update), so unlink them as well.
                        // SAFETY: records below the read-only boundary are complete.
                        let key_hash = unsafe { K::hash_ptr(record.key_ptr()) };
                        if let Some(mut slot) = self.index.find(key_hash) {
                            let linked = Address::new(page, rec_offset as u64).to_read_cache();
                            while slot.entry.address() == linked {
                                let unlinked = if info.previous() == Address::INVALID {
                                    slot.try_clear()
                                } else {
                                    slot.try_update(info.previous())
                                };
                                if unlinked {
                                    break;
                                }
                                slot = slot.reload();
                            }
                        }
                    }
                    RawFrameStep::EndOfPage { .. } | RawFrameStep::Corruption => break,
                }
            }
            address = Address::new(page + 1, 0);
        }
        *evicted = (*evicted).max(to);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::device::{DeviceOptions, NullDevice};
    use crate::log::LogConfig;
    use crate::store::StoreConfig;
    use crate::types::guid::Guid;
    use crate::types::kv::{KeyContext, UpsertContext, ValueSlot};
    use crate::{DeleteContext, DeleteOptions};
    use std::sync::{Arc, Mutex};

    struct LargeValue([u64; 1024]);
    // SAFETY: the integer array accepts every bit pattern and has a fixed,
    // resource-free allocation. Initialization writes the complete array.
    unsafe impl Value for LargeValue {
        fn initialize_empty(slot: ValueSlot<'_, Self>) {
            slot.write(Self([0; 1024]));
        }
    }
    #[derive(Clone)]
    struct Put(u64);
    // SAFETY: the context owns a complete, stable integer key.
    unsafe impl KeyContext<u64> for Put {
        fn key(&self) -> &u64 {
            &self.0
        }
    }
    // SAFETY: each slot receives a complete fixed-size array; shared values
    // are never mutated in place.
    unsafe impl UpsertContext<u64, LargeValue> for Put {
        fn put(&mut self, slot: ValueSlot<'_, LargeValue>) {
            slot.write(LargeValue([7; 1024]));
        }
        fn put_atomic(&mut self, _: &LargeValue) -> bool {
            false
        }
    }
    // SAFETY: LargeValue initializes the complete fixed-size tombstone.
    unsafe impl DeleteContext<u64> for Put {}

    #[test]
    fn record_larger_than_cache_page_skips_insertion() {
        let store = FasterKv::with_read_cache(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 14,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                pre_allocate: true,
            },
        );
        let mut session = store.start_session_with_guid(Guid(1));
        assert_eq!(session.upsert(&mut Put(0), 0), Status::Ok);
        let address = store.inner.index.find(0u64.hash()).unwrap().entry.address();
        let record = store.inner.record(address);
        assert!(!store.inner.insert_cached(address, &record, false));
        assert_eq!(
            store.inner.index.find(0u64.hash()).unwrap().entry.address(),
            address
        );
        // SAFETY: the session protects the complete, unchanged record.
        assert_eq!(unsafe { record.value() }.0, [7; 1024]);
        assert_eq!(session.upsert(&mut Put(0), 1), Status::Ok);
        let replacement = store.inner.index.find(0u64.hash()).unwrap().entry.address();
        assert!(replacement > address);
        let value = LargeValue([9; 1024]);
        // SAFETY: the initialized array and the protecting session outlive insertion.
        assert!(!unsafe {
            store.inner.insert_cold_cached(
                &Put(0),
                &value,
                replacement,
                store.safe_read_only_address(),
            )
        });
        assert_eq!(
            store.inner.index.find(0u64.hash()).unwrap().entry.address(),
            replacement
        );
        let force = DeleteOptions {
            force_tombstone: true,
        };
        assert_eq!(session.delete_with_options(&Put(1), 2, force), Status::Ok);
        let deleted = store.inner.index.find(1u64.hash()).unwrap().entry.address();
        let tombstone = store.inner.record(deleted);
        assert!(tombstone.info().tombstone());
        // SAFETY: the session protects the freshly initialized tombstone.
        assert_eq!(unsafe { tombstone.value() }.0, [0; 1024]);
    }

    #[derive(Clone)]
    struct Scalar {
        key: u64,
        value: u64,
    }
    // SAFETY: owns a complete, fixed-size integer key.
    unsafe impl KeyContext<u64> for Scalar {
        fn key(&self) -> &u64 {
            &self.key
        }
    }
    impl ReadContext<u64, u64> for Scalar {
        fn get(&mut self, value: &u64) {
            self.value = *value;
        }
    }

    #[test]
    fn cold_cached_record_supports_copy_to_tail_guard_and_clear_on_evict() {
        let store = FasterKv::<u64, u64>::with_read_cache(
            StoreConfig {
                index_buckets: 256,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                pre_allocate: true,
            },
        );
        let mut session = store.start_session_with_guid(Guid(1));
        let safe_ro = store.inner.hlog.safe_read_only();
        // Reject when begin > orig_safe_read_only.
        let val = 99u64;
        // SAFETY: `val` is an initialized local `u64` and `session` protects the epoch.
        assert!(!unsafe {
            store.inner.insert_cold_cached(
                &Scalar { key: 0, value: 0 },
                &val,
                Address::INVALID,
                Address::INVALID,
            )
        });
        assert!(store.inner.index.find(0u64.hash()).is_none());

        // Insert cold-cached key 0 with `previous == Address::INVALID`.
        // SAFETY: `val` is an initialized local `u64` and `session` protects the epoch.
        assert!(unsafe {
            store.inner.insert_cold_cached(
                &Scalar { key: 0, value: 0 },
                &val,
                Address::INVALID,
                safe_ro,
            )
        });
        let first_rc = store.inner.index.find(0u64.hash()).unwrap().entry.address();
        assert!(first_rc.in_read_cache());
        let first_info = store.inner.cache_record(first_rc).info();
        assert!(first_info.in_cold_hlog());
        assert_eq!(first_info.previous(), Address::INVALID);

        let mut req = Scalar { key: 0, value: 0 };
        assert_eq!(session.read(&mut req, 1), Status::Ok);
        assert_eq!(req.value, 99);

        // Fill cache until key 0 falls into the cache's read-only region, then read to trigger CopyToTail.
        let mut next_key = 1u64;
        while first_rc.read_cache_address() >= store.inner.cache().log.read_only.load() {
            let v = next_key + 1000;
            // SAFETY: `v` is an initialized local `u64` and `session` protects the epoch.
            let _ = unsafe {
                store.inner.insert_cold_cached(
                    &Scalar {
                        key: next_key,
                        value: 0,
                    },
                    &v,
                    Address::INVALID,
                    safe_ro,
                )
            };
            session.refresh();
            next_key += 1;
        }
        req.value = 0;
        assert_eq!(session.read(&mut req, 2), Status::Ok);
        assert_eq!(req.value, 99);
        let copied_rc = store.inner.index.find(0u64.hash()).unwrap().entry.address();
        assert!(copied_rc.in_read_cache());
        assert_ne!(copied_rc, first_rc);
        let copied_info = store.inner.cache_record(copied_rc).info();
        assert!(copied_info.in_cold_hlog());
        assert_eq!(copied_info.previous(), Address::INVALID);

        // Continue filling cache to evict key 1; verify its slot is cleared to unused (not Address::INVALID).
        let evicted_key = 1u64;
        let evicted_rc = store
            .inner
            .index
            .find(evicted_key.hash())
            .unwrap()
            .entry
            .address();
        while evicted_rc.read_cache_address() >= store.inner.cache().log.head.load() {
            let v = next_key + 1000;
            // SAFETY: `v` is an initialized local `u64` and `session` protects the epoch.
            let _ = unsafe {
                store.inner.insert_cold_cached(
                    &Scalar {
                        key: next_key,
                        value: 0,
                    },
                    &v,
                    Address::INVALID,
                    safe_ro,
                )
            };
            session.refresh();
            next_key += 1;
        }
        assert!(store.inner.index.find(evicted_key.hash()).is_none());
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    struct CollidingKey(u64);
    // SAFETY: fixed-size integer key with stable byte layout and deterministic hash.
    unsafe impl Key for CollidingKey {
        fn hash(&self) -> u64 {
            // Keys 1 and 2 share bucket and tag; key 0 uses a distinct tag.
            if self.0 == 0 {
                0x0001_0000_0000_0000
            } else {
                0x0002_0000_0000_0001
            }
        }
    }
    #[derive(Clone)]
    struct CollidingOp {
        key: CollidingKey,
        value: u64,
    }
    // SAFETY: owns a complete fixed-size CollidingKey.
    unsafe impl KeyContext<CollidingKey> for CollidingOp {
        fn key(&self) -> &CollidingKey {
            &self.key
        }
    }
    impl ReadContext<CollidingKey, u64> for CollidingOp {
        fn get(&mut self, value: &u64) {
            self.value = *value;
        }
    }
    // SAFETY: initializes fixed-size u64 value and declines in-place mutation.
    unsafe impl UpsertContext<CollidingKey, u64> for CollidingOp {
        fn put(&mut self, slot: ValueSlot<'_, u64>) {
            slot.write(self.value);
        }
        fn put_atomic(&mut self, _: &u64) -> bool {
            false
        }
    }

    fn colliding_store() -> FasterKv<CollidingKey, u64> {
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        FasterKv::with_read_cache(
            StoreConfig {
                index_buckets: 2,
                log,
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log,
                pre_allocate: true,
            },
        )
    }

    #[test]
    fn cold_cache_drops_a_truncated_hot_chain_on_insert_and_copy_to_tail() {
        for truncate_first in [true, false] {
            let store = colliding_store();
            let mut session = store.start_session_with_guid(Guid(1));
            let mut hot = CollidingOp {
                key: CollidingKey(2),
                value: 22,
            };
            let mut cold = CollidingOp {
                key: CollidingKey(1),
                value: 0,
            };
            assert_eq!(session.upsert(&mut hot, 1), Status::Ok);
            let head = || {
                store
                    .inner
                    .index
                    .find(CollidingKey(2).hash())
                    .unwrap()
                    .entry
                    .address()
            };
            let previous = head();
            let tail = store.tail_address();
            store.shift_read_only_to(tail);
            session.refresh();
            assert_eq!(store.safe_read_only_address(), tail);
            if truncate_first {
                assert!(store.advance_begin_monotonic(tail));
            }
            let value = 11u64;
            // SAFETY: the session protects the hot chain and value is a live u64.
            assert!(unsafe {
                store
                    .inner
                    .insert_cold_cached(&cold, &value, previous, tail)
            });
            let first = head();
            assert!(first.in_read_cache());
            if !truncate_first {
                assert_eq!(store.inner.skip_read_cache(first), previous);
                assert!(store.advance_begin_monotonic(tail));
                let log = &store.inner.cache().log;
                assert!(log.read_only.monotonic_update(log.tail()));
            }
            assert_eq!(session.read(&mut cold, 2), Status::Ok);
            assert_eq!(cold.value, 11);
            let cached = head();
            assert!(cached.in_read_cache());
            assert_eq!(cached == first, truncate_first);
            assert!(store.inner.cache_record(cached).info().in_cold_hlog());
            assert_eq!(store.inner.skip_read_cache(cached), Address::INVALID);
            assert_eq!(session.read(&mut hot, 3), Status::NotFound);
        }
    }

    #[test]
    fn grow_index_drops_cold_only_and_preserves_colliding_hot_entries() {
        let store = colliding_store();
        let mut session = store.start_session_with_guid(Guid(1));
        // Upsert hot key 2.
        let mut hot_op = CollidingOp {
            key: CollidingKey(2),
            value: 111,
        };
        assert_eq!(session.upsert(&mut hot_op, 1), Status::Ok);
        hot_op.value = 222;
        assert_eq!(session.upsert(&mut hot_op, 2), Status::Ok);
        let h2 = store
            .inner
            .index
            .find(CollidingKey(2).hash())
            .unwrap()
            .entry
            .address();
        assert!(!h2.in_read_cache());

        let safe_ro = store.inner.hlog.safe_read_only();
        let mut cold_only_val = 10u64;
        let mut colliding_cold_val = 111u64;
        // SAFETY: local initialized u64 values with valid mutable provenance; session protects epoch.
        assert!(unsafe {
            store.inner.insert_cold_cached(
                &CollidingOp {
                    key: CollidingKey(0),
                    value: 0,
                },
                &mut cold_only_val as *mut u64,
                Address::INVALID,
                safe_ro,
            )
        });
        // SAFETY: local initialized u64 value with valid mutable provenance; session protects epoch.
        assert!(unsafe {
            store.inner.insert_cold_cached(
                &CollidingOp {
                    key: CollidingKey(1),
                    value: 0,
                },
                &mut colliding_cold_val as *mut u64,
                h2,
                safe_ro,
            )
        });
        assert!(
            store
                .inner
                .index
                .find(CollidingKey(0).hash())
                .unwrap()
                .entry
                .address()
                .in_read_cache()
        );
        assert!(
            store
                .inner
                .index
                .find(CollidingKey(1).hash())
                .unwrap()
                .entry
                .address()
                .in_read_cache()
        );

        assert!(store.grow_index(None));
        assert!(session.complete_pending(true));
        assert_eq!(store.inner.index.buckets(), 4);
        // Cold-only cached entry was dropped cleanly on grow.
        assert!(store.inner.index.find(CollidingKey(0).hash()).is_none());
        // Colliding hot chain was preserved with read-cache entry unlinked back to h2.
        let after_grow = store
            .inner
            .index
            .find(CollidingKey(2).hash())
            .unwrap()
            .entry
            .address();
        assert_eq!(after_grow, h2);
        let mut read_hot = CollidingOp {
            key: CollidingKey(2),
            value: 0,
        };
        assert_eq!(session.read(&mut read_hot, 3), Status::Ok);
        assert_eq!(read_hot.value, 222);
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct OddValue([u8; 13]);
    // SAFETY: fixed 13-byte byte array accepts all bit patterns and has no Drop.
    unsafe impl Value for OddValue {
        fn initialize_empty(slot: ValueSlot<'_, Self>) {
            slot.write(Self([0; 13]));
        }
    }
    #[derive(Clone)]
    struct OddRead {
        key: u64,
        out: OddValue,
    }
    // SAFETY: owns a complete fixed-size u64 key.
    unsafe impl KeyContext<u64> for OddRead {
        fn key(&self) -> &u64 {
            &self.key
        }
    }
    impl ReadContext<u64, OddValue> for OddRead {
        fn get(&mut self, value: &OddValue) {
            self.out = *value;
        }
    }
    // SAFETY: OddValue initializes the complete 13-byte tombstone.
    unsafe impl DeleteContext<u64> for OddRead {}

    #[test]
    fn insert_cold_cached_handles_non_multiple_of_8_value_size() {
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let store = FasterKv::<u64, OddValue>::with_read_cache(
            StoreConfig {
                index_buckets: 16,
                log,
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log,
                pre_allocate: true,
            },
        );
        let mut session = store.start_session_with_guid(Guid(1));
        let expected = OddValue([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
        // Mirror ColdCacheRead::get_from_log: 2 u64 words with 3 uninitialized tail bytes.
        let mut words = [std::mem::MaybeUninit::<u64>::uninit(); 2];
        // SAFETY: `expected` is 13 initialized bytes and `words` has 16 bytes; disjoint.
        unsafe {
            std::ptr::copy_nonoverlapping(
                (&expected as *const OddValue).cast::<u8>(),
                words.as_mut_ptr().cast::<u8>(),
                size_of::<OddValue>(),
            );
        }
        let safe_ro = store.inner.hlog.safe_read_only();
        let mut req = OddRead {
            key: 7,
            out: OddValue([0; 13]),
        };
        // SAFETY: `words` holds an aligned, initialized 13-byte `OddValue` with
        // mutable provenance; `session` protects the epoch.
        assert!(unsafe {
            store.inner.insert_cold_cached(
                &req,
                words.as_mut_ptr().cast::<OddValue>(),
                Address::INVALID,
                safe_ro,
            )
        });
        assert_eq!(session.read(&mut req, 1), Status::Ok);
        assert_eq!(req.out, expected);
        let force = DeleteOptions {
            force_tombstone: true,
        };
        assert_eq!(session.delete_with_options(&req, 2, force), Status::Ok);
        assert_eq!(session.read(&mut req, 3), Status::NotFound);
        let address = store
            .inner
            .index
            .find(req.key.hash())
            .unwrap()
            .entry
            .address();
        assert!(!address.in_read_cache());
        let record = store.inner.record(address);
        assert!(record.info().tombstone());
        // SAFETY: the session protects the freshly initialized tombstone.
        assert_eq!(unsafe { record.value() }.0, [0; 13]);
    }

    #[test]
    fn read_cache_respects_pre_allocate_flag() {
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        };
        let lazy = FasterKv::<u64, u64>::with_read_cache(
            StoreConfig {
                index_buckets: 16,
                device: DeviceOptions {
                    pre_allocate: false,
                    ..Default::default()
                },
                log,
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log,
                pre_allocate: false,
            },
        );
        assert_eq!(lazy.inner.hlog.allocated_frames(), 2);
        assert_eq!(lazy.inner.cache().log.allocated_frames(), 2);

        let eager = FasterKv::<u64, u64>::with_read_cache(
            StoreConfig {
                index_buckets: 16,
                device: DeviceOptions {
                    pre_allocate: true,
                    ..Default::default()
                },
                log,
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log,
                pre_allocate: true,
            },
        );
        assert_eq!(eager.inner.hlog.allocated_frames(), 8);
        assert_eq!(eager.inner.cache().log.allocated_frames(), 8);
    }

    #[cfg(feature = "stats")]
    #[test]
    fn read_cache_stats_track_insert_read_copy_to_tail_evict_and_toggle() {
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let store = FasterKv::<u64, u64>::with_read_cache(
            StoreConfig {
                index_buckets: 256,
                log,
                ..Default::default()
            },
            Arc::new(NullDevice),
            ReadCacheConfig {
                log,
                pre_allocate: true,
            },
        );
        let mut session = store.start_session_with_guid(Guid(1));
        let safe_ro = store.inner.hlog.safe_read_only();
        let val = 99u64;

        // Failed try_insert (begin > orig_safe_read_only).
        // SAFETY: `val` is initialized and `session` protects the epoch.
        assert!(!unsafe {
            store.inner.insert_cold_cached(
                &Scalar { key: 0, value: 0 },
                &val,
                Address::INVALID,
                Address::INVALID,
            )
        });
        // Successful try_insert.
        // SAFETY: `val` is initialized and `session` protects the epoch.
        assert!(unsafe {
            store.inner.insert_cold_cached(
                &Scalar { key: 0, value: 0 },
                &val,
                Address::INVALID,
                safe_ro,
            )
        });
        let s = store.inner.cache().stats();
        assert_eq!(s.try_insert_calls, 2);
        assert_eq!(s.try_insert_success_count, 1);

        // Read hit without copy-to-tail.
        let mut req = Scalar { key: 0, value: 0 };
        assert_eq!(session.read(&mut req, 1), Status::Ok);
        let s = store.inner.cache().stats();
        assert_eq!(s.read_calls, 1);
        assert_eq!(s.read_success_count, 1);
        assert_eq!(s.read_copy_to_tail_calls, 0);

        // Advance cache until key 0 is in read-only region and triggers copy-to-tail + eviction.
        let first_rc = store.inner.index.find(0u64.hash()).unwrap().entry.address();
        let mut next_key = 1u64;
        while first_rc.read_cache_address() >= store.inner.cache().log.read_only.load() {
            let v = next_key + 1000;
            // SAFETY: `v` is initialized and `session` protects the epoch.
            let _ = unsafe {
                store.inner.insert_cold_cached(
                    &Scalar {
                        key: next_key,
                        value: 0,
                    },
                    &v,
                    Address::INVALID,
                    safe_ro,
                )
            };
            session.refresh();
            next_key += 1;
        }
        assert_eq!(session.read(&mut req, 2), Status::Ok);
        let s = store.inner.cache().stats();
        assert_eq!(s.read_calls, 2);
        assert_eq!(s.read_success_count, 2);
        assert_eq!(s.read_copy_to_tail_calls, 1);
        assert_eq!(s.read_copy_to_tail_success_count, 1);

        // Trigger eviction by continuing to fill cache.
        while store.inner.cache().stats().evicted_records_count == 0 {
            let v = next_key + 1000;
            // SAFETY: `v` is initialized and `session` protects the epoch.
            let _ = unsafe {
                store.inner.insert_cold_cached(
                    &Scalar {
                        key: next_key,
                        value: 0,
                    },
                    &v,
                    Address::INVALID,
                    safe_ro,
                )
            };
            session.refresh();
            next_key += 1;
        }
        let s = store.inner.cache().stats();
        assert!(s.evicted_records_count > 0);
        assert!(s.evicted_records_invalid <= s.evicted_records_count);
        assert!(s.try_insert_success_count <= s.try_insert_calls);

        // Toggle off & reset.
        store.inner.cache().disable_stats_collection();
        store.inner.cache().reset_stats();
        assert_eq!(session.read(&mut req, 3), Status::Ok);
        assert_eq!(
            store.inner.cache().stats(),
            crate::stats::ReadCacheStats::default()
        );
        store.inner.cache().enable_stats_collection();
    }

    #[test]
    fn evict_cached_skips_unwind_skip_record_and_unlinks_following_entries() {
        struct PanicKeyCtx {
            key: u64,
            panic_write: bool,
        }
        // SAFETY: `key` is a complete fixed-size `u64` when not unwinding.
        unsafe impl KeyContext<u64> for PanicKeyCtx {
            fn key(&self) -> &u64 {
                &self.key
            }
            unsafe fn write_key(&self, dst: *mut u64) {
                if self.panic_write {
                    panic!("intentional read-cache write_key panic");
                }
                // SAFETY: `dst` points to an aligned, exclusive `u64` slot.
                unsafe { dst.write(self.key) };
            }
        }

        let store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 64,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            read_cache: Some(ReadCacheConfig {
                pre_allocate: false,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
            }),
            ..StoreConfig::default()
        });
        let mut session = store.start_session_with_guid(Guid(1));
        let safe_ro = store.safe_read_only_address();

        // 1. Insert a skip record at the very beginning of cache page 0 via unwind.
        let v0 = 100u64;
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // SAFETY: `v0` is initialized and `session` protects the epoch.
            unsafe {
                store.inner.insert_cold_cached(
                    &PanicKeyCtx {
                        key: 1,
                        panic_write: true,
                    },
                    &v0,
                    Address::INVALID,
                    safe_ro,
                )
            }
        }));
        assert!(res.is_err());

        // 2. Insert a live cached record (key 2) immediately AFTER the skip record on page 0.
        let v2 = 200u64;
        // SAFETY: `v2` is initialized and `session` protects the epoch.
        assert!(unsafe {
            store.inner.insert_cold_cached(
                &PanicKeyCtx {
                    key: 2,
                    panic_write: false,
                },
                &v2,
                Address::INVALID,
                safe_ro,
            )
        });
        assert!(
            store
                .inner
                .index
                .find(2u64.hash())
                .unwrap()
                .entry
                .address()
                .in_read_cache()
        );

        // 3. Fill the read cache until `head` advances past page 0, forcing `evict_cached`
        // to walk past the skip record and unlink key 2.
        let mut next_key = 10u64;
        while store.inner.cache().log.head.load() < Address::new(1, 0) {
            let v = next_key;
            // SAFETY: `v` is initialized and `session` protects the epoch.
            let _ = unsafe {
                store.inner.insert_cold_cached(
                    &PanicKeyCtx {
                        key: next_key,
                        panic_write: false,
                    },
                    &v,
                    Address::INVALID,
                    safe_ro,
                )
            };
            session.refresh();
            next_key += 1;
        }
        assert!(store.inner.cache().log.head.load() >= Address::new(1, 0));
        // Key 2 lived AFTER the skip record on page 0 and MUST have been unlinked!
        assert!(
            store
                .inner
                .index
                .find(2u64.hash())
                .is_none_or(|slot| !slot.entry.address().in_read_cache()),
            "evict_cached must skip over skip record and unlink subsequent live cache entries"
        );
    }

    #[test]
    fn read_cache_max_page_exhaustion_skips_insertion_without_panicking() {
        use crate::device::{Device, ReadCallback, WriteCallback};
        use std::cell::Cell;
        use std::rc::Rc;

        #[derive(Default)]
        struct MemDevice(Mutex<Vec<u8>>);
        impl Device for MemDevice {
            unsafe fn write_async(
                &self,
                offset: u64,
                data: *const u8,
                len: usize,
                done: WriteCallback,
            ) {
                // SAFETY: caller guarantees `data..data + len` is valid until `done` runs.
                let bytes = unsafe { std::slice::from_raw_parts(data, len) };
                let mut buf = self.0.lock().unwrap();
                let end = offset as usize + len;
                if buf.len() < end {
                    buf.resize(end, 0);
                }
                buf[offset as usize..end].copy_from_slice(bytes);
                done(Ok(()));
            }

            fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
                let buf = self.0.lock().unwrap();
                let start = offset as usize;
                let mut out = vec![0u8; len];
                if start < buf.len() {
                    let avail = (buf.len() - start).min(len);
                    out[..avail].copy_from_slice(&buf[start..start + avail]);
                }
                done(Ok(out));
            }
        }

        #[derive(Clone)]
        struct Op {
            key: u64,
            value: u64,
            done: Rc<Cell<Option<(Status, u64)>>>,
        }
        impl Op {
            fn new(key: u64, value: u64) -> Self {
                Self {
                    key,
                    value,
                    done: Rc::default(),
                }
            }
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for Op {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, u64> for Op {
            fn get(&mut self, value: &u64) {
                self.value = *value;
            }
            fn on_complete(&mut self, status: Status) {
                self.done.set(Some((status, self.value)));
            }
        }
        // SAFETY: writes a complete u64 value.
        unsafe impl UpsertContext<u64, u64> for Op {
            fn put(&mut self, slot: ValueSlot<'_, u64>) {
                slot.write(self.value);
            }
            fn put_atomic(&mut self, _: &u64) -> bool {
                false
            }
        }

        let store = FasterKv::<u64, u64>::with_read_cache(
            StoreConfig {
                index_buckets: 256,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(MemDevice::default()),
            ReadCacheConfig {
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                pre_allocate: false,
            },
        );
        // Position the read-cache log right on `Address::MAX_PAGE`.
        store
            .inner
            .cache()
            .log
            .set_tail_page_for_test(Address::MAX_PAGE);

        let mut session = store.start_session();
        for k in 1..=1200u64 {
            let mut op = Op::new(k, k * 7);
            assert_eq!(session.upsert(&mut op, k), Status::Ok);
        }
        assert_eq!(session.upsert(&mut Op::new(1200, 8400), 1201), Status::Ok);
        assert!(session.complete_pending(true));
        assert!(store.head_address() > Address::new(1, 0));

        let mut pending = 0;
        for k in 1..=1200u64 {
            let mut op = Op::new(k, 0);
            let status = session.read(&mut op, 1201 + k);
            let got = match status {
                Status::Ok => op.value,
                Status::Pending => {
                    pending += 1;
                    assert!(session.complete_pending(true));
                    let (st, val) = op.done.take().expect("pending read completed");
                    assert_eq!(st, Status::Ok);
                    val
                }
                other => panic!("unexpected read status for key {k}: {other:?}"),
            };
            assert_eq!(got, k * 7);
        }
        // Cache tail stays strictly within Address::MAX with bit 47 clear.
        let cache_tail = store.inner.cache().log.tail();
        assert!(pending > 4096 / 24);
        assert!(cache_tail.offset() >= 4096 - 24);
        assert_eq!(cache_tail.page(), Address::MAX_PAGE);
        assert!(!cache_tail.in_read_cache());
        assert!(cache_tail <= Address::MAX);
    }
}
