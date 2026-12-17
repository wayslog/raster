use super::*;
#[cfg(not(miri))]
use crate::device::ReadChunkCallback;
use crate::device::{Device, DeviceOptions, ReadCallback, WriteCallback};
use crate::log::LogConfig;
use crate::store::{FasterKv, StoreConfig};
use crate::types::guid::Guid;
use std::sync::Arc;

#[derive(Default)]
#[cfg(not(miri))]
struct Deferred(Mutex<Option<ReadCallback>>);

#[cfg(not(miri))]
impl Device for Deferred {
    fn is_direct(&self) -> bool {
        true
    }

    unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, _: WriteCallback) {
        unreachable!()
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        assert_eq!(offset, (1 << 22) + (128 << 10));
        assert_eq!(len, 128 << 10);
        assert!(self.0.lock().unwrap().replace(done).is_none());
    }
}

#[derive(Default)]
struct Reads(Mutex<Vec<(u64, usize)>>);

impl Device for Reads {
    fn is_direct(&self) -> bool {
        true
    }

    unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, _: WriteCallback) {
        unreachable!()
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        self.0.lock().unwrap().push((offset, len));
        done(Ok(vec![0; len]));
    }
}
#[test]
fn cold_cache_copies_requested_bytes_and_keeps_device_reads_sector_aligned() {
    let device = Arc::new(Reads::default());
    let store = FasterKv::<u64, [u8; 512]>::with_device_cold_index_store(
        StoreConfig {
            index_buckets: 8,
            max_sessions: 1,
            log: LogConfig {
                page_bits: 16,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            device: DeviceOptions {
                direct: true,
                pre_allocate: false,
                ..Default::default()
            },
            ..Default::default()
        },
        device.clone(),
    );
    let mut session = store.start_session_with_guid(Guid(1));
    session.store.hlog.head.store(Address::new(1, 0));
    let address = Address::new(0, 64);
    let mut read = |id, len| {
        session.issue_guarded(id, address, len);
        let (completed, disk) = session.responses.lock().unwrap().pop().unwrap();
        assert_eq!(completed, id);
        disk.unwrap().len
    };
    assert_eq!(read(1, 528), 960);
    assert_eq!(read(2, 528), 528);
    assert_eq!(read(3, 832), 832);
    assert_eq!(*device.0.lock().unwrap(), [(0, 1024)]);
    assert_eq!(store.pending_ios(), 0);
}

#[cfg(not(miri))]
#[test]
fn strided_reads_submit_demand_before_two_predictions() {
    let device = Arc::new(Reads::default());
    let store = FasterKv::<u64, [u8; 304]>::with_device_cold_index_store(
        StoreConfig {
            index_buckets: 8,
            max_sessions: 1,
            log: LogConfig {
                page_bits: 22,
                memory_pages: 64,
                mutable_fraction: 0.5,
            },
            device: DeviceOptions {
                direct: true,
                pre_allocate: false,
                ..Default::default()
            },
            ..Default::default()
        },
        device.clone(),
    );
    let mut session = store.start_session_with_guid(Guid(1));
    session.store.hlog.head.store(Address::new(2, 0));
    let page = 1 << 22;
    let step = 320 * 80;
    session.read_pattern.observe(page, true);
    session.read_pattern.observe(page + step, true);
    session.issue_guarded(1, Address::new(1, 2 * step), 320);
    assert_eq!(
        *device.0.lock().unwrap(),
        [2, 3, 4].map(|i| (page + i * step, 512))
    );
    assert_eq!(store.pending_ios(), 0);
}

#[cfg(not(miri))]
type PageRequest = (u64, usize, usize, ReadChunkCallback);
#[derive(Default)]
#[cfg(not(miri))]
struct PageReads(Mutex<Vec<PageRequest>>);

#[cfg(not(miri))]
impl Device for PageReads {
    fn is_direct(&self) -> bool {
        true
    }

    unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, _: WriteCallback) {
        unreachable!()
    }

    fn read_async(&self, _: u64, _: usize, _: ReadCallback) {
        unreachable!()
    }
    fn read_chunks_async(&self, offset: u64, len: usize, chunk: usize, done: ReadChunkCallback) {
        self.0.lock().unwrap().push((offset, len, chunk, done));
    }
}

#[cfg(not(miri))]
fn recovered_index(page_bits: u32, limit: usize) -> (FasterKv<u64, [u8; 304]>, Arc<PageReads>) {
    let mut sample = vec![0; 128 << 10];
    for row in sample.as_chunks_mut::<320>().0 {
        row[64] = 1;
    }
    let device = Arc::new(PageReads::default());
    let mut store = FasterKv::<u64, [u8; 304]>::with_device_cold_index_store(
        StoreConfig {
            index_buckets: 8,
            max_sessions: 2,
            log: LogConfig {
                page_bits,
                memory_pages: 1 << (28 - page_bits),
                mutable_fraction: 0.5,
            },
            device: DeviceOptions {
                max_pending_ios: limit,
                direct: true,
                pre_allocate: false,
                ..Default::default()
            },
            ..Default::default()
        },
        device.clone(),
    );
    let core = store.core_mut();
    let cache = Arc::get_mut(core.cold_blocks.as_mut().unwrap()).unwrap();
    cache.restore_index(core.hlog.begin.load(), 8, &sample);
    core.hlog.head.store(Address::new(8, 0));
    (store, device)
}

#[cfg(not(miri))]
#[test]
fn shared_recovered_reads_keep_one_leading_window_after_the_reserved_prefix() {
    for bits in 23..=Address::OFFSET_BITS {
        let (store, device) = recovered_index(bits, 0);
        #[cfg(feature = "stats")]
        store.core().stats.set_enabled(false);
        let mut session = store.start_session_with_guid(Guid(1));
        session.issue_guarded(0, Address::new(0, 64), 320);
        let requests = std::mem::take(&mut *device.0.lock().unwrap());
        assert_eq!(requests.len(), 4);
        let mut next = 0;
        for ((offset, len, chunk, mut done), count) in requests.into_iter().zip([1, 5, 5, 5]) {
            assert_eq!(offset, next);
            assert_eq!(chunk, 1 << (bits - 4));
            assert_eq!(offset % (128 << 10), 0);
            assert_eq!(len, count * chunk);
            next += len as u64;
            done(Err(std::io::Error::other("read failed")));
        }
        assert_eq!(next, 1 << bits);
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(store.pending_index_floor(), Address::MAX);
        assert_eq!(session.responses.lock().unwrap().len(), 1);
    }
}

#[cfg(not(miri))]
#[test]
fn shared_recovered_reads_join_reserved_page_rows_in_both_completion_orders() {
    let mut bytes = vec![0; 1 << 23];
    for (i, row) in bytes[64..].as_chunks_mut::<320>().0.iter_mut().enumerate() {
        row[8..16].copy_from_slice(&(i as u64).to_ne_bytes());
        row[64..72].copy_from_slice(&(i as u64 + 1).to_ne_bytes());
    }
    let cuts = [1, 6, 11].map(|i| i << 19);
    let rows = cuts.map(|cut| 64 + (cut - 64) / 320 * 320);
    for row in rows {
        bytes[row + 312..row + 320].copy_from_slice(&17_u64.to_ne_bytes());
    }
    for (reverse, fail) in [(false, false), (true, false), (true, true)] {
        let (store, device) = recovered_index(23, 0);
        #[cfg(feature = "stats")]
        store.core().stats.set_enabled(false);
        let mut session = store.start_session_with_guid(Guid(1));
        let addr = |row: usize| Address::new(0, row as u64);
        session.issue_guarded(0, addr(rows[1]), 320);
        let mut requests = std::mem::take(&mut *device.0.lock().unwrap());
        assert_eq!(requests.len(), 4);
        if reverse {
            requests.reverse();
        }
        for (offset, len, chunk, mut done) in requests {
            let start = offset as usize;
            for at in (start..start + len).step_by(chunk) {
                if fail && at == 0 {
                    done(Err(std::io::Error::other("read failed")));
                } else {
                    done(Ok(&bytes[at..at + chunk]));
                }
            }
        }
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(store.pending_index_floor(), Address::MAX);
        let mut responses = session.responses.lock().unwrap();
        assert_eq!(responses.len(), 1);
        let (id, result) = responses.pop().unwrap();
        assert_eq!(id, 0);
        let cache = store.core().cold_blocks.as_ref().unwrap();
        if fail {
            assert!(result.is_none());
            assert!(cache.needs_index_page(addr(rows[1]), addr(64)));
            assert!(cache.find_index(addr(rows[1]), 320, 64).is_none());
            continue;
        }
        let record = result.unwrap();
        assert_eq!(record.address, addr(rows[1]));
        assert_eq!(record.len, (rows[1] + 320).next_multiple_of(512) - rows[1]);
        for row in rows {
            for at in [row - 320, row, row + 320] {
                let hit = cache.find_index(addr(at), 320, 64).unwrap();
                assert_eq!(hit.as_slice(), &bytes[at..at + 320]);
            }
        }
    }
}

#[cfg(not(miri))]
#[test]
fn shared_recovered_reads_respect_demand_and_prefetch_limits() {
    for (limit, expected) in [(3, 2), (4, 3), (5, 4), (128, 8), (0, 8)] {
        let (store, device) = recovered_index(23, limit);

        {
            #[cfg(feature = "stats")]
            store.core().stats.set_enabled(false);
            let mut session = store.start_session_with_guid(Guid(1));
            session.issue_guarded(0, Address::new(1, 320), 320);
            let streams = if limit == 0 || limit >= 8 { 4 } else { 1 };
            let requests = std::mem::take(&mut *device.0.lock().unwrap());
            assert_eq!(requests.len(), streams);
            assert_eq!(store.pending_ios(), streams);
            let mut next = 1 << 23;
            for (offset, len, chunk, mut done) in requests {
                assert_eq!(offset, next);
                assert_eq!(chunk, 1 << 19);
                assert_eq!(len % chunk, 0);
                next += len as u64;
                done(Err(std::io::Error::other("read failed")));
            }
            assert_eq!(next, 2 << 23);
            assert_eq!(store.pending_ios(), 0);
            assert_eq!(session.responses.lock().unwrap().len(), 1);
        }
        #[cfg(feature = "stats")]
        store.core().stats.set_enabled(false);
        let mut session = store.start_session_with_guid(Guid(1));
        let _peer = store.start_session_with_guid(Guid(2));
        for (id, page) in [2, 3, 5, 4].into_iter().enumerate() {
            session.issue_guarded(id as u64, Address::new(page, 320), 320);
            if id == 1 {
                assert_eq!(store.pending_ios(), if expected == 8 { 2 } else { 1 });
            } else if id == 2 {
                assert_eq!(
                    store.pending_ios(),
                    if expected == 8 { 6 } else { expected.min(4) }
                );
            }
        }
        assert_eq!(store.pending_ios(), expected);
        let reads = std::mem::take(&mut *device.0.lock().unwrap());
        assert_eq!(reads.len(), expected);
        let pages = if expected <= 3 {
            &[(2, 2), (4, 2), (0, 2)][..]
        } else if expected == 4 {
            &[(2, 2), (4, 2), (0, 1), (1, 1)][..]
        } else {
            &[
                (2, 1),
                (3, 1),
                (4, 1),
                (5, 1),
                (0, 1),
                (1, 1),
                (6, 1),
                (7, 1),
            ][..]
        };
        for ((offset, len, chunk, mut done), &(page, count)) in reads.into_iter().zip(pages) {
            assert_eq!((offset, len), (page << 23, count << 23));
            let companion = expected == 8 && matches!(page, 3 | 5);
            assert_eq!(chunk, if companion { 2 << 20 } else { 4 << 20 });
            done(Err(std::io::Error::other("read failed")));
        }
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(store.pending_index_floor(), Address::MAX);
        assert_eq!(session.responses.lock().unwrap().len(), 4);
        drop(_peer);
        drop(session);
        if !matches!(limit, 0 | 3) {
            continue;
        }
        #[cfg(feature = "stats")]
        store.core().stats.set_enabled(false);
        let mut session = store.start_session_with_guid(Guid(1));
        let mut bytes = vec![0; 1 << 23];
        for row in bytes.as_chunks_mut::<320>().0 {
            row[64] = 1;
        }
        for page in [2, 3, 4] {
            if page == 4 {
                store
                    .core()
                    .cold_blocks
                    .as_ref()
                    .unwrap()
                    .set_page_latencies(10, 20);
            }
            session.issue_guarded(page, Address::new(page, 320), 320);
            let requests = std::mem::take(&mut *device.0.lock().unwrap());
            let parallel = limit == 0;
            let pair = page == 4;
            let expected = if parallel { 4 } else { 1 };
            let from = page << 23;
            let until = from + if pair { 2 << 23 } else { 1 << 23 };
            assert_eq!(requests.len(), expected);
            assert_eq!(store.pending_ios(), expected);
            let mut next = until;
            for (offset, len, chunk, mut done) in requests.into_iter().rev() {
                assert_eq!(offset + len as u64, next);
                assert_eq!(len % chunk, 0);
                if pair && parallel {
                    assert_eq!(chunk, 1 << 18);
                    assert_eq!((offset % (1 << 23)) % 320, 0);
                }
                next = offset;
                for start in (offset..offset + len as u64).step_by(chunk) {
                    let at = (start % (1 << 23)) as usize;
                    done(Ok(&bytes[at..at + chunk]));
                }
            }
            assert_eq!(next, from);
            assert_eq!(store.pending_ios(), 0);
            assert_eq!(store.pending_index_floor(), Address::MAX);
            assert_eq!(session.responses.lock().unwrap().len(), (page - 1) as usize);
        }
    }
}

#[cfg(not(miri))]
#[test]
fn prefetch_leaves_capacity_for_demand_and_releases_failed_reservations() {
    let device = Arc::new(Deferred::default());
    let store = FasterKv::<u64, [u8; 304]>::with_device_cold_index_store(
        StoreConfig {
            index_buckets: 8,
            max_sessions: 1,
            log: LogConfig {
                page_bits: 22,
                memory_pages: 64,
                mutable_fraction: 0.5,
            },
            device: DeviceOptions {
                max_pending_ios: 2,
                direct: true,
                pre_allocate: false,
                ..Default::default()
            },
            ..Default::default()
        },
        device.clone(),
    );
    let mut session = store.start_session_with_guid(Guid(1));
    let first = (1 << 22) + (128 << 10);
    let foreground = session.acquire_pending_io_guard();
    session.prefetch_index(first, IndexPrefetch::Adjacent);
    assert!(device.0.lock().unwrap().is_none());
    drop(foreground);
    for result in [Err(std::io::Error::other("read failed")), Ok(vec![0; 8])] {
        session.prefetch_index(first, IndexPrefetch::Adjacent);
        assert_eq!(store.pending_ios(), 1);
        assert_eq!(store.pending_index_floor(), Address::new(1, 128 << 10));
        session.prefetch_index(first + (128 << 10), IndexPrefetch::Adjacent);
        let done = device.0.lock().unwrap().take().unwrap();
        done(result);
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(store.pending_index_floor(), Address::MAX);
    }
    session.store.hlog.begin.store(Address::new(1, 256 << 10));
    session.prefetch_index(first, IndexPrefetch::Adjacent);
    assert!(device.0.lock().unwrap().is_none());
}

#[test]
fn flushed_cache_zeroes_trailing_padding_and_ready_response_clears_awaiting_io() {
    let device = Arc::new(Reads::default());
    let store = FasterKv::<u64, [u8; 64]>::with_device_cold_data_store(
        StoreConfig {
            index_buckets: 8,
            max_sessions: 1,
            log: LogConfig {
                page_bits: 13,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            device: DeviceOptions {
                direct: true,
                pre_allocate: false,
                ..Default::default()
            },
            ..Default::default()
        },
        device,
        8,
    );
    let cache = store.core().cold_blocks.as_ref().unwrap();
    let frame = store.core().hlog.get(Address::new(0, 64));
    // SAFETY: Exclusive single-threaded test setup initializing 70 bytes in page 0.
    unsafe {
        std::ptr::write_bytes(frame, 0x5A, 70);
    }
    cache.retain_flushed(&store.core().hlog, Address::new(0, 0), Address::new(1, 0));
    store.core().hlog.head.store(Address::new(1, 0));

    let BlockRead::Flushed(buf) = cache.lookup(64, 70, 8, ReadMode::Adaptive) else {
        panic!("expected flushed cache hit");
    };
    // SAFETY: `lookup` initializes `0..70` from the flushed frame and zeroes trailing `70..72` padding.
    let padded = unsafe { std::slice::from_raw_parts(buf.as_raw_ptr(), 72) };
    assert!(padded[..70].iter().all(|&b| b == 0x5A));
    assert_eq!(&padded[70..72], &[0, 0]);
}

#[cfg(not(miri))]
#[test]
fn caller_polled_device_drains_background_prefetch_and_applies_deferred_truncate() {
    #[derive(Default)]
    struct PolledPrefetchDevice {
        pending_read: Mutex<Option<(usize, ReadCallback)>>,
        truncated_to: std::sync::atomic::AtomicU64,
    }

    impl Device for PolledPrefetchDevice {
        fn is_direct(&self) -> bool {
            true
        }

        unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, _: WriteCallback) {
            unreachable!()
        }

        fn read_async(&self, _: u64, len: usize, done: ReadCallback) {
            assert!(
                self.pending_read
                    .lock()
                    .unwrap()
                    .replace((len, done))
                    .is_none()
            );
        }

        fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
            self.truncated_to.store(offset, Ordering::Release);
            done(offset);
        }

        fn try_complete(&self) -> bool {
            if let Some((len, done)) = self.pending_read.lock().unwrap().take() {
                done(Ok(vec![0; len]));
                return true;
            }
            false
        }
    }

    let device = Arc::new(PolledPrefetchDevice::default());
    let store = FasterKv::<u64, [u8; 304]>::with_device_cold_index_store(
        StoreConfig {
            index_buckets: 8,
            max_sessions: 1,
            log: LogConfig {
                page_bits: 22,
                memory_pages: 64,
                mutable_fraction: 0.5,
            },
            device: DeviceOptions {
                direct: true,
                pre_allocate: false,
                ..Default::default()
            },
            ..Default::default()
        },
        device.clone(),
    );
    #[cfg(feature = "stats")]
    store.core().stats.set_enabled(false);
    let mut session = store.start_session_with_guid(Guid(1));
    session.park_epoch();
    assert!(session.idle_while_parked());
    let first = (1 << 22) + (128 << 10);
    {
        let _scope = session.epoch_scope();
        session.prefetch_index(first, IndexPrefetch::Adjacent);
    }
    assert_eq!(store.pending_ios(), 1);
    assert!(!session.idle_while_parked());
    assert_eq!(store.pending_index_floor(), Address::new(1, 128 << 10));

    let target = Address::new(2, 0);
    store.defer_cold_index_truncate_to(target);
    assert_eq!(device.truncated_to.load(Ordering::Acquire), first);

    {
        let _scope = session.epoch_scope();
        assert!(session.complete_pending(false));
    }
    assert_eq!(store.pending_ios(), 0);
    assert_eq!(store.pending_index_floor(), Address::MAX);
    assert_eq!(device.truncated_to.load(Ordering::Acquire), 2 << 22);
    assert!(session.idle_while_parked());
}
