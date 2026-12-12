mod common;

use common::varlen::{TestDirectory, VarKey, VarRequest, VarValue};
use rasterkv::{
    ColdStore, ColdStoreConfig, DeleteOptions, F2Kv, F2Session, FasterKv, LogConfig,
    ReadCacheConfig, ReadContext, Status, StoreConfig,
};

type Store = F2Kv<VarKey, VarValue>;

fn seeded_store(dir: &TestDirectory, seed_hot: bool) -> Store {
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut session = cold.try_start_session().unwrap();
        for key in 0..128 {
            let mut request = VarRequest::<false>::new(key, 73, 400);
            request.data.fill(key as u8);
            let status = session.upsert(&mut request, key + 1);
            assert!(matches!(status, Status::Ok | Status::Pending));
            assert!(session.complete_pending(true));
        }
    }
    let hot = FasterKv::open(StoreConfig {
        index_buckets: 256,
        filepath: Some(dir.0.join("hot")),
        read_cache: seed_hot.then_some(ReadCacheConfig {
            pre_allocate: false,
            log,
        }),
        log,
        ..StoreConfig::default()
    })
    .unwrap();
    if seed_hot {
        let mut session = hot.start_session();
        let mut key = VarRequest::<false>::new(0, 73, 0);
        assert_eq!(session.upsert(&mut key, 1), Status::Ok);
        assert_eq!(
            session.delete_with_options(
                &key,
                2,
                DeleteOptions {
                    force_tombstone: true,
                },
            ),
            Status::Ok
        );
        for id in 200..328 {
            let mut filler = VarRequest::<false>::new(id, 73, 400);
            assert_eq!(session.upsert(&mut filler, id), Status::Ok);
        }
    }
    F2Kv::new(hot, cold)
}

fn read<const COLLIDE: bool>(
    session: &mut F2Session<'_, VarKey<COLLIDE>, VarValue>,
    key: u64,
    serial: u64,
) -> (bool, Status, Vec<u8>) {
    let mut request = VarRequest::<COLLIDE>::new(key, 73, 0);
    let status = session.read(&mut request, serial);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
    } else {
        ReadContext::on_complete(&mut request, status);
    }
    let (completed, value) = request.out.borrow_mut().take().expect("completed read");
    assert!(session.complete_pending(false));
    assert!(request.out.borrow().is_none());
    (status == Status::Pending, completed, value)
}

#[test]
fn hot_reads_writes_and_tombstones_take_precedence_over_cold_values() {
    let dir = TestDirectory::new("f2-routing");
    let store = seeded_store(&dir, false);
    let mut session = store.try_start_session().unwrap();
    assert_eq!(read(&mut session, 0, 1), (true, Status::Ok, vec![0; 400]));

    let mut hot = VarRequest::<false>::new(0, 73, 51);
    hot.data.fill(42);
    assert_eq!(session.upsert(&mut hot, 2), Status::Ok);
    assert_eq!(read(&mut session, 0, 3), (false, Status::Ok, vec![42; 51]));

    let cold_only = VarRequest::<false>::new(1, 73, 0);
    assert_eq!(session.delete(&cold_only, 4), Status::Ok);
    assert_eq!(read(&mut session, 1, 5), (false, Status::NotFound, vec![]));
    assert_eq!(read(&mut session, 1000, 6).1, Status::NotFound);
}

#[test]
fn pending_cold_reads_can_overlap_hot_writes_and_deletes() {
    let dir = TestDirectory::new("f2-read-race");
    let store = seeded_store(&dir, false);
    let mut reader = store.try_start_session().unwrap();
    let mut writer = store.try_start_session().unwrap();
    assert_ne!(reader.guid(), writer.guid());

    let mut upserted = VarRequest::<false>::new(0, 73, 0);
    let mut deleted = VarRequest::<false>::new(1, 73, 0);
    assert_eq!(reader.read(&mut upserted, 1), Status::Pending);
    assert_eq!(reader.read(&mut deleted, 2), Status::Pending);
    let mut replacement = VarRequest::<false>::new(0, 73, 16);
    replacement.data.fill(27);
    assert_eq!(writer.upsert(&mut replacement, 1), Status::Ok);
    assert_eq!(writer.delete(&deleted, 2), Status::Ok);

    reader.refresh();
    assert!(reader.complete_pending(true));
    assert_eq!(
        upserted.out.borrow_mut().take(),
        Some((Status::Ok, vec![0; 400]))
    );
    assert_eq!(
        deleted.out.borrow_mut().take(),
        Some((Status::Ok, vec![1; 400]))
    );
    assert_eq!(reader.serial(), 2);
    assert_eq!(read(&mut reader, 0, 3), (false, Status::Ok, vec![27; 16]));
    assert_eq!(read(&mut reader, 1, 4), (false, Status::NotFound, vec![]));
}

#[test]
fn cold_promotion_restarts_from_the_evicted_hot_winner() {
    let dir = TestDirectory::new("f2-promote-evicted-winner");
    let store = seeded_store(&dir, false);
    let mut updater = store.start_session();
    let mut pending = VarRequest::<false>::new(1, 73, 0);
    pending.suffix.push(17);
    assert_eq!(updater.rmw(&mut pending, 1), Status::Pending);
    {
        let mut writer = store.start_session();
        let mut newer = VarRequest::<false>::new(1, 73, 51);
        newer.data.fill(9);
        assert_eq!(writer.upsert(&mut newer, 1), Status::Ok);
        for id in 200..264 {
            assert_eq!(
                writer.upsert(&mut VarRequest::new(id, 73, 400), id),
                Status::Ok
            );
            writer.refresh();
        }
    }
    assert!(store.hot_compaction_limit().page() > 0);
    assert!(updater.complete_pending(true));
    assert_eq!(pending.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    let mut expected = vec![9; 51];
    expected.push(17);
    assert_eq!(read(&mut updater, 1, 2), (false, Status::Ok, expected));
    assert_eq!(store.pending_ios(), 0);
}

#[test]
fn synchronous_promotion_recomputes_a_variable_value_after_a_hot_write() {
    use rasterkv::{BytesRead, BytesRmw, BytesUpsert, SpanByte, SpanByteKey};
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::time::Duration;

    let dir = TestDirectory::new("f2-sync-promotion");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<SpanByteKey, SpanByte>::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 64,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    let mut seed = BytesUpsert::<SpanByte>::new(b"key", b"cold");
    assert_eq!(cold.start_session().upsert(&mut seed, 1), Status::Ok);
    let hot = FasterKv::new(StoreConfig {
        index_buckets: 64,
        log,
        ..Default::default()
    });
    let store = F2Kv::new(hot, cold);
    let mut session = store.start_session();
    let mut read = BytesRead::new(b"key");
    assert_eq!(session.read(&mut read, 17), Status::Ok);
    assert_eq!(read.bytes().unwrap(), b"cold");
    let (start, ready) = mpsc::channel();
    let (published, wait) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    let inputs = Rc::new(RefCell::new(Vec::new()));
    let seen = inputs.clone();
    let mut update = BytesRmw::<SpanByte>::new(b"key", b"initial", move |value| {
        seen.borrow_mut().push(value.to_vec());
        if seen.borrow().len() == 1 {
            start.send(()).unwrap();
            wait.recv_timeout(timeout).unwrap();
        }
        [value, b"!"].concat()
    });
    std::thread::scope(|scope| {
        let store = &store;
        scope.spawn(move || {
            ready.recv_timeout(timeout).unwrap();
            let mut write = BytesUpsert::<SpanByte>::new(b"key", b"hot winner");
            assert_eq!(store.start_session().upsert(&mut write, 1), Status::Ok);
            published.send(()).unwrap();
        });
        assert_eq!(session.rmw(&mut update, 18), Status::Ok);
    });
    assert_eq!(*inputs.borrow(), [b"cold".to_vec(), b"hot winner".to_vec()]);
    assert_eq!(session.serial(), 18);
    assert_eq!(update.status(), None);
    assert_eq!(session.read(&mut read, 19), Status::Ok);
    assert_eq!(read.bytes().unwrap(), b"hot winner!");
    assert_eq!(store.pending_ios(), 0);
    #[cfg(feature = "stats")]
    {
        let rmws = store.stats().hot.rmws;
        assert_eq!((rmws.total, rmws.sync, rmws.pending), (1, 1, 0));
        assert_eq!(rmws.per_req_record_invalidations[1], 1);
    }
}

#[test]
fn competing_rmw_operations_retry_against_the_hot_winner() {
    let dir = TestDirectory::new("f2-rmw-race");
    let store = seeded_store(&dir, false);
    let mut first = store.try_start_session().unwrap();
    let mut second = store.try_start_session().unwrap();

    let mut one = VarRequest::<false>::new(0, 73, 0);
    one.increment = 1;
    one.suffix.push(17);
    let mut two = VarRequest::<false>::new(0, 73, 0);
    two.increment = 2;
    two.suffix.push(19);
    assert_eq!(first.rmw(&mut one, 1), Status::Pending);
    assert_eq!(second.rmw(&mut two, 1), Status::Pending);
    assert_eq!(second.serial(), 1);
    let mut unrelated = VarRequest::<false>::new(2000, 73, 32);
    assert_eq!(second.upsert(&mut unrelated, 2), Status::Ok);
    assert!(first.complete_pending(true));
    drop(second);
    assert_eq!(one.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    assert_eq!(two.out.borrow_mut().take(), Some((Status::Ok, vec![])));

    let (_, status, data) = read(&mut first, 0, 2);
    assert_eq!(status, Status::Ok);
    assert_eq!(data.len(), 402);
    assert_eq!(u64::from_le_bytes(data[..8].try_into().unwrap()), 3);
    assert_eq!(&data[400..], &[17, 19]);
}

#[test]
fn rmw_after_a_hot_delete_starts_from_absence() {
    let dir = TestDirectory::new("f2-rmw-delete-race");
    let store = seeded_store(&dir, false);
    let mut updater = store.try_start_session().unwrap();
    let mut writer = store.try_start_session().unwrap();

    let mut pending = VarRequest::<false>::new(1, 73, 0);
    pending.suffix.push(12);
    assert_eq!(updater.rmw(&mut pending, 1), Status::Pending);
    assert_eq!(writer.delete(&pending, 1), Status::Ok);
    let mut newer = VarRequest::<false>::new(2000, 73, 32);
    assert_eq!(updater.upsert(&mut newer, 2), Status::Ok);
    assert!(updater.complete_pending(true));
    assert_eq!(updater.serial(), 2);
    assert_eq!(pending.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    assert_eq!(read(&mut updater, 1, 3), (false, Status::Ok, vec![12]));

    let mut missing = VarRequest::<false>::new(1000, 73, 0);
    missing.suffix.push(9);
    let status = updater.rmw(&mut missing, 4);
    if status == Status::Pending {
        assert!(updater.complete_pending(true));
        assert_eq!(missing.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    } else {
        assert_eq!(status, Status::Ok);
    }
    assert_eq!(read(&mut updater, 1000, 5), (false, Status::Ok, vec![9]));
}

#[test]
fn disk_hot_tombstones_stop_reads_and_seed_rmw_from_absence() {
    let dir = TestDirectory::new("f2-disk-tombstone");
    let store = seeded_store(&dir, true);
    let mut session = store.try_start_session().unwrap();
    assert_eq!(read(&mut session, 0, 1), (true, Status::NotFound, vec![]));

    let mut pending = VarRequest::<false>::new(0, 73, 0);
    pending.suffix.push(34);
    assert_eq!(session.rmw(&mut pending, 2), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(pending.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    assert_eq!(read(&mut session, 0, 3), (false, Status::Ok, vec![34]));
}

mod inline_value {
    use super::TestDirectory;
    use rasterkv::{
        ColdStore, ColdStoreConfig, F2Kv, FasterKv, KeyContext, LogConfig, RmwContext, Status,
        StoreConfig, UpsertContext, Value, ValueSlot,
    };

    struct Inline(u64);
    // SAFETY: The fixed header accepts all bit patterns, and initialization
    // writes the header and the complete inline allocation.
    unsafe impl Value for Inline {
        fn size(&self) -> u32 {
            16
        }
        fn initialize_empty(mut slot: ValueSlot<'_, Self>) {
            // SAFETY: The store supplies a complete 16-byte value slot.
            unsafe { slot.as_mut_ptr().cast::<[u64; 2]>().write([0, 1]) }
        }
    }

    #[derive(Clone)]
    struct Request(u64);
    // SAFETY: The request owns a complete immutable u64 key.
    unsafe impl KeyContext<u64> for Request {
        fn key(&self) -> &u64 {
            &self.0
        }
    }
    // SAFETY: put initializes the full 16-byte allocation.
    unsafe impl UpsertContext<u64, Inline> for Request {
        fn value_size(&self) -> u32 {
            16
        }
        fn put(&mut self, slot: ValueSlot<'_, Inline>) {
            Inline::initialize_empty(slot);
        }
        fn put_atomic(&mut self, _: &Inline) -> bool {
            false
        }
    }
    // SAFETY: Both initialization paths write the complete 16-byte value.
    unsafe impl RmwContext<u64, Inline> for Request {
        fn copy_value_size(&self, _: &Inline) -> u32 {
            16
        }
        fn initial_value_size(&self) -> u32 {
            16
        }
        fn rmw_initial(&mut self, slot: ValueSlot<'_, Inline>) {
            Inline::initialize_empty(slot);
        }
        fn rmw_copy(&mut self, old: &Inline, slot: ValueSlot<'_, Inline>) {
            assert_eq!(old.0, 0);
            Inline::initialize_empty(slot);
        }
        fn rmw_atomic(&mut self, _: &Inline) -> bool {
            false
        }
        fn on_complete(&mut self, status: Status) {
            assert_eq!(status, Status::Ok);
        }
    }

    #[test]
    fn copies_inline_allocation_from_cold_log() {
        let dir = TestDirectory::new("f2-inline-allocation");
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let cold = ColdStore::open(
            &dir.0,
            ColdStoreConfig {
                index_buckets: 256,
                index_log: log,
                data_log: log,
                ..Default::default()
            },
        )
        .unwrap();
        {
            let mut session = cold.try_start_session().unwrap();
            for key in 0..1024 {
                let status = session.upsert(&mut Request(key), key + 1);
                assert!(matches!(status, Status::Ok | Status::Pending));
                assert!(session.complete_pending(true));
            }
        }
        let hot = FasterKv::new(StoreConfig {
            log,
            index_buckets: 256,
            ..StoreConfig::default()
        });
        let store = F2Kv::new(hot, cold);
        let mut session = store.try_start_session().unwrap();
        assert_eq!(session.rmw(&mut Request(1023), 1), Status::Ok);
        assert_eq!(session.rmw(&mut Request(0), 2), Status::Pending);
        assert!(session.complete_pending(true));
    }
}

#[test]
fn hot_migration_and_cold_compaction_preserve_live_records_and_tombstones() {
    let dir = TestDirectory::new("f2-compaction");
    let store = seeded_store(&dir, false);
    let mut session = store.try_start_session().unwrap();
    let mut original = VarRequest::<false>::new(0, 73, 400);
    original.data.fill(21);
    assert_eq!(session.upsert(&mut original, 1), Status::Ok);
    let deleted = VarRequest::<false>::new(1, 73, 0);
    assert_eq!(session.delete(&deleted, 2), Status::Ok);
    let mut shadowed = VarRequest::<false>::new(2, 73, 400);
    shadowed.data.fill(31);
    assert_eq!(session.upsert(&mut shadowed, 3), Status::Ok);
    for id in 200..328 {
        let mut filler = VarRequest::<false>::new(id, 73, 400);
        assert_eq!(session.upsert(&mut filler, id), Status::Ok);
    }
    shadowed.data.fill(37);
    assert_eq!(session.upsert(&mut shadowed, 329), Status::Ok);

    let hot_cut = store.hot_compaction_limit();
    assert!(hot_cut.page() > 0);
    let result = store.compact_hot(hot_cut, 3).unwrap();
    assert_eq!(result.begin_address, hot_cut);
    assert_eq!(read(&mut session, 0, 330).1, Status::Ok);
    assert_eq!(read(&mut session, 1, 331).1, Status::NotFound);
    assert_eq!(
        read(&mut session, 2, 332),
        (false, Status::Ok, vec![37; 400])
    );
    assert_eq!(read(&mut session, 3, 333).2, vec![3; 400]);

    let mut pending = VarRequest::<false>::new(3, 73, 0);
    assert_eq!(session.read(&mut pending, 334), Status::Pending);
    let cold_cut = store.cold_compaction_limit();
    assert!(cold_cut.page() > 0);
    let result = store.compact_cold(cold_cut, 3).unwrap();
    assert_eq!(result.begin_address, cold_cut);
    assert!(session.complete_pending(true));
    assert_eq!(
        pending.out.borrow_mut().take(),
        Some((Status::Ok, vec![3; 400]))
    );
    assert_eq!(read(&mut session, 0, 335).2, vec![21; 400]);
    assert_eq!(read(&mut session, 1, 336).1, Status::NotFound);
    assert_eq!(read(&mut session, 3, 337).2, vec![3; 400]);
}

#[test]
fn pending_rmw_restarts_when_migration_clears_its_hot_index_slot() {
    let dir = TestDirectory::new("f2-rmw-migration");
    let store = seeded_store(&dir, false);
    let mut reader = store.try_start_session().unwrap();
    let mut writer = store.try_start_session().unwrap();

    let mut pending = VarRequest::<false>::new(0, 73, 0);
    pending.suffix.push(7);
    assert_eq!(reader.rmw(&mut pending, 1), Status::Pending);
    let mut replacement = VarRequest::<false>::new(0, 73, 400);
    replacement.data.fill(42);
    assert_eq!(writer.upsert(&mut replacement, 1), Status::Ok);
    for key in 200..328 {
        let mut filler = VarRequest::<false>::new(key, 73, 400);
        assert_eq!(writer.upsert(&mut filler, key), Status::Ok);
    }

    let until = store.hot_compaction_limit();
    assert!(until.page() > 0);
    assert_eq!(store.compact_hot(until, 2).unwrap().begin_address, until);
    assert!(reader.complete_pending(true));
    assert_eq!(pending.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    let mut expected = vec![42; 400];
    expected.push(7);
    assert_eq!(read(&mut reader, 0, 2), (false, Status::Ok, expected));
}

#[test]
fn failed_migration_keeps_the_source_boundary_and_can_retry() {
    use rasterkv::Address;
    use rasterkv::device::{Device, FileDevice, ReadCallback, WriteCallback};
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ScanFailure {
        inner: FileDevice,
        enabled: AtomicBool,
    }

    impl Device for ScanFailure {
        unsafe fn write_async(
            &self,
            offset: u64,
            data: *const u8,
            len: usize,
            done: WriteCallback,
        ) {
            // SAFETY: The underlying device gets the same write request.
            unsafe { self.inner.write_async(offset, data, len, done) };
        }

        fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
            if offset == 4096 && len == 4096 && self.enabled.load(Ordering::Acquire) {
                done(Err(io::Error::other("compaction scan failure")));
            } else {
                self.inner.read_async(offset, len, done);
            }
        }
    }

    let dir = TestDirectory::new("f2-migration-retry");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let device = Arc::new(ScanFailure {
        inner: FileDevice::open_with(dir.0.join("hot"), 30, 2, false).unwrap(),
        enabled: AtomicBool::new(true),
    });
    let hot = FasterKv::with_device(
        StoreConfig {
            index_buckets: 256,
            log,
            ..StoreConfig::default()
        },
        device.clone(),
    );
    let begin = hot.begin_address();
    let store = F2Kv::new(
        hot,
        ColdStore::open(
            &dir.0,
            ColdStoreConfig {
                index_buckets: 256,
                index_log: log,
                data_log: log,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut session = store.try_start_session().unwrap();
    for key in 0..128 {
        let mut request = VarRequest::<false>::new(key, 73, 400);
        request.data.fill(key as u8);
        assert_eq!(session.upsert(&mut request, key + 1), Status::Ok);
    }
    let until = store.hot_compaction_limit();
    assert!(until.page() > 1);
    assert_eq!(store.compact_hot(until, 1), Err(Status::IoError));
    assert_eq!(
        store
            .compact_hot(Address::default(), 1)
            .unwrap()
            .begin_address,
        begin
    );
    assert_eq!(read(&mut session, 0, 129).2, vec![0; 400]);

    device.enabled.store(false, Ordering::Release);
    assert_eq!(store.compact_hot(until, 2).unwrap().begin_address, until);
    assert_eq!(read(&mut session, 0, 130).2, vec![0; 400]);
    assert_eq!(read(&mut session, 25, 131).2, vec![25; 400]);
}

#[test]
fn background_compaction_advances_both_configured_layers() {
    use rasterkv::Address;
    use rasterkv::AutoCompactionConfig;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let dir = TestDirectory::new("f2-background-compaction");
    let store = Arc::new(seeded_store(&dir, false));
    let mut session = store.try_start_session().unwrap();
    for key in 200..328 {
        let mut request = VarRequest::<false>::new(key, 73, 400);
        request.data.fill(12);
        assert_eq!(session.upsert(&mut request, key), Status::Ok);
    }
    let config = AutoCompactionConfig {
        check_interval: Duration::from_millis(5),
        threads: 2,
        ..AutoCompactionConfig::with_budget(16 << 10)
    };
    let worker = store.spawn_auto_compaction(Some(config), Some(config));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let hot = store.compact_hot(Address::default(), 1);
        let cold = store.compact_cold(Address::default(), 1);
        if hot.is_ok_and(|result| result.begin_address.page() > 0)
            && cold.is_ok_and(|result| result.begin_address.page() > 0)
        {
            break;
        }
        assert!(Instant::now() < deadline, "F2 compaction did not advance");
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(worker);
    assert!(!store.auto_compaction_scheduled());
    assert_eq!(read(&mut session, 200, 328).2, vec![12; 400]);
    assert_eq!(read(&mut session, 3, 329).2, vec![3; 400]);
}

#[test]
fn pending_cold_collision_chain_survives_compaction_cutoff() {
    let dir = TestDirectory::new("f2-cold-collision-compaction");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<VarKey<true>, VarValue>::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 1,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut session = cold.try_start_session().unwrap();
        for key in 0..40 {
            let mut request = VarRequest::<true>::new(key, 73, 400);
            request.data.fill(key as u8);
            assert_eq!(session.upsert(&mut request, key + 1), Status::Ok);
        }
    }
    let hot = FasterKv::new(StoreConfig {
        log,
        index_buckets: 1,
        ..StoreConfig::default()
    });
    let store = F2Kv::new(hot, cold);
    let mut session = store.try_start_session().unwrap();
    let mut old = VarRequest::<true>::new(1, 73, 0);
    assert_eq!(session.read(&mut old, 1), Status::Pending);
    let until = store.cold_compaction_limit();
    assert!(until.page() > 0);
    assert_eq!(store.compact_cold(until, 3).unwrap().begin_address, until);
    assert!(session.complete_pending(true));
    assert_eq!(
        old.out.borrow_mut().take(),
        Some((Status::Ok, vec![1; 400]))
    );

    let status = session.read(&mut old, 2);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
    } else {
        ReadContext::on_complete(&mut old, status);
    }
    assert_eq!(
        old.out.borrow_mut().take(),
        Some((Status::Ok, vec![1; 400]))
    );
}

fn seeded_cold_store(
    dir: &TestDirectory,
    keys: u64,
    value_len: usize,
    with_read_cache: bool,
) -> Store {
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut session = cold.try_start_session().unwrap();
        for key in 0..keys {
            let mut request = VarRequest::<false>::new(key, 73, value_len);
            request.data.fill(key as u8);
            let status = session.upsert(&mut request, key + 1);
            assert!(matches!(status, Status::Ok | Status::Pending));
            assert!(session.complete_pending(true));
        }
    }
    let hot = FasterKv::open(StoreConfig {
        index_buckets: 256,
        filepath: Some(dir.0.join("hot")),
        read_cache: with_read_cache.then_some(ReadCacheConfig {
            pre_allocate: false,
            log,
        }),
        log,
        ..StoreConfig::default()
    })
    .unwrap();
    F2Kv::new(hot, cold)
}

#[test]
fn f2_read_cache_caches_cold_reads_with_zero_cold_io_varlen() {
    // Non-8-byte-multiple value size (373 bytes) to exercise variable-length padding.
    const VALUE_LEN: usize = 373;

    // Baseline without hot_read_cache: repeated reads of a cold-evicted key always go Pending.
    {
        let dir = TestDirectory::new("f2-rc-disabled");
        let store = seeded_cold_store(&dir, 128, VALUE_LEN, false);
        let mut session = store.try_start_session().unwrap();
        assert_eq!(
            read(&mut session, 0, 1),
            (true, Status::Ok, vec![0; VALUE_LEN])
        );
        assert_eq!(
            read(&mut session, 0, 2),
            (true, Status::Ok, vec![0; VALUE_LEN])
        );
    }

    // With hot_read_cache: 1st read goes Pending (cold disk I/O), 2nd+ hit hot ReadCache synchronously.
    let dir = TestDirectory::new("f2-rc-enabled");
    let store = seeded_cold_store(&dir, 128, VALUE_LEN, true);
    let mut session = store.try_start_session().unwrap();

    // Async cold read -> cached in hot ReadCache -> zero cold I/O on repeat.
    assert_eq!(
        read(&mut session, 0, 1),
        (true, Status::Ok, vec![0; VALUE_LEN])
    );
    assert_eq!(
        read(&mut session, 0, 2),
        (false, Status::Ok, vec![0; VALUE_LEN])
    );

    // Sync cold-in-memory read (key 127) also backfills hot ReadCache:
    // read key 127 while resident in cold memory, then spill cold via
    // hot upserts + compact_hot so key 127's cold page is evicted to disk.
    assert_eq!(
        read(&mut session, 127, 3),
        (false, Status::Ok, vec![127; VALUE_LEN])
    );
    for filler in 1000..1128u64 {
        let mut req = VarRequest::<false>::new(filler, 73, VALUE_LEN);
        req.data.fill(7);
        assert_eq!(session.upsert(&mut req, filler), Status::Ok);
    }
    let hot_cut = store.hot_compaction_limit();
    assert!(hot_cut.page() > 0);
    assert_eq!(
        store.compact_hot(hot_cut, 2).unwrap().begin_address,
        hot_cut
    );
    // Uncached neighbor key 126 from the same cold page now requires cold disk I/O.
    assert_eq!(
        read(&mut session, 126, 1200),
        (true, Status::Ok, vec![126; VALUE_LEN])
    );
    // Key 127 still completes synchronously from hot ReadCache (proving sync backfill).
    assert_eq!(
        read(&mut session, 127, 1201),
        (false, Status::Ok, vec![127; VALUE_LEN])
    );

    // Hot upsert invalidates cached cold entry.
    let mut update = VarRequest::<false>::new(0, 73, 53);
    update.data.fill(42);
    assert_eq!(session.upsert(&mut update, 5), Status::Ok);
    assert_eq!(read(&mut session, 0, 6), (false, Status::Ok, vec![42; 53]));

    // Hot RMW invalidates cached cold entry.
    assert_eq!(
        read(&mut session, 1, 7),
        (true, Status::Ok, vec![1; VALUE_LEN])
    );
    assert_eq!(
        read(&mut session, 1, 8),
        (false, Status::Ok, vec![1; VALUE_LEN])
    );
    let mut rmw = VarRequest::<false>::new(1, 73, 0);
    rmw.increment = 5;
    rmw.suffix.push(99);
    let status = session.rmw(&mut rmw, 9);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        assert_eq!(rmw.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    } else {
        assert_eq!(status, Status::Ok);
    }
    let (pending, status, value) = read(&mut session, 1, 10);
    assert!(!pending);
    assert_eq!(status, Status::Ok);
    assert_eq!(value.len(), VALUE_LEN + 1);
    assert_eq!(*value.last().unwrap(), 99);

    // Hot delete (tombstone) invalidates cached cold entry and masks cold store.
    assert_eq!(
        read(&mut session, 2, 11),
        (true, Status::Ok, vec![2; VALUE_LEN])
    );
    assert_eq!(
        read(&mut session, 2, 12),
        (false, Status::Ok, vec![2; VALUE_LEN])
    );
    let delete = VarRequest::<false>::new(2, 73, 0);
    assert_eq!(session.delete(&delete, 13), Status::Ok);
    assert_eq!(read(&mut session, 2, 14), (false, Status::NotFound, vec![]));
}

#[test]
fn f2_read_cache_eviction_and_copy_to_tail_preserve_hot_cold_keys() {
    const KEYS: u64 = 160;
    const VALUE_LEN: usize = 311;
    let dir = TestDirectory::new("f2-rc-evict-copy");
    let store = seeded_cold_store(&dir, KEYS, VALUE_LEN, true);
    let mut session = store.try_start_session().unwrap();
    let mut serial = 1u64;

    // Warm up hot subset 0..4 into hot ReadCache.
    for key in 0..4 {
        assert_eq!(
            read(&mut session, key, serial),
            (true, Status::Ok, vec![key as u8; VALUE_LEN])
        );
        serial += 1;
    }

    // Cycle the 4-page read cache many times while touching 0..4 frequently
    // so CopyToTail keeps them resident with `in_cold_hlog = true` even if an
    // individual CopyToTail hits a PageFull boundary.
    for key in 4..KEYS {
        let (_, status, data) = read(&mut session, key, serial);
        serial += 1;
        assert_eq!(status, Status::Ok);
        assert_eq!(data, vec![key as u8; VALUE_LEN]);
        if key % 3 == 0 {
            for hot_key in 0..4 {
                assert_eq!(
                    read(&mut session, hot_key, serial),
                    (false, Status::Ok, vec![hot_key as u8; VALUE_LEN])
                );
                serial += 1;
            }
        }
    }

    // Hot subset survived eviction via CopyToTail; evicted cold keys re-read cleanly.
    for hot_key in 0..4 {
        assert_eq!(
            read(&mut session, hot_key, serial),
            (false, Status::Ok, vec![hot_key as u8; VALUE_LEN])
        );
        serial += 1;
    }
    for key in [10u64, 20, 30] {
        let (_, status, data) = read(&mut session, key, serial);
        serial += 1;
        assert_eq!(status, Status::Ok);
        assert_eq!(data, vec![key as u8; VALUE_LEN]);
    }
}

#[test]
fn f2_read_cache_preserves_colliding_hot_chain() {
    let dir = TestDirectory::new("f2-rc-collision");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<VarKey<true>, VarValue>::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 1,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut session = cold.try_start_session().unwrap();
        for key in 0..64u64 {
            let mut req = VarRequest::<true>::new(key, 73, 300);
            req.data.fill(key as u8);
            let status = session.upsert(&mut req, key + 1);
            assert!(matches!(status, Status::Ok | Status::Pending));
            assert!(session.complete_pending(true));
        }
    }
    let hot = FasterKv::open(StoreConfig {
        index_buckets: 1,
        filepath: Some(dir.0.join("hot")),
        read_cache: Some(ReadCacheConfig {
            pre_allocate: false,
            log,
        }),
        log,
        ..StoreConfig::default()
    })
    .unwrap();
    let store = F2Kv::new(hot, cold);
    let mut session = store.try_start_session().unwrap();

    // Put key 100 in hot (collides with all cold keys in bucket 0 with same tag).
    let mut hot_req = VarRequest::<true>::new(100, 73, 47);
    hot_req.data.fill(77);
    assert_eq!(session.upsert(&mut hot_req, 1), Status::Ok);

    // Read cold key 0 -> caches in hot ReadCache with `previous` pointing to key 100's hot chain.
    let read_key = |session: &mut F2Session<'_, VarKey<true>, VarValue>, key: u64, serial: u64| {
        let mut req = VarRequest::<true>::new(key, 73, 0);
        let status = session.read(&mut req, serial);
        let pending = status == Status::Pending;
        if pending {
            assert!(session.complete_pending(true));
        } else {
            ReadContext::on_complete(&mut req, status);
        }
        let (done, val) = req.out.borrow_mut().take().unwrap();
        (pending, done, val)
    };
    assert_eq!(
        read_key(&mut session, 0, 2),
        (true, Status::Ok, vec![0; 300])
    );
    assert_eq!(
        read_key(&mut session, 0, 3),
        (false, Status::Ok, vec![0; 300])
    );
    // Colliding hot key 100 must remain reachable behind the cached cold entry.
    assert_eq!(
        read_key(&mut session, 100, 4),
        (false, Status::Ok, vec![77; 47])
    );

    // Updating hot key 100 preserves cold key 0 (which re-reads from cold on miss).
    hot_req.data.fill(88);
    assert_eq!(session.upsert(&mut hot_req, 5), Status::Ok);
    assert_eq!(
        read_key(&mut session, 100, 6),
        (false, Status::Ok, vec![88; 47])
    );
    assert_eq!(read_key(&mut session, 0, 7).2, vec![0; 300]);
    assert_eq!(
        read_key(&mut session, 0, 8),
        (false, Status::Ok, vec![0; 300])
    );
}

fn colliding_disk_store(dir: &TestDirectory, cache: bool) -> F2Kv<VarKey<true>, VarValue> {
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<VarKey<true>, VarValue>::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 1,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut session = cold.try_start_session().unwrap();
        for key in 0..64u64 {
            let mut req = VarRequest::<true>::new(key, 73, 300);
            req.data.fill(key as u8);
            let status = session.upsert(&mut req, key + 1);
            assert!(matches!(status, Status::Ok | Status::Pending));
            assert!(session.complete_pending(true));
        }
    }
    let hot = FasterKv::open(StoreConfig {
        index_buckets: 1,
        filepath: Some(dir.0.join("hot")),
        read_cache: cache.then_some(ReadCacheConfig {
            pre_allocate: false,
            log,
        }),
        log,
        ..StoreConfig::default()
    })
    .unwrap();
    let store = F2Kv::new(hot, cold);
    let mut session = store.try_start_session().unwrap();

    for key in 100..228u64 {
        let mut req = VarRequest::<true>::new(key, 73, 300);
        req.data.fill(key as u8);
        assert_eq!(session.upsert(&mut req, key), Status::Ok);
    }
    drop(session);
    store
}

#[test]
fn disk_collision_misses_route_reads_and_rmw_through_both_layers() {
    let dir = TestDirectory::new("f2-disk-collisions");
    let store = colliding_disk_store(&dir, false);
    let mut session = store.start_session();
    assert_eq!(read(&mut session, 1, 1), (true, Status::Ok, vec![1; 300]));
    assert_eq!(read(&mut session, 99, 2), (true, Status::NotFound, vec![]));
    assert_eq!(read(&mut session, 63, 3), (true, Status::Ok, vec![63; 300]));
    for (key, mut expected) in [
        (100, vec![100; 300]),
        (63, vec![63; 300]),
        (1, vec![1; 300]),
        (99, vec![]),
    ] {
        let mut update = VarRequest::<true>::new(key, 73, 0);
        update.suffix.push(15);
        assert_eq!(
            session.rmw(&mut update, session.serial() + 1),
            Status::Pending
        );
        assert!(session.complete_pending(true));
        assert_eq!(update.out.borrow_mut().take(), Some((Status::Ok, vec![])));
        expected.push(15);
        let serial = session.serial() + 1;
        assert_eq!(
            read(&mut session, key, serial),
            (false, Status::Ok, expected)
        );
        assert!(update.out.borrow().is_none());
    }
    assert_eq!(store.pending_ios(), 0);
}

#[test]
fn f2_read_cache_async_hot_disk_miss_caches_cold_read() {
    let dir = TestDirectory::new("f2-rc-async-hot-miss");
    let store = colliding_disk_store(&dir, true);
    let mut session = store.start_session();

    // 1st read goes Pending on hot disk collision chain, misses hot, reads cold,
    // and backfills hot ReadCache via the async continuation.
    assert_eq!(read(&mut session, 0, 300), (true, Status::Ok, vec![0; 300]));
    // 2nd read hits hot ReadCache synchronously.
    assert_eq!(
        read(&mut session, 0, 301),
        (false, Status::Ok, vec![0; 300])
    );
    // Colliding hot key 100 on hot disk remains reachable behind the cached cold entry.
    assert_eq!(read(&mut session, 100, 302).2, vec![100; 300]);
}

#[test]
fn f2_read_cache_survives_compact_hot_and_recovers_from_checkpoint() {
    use rasterkv::F2Config;

    let dir = TestDirectory::new("f2-rc-compact-ckpt");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let config = F2Config {
        hot_index_buckets: 256,
        cold_index_buckets: 256,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        hot_read_cache: Some(ReadCacheConfig {
            pre_allocate: false,
            log,
        }),
        ..F2Config::new(&dir.0)
    };
    let mut store = F2Kv::<VarKey, VarValue>::open(config.clone()).unwrap();
    let token = {
        {
            let mut session = store.try_start_session().unwrap();
            for key in 0..128u64 {
                let mut req = VarRequest::<false>::new(key, 73, 357);
                req.data.fill(key as u8);
                assert_eq!(session.upsert(&mut req, key + 1), Status::Ok);
            }
        }
        // Migrate hot prefix to cold.
        let cut1 = store.hot_compaction_limit();
        assert!(cut1.page() > 0);
        assert_eq!(store.compact_hot(cut1, 2).unwrap().begin_address, cut1);

        {
            let mut session = store.try_start_session().unwrap();
            // First read of migrated key 0 loads from cold and caches in hot ReadCache.
            assert_eq!(read(&mut session, 0, 200).2, vec![0; 357]);
            // Second read hits hot ReadCache synchronously.
            assert_eq!(
                read(&mut session, 0, 201),
                (false, Status::Ok, vec![0; 357])
            );

            // Push more hot writes and run a second hot compaction.
            for key in 200..328u64 {
                let mut req = VarRequest::<false>::new(key, 73, 357);
                req.data.fill(99);
                assert_eq!(session.upsert(&mut req, key), Status::Ok);
            }
        }
        let cut2 = store.hot_compaction_limit();
        assert!(cut2 > cut1);
        assert_eq!(store.compact_hot(cut2, 2).unwrap().begin_address, cut2);

        {
            let mut session = store.try_start_session().unwrap();
            // Cold-cached key 0 survives hot GC and still hits hot ReadCache synchronously.
            assert_eq!(
                read(&mut session, 0, 400),
                (false, Status::Ok, vec![0; 357])
            );
        }
        // Compact cold store while key 0 is cached in hot ReadCache.
        let cold_cut = store.cold_compaction_limit();
        assert!(cold_cut.page() > 0);
        assert_eq!(
            store.compact_cold(cold_cut, 2).unwrap().begin_address,
            cold_cut
        );
        {
            let mut session = store.try_start_session().unwrap();
            // Cached key 0 still hits hot ReadCache synchronously after compact_cold.
            assert_eq!(
                read(&mut session, 0, 401),
                (false, Status::Ok, vec![0; 357])
            );
            // Uncached cold key 1 remains readable from the compacted cold store.
            assert_eq!(read(&mut session, 1, 402).2, vec![1; 357]);
        }
        store.checkpoint().unwrap()
    };
    drop(store);

    // Recover into a fresh F2Kv and verify all keys (cold-cached entries were resolved to unused).
    let mut reopened = F2Kv::<VarKey, VarValue>::open(config).unwrap();
    reopened.recover(token).unwrap();
    let mut session = reopened.try_start_session().unwrap();
    assert_eq!(read(&mut session, 0, 500).2, vec![0; 357]);
    assert_eq!(
        read(&mut session, 0, 501),
        (false, Status::Ok, vec![0; 357])
    );
    assert_eq!(read(&mut session, 200, 502).2, vec![99; 357]);
}

#[test]
fn f2_read_cache_concurrent_reads_writes_and_compaction_remain_monotonic() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const KEYS: u64 = 96;
    const ROUNDS: u64 = 4;
    let dir = TestDirectory::new("f2-rc-concurrent");
    let store = seeded_cold_store(&dir, KEYS, 189, true);
    let done = AtomicBool::new(false);

    std::thread::scope(|scope| {
        // Two writers increment per-key counters via RMW (monotonic).
        let writers: Vec<_> = (0..2u64)
            .map(|writer| {
                let store = &store;
                scope.spawn(move || {
                    let mut session = store.try_start_session().unwrap();
                    let mut serial = 1u64;
                    for round in 0..ROUNDS {
                        for key in 0..KEYS {
                            let mut op = VarRequest::<false>::new(key, 73, 0);
                            op.increment = 1;
                            op.suffix.push((writer + round) as u8);
                            let status = session.rmw(&mut op, serial);
                            serial += 1;
                            if status == Status::Pending {
                                assert!(session.complete_pending(true));
                                assert_eq!(op.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                            } else {
                                assert_eq!(status, Status::Ok);
                            }
                        }
                    }
                })
            })
            .collect();
        // Two readers continuously read all keys and assert monotonic counters.
        for reader in 0..2u64 {
            let store = &store;
            let done = &done;
            scope.spawn(move || {
                let mut session = store.try_start_session().unwrap();
                let mut seen = vec![0u64; KEYS as usize];
                let mut serial = 1u64;
                let mut round = 0u64;
                while !done.load(Ordering::Acquire) {
                    for i in 0..KEYS {
                        let key = (i * 7 + reader + round) % KEYS;
                        let (_, status, bytes) = read(&mut session, key, serial);
                        serial += 1;
                        assert_eq!(status, Status::Ok);
                        let count = u64::from_le_bytes(bytes[..8].try_into().unwrap());
                        assert!(
                            count >= seen[key as usize],
                            "key {key} regressed from {} to {count}",
                            seen[key as usize]
                        );
                        seen[key as usize] = count;
                    }
                    round += 1;
                }
            });
        }
        // Background compact_hot thread exercising hot_cut + GC + cold cache concurrently.
        {
            let store = &store;
            let done = &done;
            scope.spawn(move || {
                while !done.load(Ordering::Acquire) {
                    let cut = store.hot_compaction_limit();
                    if cut.page() > 0 {
                        let _ = store.compact_hot(cut, 1);
                    }
                    std::thread::yield_now();
                }
            });
        }
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Release);
    });

    let mut session = store.try_start_session().unwrap();
    for key in 0..KEYS {
        let (_, status, bytes) = read(&mut session, key, key + 1);
        assert_eq!(status, Status::Ok);
        let initial = u64::from_le_bytes([key as u8; 8]);
        let expected = initial.wrapping_add(2 * ROUNDS);
        let actual = u64::from_le_bytes(bytes[..8].try_into().unwrap());
        assert_eq!(actual, expected, "key {key} final count mismatch");
    }
}

fn run_multi_worker_routing(workers: usize, hot_read_cache: bool, auto_compaction: bool) {
    use rasterkv::AutoCompactionConfig;
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    let label = format!("f2-mw-{workers}-rc{hot_read_cache}-ac{auto_compaction}");
    let dir = TestDirectory::new(&label);
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let total_seed = 16 + (workers as u64) * 32;
    let cold = ColdStore::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let mut session = cold.try_start_session().unwrap();
        for key in 0..total_seed {
            let mut request = VarRequest::<false>::new(key, 73, 400);
            request.data.fill(key as u8);
            request.data[..8].copy_from_slice(&0u64.to_le_bytes());
            let status = session.upsert(&mut request, key + 1);
            assert!(matches!(status, Status::Ok | Status::Pending));
            assert!(session.complete_pending(true));
        }
    }
    let hot = FasterKv::open(StoreConfig {
        index_buckets: 256,
        filepath: Some(dir.0.join("hot")),
        read_cache: hot_read_cache.then_some(ReadCacheConfig {
            pre_allocate: false,
            log,
        }),
        log,
        ..StoreConfig::default()
    })
    .unwrap();
    let store = Arc::new(F2Kv::new(hot, cold));
    let compactor = auto_compaction.then(|| {
        let cfg = AutoCompactionConfig {
            check_interval: Duration::from_millis(5),
            threads: 2,
            ..AutoCompactionConfig::with_budget(16 << 10)
        };
        store.spawn_auto_compaction(Some(cfg), Some(cfg))
    });

    let barrier = Barrier::new(workers);
    let shared_increments: u64 = 8;
    std::thread::scope(|scope| {
        for worker in 0..workers {
            let store = &store;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut session = store.try_start_session().unwrap();
                let mut serial = 0u64;
                let base = 16 + (worker as u64) * 32;
                barrier.wait();

                // Read cold-only keys.
                for key in base..base + 8 {
                    serial += 1;
                    let (_, status, value) = read(&mut session, key, serial);
                    let mut expected = vec![key as u8; 400];
                    expected[..8].copy_from_slice(&0u64.to_le_bytes());
                    assert_eq!(status, Status::Ok);
                    assert_eq!(value, expected);
                }

                // Upsert hot keys.
                let marker = (worker as u8).wrapping_add(100);
                for key in base + 8..base + 16 {
                    serial += 1;
                    let mut req = VarRequest::<false>::new(key, 73, 64);
                    req.data.fill(marker);
                    assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                }

                // Force-tombstone delete cold keys.
                for key in base + 16..base + 20 {
                    serial += 1;
                    let req = VarRequest::<false>::new(key, 73, 0);
                    assert_eq!(session.delete(&req, serial), Status::Ok);
                }

                // Disjoint cross-layer RMW with growth.
                for key in base + 20..base + 28 {
                    serial += 1;
                    let mut req = VarRequest::<false>::new(key, 73, 0);
                    req.increment = (worker as u64) + 1;
                    req.suffix.push((worker as u8) + 1);
                    let status = session.rmw(&mut req, serial);
                    if status == Status::Pending {
                        assert!(session.complete_pending(true));
                        assert_eq!(req.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                    } else {
                        assert_eq!(status, Status::Ok);
                    }
                }

                // Shared-key concurrent cross-layer RMW.
                for round in 0..shared_increments {
                    for key in 0..4u64 {
                        serial += 1;
                        let mut req = VarRequest::<false>::new(key, 73, 0);
                        req.increment = 1;
                        let status = session.rmw(&mut req, serial);
                        if status == Status::Pending {
                            assert!(session.complete_pending(true));
                            assert_eq!(req.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                        } else {
                            assert_eq!(status, Status::Ok);
                        }
                    }
                    if round % 2 == 1 {
                        session.refresh();
                    }
                }
                assert!(session.complete_pending(true));
            });
        }
    });
    drop(compactor);

    let mut verify = store.try_start_session().unwrap();
    let mut serial = 0u64;
    for key in 0..4u64 {
        serial += 1;
        let (_, status, data) = read(&mut verify, key, serial);
        assert_eq!(status, Status::Ok);
        assert_eq!(data.len(), 400);
        assert_eq!(
            u64::from_le_bytes(data[..8].try_into().unwrap()),
            (workers as u64) * shared_increments
        );
    }
    for worker in 0..workers {
        let base = 16 + (worker as u64) * 32;
        let marker = (worker as u8).wrapping_add(100);
        for key in base..base + 8 {
            serial += 1;
            let (_, status, data) = read(&mut verify, key, serial);
            let mut expected = vec![key as u8; 400];
            expected[..8].copy_from_slice(&0u64.to_le_bytes());
            assert_eq!(status, Status::Ok);
            assert_eq!(data, expected);
        }
        for key in base + 8..base + 16 {
            serial += 1;
            let (_, status, data) = read(&mut verify, key, serial);
            assert_eq!(status, Status::Ok);
            assert_eq!(data, vec![marker; 64]);
        }
        for key in base + 16..base + 20 {
            serial += 1;
            let (_, status, data) = read(&mut verify, key, serial);
            assert_eq!(status, Status::NotFound);
            assert!(data.is_empty());
        }
        for key in base + 20..base + 28 {
            serial += 1;
            let (_, status, data) = read(&mut verify, key, serial);
            assert_eq!(status, Status::Ok);
            assert_eq!(data.len(), 401);
            assert_eq!(
                u64::from_le_bytes(data[..8].try_into().unwrap()),
                (worker as u64) + 1
            );
            assert_eq!(data[400], (worker as u8) + 1);
        }
    }
}

#[test]
fn multi_worker_routing_matrix() {
    for workers in [2, 4] {
        for hot_read_cache in [false, true] {
            for auto_compaction in [false, true] {
                run_multi_worker_routing(workers, hot_read_cache, auto_compaction);
            }
        }
    }
}

#[test]
fn multi_worker_concurrent_ops_with_explicit_hot_and_cold_compaction() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};

    let dir = TestDirectory::new("f2-mw-explicit-compaction");
    let store = Arc::new(seeded_store(&dir, false));
    let workers = 4usize;
    let barrier = Barrier::new(workers + 1);
    let done = AtomicBool::new(false);

    std::thread::scope(|scope| {
        let maint_store = &store;
        let maint_barrier = &barrier;
        let maint_done = &done;
        let maint = scope.spawn(move || {
            maint_barrier.wait();
            while !maint_done.load(Ordering::Acquire) {
                let hot_cut = maint_store.hot_compaction_limit();
                if hot_cut.page() > 0 {
                    assert!(maint_store.compact_hot(hot_cut, 2).unwrap().begin_address >= hot_cut);
                }
                let cold_cut = maint_store.cold_compaction_limit();
                if cold_cut.page() > 0 {
                    assert!(
                        maint_store.compact_cold(cold_cut, 2).unwrap().begin_address >= cold_cut
                    );
                }
                std::thread::yield_now();
            }
        });

        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut session = store.try_start_session().unwrap();
                    let mut serial = 0u64;
                    let base = (worker as u64) * 32;
                    barrier.wait();
                    for round in 0..3u8 {
                        for offset in 0..16u64 {
                            let key = base + offset;
                            serial += 1;
                            let mut req = VarRequest::<false>::new(key, 73, 400);
                            req.data.fill(round + (worker as u8) + 10);
                            assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                        }
                        for offset in 16..24u64 {
                            let key = base + offset;
                            serial += 1;
                            let (_, status, data) = read(&mut session, key, serial);
                            assert_eq!(status, Status::Ok);
                            assert_eq!(data, vec![key as u8; 400]);
                        }
                        for offset in 24..28u64 {
                            let key = base + offset;
                            serial += 1;
                            let mut req = VarRequest::<false>::new(key, 73, 0);
                            req.increment = 1;
                            let status = session.rmw(&mut req, serial);
                            if status == Status::Pending {
                                assert!(session.complete_pending(true));
                                assert_eq!(req.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                            } else {
                                assert_eq!(status, Status::Ok);
                            }
                        }
                        session.refresh();
                    }
                    assert!(session.complete_pending(true));
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }
        done.store(true, Ordering::Release);
        maint.join().unwrap();
    });

    let mut verify = store.try_start_session().unwrap();
    let mut serial = 0u64;
    for worker in 0..workers {
        let base = (worker as u64) * 32;
        for offset in 0..16u64 {
            serial += 1;
            let (_, status, data) = read(&mut verify, base + offset, serial);
            assert_eq!(status, Status::Ok);
            assert_eq!(data, vec![2 + (worker as u8) + 10; 400]);
        }
        for offset in 16..24u64 {
            serial += 1;
            let (_, status, data) = read(&mut verify, base + offset, serial);
            assert_eq!(status, Status::Ok);
            assert_eq!(data, vec![(base + offset) as u8; 400]);
        }
        for offset in 24..28u64 {
            let key = base + offset;
            serial += 1;
            let (_, status, data) = read(&mut verify, key, serial);
            assert_eq!(status, Status::Ok);
            let initial = u64::from_le_bytes([key as u8; 8]);
            assert_eq!(
                u64::from_le_bytes(data[..8].try_into().unwrap()),
                initial.wrapping_add(3)
            );
        }
    }
}

mod atomic_migration {
    use super::TestDirectory;
    use rasterkv::LogConfig;
    use rasterkv::{
        DeleteContext, Key, KeyContext, ReadContext, Status, UpsertContext, Value, ValueSlot,
    };
    use rasterkv::{F2Config, F2Kv, F2Session};
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[repr(transparent)]
    struct SlotKey(u64);

    impl SlotKey {
        /// Encodes `bucket` (bits 0..4), `tag` (bits 48..51), and `id` (bits 4..48)
        /// so tests can target exact `ColdIndex` chunks and slot 0 while keeping
        /// distinct hot-index keys.
        const fn new(chunk_sel: u8, id: u64) -> Self {
            let bucket = (chunk_sel as u64) & 0x0f;
            let tag = ((chunk_sel as u64) >> 4) & 0x07;
            let mid = (id & ((1u64 << 44) - 1)) << 4;
            Self(bucket | mid | (tag << 48))
        }
    }

    // SAFETY: Fixed-size integer wrapper with no owned resources; hash keeps low
    // bucket bits and bits `48..56` intact for `ColdIndex` targeting while mixing
    // middle bits for hot index spread.
    unsafe impl Key for SlotKey {
        fn hash(&self) -> u64 {
            let bucket = self.0 & 0x0f;
            let mid = ((self.0 >> 4) & ((1u64 << 44) - 1)).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                & ((1u64 << 44) - 1);
            let tag = (self.0 >> 48) & 0x07;
            bucket | (mid << 4) | (tag << 48)
        }
    }

    #[repr(C)]
    struct AtomicVal {
        counter: AtomicU64,
        tag: u64,
        payload: [u64; 30],
    }

    // SAFETY: `#[repr(C)]` struct with no padding or owned resources; every bit
    // pattern is valid and `initialize_empty` writes all 256 bytes.
    unsafe impl Value for AtomicVal {
        fn initialize_empty(slot: ValueSlot<'_, Self>) {
            slot.write(Self {
                counter: AtomicU64::new(0),
                tag: 0,
                payload: [0; 30],
            });
        }
    }

    #[derive(Clone)]
    struct AtomicReq<K> {
        key: K,
        counter: u64,
        tag: u64,
        out: Rc<Cell<Option<(Status, u64, u64)>>>,
    }

    impl<K> AtomicReq<K> {
        fn new(key: K, counter: u64, tag: u64) -> Self {
            Self {
                key,
                counter,
                tag,
                out: Rc::new(Cell::new(None)),
            }
        }
    }

    // SAFETY: Owns a complete inline key `K`.
    unsafe impl<K: Key> KeyContext<K> for AtomicReq<K> {
        fn key(&self) -> &K {
            &self.key
        }
    }

    impl<K: Key> ReadContext<K, AtomicVal> for AtomicReq<K> {
        fn get(&mut self, value: &AtomicVal) {
            self.counter = value.counter.load(Ordering::Acquire);
            self.tag = value.tag;
            assert!(value.payload.iter().all(|&word| word == value.tag));
        }

        fn on_complete(&mut self, status: Status) {
            self.out.set(Some((status, self.counter, self.tag)));
        }
    }

    // SAFETY: Initializes all 256 bytes of `AtomicVal` via `ValueSlot::write`.
    unsafe impl<K: Key> UpsertContext<K, AtomicVal> for AtomicReq<K> {
        fn put(&mut self, slot: ValueSlot<'_, AtomicVal>) {
            slot.write(AtomicVal {
                counter: AtomicU64::new(self.counter),
                tag: self.tag,
                payload: [self.tag; 30],
            });
        }

        fn put_atomic(&mut self, _: &AtomicVal) -> bool {
            false
        }

        fn on_complete(&mut self, status: Status) {
            self.out.set(Some((status, self.counter, self.tag)));
        }
    }

    // SAFETY: Owns a complete inline key `K` through deferred deletion.
    unsafe impl<K: Key> DeleteContext<K> for AtomicReq<K> {
        fn on_complete(&mut self, status: Status) {
            self.out.set(Some((status, self.counter, self.tag)));
        }
    }

    fn read_atomic<K: Key + Clone>(
        session: &mut F2Session<'_, K, AtomicVal>,
        key: K,
        serial: u64,
    ) -> (bool, Status, u64, u64) {
        let mut req = AtomicReq::new(key, 0, 0);
        let status = session.read(&mut req, serial);
        let pending = status == Status::Pending;
        if pending {
            assert!(session.complete_pending(true));
        } else {
            ReadContext::on_complete(&mut req, status);
        }
        let (done, counter, tag) = req.out.take().expect("completed atomic read");
        (pending, done, counter, tag)
    }

    fn small_log(memory_pages: u64) -> LogConfig {
        LogConfig {
            page_bits: 12,
            memory_pages,
            mutable_fraction: 0.5,
        }
    }

    #[test]
    fn atomic_value_compact_hot_and_cold_sync_and_pending() {
        // Phase 1: Synchronous ColdIndex path (`cold_index_log` keeps all chunks in memory).
        {
            let dir = TestDirectory::new("f2-atomic-sync");
            let log = small_log(4);
            let index_log = small_log(16);
            let store = F2Kv::<u64, AtomicVal>::open(F2Config {
                hot_index_buckets: 16,
                cold_index_buckets: 16,
                hot_log: log,
                cold_log: log,
                cold_index_log: index_log,
                ..F2Config::new(&dir.0)
            })
            .unwrap();

            {
                let mut session = store.try_start_session().unwrap();
                let mut serial = 0u64;
                // Populate keys 0..64 (272-byte records -> 15/page -> >4 pages).
                for key in 0..64u64 {
                    serial += 1;
                    let mut req = AtomicReq::new(key, key * 10 + 1, key ^ 0x55aa);
                    assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                }
                // Shadow key 0 and delete key 1 in hot before compaction.
                serial += 1;
                let mut overwrite = AtomicReq::new(0, 999, 0xbeef);
                assert_eq!(session.upsert(&mut overwrite, serial), Status::Ok);
                serial += 1;
                let del = AtomicReq::new(1, 0, 0);
                assert_eq!(session.delete(&del, serial), Status::Ok);
                for key in 200..264u64 {
                    serial += 1;
                    let mut filler = AtomicReq::new(key, key * 10 + 2, key ^ 0xaa55);
                    assert_eq!(session.upsert(&mut filler, serial), Status::Ok);
                }
            }

            // Single-threaded compact_hot (LogRecordIterator::DoublePage + sync ColdIndex).
            let cut1 = store.hot_compaction_limit();
            assert!(cut1.page() > 0);
            assert_eq!(store.compact_hot(cut1, 1).unwrap().begin_address, cut1);

            // Push one more batch and run 2-worker compact_hot.
            {
                let mut session = store.try_start_session().unwrap();
                for key in 400..464u64 {
                    let mut req = AtomicReq::new(key, key * 10 + 3, key);
                    assert_eq!(session.upsert(&mut req, key), Status::Ok);
                }
            }
            let cut2 = store.hot_compaction_limit();
            assert!(cut2 > cut1);
            assert_eq!(store.compact_hot(cut2, 2).unwrap().begin_address, cut2);

            // Compact cold with 1 thread and then 2 threads.
            let cold_cut1 = store.cold_compaction_limit();
            assert!(cold_cut1.page() > 0);
            assert_eq!(
                store.compact_cold(cold_cut1, 1).unwrap().begin_address,
                cold_cut1
            );

            let mut session = store.try_start_session().unwrap();
            let (_, status, c0, t0) = read_atomic(&mut session, 0, 1);
            assert_eq!((status, c0, t0), (Status::Ok, 999, 0xbeef));
            assert_eq!(read_atomic(&mut session, 1, 2).1, Status::NotFound);
            let (_, status, c2, t2) = read_atomic(&mut session, 2, 3);
            assert_eq!((status, c2, t2), (Status::Ok, 21, 2 ^ 0x55aa));
            let (_, status, c200, t200) = read_atomic(&mut session, 200, 4);
            assert_eq!((status, c200, t200), (Status::Ok, 2002, 200 ^ 0xaa55));
        }

        // Phase 2: Pending ColdIndex path (small `cold_index_log` evicts chunks to disk).
        {
            let dir = TestDirectory::new("f2-atomic-pending");
            let log = small_log(4);
            let store = F2Kv::<SlotKey, AtomicVal>::open(F2Config {
                hot_index_buckets: 32,
                cold_index_buckets: 16,
                hot_log: log,
                cold_log: log,
                cold_index_log: log,
                ..F2Config::new(&dir.0)
            })
            .unwrap();

            // Seed ColdStore with chunk_sel 0..80 (80 distinct chunks -> ~5.3 pages on 4-page
            // ColdIndex, evicting chunk_sel 0..30 to disk before hot compaction runs).
            {
                let mut cold = store.cold_store().try_start_session().unwrap();
                for sel in 0..80u8 {
                    let key = SlotKey::new(sel, sel as u64);
                    let mut req = AtomicReq::new(key, (sel as u64) + 100, sel as u64);
                    let status = cold.upsert(&mut req, sel as u64 + 1);
                    assert!(matches!(status, Status::Ok | Status::Pending));
                    assert!(cold.complete_pending(true));
                }
            }

            // Populate hot records targeting evicted chunk_sel 0..8 and push past hot pages.
            {
                let mut session = store.try_start_session().unwrap();
                let mut serial = 0u64;
                for i in 0..80u64 {
                    serial += 1;
                    let sel = (i % 8) as u8;
                    let key = SlotKey::new(sel, 1000 + i);
                    let mut req = AtomicReq::new(key, 5000 + i, sel as u64);
                    assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                }
            }

            let hot_cut = store.hot_compaction_limit();
            assert!(hot_cut.page() > 0);
            assert_eq!(
                store.compact_hot(hot_cut, 1).unwrap().begin_address,
                hot_cut
            );

            // Cold compaction with evicted ColdIndex chunks also hits Pending and clones
            // `MigrationWords::Borrowed` -> `MigrationWords::Owned`.
            let cold_cut = store.cold_compaction_limit();
            assert!(cold_cut.page() > 0);
            assert_eq!(
                store.compact_cold(cold_cut, 1).unwrap().begin_address,
                cold_cut
            );

            let mut session = store.try_start_session().unwrap();
            let mut serial = 0u64;
            for i in 0..80u64 {
                serial += 1;
                let sel = (i % 8) as u8;
                let key = SlotKey::new(sel, 1000 + i);
                let (_, status, counter, tag) = read_atomic(&mut session, key, serial);
                assert_eq!((status, counter, tag), (Status::Ok, 5000 + i, sel as u64));
            }
            for sel in 0..80u8 {
                serial += 1;
                let key = SlotKey::new(sel, sel as u64);
                let (_, status, counter, tag) = read_atomic(&mut session, key, serial);
                assert_eq!(
                    (status, counter, tag),
                    (Status::Ok, (sel as u64) + 100, sel as u64)
                );
            }
        }
    }

    #[test]
    fn atomic_value_compaction_concurrent_conflict_retry() {
        let dir = TestDirectory::new("f2-atomic-conflict");
        let log = small_log(4);
        let store = F2Kv::<SlotKey, AtomicVal>::open(F2Config {
            hot_index_buckets: 32,
            cold_index_buckets: 16,
            hot_log: log,
            cold_log: log,
            cold_index_log: log,
            ..F2Config::new(&dir.0)
        })
        .unwrap();

        // Seed chunk_sel 0..80 so chunk_sel 0 and 1 are evicted to disk.
        {
            let mut cold = store.cold_store().try_start_session().unwrap();
            for sel in 0..80u8 {
                let key = SlotKey::new(sel, 10_000 + sel as u64);
                let mut req = AtomicReq::new(key, 700 + sel as u64, sel as u64);
                let status = cold.upsert(&mut req, sel as u64 + 1);
                assert!(matches!(status, Status::Ok | Status::Pending));
                assert!(cold.complete_pending(true));
            }
        }

        // Fill multiple hot pages where every record maps to the exact same ColdIndex
        // slot (`chunk_sel = 0`), then run 2-worker `compact_hot` so workers contend
        // on the same evicted ColdIndex slot and retry on `Status::Aborted`.
        {
            let mut session = store.try_start_session().unwrap();
            for i in 0..80u64 {
                let key = SlotKey::new(0, 20_000 + i);
                let mut req = AtomicReq::new(key, 80_000 + i, i ^ 0x33);
                assert_eq!(session.upsert(&mut req, i + 1), Status::Ok);
            }
        }
        let hot_cut = store.hot_compaction_limit();
        assert!(hot_cut.page() >= 2);
        assert_eq!(
            store.compact_hot(hot_cut, 2).unwrap().begin_address,
            hot_cut
        );

        // Directly contend two ColdStore sessions on evicted `chunk_sel = 1` to
        // exercise re-entrant `pending_index_ops` conflict retries.
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            for worker in 0..2u64 {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut cold = store.cold_store().try_start_session().unwrap();
                    barrier.wait();
                    for round in 0..8u64 {
                        let key = SlotKey::new(1, 30_000 + worker * 100 + round);
                        let mut req = AtomicReq::new(key, 90_000 + worker * 100 + round, worker);
                        let status = cold.upsert(&mut req, round + 1);
                        if status == Status::Pending {
                            assert!(cold.complete_pending(true));
                            assert_eq!(req.out.take().map(|r| r.0), Some(Status::Ok));
                        } else {
                            assert_eq!(status, Status::Ok);
                        }
                    }
                });
            }
        });

        let cold_cut = store.cold_compaction_limit();
        assert!(cold_cut.page() >= 2);
        assert_eq!(
            store.compact_cold(cold_cut, 2).unwrap().begin_address,
            cold_cut
        );

        let mut session = store.try_start_session().unwrap();
        let mut serial = 0u64;
        for i in 0..80u64 {
            serial += 1;
            let key = SlotKey::new(0, 20_000 + i);
            let (_, status, counter, tag) = read_atomic(&mut session, key, serial);
            assert_eq!((status, counter, tag), (Status::Ok, 80_000 + i, i ^ 0x33));
        }
        for worker in 0..2u64 {
            for round in 0..8u64 {
                serial += 1;
                let key = SlotKey::new(1, 30_000 + worker * 100 + round);
                let (_, status, counter, tag) = read_atomic(&mut session, key, serial);
                assert_eq!(
                    (status, counter, tag),
                    (Status::Ok, 90_000 + worker * 100 + round, worker)
                );
            }
        }
    }
}
