use super::*;

#[test]
fn buffered_stream_reuses_a_flushed_page_and_notifies_parked_readers() {
    use std::sync::atomic::Ordering;
    let data = Arc::new(InMemFaultDevice::new());
    let mut config = test_config(2048);
    config.data_device.io_backend = crate::device::IoBackend::IoUring;
    let store = ColdStore::with_devices(
        config,
        None,
        Arc::new(InMemFaultDevice::new()),
        data.clone(),
    )
    .unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let before = data.read_count.load(Ordering::Acquire);
    for key in 1..=32 {
        let mut op = request(key, 0);
        assert_eq!(session.read(&mut op, 2048 + key), Status::Pending);
        assert!(op.completion.get().is_none());
        assert!(session.complete_pending_wait(Some(std::time::Duration::from_secs(1))));
        assert_eq!(op.completion.take(), Some((Status::Ok, key)));
        assert_eq!(store.pending_ios(), 0);
    }
    assert_eq!(data.read_count.load(Ordering::Acquire) - before, 8);
}

#[test]
fn overlapping_cold_reads_expand_a_region_only_once() {
    use std::sync::atomic::Ordering;
    let data = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let store = ColdStore::with_devices(
        test_config(2048),
        None,
        Arc::new(InMemFaultDevice::new()),
        data.clone(),
    )
    .unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let mut seed = request(1, 0);
    let status = session.read(&mut seed, 2049);
    assert_eq!(finish(&mut session, &seed, status), Status::Ok);

    let mut other = store.start_session();
    for (serial, short) in [(1, true), (2, false)] {
        let before = data.read_count.load(Ordering::Acquire);
        data.short_read.store(short, Ordering::Release);
        data.defer_read();
        let mut first = request(32, 0);
        assert_eq!(session.read(&mut first, 2049 + serial), Status::Pending);
        assert!(!session.complete_pending(false));
        let mut second = request(64, 0);
        assert_eq!(other.read(&mut second, serial), Status::Pending);
        assert!(!other.complete_pending(false));
        assert!(second.completion.get().is_none());
        assert_eq!(store.pending_ios(), 1);
        data.resume_read();
        assert!(other.complete_pending_wait(Some(std::time::Duration::from_secs(1))));
        assert!(session.complete_pending(true));
        if short {
            assert_eq!(first.completion.take().unwrap().0, Status::IoError);
            assert_eq!(second.completion.take().unwrap().0, Status::IoError);
        } else {
            assert_eq!(first.completion.take(), Some((Status::Ok, 32)));
            assert_eq!(second.completion.take(), Some((Status::Ok, 64)));
        }
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(data.read_count.load(Ordering::Acquire), before + 1);
    }
}

#[test]
fn direct_cold_reads_share_immutable_sectors_and_follow_new_versions() {
    use std::sync::atomic::Ordering;
    let data = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let index = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let store =
        ColdStore::<u64, u64>::with_devices(test_config(1024), None, index.clone(), data.clone())
            .unwrap();
    let mut session = store.start_session();
    let mut count = 0;
    while store.data.head_address().page() == 0 {
        let k = count;
        count += 1;
        assert!(count < 10_000);
        let mut op = request(k, k + 1);
        let st = session.upsert(&mut op, k + 1);
        assert_eq!(finish(&mut session, &op, st), Status::Ok);
    }

    let read = |session: &mut ColdStoreSession<'_, u64, u64>, key, serial| {
        let mut op = request(key, 0);
        assert_eq!(session.read(&mut op, serial), Status::Pending);
        assert!(op.completion.get().is_none());
        assert!(session.complete_pending(true));
        assert_eq!(store.pending_ios(), 0);
        op.completion.take().unwrap()
    };
    let before = data.read_count.load(Ordering::Acquire);
    data.short_read.store(true, Ordering::Release);
    assert_eq!(read(&mut session, 0, count + 1).0, Status::IoError);
    assert_eq!(read(&mut session, 0, count + 2), (Status::Ok, 1));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 2);
    let index_reads = index.read_count.load(Ordering::Acquire);
    assert_eq!(read(&mut session, 0, count + 3), (Status::Ok, 1));
    assert_eq!(index.read_count.load(Ordering::Acquire), index_reads);
    assert_eq!(read(&mut session, 1, count + 4), (Status::Ok, 2));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 2);
    assert_eq!(read(&mut session, 32, count + 5), (Status::Ok, 33));
    assert_eq!(read(&mut session, 128, count + 6), (Status::Ok, 129));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 3);
    drop(session);
    let mut session = store.start_session();
    assert_eq!(read(&mut session, 1, 1), (Status::Ok, 2));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 3);
    let mut change = request(1, 9);
    let status = session.rmw(&mut change, 2);
    assert_eq!(finish(&mut session, &change, status), Status::Ok);
    let mut latest = request(1, 0);
    assert_eq!(session.read(&mut latest, 3), Status::Ok);
    assert_eq!(latest.value, 11);
    let remove = request(0, 0);
    let status = session.delete(&remove, 4, DeleteOptions::default());
    assert_eq!(finish(&mut session, &remove, status), Status::Ok);
    let mut deleted = request(0, 0);
    let status = session.read(&mut deleted, 5);
    assert_eq!(finish(&mut session, &deleted, status), Status::NotFound);
}

#[test]
fn packed_index_reads_survive_eviction_and_follow_compare_exchange() {
    use std::sync::atomic::Ordering;
    let disk = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let index = ColdIndex::with_device(
        ColdIndexConfig {
            index_buckets: 256,
            log: SMALL_LOG,
            ..Default::default()
        },
        None,
        disk.clone(),
    )
    .unwrap();
    let mut session = index.try_start_session().unwrap();
    let mut n = 0;
    let hash = |k: u64| k | ((k & 7) << 48) | (((k + 19) & 31) << 51);
    while index.log().head.load().page() == 0 {
        let address = Address::new(0, 64 + n * 8);
        assert_eq!(
            session.update(
                hash(n),
                ColdIndexUpdate::Set(address),
                2 * n + 1,
                |_| panic!("unexpected pending update")
            ),
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address)))
        );
        if n == 7 {
            let sibling = Address::new(1, 192);
            assert_eq!(
                session.update(
                    hash(n) ^ (1 << 51),
                    ColdIndexUpdate::Set(sibling),
                    2 * n + 2,
                    |_| panic!("expected in-place update")
                ),
                Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(sibling)))
            );
        }
        n += 1;
        assert!(n < 100);
    }
    n *= 2;
    disk.fail_reads.store(true, Ordering::Release);
    let reads = disk.read_count.load(Ordering::Acquire);
    for k in [0, 7, 11] {
        let observed = Rc::new(Cell::new(None));
        let done = observed.clone();
        assert_eq!(
            session.lookup(hash(k), n + 1, move |r| assert!(
                done.replace(Some(r)).is_none()
            )),
            Err(Status::Pending)
        );
        assert!(observed.get().is_none());
        assert_eq!(index.pending_ios(), 0);
        assert!(session.complete_pending_wait(Some(std::time::Duration::from_secs(1))));
        assert_eq!(
            observed.take(),
            Some(Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
                Address::new(0, 64 + k * 8)
            ))))
        );
        n += 1;
    }
    let updated = Address::new(2, 256);
    let observed = Rc::new(Cell::new(None));
    let done = observed.clone();
    assert_eq!(
        session.update(
            hash(7),
            ColdIndexUpdate::CompareExchange {
                expected: ColdIndexEntry::Published(Address::new(0, 120)),
                address: updated
            },
            n + 1,
            move |r| assert!(done.replace(Some(r)).is_none())
        ),
        Err(Status::Pending)
    );
    assert!(session.complete_pending(true));
    assert_eq!(
        observed.take(),
        Some(Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
            updated
        ))))
    );
    assert_eq!(
        session.lookup(hash(7), n + 2, |_| panic!("expected fresh value")),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(updated)))
    );
    assert_eq!(
        session.lookup(hash(7) ^ (1 << 51), n + 3, |_| panic!(
            "expected copied slot"
        )),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
            Address::new(1, 192)
        )))
    );
    assert_eq!(disk.read_count.load(Ordering::Acquire), reads);
}

#[test]
fn packed_index_preserves_records_across_concurrent_page_shifts() {
    let disk = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let index = ColdIndex::with_device(
        ColdIndexConfig {
            index_buckets: 256,
            log: SMALL_LOG,
            ..Default::default()
        },
        None,
        disk,
    )
    .unwrap();
    let hash = |k: u64| k | ((k & 7) << 48) | (((k * 19) & 31) << 51);
    let address = |k| Address::new(1, 64 + k * 8);
    std::thread::scope(|scope| {
        for first in 0..4 {
            let idx = &index;
            scope.spawn(move || {
                let mut writer = idx.try_start_session().unwrap();
                for k in (first..128).step_by(4) {
                    assert_eq!(
                        writer.update(
                            hash(k),
                            ColdIndexUpdate::Set(address(k)),
                            k + 1,
                            |_| panic!("unexpected pending update")
                        ),
                        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address(
                            k
                        ))))
                    );
                }
            });
        }
    });
    assert!(index.log().head.load().page() > 1);
    let mut reader = index.try_start_session().unwrap();
    for k in (0..128).rev() {
        let observed = Rc::new(Cell::new(None));
        let done = observed.clone();
        let result = reader.lookup(hash(k), 128 - k, move |r| {
            assert!(done.replace(Some(r)).is_none())
        });
        let result = if result == Err(Status::Pending) {
            assert!(reader.complete_pending(true));
            observed.take().unwrap()
        } else {
            result
        };
        assert_eq!(
            result,
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address(
                k
            ))))
        );
    }
}

#[test]
fn packed_index_repopulates_after_recovery_and_retries_short_reads() {
    use std::sync::atomic::Ordering;

    let root = std::env::temp_dir().join(format!("raster-cold-refill-{}", Guid::new()));
    let disk = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let open = || {
        ColdIndex::with_device(
            ColdIndexConfig {
                index_buckets: 4096,
                log: LogConfig {
                    page_bits: 18,
                    memory_pages: 8,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Some(root.clone()),
            disk.clone(),
        )
        .unwrap()
    };
    let address = |i| Address::new(1, 64 + 8 * i);
    let expected = |i| {
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address(
            i,
        ))))
    };
    let token = {
        let index = open();
        let mut writer = index.try_start_session().unwrap();
        for i in 0..3400 {
            assert_eq!(
                writer.update(i, ColdIndexUpdate::Set(address(i)), i + 1, |_| panic!(
                    "unexpected pending update"
                )),
                expected(i)
            );
        }
        let token = index.checkpoint(None, None).unwrap();
        assert!(writer.complete_pending(true));
        token
    };
    let mut index = open();
    index.recover(token).unwrap();
    assert!(index.log().head.load().page() > 0);
    let mut session = index.try_start_session().unwrap();
    let mut serial = 0;
    let mut read = |key| {
        serial += 1;
        let result = Rc::new(Cell::new(None));
        let observed = result.clone();
        assert_eq!(
            session.lookup(key, serial, move |r| assert!(
                observed.replace(Some(r)).is_none()
            )),
            Err(Status::Pending)
        );
        assert!(session.complete_pending(true));
        result.take().unwrap()
    };
    let initial = disk.read_count.load(Ordering::Acquire);
    for i in [0, 120, 16, 136, 32, 152, 48, 168] {
        assert_eq!(read(i), expected(i));
    }
    assert_eq!(disk.read_count.load(Ordering::Acquire), initial + 8);
    disk.short_read.store(true, Ordering::Release);
    assert_eq!(read(64), Err(Status::IoError));
    assert_eq!(read(64), expected(64));
    for i in [205, 325, 221, 341, 237, 357, 253, 373, 269] {
        assert_eq!(read(i), expected(i));
    }
    let after = disk.read_count.load(Ordering::Acquire);
    disk.fail_reads.store(true, Ordering::Release);
    for i in [1, 203, 206, 333] {
        assert_eq!(read(i), expected(i));
    }
    assert_eq!(disk.read_count.load(Ordering::Acquire), after);
    assert_eq!(read(204), Err(Status::IoError));
    disk.fail_reads.store(false, Ordering::Release);
    assert_eq!(read(204), expected(204));
    assert_eq!(read(1), expected(1));
    assert_eq!(disk.read_count.load(Ordering::Acquire), after + 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn compact_data_blocks_preserve_each_nonzero_value_across_sessions() {
    use std::sync::atomic::Ordering;

    #[derive(Clone)]
    struct Row(Request);

    fn value(key: u64) -> [u8; 512] {
        let mut bytes = [0x5a; 512];
        bytes[..8].copy_from_slice(&key.to_le_bytes());
        bytes[504..].copy_from_slice(&(!key).to_le_bytes());
        bytes
    }

    // SAFETY: The row owns its fixed-size key.
    unsafe impl KeyContext<u64> for Row {
        fn key(&self) -> &u64 {
            &self.0.key
        }
    }

    // SAFETY: Every put initializes all 512 bytes and appends a new record.
    unsafe impl UpsertContext<u64, [u8; 512]> for Row {
        fn put(&mut self, slot: ValueSlot<'_, [u8; 512]>) {
            slot.write(value(self.0.key + self.0.value));
        }
        fn put_atomic(&mut self, _: &[u8; 512]) -> bool {
            false
        }
        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(&mut self.0, status);
        }
    }

    impl ReadContext<u64, [u8; 512]> for Row {
        fn get(&mut self, bytes: &[u8; 512]) {
            assert_eq!(*bytes, value(self.0.key + self.0.value));
            self.0.value = self.0.key;
        }
        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(&mut self.0, status);
        }
    }

    let data = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let mut config = test_config(2048);
    config.data_log = LogConfig {
        page_bits: 17,
        memory_pages: 8,
        ..SMALL_LOG
    };
    config.index_log = config.data_log;
    let store = ColdStore::with_devices(
        config,
        None,
        Arc::new(InMemFaultDevice::new()),
        data.clone(),
    )
    .unwrap();
    let mut writer = store.start_session();
    for key in 0..1800 {
        assert_eq!(
            writer.upsert(&mut Row(request(key, 0)), key + 1),
            Status::Ok
        );
    }
    drop(writer);
    assert!(store.data.head_address().page() > 0);
    let read = |keys: &[u64]| {
        let mut session = store.start_session();
        for (i, &key) in keys.iter().enumerate() {
            let mut row = Row(request(key, 0));
            assert_eq!(session.read(&mut row, 1 + i as u64), Status::Pending);
            assert!(session.complete_pending(true));
            assert_eq!(row.0.completion.take(), Some((Status::Ok, key)));
        }
    };
    let initial = data.read_count.load(Ordering::Acquire);
    read(&[0, 1, 60]);
    let mut session = store.start_session();
    let mut update = Row(request(1, 100));
    let status = session.upsert(&mut update, 1);
    assert_eq!(finish(&mut session, &update.0, status), Status::Ok);
    let mut changed = Row(request(1, 100));
    assert_eq!(session.read(&mut changed, 2), Status::Ok);
    assert_eq!(changed.0.value, 1);
    let delete = request(60, 0);
    let status = session.delete(&delete, 3, DeleteOptions::default());
    assert_eq!(finish(&mut session, &delete, status), Status::Ok);
    let mut removed = Row(request(60, 0));
    let status = session.read(&mut removed, 4);
    assert_eq!(finish(&mut session, &removed.0, status), Status::NotFound);
    drop(session);
    assert_eq!(data.read_count.load(Ordering::Acquire), initial);
    read(&[64, 128, 72, 136, 80, 144, 88, 152, 96, 160]);
    let count = data.read_count.load(Ordering::Acquire);
    assert!(count > initial);
    read(&[112, 176, 113, 177]);
    assert_eq!(data.read_count.load(Ordering::Acquire), count);
    read(&[0]);
    assert_eq!(data.read_count.load(Ordering::Acquire), count + 1);
}

#[test]
fn packed_reads_keep_independent_deferred_results_while_the_data_stays_resident() {
    use std::sync::atomic::Ordering;
    let index = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let store = ColdStore::<u64, u64>::with_devices(
        test_config(1024),
        None,
        index.clone(),
        Arc::new(InMemFaultDevice::new()),
    )
    .unwrap();
    let pins = crate::common::reclaim::ReclaimTracker::new(1);
    let slot = pins.reserve().unwrap();
    let mut session = store.start_session();
    let mut serial = 0;
    while store.index.log().head.load().page() == 0 {
        serial += 1;
        assert!(serial < 100);
        let mut put = request(serial, serial + 7);
        let status = session.upsert(&mut put, serial);
        assert_eq!(finish(&mut session, &put, status), Status::Ok);
    }
    assert_eq!(store.data.head_address().page(), 0);
    let reads = index.read_count.load(Ordering::Acquire);
    index.fail_reads.store(true, Ordering::Release);
    let mut ops = [request(1, 0), request(2, 0), request(3, 0)];
    for op in &mut ops {
        serial += 1;
        assert_eq!(session.read(op, serial), Status::Pending);
        assert!(op.completion.get().is_none());
    }
    assert_eq!(store.pending_ios(), 0);
    assert!(session.complete_pending(true));
    for op in &ops {
        assert_eq!(op.completion.take(), Some((Status::Ok, op.key + 7)));
    }
    assert_eq!(index.read_count.load(Ordering::Acquire), reads);

    #[cfg(feature = "stats")]
    store.disable_stats_collection();
    session.set_disk_pins(
        pins.slot(slot).cold_data_pin(),
        pins.slot(slot).cold_index_pin(),
    );
    let mut read = request(1, 0);
    serial += 1;
    assert_eq!(session.read(&mut read, serial), Status::Pending);
    assert!(!pins.is_pinned(slot));
    index.fail_reads.store(false, Ordering::Release);
    let mut other = store.start_session();
    while store.data.head_address().page() == 0 {
        serial += 1;
        assert!(serial < 4096);
        let mut write = request(serial, serial + 7);
        let status = other.upsert(&mut write, serial);
        assert_eq!(finish(&mut other, &write, status), Status::Ok);
    }
    assert!(session.complete_pending(true));
    assert_eq!(read.completion.take(), Some((Status::Ok, 8)));
    assert!(pins.is_pinned(slot));
    drop(session);
    pins.release(slot);
}
