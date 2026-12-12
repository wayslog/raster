mod common;
use common::varlen::{self as variable, TestDirectory};
use rasterkv::*;

#[test]
fn forced_tombstones_preserve_boundaries_for_fixed_byte_arrays() {
    fn verify<const N: usize>() {
        let store = FasterKv::<SpanByteKey, [u8; N]>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        let mut session = store.start_session();
        let mut addresses = Vec::new();
        for key in [b"a".as_slice(), b"longer key", b""] {
            let delete = BytesDelete::new(key);
            addresses.push(store.tail_address());
            assert_eq!(
                session.delete_with_options(
                    &delete,
                    addresses.len() as u64,
                    DeleteOptions {
                        force_tombstone: true
                    }
                ),
                Status::Ok
            );
            assert_eq!(delete.status(), None);
        }
        let end = store.tail_address();
        store.shift_read_only_to(end);
        session.refresh();
        let mut records = store.scan_records(store.begin_address(), end, LogBuffering::SinglePage);
        for (expected, address) in [b"a".as_slice(), b"longer key", b""]
            .into_iter()
            .zip(addresses)
        {
            let record = records.next_record().unwrap().unwrap();
            assert_eq!(record.address, address);
            assert!(record.info.tombstone() && record.value.is_none());
            assert_eq!(record.key_bytes(), expected);
        }
        assert!(records.next_record().unwrap().is_none());
        assert_eq!(store.prune_checkpoints_except(&[]).unwrap(), 0);
    }
    verify::<0>();
    verify::<13>();
    verify::<64>();
}

#[test]
fn operation_options_preserve_default_behavior_and_control_missing_keys() {
    let dir = TestDirectory::new("options");
    let store = variable::store(&dir, false, false);
    let mut session = store.start_session();
    let mut op = variable::request(1, 41);
    op.increment = 1;
    let tail = store.tail_address();
    assert_eq!(
        session.rmw_with_options(
            &mut op,
            1,
            RmwOptions {
                create_if_not_exists: false
            }
        ),
        Status::NotFound
    );
    assert_eq!(store.tail_address(), tail);
    assert_eq!(session.delete(&op, 2), Status::NotFound);
    assert_eq!(
        session.delete_with_options(
            &op,
            3,
            DeleteOptions {
                force_tombstone: true
            }
        ),
        Status::Ok
    );
    assert!(store.tail_address() > tail);
    assert_eq!(session.read(&mut op, 4), Status::NotFound);
    assert_eq!(
        session.read_with_options(
            &mut op,
            5,
            ReadOptions {
                abort_if_tombstone: true
            }
        ),
        Status::Aborted
    );
    assert_eq!(
        session.rmw_with_options(
            &mut op,
            6,
            RmwOptions {
                create_if_not_exists: false
            }
        ),
        Status::NotFound
    );
    assert_eq!(session.rmw(&mut op, 7), Status::Ok);
    assert_eq!(op.read(&mut session, 8).0, Status::Ok);
}

#[test]
fn rmw_after_a_disk_collision_miss_obeys_create_if_not_exists() {
    let dir = TestDirectory::new("options-disk-collisions");
    let store = FasterKv::<variable::VarKey<true>, variable::VarValue>::open(StoreConfig {
        filepath: Some(dir.0.clone()),
        index_buckets: 1,
        ..variable::config(&dir, false)
    })
    .unwrap();
    let mut session = store.start_session();
    for key in 0..96 {
        let mut request = variable::VarRequest::new(key, 73, 400);
        assert_eq!(session.upsert(&mut request, key + 1), Status::Ok);
    }
    let tail = store.tail_address();
    let mut missing = variable::VarRequest::new(100, 73, 0);
    missing.suffix.extend_from_slice(b"created");
    missing.expected_rmw_status = Status::NotFound;
    assert_eq!(
        session.rmw_with_options(
            &mut missing,
            97,
            RmwOptions {
                create_if_not_exists: false
            }
        ),
        Status::Pending
    );
    assert!(session.complete_pending(true));
    assert_eq!(
        missing.out.borrow_mut().take(),
        Some((Status::NotFound, vec![]))
    );
    assert_eq!(store.tail_address(), tail);
    missing.expected_rmw_status = Status::Ok;
    assert_eq!(session.rmw(&mut missing, 98), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(missing.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    assert_eq!(
        missing.read(&mut session, 99),
        (Status::Ok, b"created".to_vec(), false)
    );
    let mut original = variable::VarRequest::new(0, 73, 0);
    assert_eq!(
        original.read(&mut session, 100),
        (Status::Ok, vec![88; 400], true)
    );
}

#[test]
fn pending_read_retains_abort_if_tombstone() {
    let dir = TestDirectory::new("options-pending");
    let store = variable::store(&dir, false, false);
    let mut session = store.start_session();
    let mut deleted = variable::request(0, 71);
    assert_eq!(
        session.delete_with_options(
            &deleted,
            0,
            DeleteOptions {
                force_tombstone: true
            }
        ),
        Status::Ok
    );
    for id in 1..500 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 600), id),
            Status::Ok
        );
    }
    assert_eq!(
        session.read_with_options(
            &mut deleted,
            501,
            ReadOptions {
                abort_if_tombstone: true
            }
        ),
        Status::Pending
    );
    assert!(session.complete_pending(true));
    assert_eq!(deleted.out.borrow_mut().take().unwrap().0, Status::Aborted);
    let tail = store.tail_address();
    deleted.expected_rmw_status = Status::NotFound;
    assert_eq!(
        session.rmw_with_options(
            &mut deleted,
            502,
            RmwOptions {
                create_if_not_exists: false
            }
        ),
        Status::Pending
    );
    assert!(session.complete_pending(true));
    assert_eq!(deleted.out.borrow_mut().take().unwrap().0, Status::NotFound);
    assert_eq!(store.tail_address(), tail);
}

#[test]
fn diagnostics_count_sessions_and_primary_bucket_chains() {
    let dir = TestDirectory::new("diagnostics");
    let store = variable::store(&dir, false, false);
    assert_eq!(store.num_active_sessions(), 0);
    assert_eq!(store.index_distribution().unwrap().get(&0), Some(&256));
    let mut session = store.start_session();
    let second = store.start_session();
    assert_eq!(store.num_active_sessions(), 2);
    drop(second);
    for id in 0..400 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 8), id),
            Status::Ok
        );
    }
    let histogram = store.index_distribution().unwrap();
    assert_eq!(histogram.values().sum::<usize>(), 256);
    assert_eq!(
        histogram
            .iter()
            .map(|(entries, buckets)| entries * buckets)
            .sum::<usize>(),
        400
    );
    assert_eq!(store.num_active_sessions(), 1);
}

#[test]
fn prepare_reads_hold_new_writes_until_the_checkpoint_prefix_is_fixed() {
    use std::time::{Duration, Instant};

    let dir = TestDirectory::new("prepare-retry");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let config = StoreConfig {
        filepath: Some(dir.0.clone()),
        index_buckets: 128,
        log,
        read_cache: Some(ReadCacheConfig {
            log,
            pre_allocate: false,
        }),
        ..Default::default()
    };
    let store = FasterKv::<SpanByteKey, SpanByte>::open(config.clone()).unwrap();
    let mut reader = store.start_session();
    for i in 1..=32u8 {
        let mut put = BytesUpsert::<SpanByte>::new([i], vec![i; 800]);
        assert_eq!(reader.upsert(&mut put, u64::from(i)), Status::Ok);
        reader.refresh();
    }
    let mut cached = BytesRead::new([1]);
    assert_eq!(reader.read(&mut cached, 33), Status::Pending);
    assert!(reader.complete_pending(true));
    assert_eq!(cached.take_result(), Some((Status::Ok, Some(vec![1; 800]))));
    assert_eq!(reader.read(&mut BytesRead::new([1]), 34), Status::Ok);
    let index = store.checkpoint_index(None).unwrap();
    assert!(reader.complete_pending(true));
    let mut writer = store.start_session();
    let writer_guid = writer.guid();
    let token = store.checkpoint_hybrid_log(None).unwrap();
    reader.refresh();
    assert_eq!(store.system_state().phase, Phase::Prepare);
    let mut reads = [1, 2, 3].map(|key| BytesRead::new([key]));
    for (serial, read) in (35..).zip(&mut reads) {
        assert_eq!(reader.read(read, serial), Status::Pending);
    }

    writer.refresh();
    assert_eq!(store.system_state().phase, Phase::InProgress);
    writer.refresh();
    let delete = BytesDelete::new([1]);
    let mut put = BytesUpsert::<SpanByte>::new([2], b"new");
    let mut rmw = BytesRmw::<SpanByte>::new([3], b"missing", |old| vec![old[0] + 1]);
    assert_eq!(
        writer.delete_with_options(&delete, 1, DeleteOptions::default()),
        Status::Pending
    );
    assert_eq!(writer.upsert(&mut put, 2), Status::Pending);
    assert_eq!(writer.rmw(&mut rmw, 3), Status::Pending);
    assert!(!writer.complete_pending(false));
    assert_eq!(
        (delete.status(), put.status(), rmw.status()),
        (None, None, None)
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let reads_done = reader.complete_pending(false);
        let writes_done = writer.complete_pending(false);
        if reads_done && writes_done {
            break;
        }
        assert!(Instant::now() < deadline, "{:?}", store.system_state());
    }
    for (key, read) in (1..).zip(reads) {
        assert_eq!(read.take_result(), Some((Status::Ok, Some(vec![key; 800]))));
    }
    for status in [delete.status(), put.status(), rmw.status()] {
        assert_eq!(status, Some(Status::Ok));
    }
    assert_eq!(writer.read(&mut BytesRead::new([1]), 4), Status::NotFound);
    for (key, value) in [(2, b"new".as_slice()), (3, &[4])] {
        let mut read = BytesRead::new([key]);
        assert_eq!(writer.read(&mut read, 4 + u64::from(key)), Status::Ok);
        assert_eq!(read.bytes(), Some(value));
    }
    drop(writer);
    drop(reader);
    drop(store);

    let mut reopened = FasterKv::<SpanByteKey, SpanByte>::open(config).unwrap();
    reopened.recover(index, token).unwrap();
    let (mut resumed, serial) = reopened.continue_session(writer_guid).unwrap();
    assert_eq!(serial, 0);
    for key in 1..=3u8 {
        let mut read = BytesRead::new([key]);
        assert_eq!(resumed.read(&mut read, u64::from(key)), Status::Pending);
        assert!(resumed.complete_pending(true));
        assert_eq!(read.take_result(), Some((Status::Ok, Some(vec![key; 800]))));
    }
}

#[test]
fn operation_options_survive_cache_and_checkpoint_transitions() {
    use rasterkv::Phase;
    for cache in [false, true] {
        let dir = TestDirectory::new(if cache {
            "options-cpr-cache"
        } else {
            "options-cpr-disk"
        });
        let store = variable::store(&dir, false, cache);
        let mut session = store.start_session();
        let mut deleted = variable::request(0, 71);
        assert_eq!(
            session.delete_with_options(
                &deleted,
                0,
                DeleteOptions {
                    force_tombstone: true
                }
            ),
            Status::Ok
        );
        for id in 1..500 {
            assert_eq!(
                session.upsert(&mut variable::request(id, 600), id),
                Status::Ok
            );
        }
        let mut live = variable::request(1, 0);
        assert_eq!(live.read(&mut session, 500).0, Status::Ok);
        if cache {
            assert_eq!(
                session.read_with_options(
                    &mut live,
                    501,
                    ReadOptions {
                        abort_if_tombstone: true
                    }
                ),
                Status::Ok
            );
            assert_eq!(live.data, vec![88; 600]);
        }
        let mut blocker = store.start_session();
        store.checkpoint_hybrid_log(None).unwrap();
        session.refresh();
        assert_eq!(store.system_state().phase, Phase::Prepare);
        let abort = ReadOptions {
            abort_if_tombstone: true,
        };
        assert_eq!(
            session.read_with_options(&mut deleted, 502, abort),
            Status::Pending
        );
        while session.pending_count() != 0 {
            session.complete_pending(false);
        }
        assert_eq!(deleted.out.borrow_mut().take().unwrap().0, Status::Aborted);
        let tail = store.tail_address();
        deleted.expected_rmw_status = Status::NotFound;
        assert_eq!(
            session.rmw_with_options(
                &mut deleted,
                503,
                RmwOptions {
                    create_if_not_exists: false
                }
            ),
            Status::Pending
        );
        while session.pending_count() != 0 {
            session.complete_pending(false);
        }
        assert_eq!(deleted.out.borrow_mut().take().unwrap().0, Status::NotFound);
        assert_eq!(store.tail_address(), tail);
        let mut missing = variable::request(1000, 24);
        assert_eq!(
            session.delete_with_options(
                &missing,
                504,
                DeleteOptions {
                    force_tombstone: true
                }
            ),
            Status::Ok
        );
        assert_eq!(
            session.read_with_options(&mut missing, 505, abort),
            Status::Aborted
        );
        blocker.refresh();
        session.refresh();
        assert_ne!(store.system_state().phase, Phase::Prepare);
        assert_eq!(
            session.read_with_options(&mut deleted, 506, abort),
            Status::Pending
        );
        while session.pending_count() != 0 {
            session.complete_pending(false);
        }
        assert_eq!(deleted.out.borrow_mut().take().unwrap().0, Status::Aborted);
        while store.system_state().phase != Phase::Rest {
            session.complete_pending(false);
            blocker.complete_pending(false);
        }
        assert_eq!(missing.read(&mut session, 507).0, Status::NotFound);
    }
}
