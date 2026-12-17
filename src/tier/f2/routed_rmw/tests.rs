use super::*;
use crate::log::LogConfig;
use crate::tier::f2::{F2Config, F2Kv};
use crate::types::bytes::{BytesDelete, BytesRead, BytesRmw, BytesUpsert, SpanByte, SpanByteKey};
use crate::types::guid::Guid;
use std::time::{Duration, Instant};

type Store = F2Kv<SpanByteKey, SpanByte>;
type Session<'a> = F2Session<'a, SpanByteKey, SpanByte>;

fn with_store(test: impl FnOnce(&Store)) {
    let root = std::env::temp_dir().join(format!("raster-routed-{}", Guid::new()));
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let store = Store::open(F2Config {
        hot_index_buckets: 64,
        cold_index_buckets: 64,
        hot_log: log,
        cold_index_log: log,
        cold_log: log,
        ..F2Config::new(&root)
    })
    .unwrap();
    test(&store);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

fn publish_after(
    session: &mut Session<'_>,
    ctx: &mut BytesRmw<SpanByte>,
    serial: u64,
    expected: Status,
    intervene: impl FnOnce(),
) -> ControlFlow<Status> {
    let previous = session.serial();
    let (begin, head, status) = session.with_hot(|hot| {
        let hash = ctx.key_hash();
        hot.rmw_routed(
            ctx,
            serial,
            hash,
            #[cfg(feature = "stats")]
            false,
            #[cfg(feature = "stats")]
            &mut 0,
            |_, _, _, _, _| panic!("unexpected asynchronous hot lookup"),
        )
    });
    assert_eq!(status, expected);
    intervene();
    session.finish_hot_rmw_sync(
        ctx,
        serial,
        previous,
        HotSnapshot { begin, head },
        status,
        #[cfg(feature = "stats")]
        false,
        #[cfg(feature = "stats")]
        &mut 0,
    )
}

fn drain(first: &mut Session<'_>, second: &mut Session<'_>) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !first.complete_pending(false) | !second.complete_pending(false) {
        assert!(Instant::now() < deadline);
    }
}

#[test]
fn old_promotion_shifts_if_the_new_writer_wins_after_the_probe() {
    for tombstone in [false, true] {
        with_store(|store| {
            let mut old = store.start_session();
            let mut next = store.start_session();
            if tombstone {
                assert_eq!(old.delete(&BytesDelete::new(b"k"), 1), Status::Ok);
            }
            store.inner.hot.checkpoint_hybrid_log(None).unwrap();
            old.refresh();
            next.refresh();
            next.refresh();
            let mut update = BytesRmw::<SpanByte>::new(b"k", [1], |v| vec![v[0] + 1]);
            let hash = update.key_hash();
            let expected = if tombstone {
                Status::Aborted
            } else {
                Status::NotFound
            };
            let result = publish_after(&mut old, &mut update, 2, expected, || {
                if tombstone {
                    next.with_hot(|hot| assert!(hot.store().locks().unwrap().try_lock_new(hash)));
                } else {
                    assert_eq!(
                        next.upsert(&mut BytesUpsert::<SpanByte>::new(b"k", [8]), 1),
                        Status::Ok
                    );
                }
            });
            if tombstone {
                next.with_hot(|hot| hot.store().locks().unwrap().unlock_new(hash));
            }
            assert_eq!(result, ControlFlow::Continue(()));
            assert_eq!(old.hot().phase(), Phase::InProgress);
            assert_eq!(old.rmw(&mut update, 2), Status::Ok);
            drain(&mut old, &mut next);
            let mut read = BytesRead::new(b"k");
            assert_eq!(old.read(&mut read, 3), Status::Ok);
            assert_eq!(read.bytes().unwrap(), [if tombstone { 1 } else { 9 }]);
        });
    }
}

#[test]
fn synchronous_cold_miss_parks_until_the_old_writer_releases_its_lock() {
    with_store(|store| {
        let mut old = store.start_session();
        let mut next = store.start_session();
        store.inner.hot.checkpoint_hybrid_log(None).unwrap();
        old.refresh();
        next.refresh();
        next.refresh();
        let mut update = BytesRmw::<SpanByte>::new(b"k", [1], |v| vec![v[0] + 1]);
        let hash = update.key_hash();
        let result = publish_after(&mut next, &mut update, 1, Status::NotFound, || {
            old.with_hot(|hot| assert_eq!(hot.try_lock_old_for_routed(hash), Ok(true)));
        });
        assert_eq!(result, ControlFlow::Break(Status::Pending));
        assert!(!next.complete_pending(false));
        assert!(next.hot().has_retry());
        assert_eq!(update.status(), None);
        assert_eq!(
            old.upsert(&mut BytesUpsert::<SpanByte>::new(b"k", [21]), 1),
            Status::Ok
        );
        old.with_hot(|hot| hot.unlock_old_for_routed(hash));
        drain(&mut old, &mut next);
        assert_eq!(update.status(), Some(Status::Ok));
        assert_eq!(next.hot().pending_count(), 0);
        let mut read = BytesRead::new(b"k");
        assert_eq!(next.read(&mut read, 2), Status::Ok);
        assert_eq!(read.bytes().unwrap(), [22]);
    });
}

#[test]
fn hot_migration_between_probe_and_publish_requires_a_fresh_lookup() {
    with_store(|store| {
        let mut session = store.start_session();
        for i in 1u64..100 {
            let mut fill = BytesUpsert::<SpanByte>::new(i.to_le_bytes(), [0; 256]);
            assert_eq!(session.upsert(&mut fill, i), Status::Ok);
        }
        let until = store.hot_compaction_limit();
        assert!(until > store.inner.hot.begin_address());
        let tail = store.inner.hot.tail_address();
        let mut update = BytesRmw::<SpanByte>::new(b"k", [5], |v| vec![v[0] + 1]);
        let result = publish_after(&mut session, &mut update, 100, Status::NotFound, || {
            assert_eq!(store.compact_hot(until, 1).unwrap().begin_address, until);
        });
        assert_eq!(result, ControlFlow::Continue(()));
        assert_eq!(store.inner.hot.tail_address(), tail);
        assert_eq!(session.rmw(&mut update, 100), Status::Ok);
        let mut read = BytesRead::new(b"k");
        assert_eq!(session.read(&mut read, 101), Status::Ok);
        assert_eq!(read.bytes().unwrap(), [5]);
    });
}

#[test]
fn hot_write_after_an_empty_probe_wins_over_the_cold_value() {
    with_store(|store| {
        let mut reader = store.start_session();
        let mut writer = store.start_session();
        let mut update = BytesRmw::<SpanByte>::new(b"k", [1], |v| vec![v[0] + 1]);
        let result = publish_after(&mut reader, &mut update, 1, Status::NotFound, || {
            assert_eq!(
                writer.upsert(&mut BytesUpsert::<SpanByte>::new(b"k", [8]), 1),
                Status::Ok
            );
        });
        assert_eq!(result, ControlFlow::Continue(()));
        assert_eq!(reader.rmw(&mut update, 1), Status::Ok);
        let mut read = BytesRead::new(b"k");
        assert_eq!(reader.read(&mut read, 2), Status::Ok);
        assert_eq!(read.bytes().unwrap(), [9]);
    });
}

#[test]
fn recycled_cold_values_preserve_exact_lengths_and_release_large_buffers() {
    with_store(|store| {
        let mut session = store.start_session();
        let mut serial = 0;
        for (key, len) in [(1, 11), (2, 3), (3, 193), (4, 7)] {
            let mut value = vec![key; len];
            let mut insert = BytesUpsert::<SpanByte>::new([key], value.as_slice());
            serial += 1;
            assert_eq!(session.cold_mut().upsert(&mut insert, serial), Status::Ok);
            let mut update = BytesRmw::<SpanByte>::new([key], [0], |v| {
                let mut changed = v.to_vec();
                changed.push(31);
                changed
            });
            serial += 1;
            assert_eq!(session.rmw(&mut update, serial), Status::Ok);
            let cache = session.rmw_buffer.as_ref().unwrap();
            let spare = cache.take();
            assert_eq!(spare.len(), usize::from(len < 64));
            cache.set(spare);
            value.push(31);
            let mut read = BytesRead::new([key]);
            serial += 1;
            assert_eq!(session.read(&mut read, serial), Status::Ok);
            assert_eq!(read.bytes().unwrap(), value);
        }
    });
}
