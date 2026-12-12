use super::*;
use crate::common::reclaim::ReclaimTracker;
use crate::log::LogConfig;
use crate::store::{FasterKv, StoreConfig};
use crate::types::bytes::{BytesRead, BytesRmw, BytesUpsert, SpanByte, SpanByteKey};

#[test]
fn advancing_begin_before_the_first_disk_pin_releases_each_prepare_lock() {
    let root = std::env::temp_dir().join(format!("raster-session-pin-{}", Guid::new()));
    let store = FasterKv::<SpanByteKey, SpanByte>::new(StoreConfig {
        index_buckets: 64,
        checkpoint_dir: Some(root.clone()),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..Default::default()
    });
    let pins = ReclaimTracker::new(1);
    let pin = pins.reserve().unwrap();
    let mut session = store.start_session();
    session.set_disk_pin(pins.slot(pin).hot_pin());
    let mut read = BytesRead::<SpanByte>::new(b"counter");
    let mut rmw = BytesRmw::<SpanByte>::new(b"counter", [0], |value| vec![value[0] + 1]);
    let mut put = BytesUpsert::<SpanByte>::new(b"counter", [1]);
    assert_eq!(session.upsert(&mut put, 1), Status::Ok);
    let until = store.tail_address();
    for i in 2u64..100 {
        let mut fill = BytesUpsert::<SpanByte>::new(i.to_le_bytes(), [0; 256]);
        assert_eq!(session.upsert(&mut fill, i), Status::Ok);
    }
    assert!(store.head_address() > until);
    store.checkpoint_hybrid_log(None).unwrap();
    session.refresh();
    assert_eq!(session.phase(), Phase::Prepare);
    let first = session
        .store
        .internal_read::<false, _>(&mut read, session.mode());
    let second = session.store.internal_rmw::<true, false, _>(
        session.slot(),
        &mut rmw,
        session.mode(),
        #[cfg(feature = "stats")]
        &mut 0,
    );
    for outcome in [&first, &second] {
        assert!(matches!(outcome, Outcome::Disk { marked: true, address, .. } if *address < until));
    }
    let mut replacement = BytesUpsert::<SpanByte>::new(b"counter", [5]);
    assert_eq!(session.upsert(&mut replacement, 100), Status::Ok);
    assert!(store.advance_begin_monotonic(until));
    let hash = read.key_hash();
    let locks = store.core().locks().unwrap();
    assert!(
        session
            .suspend_read::<false, true, _, _>(
                first,
                &read,
                BytesRead::on_complete,
                0,
                #[cfg(feature = "stats")]
                false,
            )
            .is_continue()
    );
    assert!(locks.old_locked(hash));
    assert!(
        session
            .suspend_rmw::<true, false, _, _>(
                second,
                &rmw,
                BytesRmw::on_complete,
                #[cfg(feature = "stats")]
                false,
                #[cfg(feature = "stats")]
                0,
            )
            .is_continue()
    );
    assert!(!locks.old_locked(hash));
    assert_eq!(pins.min_pins()[0], until);
    assert_eq!(session.pending_count(), 0);
    assert_eq!(store.pending_ios(), 0);
    assert_eq!(session.rmw(&mut rmw, 101), Status::Ok);
    assert_eq!(session.read(&mut read, 102), Status::Ok);
    assert_eq!(read.bytes(), Some([6].as_slice()));
    assert!(session.complete_pending(true));
    drop(session);
    pins.release(pin);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
