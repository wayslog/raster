//! Variable-length inline byte keys and values with zero user `unsafe`:
//! `cargo run --example variable`
//!
//! Demonstrates both built-in value types:
//! - [`SpanByte`]: append-on-update immutable byte values (zero locking).
//! - [`AtomicSpanByte`]: concurrent in-place updatable byte values with
//!   automatic RCU append when a value outgrows its allocated capacity.
use rasterkv::prelude::*;

fn main() {
    let config = StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        },
        ..Default::default()
    };

    // 1. Append-only immutable byte values (`SpanByte`).
    let store = FasterKv::<SpanByteKey, SpanByte>::new(config.clone());
    let mut session = store.start_session();

    let mut upsert = BytesUpsert::<SpanByte>::new(b"greeting", b"hello");
    assert_eq!(session.upsert(&mut upsert, 1), Status::Ok);

    let mut upsert2 = BytesUpsert::<SpanByte>::new(b"greeting", b"hello, variable records");
    assert_eq!(session.upsert(&mut upsert2, 2), Status::Ok);

    let mut read = BytesRead::<SpanByte>::new(b"greeting");
    assert_eq!(session.read(&mut read, 3), Status::Ok);
    assert_eq!(read.bytes(), Some(b"hello, variable records".as_slice()));
    println!(
        "SpanByte value={}",
        String::from_utf8_lossy(read.bytes().unwrap())
    );

    // 2. Concurrent in-place updatable byte values (`AtomicSpanByte`).
    let atomic_store = FasterKv::<SpanByteKey, AtomicSpanByte>::new(config);
    let mut atomic_session = atomic_store.start_session();

    // Reserve 32 bytes of payload headroom so short updates happen in place.
    let mut put = BytesUpsert::<AtomicSpanByte>::new(b"user:1", b"v1").with_min_capacity(32);
    assert_eq!(atomic_session.upsert(&mut put, 1), Status::Ok);

    // In-place RMW appends within the 32-byte capacity.
    let mut append = BytesRmw::<AtomicSpanByte>::new(b"user:1", b"init", |cur| {
        let mut next = cur.to_vec();
        next.extend_from_slice(b"->v2");
        next
    })
    .with_min_capacity(32);
    assert_eq!(atomic_session.rmw(&mut append, 2), Status::Ok);

    let mut read_atomic = BytesRead::<AtomicSpanByte>::new(b"user:1");
    assert_eq!(atomic_session.read(&mut read_atomic, 3), Status::Ok);
    assert_eq!(read_atomic.bytes(), Some(b"v1->v2".as_slice()));

    // Delete with a safe tombstone context.
    let del = BytesDelete::new(b"user:1");
    assert_eq!(atomic_session.delete(&del, 4), Status::Ok);

    let mut after_del = BytesRead::<AtomicSpanByte>::new(b"user:1");
    assert_eq!(atomic_session.read(&mut after_del, 5), Status::NotFound);
    assert_eq!(after_del.bytes(), None);

    atomic_session.refresh();
    println!(
        "AtomicSpanByte value={}",
        String::from_utf8_lossy(read_atomic.bytes().unwrap())
    );
}
