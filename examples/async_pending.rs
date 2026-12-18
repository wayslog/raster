//! Larger-than-memory storage, ReadCache, and asynchronous Pending completion:
//! `cargo run --example async_pending`
//!
//! Demonstrates:
//! - Spilling older hybrid-log pages to `FileDevice` when data outgrows memory.
//! - Handling `Status::Ok` vs `Status::Pending` with zero-`unsafe` `BytesRead`.
//! - Condition-variable pending completion (`complete_pending_wait`) with zero busy-spin.
//! - Synchronous `ReadCache` hits on repeated reads of cold on-disk keys.
//! - Runtime-agnostic `Future` integration (`complete_pending_future`) on `!Send` sessions.

use rasterkv::{ReadCacheConfig, prelude::*};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct TempDir {
    path: PathBuf,
    cleanup: bool,
}

impl TempDir {
    fn from_args_or_temp(prefix: &str) -> Self {
        if let Some(arg) = std::env::args_os().nth(1) {
            let path = PathBuf::from(arg);
            std::fs::create_dir_all(&path).expect("create user directory");
            return Self {
                path,
                cleanup: false,
            };
        }
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create temp directory");
        Self {
            path,
            cleanup: true,
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

/// Minimal single-threaded `block_on` executor using std's safe `Wake` trait,
/// illustrating how any local async executor (e.g., Tokio `LocalSet`, `smol`,
/// or `futures::executor::block_on`) drives `Session::complete_pending_future`.
struct Signal {
    notified: Mutex<bool>,
    cvar: Condvar,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut guard = self.notified.lock().unwrap();
        *guard = true;
        self.cvar.notify_one();
    }
}

fn block_on_local<F: Future>(fut: F) -> F::Output {
    let signal = Arc::new(Signal {
        notified: Mutex::new(false),
        cvar: Condvar::new(),
    });
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(fut);
    loop {
        if let Poll::Ready(output) = fut.as_mut().poll(&mut cx) {
            return output;
        }
        let mut notified = signal.notified.lock().unwrap();
        while !*notified {
            notified = signal.cvar.wait(notified).unwrap();
        }
        *notified = false;
    }
}

fn key_for(id: usize) -> Vec<u8> {
    format!("item:{id:04}").into_bytes()
}

fn value_for(id: usize) -> Vec<u8> {
    format!("payload-{id:04}-{}", "x".repeat(96)).into_bytes()
}

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-async-pending");

    // Configure a small 16 KiB in-memory hybrid-log window (four 4 KiB pages)
    // paired with a 16 KiB in-memory ReadCache so early records spill to disk.
    let store = FasterKv::<SpanByteKey, SpanByte>::open(StoreConfig {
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
    .expect("open file-backed FasterKv");

    let mut session = store.start_session();
    let mut serial = 1u64;

    // 1. Write enough records to evict early pages below `head_address()`.
    for id in 0..160 {
        let mut put = BytesUpsert::<SpanByte>::new(key_for(id), value_for(id));
        assert_eq!(session.upsert(&mut put, serial), Status::Ok);
        serial += 1;
        if id % 16 == 15 {
            session.refresh();
        }
    }
    store
        .wait_for_flushes()
        .expect("background page flushes succeed");
    assert!(
        store.head_address() > store.begin_address(),
        "older pages must have spilled to disk"
    );

    // 2. Read an evicted cold record using `complete_pending_wait` (condition-variable park).
    let mut cold_read = BytesRead::<SpanByte>::new(key_for(0));
    match session.read(&mut cold_read, serial) {
        Status::Ok => {
            assert_eq!(cold_read.bytes(), Some(value_for(0).as_slice()));
            println!("key 0 completed inline on buffered I/O");
        }
        Status::Pending => {
            assert!(session.complete_pending_wait(Some(Duration::from_secs(5))));
            let (status, payload) = cold_read
                .take_result()
                .expect("on_complete populates BytesRead result");
            assert_eq!(status, Status::Ok);
            assert_eq!(payload.as_deref(), Some(value_for(0).as_slice()));
            println!("key 0 completed asynchronously from disk via complete_pending_wait");
        }
        other => panic!("unexpected read status: {other:?}"),
    }
    serial += 1;

    // 3. Re-read the same key: `ReadCache` serves it synchronously in memory (`Status::Ok`).
    let mut cached_read = BytesRead::<SpanByte>::new(key_for(0));
    assert_eq!(session.read(&mut cached_read, serial), Status::Ok);
    assert_eq!(cached_read.bytes(), Some(value_for(0).as_slice()));
    serial += 1;
    println!("key 0 second read served synchronously from ReadCache");

    // 4. Drive an on-disk read inside an `async` workflow via `complete_pending_future()`.
    block_on_local(async {
        let mut async_read = BytesRead::<SpanByte>::new(key_for(5));
        let payload = match session.read(&mut async_read, serial) {
            Status::Ok => async_read.bytes().expect("present").to_vec(),
            Status::Pending => {
                session.complete_pending_future().await;
                let (status, bytes) = async_read.take_result().expect("async result");
                assert_eq!(status, Status::Ok);
                bytes.expect("value bytes")
            }
            other => panic!("unexpected read status: {other:?}"),
        };
        assert_eq!(payload, value_for(5));
        println!("key 5 completed inside async block via complete_pending_future().await");
    });
}
