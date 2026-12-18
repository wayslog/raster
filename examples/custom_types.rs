//! Custom inline `#[repr(C)]` `Key` and `Value` types, specialized operation
//! options (`ReadOptions`, `RmwOptions`, `DeleteOptions`), and custom `Device`
//! injection via `FasterKv::with_device`:
//! `cargo run --example custom_types`
//!
//! Built-in scalar, `[u8; N]`, and `SpanByte*` types require zero user `unsafe`.
//! This example shows how to uphold the safety contracts when implementing your
//! own zero-heap composite `Key`, lock-free atomic `Value`, and `Device` wrapper.

mod example_support;

use example_support::TempDir;
use rasterkv::{
    device::{
        Device, FileDevice, ReadCallback, ReadChunkCallback, ReadSliceCallback, WriteCallback,
    },
    prelude::*,
    types::{DeleteOptions, Key, ReadOptions, RmwOptions, Value, faster_hash},
};
use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Composite 16-byte fixed-layout inline key with no padding or heap pointers.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MetricKey {
    tenant_id: u64,
    metric_id: u64,
}

// SAFETY: `MetricKey` is `#[repr(C)]` of two `u64` integers (16 initialized bytes,
// zero uninitialized padding, bytewise-relocatable, `!Drop`, alignment 8 <= 64).
unsafe impl Key for MetricKey {
    fn hash(&self) -> u64 {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&self.tenant_id.to_le_bytes());
        bytes[8..].copy_from_slice(&self.metric_id.to_le_bytes());
        faster_hash(&bytes)
    }
}

/// Interior-mutable 24-byte inline aggregation value supporting lock-free in-place RMW.
#[repr(C)]
struct MetricSummary {
    count: AtomicU64,
    sum: AtomicU64,
    max: AtomicU64,
}

// SAFETY: `MetricSummary` is `#[repr(C)]` of three `AtomicU64` fields (24 bytes,
// valid for all bit patterns, bytewise-relocatable, `!Drop`, alignment 8 <= 64),
// and `initialize_empty` initializes the entire 24-byte slot.
unsafe impl Value for MetricSummary {
    fn initialize_empty(slot: ValueSlot<'_, Self>) {
        slot.write(Self {
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
            max: AtomicU64::new(0),
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Snapshot {
    count: u64,
    sum: u64,
    max: u64,
}

type CompletedMetricRead = Rc<Cell<Option<(Status, Option<Snapshot>)>>>;

#[derive(Clone)]
struct MetricOp {
    key: MetricKey,
    sample: u64,
    out: Option<Snapshot>,
    /// Shared completion slot so `Status::Pending` clones deliver their result
    /// back through `ReadContext::on_complete`.
    completed: CompletedMetricRead,
}

impl MetricOp {
    fn new(tenant_id: u64, metric_id: u64, sample: u64) -> Self {
        Self {
            key: MetricKey {
                tenant_id,
                metric_id,
            },
            sample,
            out: None,
            completed: Rc::new(Cell::new(None)),
        }
    }

    fn take_pending_result(&self) -> Option<(Status, Option<Snapshot>)> {
        self.completed.take()
    }
}

// SAFETY: `MetricOp` owns an immutable `MetricKey` value for the context's lifetime.
unsafe impl KeyContext<MetricKey> for MetricOp {
    fn key(&self) -> &MetricKey {
        &self.key
    }
}

// SAFETY: `put` initializes the full `MetricSummary` slot; `put_atomic` declines
// non-atomic multi-field replacement (`false`) so Upsert appends a clean record.
unsafe impl UpsertContext<MetricKey, MetricSummary> for MetricOp {
    fn put(&mut self, slot: ValueSlot<'_, MetricSummary>) {
        slot.write(MetricSummary {
            count: AtomicU64::new(1),
            sum: AtomicU64::new(self.sample),
            max: AtomicU64::new(self.sample),
        });
    }

    fn put_atomic(&mut self, _value: &MetricSummary) -> bool {
        false
    }
}

// SAFETY: `rmw_initial` and `rmw_copy` initialize the full `MetricSummary` slot,
// and `rmw_atomic` updates each field strictly through lock-free atomics.
unsafe impl RmwContext<MetricKey, MetricSummary> for MetricOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, MetricSummary>) {
        slot.write(MetricSummary {
            count: AtomicU64::new(1),
            sum: AtomicU64::new(self.sample),
            max: AtomicU64::new(self.sample),
        });
    }

    fn rmw_copy(&mut self, old: &MetricSummary, slot: ValueSlot<'_, MetricSummary>) {
        let prev_count = old.count.load(Ordering::Relaxed);
        let prev_sum = old.sum.load(Ordering::Relaxed);
        let prev_max = old.max.load(Ordering::Relaxed);
        slot.write(MetricSummary {
            count: AtomicU64::new(prev_count + 1),
            sum: AtomicU64::new(prev_sum + self.sample),
            max: AtomicU64::new(prev_max.max(self.sample)),
        });
    }

    fn rmw_atomic(&mut self, value: &MetricSummary) -> bool {
        value.count.fetch_add(1, Ordering::Relaxed);
        value.sum.fetch_add(self.sample, Ordering::Relaxed);
        value.max.fetch_max(self.sample, Ordering::Relaxed);
        true
    }
}

// SAFETY: `value_size()` defaults to `None` (`size_of::<MetricSummary>()`),
// which `MetricSummary::initialize_empty` fully initializes for tombstones.
unsafe impl DeleteContext<MetricKey> for MetricOp {}

impl ReadContext<MetricKey, MetricSummary> for MetricOp {
    fn clear_read_result(&mut self) {
        self.out = None;
        self.completed.set(None);
    }

    fn get(&mut self, value: &MetricSummary) {
        self.out = Some(Snapshot {
            count: value.count.load(Ordering::Relaxed),
            sum: value.sum.load(Ordering::Relaxed),
            max: value.max.load(Ordering::Relaxed),
        });
    }

    fn on_complete(&mut self, status: Status) {
        let snap = if status == Status::Ok {
            self.out.take()
        } else {
            self.out = None;
            None
        };
        self.completed.set(Some((status, snap)));
    }
}

/// Custom `Device` decorator wrapping `FileDevice` to count physical page writes and reads
/// while preserving zero-copy slice/chunk read paths and `IoStats` forwarding.
struct CountingDevice {
    inner: FileDevice,
    writes: AtomicU64,
    reads: AtomicU64,
}

impl CountingDevice {
    fn new(inner: FileDevice) -> Self {
        Self {
            inner,
            writes: AtomicU64::new(0),
            reads: AtomicU64::new(0),
        }
    }
}

impl Device for CountingDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        self.writes.fetch_add(1, Ordering::Relaxed);
        // SAFETY: forwards the caller's live buffer contract unchanged to `FileDevice`.
        unsafe { self.inner.write_async(offset, data, len, done) };
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_async(offset, len, done);
    }

    fn read_slice_async(&self, offset: u64, len: usize, done: ReadSliceCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_slice_async(offset, len, done);
    }

    fn read_chunks_async(&self, offset: u64, len: usize, chunk: usize, done: ReadChunkCallback) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_chunks_async(offset, len, chunk, done);
    }

    fn sync(&self) -> io::Result<()> {
        self.inner.sync()
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        self.inner.truncate(offset, done);
    }

    fn try_complete(&self) -> bool {
        self.inner.try_complete()
    }

    fn is_direct(&self) -> bool {
        self.inner.is_direct()
    }

    #[cfg(feature = "stats")]
    fn io_stats(&self) -> Option<rasterkv::stats::IoStats> {
        Some(self.inner.io_stats())
    }

    #[cfg(feature = "stats")]
    fn reset_io_stats(&self) {
        Device::reset_io_stats(&self.inner);
    }
}

fn main() {
    let dir = TempDir::from_args_or_temp("rasterkv-custom-types");
    let file_device = FileDevice::open(dir.path().join("hlog"), 20, 2).expect("open FileDevice");
    let device = Arc::new(CountingDevice::new(file_device));

    let store = FasterKv::<MetricKey, MetricSummary>::with_device(
        StoreConfig {
            index_buckets: 64,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        Arc::clone(&device) as Arc<dyn Device>,
    );

    let mut session = store.start_session();

    // 1. Conditional RMW (`create_if_not_exists: false`) rejects an uninitialized metric.
    let mut missing = MetricOp::new(1, 100, 50);
    assert_eq!(
        session.rmw_with_options(
            &mut missing,
            1,
            RmwOptions {
                create_if_not_exists: false
            }
        ),
        Status::NotFound
    );

    // 2. Concurrent lock-free in-place RMW aggregation across 4 threads.
    std::thread::scope(|scope| {
        for worker in 0..4u64 {
            let store = &store;
            scope.spawn(move || {
                let mut s = store.start_session();
                for step in 1..=25u64 {
                    let sample = worker * 100 + step;
                    let mut op = MetricOp::new(1, 100, sample);
                    assert_eq!(s.rmw(&mut op, step), Status::Ok);
                }
            });
        }
    });

    let mut query = MetricOp::new(1, 100, 0);
    assert_eq!(session.read(&mut query, 2), Status::Ok);
    let snap = query.out.expect("aggregated metric present");
    assert_eq!(snap.count, 100);
    assert_eq!(snap.max, 325);
    println!(
        "aggregated MetricKey(1, 100): count={}, sum={}, max={}",
        snap.count, snap.sum, snap.max
    );

    // 3. Force a tombstone for a never-inserted key and distinguish it via `abort_if_tombstone`.
    let tomb = MetricOp::new(1, 999, 0);
    assert_eq!(
        session.delete_with_options(
            &tomb,
            3,
            DeleteOptions {
                force_tombstone: true
            }
        ),
        Status::Ok
    );

    let mut default_read = MetricOp::new(1, 999, 0);
    assert_eq!(session.read(&mut default_read, 4), Status::NotFound);

    let mut tombstone_aware = MetricOp::new(1, 999, 0);
    assert_eq!(
        session.read_with_options(
            &mut tombstone_aware,
            5,
            ReadOptions {
                abort_if_tombstone: true
            }
        ),
        Status::Aborted
    );

    // 4. Spill pages through our custom `CountingDevice` wrapper and read back an evicted key.
    for metric_id in 1000..1500u64 {
        let mut op = MetricOp::new(2, metric_id, metric_id);
        assert_eq!(session.upsert(&mut op, 10 + metric_id), Status::Ok);
        if metric_id % 32 == 31 {
            session.refresh();
        }
    }
    session.refresh();
    store.wait_for_flushes().expect("flushes complete");

    let mut cold_metric = MetricOp::new(2, 1000, 0);
    let cold_snap = match session.read(&mut cold_metric, 2000) {
        Status::Ok => cold_metric.out.expect("synchronous snapshot"),
        Status::Pending => {
            assert!(session.complete_pending(true));
            let (status, snap) = cold_metric
                .take_pending_result()
                .expect("on_complete delivers pending MetricOp result");
            assert_eq!(status, Status::Ok);
            snap.expect("on-disk metric snapshot")
        }
        other => panic!("unexpected read status: {other:?}"),
    };
    assert_eq!(
        cold_snap,
        Snapshot {
            count: 1,
            sum: 1000,
            max: 1000
        }
    );
    assert!(device.writes.load(Ordering::Relaxed) > 0);
    assert!(device.reads.load(Ordering::Relaxed) > 0);
    #[cfg(feature = "stats")]
    assert!(
        store
            .io_stats()
            .is_some_and(|io| io.write_count > 0 && io.read_count > 0)
    );
    println!(
        "CountingDevice intercepted {} page writes and {} reads (recovered {:?}); tombstone_aware status=Aborted",
        device.writes.load(Ordering::Relaxed),
        device.reads.load(Ordering::Relaxed),
        cold_snap
    );
}
