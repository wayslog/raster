//! Buffered / O_DIRECT F2 benchmark paired with tools/performance/f2.cc.
mod bench_support;
use raster::{
    Address, CheckpointDirs, ColdStore, ColdStoreConfig, DeviceOptions, F2Config, F2Kv, FasterKv,
    Key, KeyContext, LogConfig, LogMetadata, ReadContext, RmwContext, Status, StoreConfig,
    UpsertContext, Value, ValueSlot,
};
use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

const BUCKETS: u64 = 1 << 18;
const LOG: LogConfig = LogConfig {
    page_bits: 25,
    memory_pages: 8,
    mutable_fraction: 0.5,
};

#[derive(Clone, Copy, Eq, PartialEq)]
struct BenchKey(u64);

// SAFETY: The key is an inline integer with stable bytes.
unsafe impl Key for BenchKey {
    fn hash(&self) -> u64 {
        (self.0 & (BUCKETS - 1)) | ((self.0 >> 18) << 48)
    }
}

#[repr(C)]
struct Payload<const N: usize> {
    word: AtomicU64,
    padding: [u64; N],
}

impl<const N: usize> Payload<N> {
    fn new(word: u64) -> Self {
        Self {
            word: AtomicU64::new(word),
            padding: [0; N],
        }
    }
}

// SAFETY: All fields are relocatable integers with stable allocation size.
unsafe impl<const N: usize> Value for Payload<N> {
    fn initialize_empty(slot: ValueSlot<'_, Self>) {
        slot.write(Self::new(0));
    }
}

#[derive(Clone)]
struct Request {
    key: BenchKey,
    output: u64,
    done: Rc<Cell<Option<(Status, u64)>>>,
}

// SAFETY: The context owns the fixed-size key.
unsafe impl KeyContext<BenchKey> for Request {
    fn key(&self) -> &BenchKey {
        &self.key
    }
}

// SAFETY: The complete value is initialized and in-place writes are declined.
unsafe impl<const N: usize> UpsertContext<BenchKey, Payload<N>> for Request {
    fn put(&mut self, slot: ValueSlot<'_, Payload<N>>) {
        slot.write(Payload::new(self.key.0 + 1));
    }
    fn put_atomic(&mut self, _: &Payload<N>) -> bool {
        false
    }
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, self.output)));
    }
}

impl<const N: usize> ReadContext<BenchKey, Payload<N>> for Request {
    fn get(&mut self, value: &Payload<N>) {
        self.output = value.word.load(Ordering::Relaxed);
    }
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, self.output)));
    }
}

// SAFETY: Initial and copy paths initialize the entire slot. Updates are atomic.
unsafe impl<const N: usize> RmwContext<BenchKey, Payload<N>> for Request {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, Payload<N>>) {
        self.output = 1;
        slot.write(Payload::new(self.output));
    }
    fn rmw_copy(&mut self, old: &Payload<N>, slot: ValueSlot<'_, Payload<N>>) {
        self.output = old.word.load(Ordering::Relaxed) + 1;
        slot.write(Payload::new(self.output));
    }
    fn rmw_atomic(&mut self, value: &Payload<N>) -> bool {
        self.output = value.word.fetch_add(1, Ordering::SeqCst) + 1;
        true
    }
    fn on_complete(&mut self, status: Status) {
        self.done.set(Some((status, self.output)));
    }
}

#[repr(align(64))]
struct WorkerResult {
    elapsed_ns: u128,
    pending: u64,
    checksum: u64,
    samples: Vec<u128>,
}

fn run<const N: usize>(root: &Path, records: u64, requests: u64, rmw: bool, threads: usize) {
    let direct = bench_support::bench_direct();
    let io_backend = bench_support::bench_io_backend();
    let io_threads = bench_support::bench_io_threads(8);
    let cold_options = DeviceOptions {
        direct,
        io_threads,
        io_backend,
        ..DeviceOptions::default()
    };
    let cold = ColdStore::<BenchKey, Payload<N>>::open(
        root.join("cold"),
        ColdStoreConfig {
            index_buckets: BUCKETS,
            index_log: LOG,
            index_device: cold_options,
            data_log: LOG,
            data_device: cold_options,
            ..ColdStoreConfig::default()
        },
    )
    .unwrap();
    {
        let mut request = Request {
            key: BenchKey(0),
            output: 0,
            done: Rc::default(),
        };
        let mut session = cold.try_start_session().unwrap();
        for key in 0..records {
            request.key = BenchKey(key);
            let status = session.upsert(&mut request, key + 1);
            if status == Status::Pending {
                session.complete_pending(true);
                assert_eq!(request.done.take().unwrap().0, Status::Ok);
            } else {
                assert_eq!(status, Status::Ok);
            }
        }
    }
    cold.wait_for_flushes().unwrap();
    let hot = FasterKv::open(StoreConfig {
        filepath: Some(root.join("hot")),
        index_buckets: BUCKETS,
        device: raster::DeviceOptions {
            direct,
            io_threads,
            io_backend,
            ..Default::default()
        },
        log: LOG,
        ..StoreConfig::default()
    })
    .unwrap();
    let f2 = F2Kv::new(hot, cold);
    let enrolled = AtomicUsize::new(0);
    let per_worker = requests / threads as u64;
    let results: Vec<WorkerResult> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|worker| {
                let f2 = &f2;
                let enrolled = &enrolled;
                scope.spawn(move || {
                    let mut session = f2.try_start_session().unwrap();
                    let mut request = Request {
                        key: BenchKey(0),
                        output: 0,
                        done: Rc::default(),
                    };
                    let mut samples = Vec::with_capacity((per_worker / 16 + 1) as usize);
                    let mut pending = 0;
                    let mut checksum = 0;
                    enrolled.fetch_add(1, Ordering::AcqRel);
                    while enrolled.load(Ordering::Acquire) != threads {
                        std::thread::yield_now();
                    }
                    let started = Instant::now();
                    for i in 0..per_worker {
                        let global_i = worker as u64 * per_worker + i;
                        let key = if rmw {
                            (global_i * 17) & 8191
                        } else {
                            (global_i * 17) & 4095
                        };
                        request.key = BenchKey(key);
                        request.output = 0;
                        let sampled = (i & 15) == ((i >> 4) & 15);
                        let clock = sampled.then(Instant::now);
                        let status = if rmw {
                            session.rmw(&mut request, i + 1)
                        } else {
                            session.read(&mut request, i + 1)
                        };
                        let (status, result) = if status == Status::Pending {
                            pending += 1;
                            assert!(session.complete_pending(true));
                            request.done.take().unwrap()
                        } else {
                            (status, request.output)
                        };
                        if let Some(clock) = clock {
                            samples.push(clock.elapsed().as_nanos());
                        }
                        assert_eq!(status, Status::Ok);
                        assert_eq!(result, key + 1 + u64::from(rmw));
                        checksum += result;
                        if i & 255 == 255 {
                            session.refresh();
                        }
                    }
                    let elapsed_ns = started.elapsed().as_nanos();
                    WorkerResult {
                        elapsed_ns,
                        pending,
                        checksum,
                        samples,
                    }
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut elapsed = 0u128;
    let mut pending = 0u64;
    let mut checksum = 0u64;
    let mut samples = Vec::new();
    for out in results {
        elapsed = elapsed.max(out.elapsed_ns);
        pending += out.pending;
        checksum += out.checksum;
        samples.extend(out.samples);
    }
    samples.sort_unstable();
    let p99 = if samples.is_empty() {
        0
    } else {
        samples[samples.len() * 99 / 100]
    };
    println!(
        "{{\"elapsed_ns\":{elapsed},\"requests\":{requests},\"threads\":{threads},\"p99_ns\":{p99},\"pending\":{pending},\"checksum\":{checksum}}}"
    );
}

fn migrate(root: &Path, threads: usize) {
    type Store = F2Kv<BenchKey, Payload<511>>;
    let direct = bench_support::bench_direct();
    let io_backend = bench_support::bench_io_backend();
    let io_threads = bench_support::bench_io_threads(8);
    let config = F2Config {
        hot_index_buckets: BUCKETS,
        cold_index_buckets: BUCKETS,
        hot_log: LOG,
        cold_log: LOG,
        cold_index_log: LOG,
        device: DeviceOptions {
            direct,
            io_threads,
            io_backend,
            ..DeviceOptions::default()
        },
        ..F2Config::new(root)
    };
    let mut store = Store::open(config.clone()).unwrap();
    let mut request = Request {
        key: BenchKey(0),
        output: 0,
        done: Rc::default(),
    };
    {
        let mut session = store.try_start_session().unwrap();
        for key in 0..81920 {
            request.key = BenchKey(key);
            assert_eq!(session.upsert(&mut request, key + 1), Status::Ok);
        }
    }
    store.wait_for_flushes().unwrap();
    let cutoff = Address::new(2, 0);
    assert!(store.hot_compaction_limit() >= cutoff);
    let started = Instant::now();
    let result = store.compact_hot(cutoff, threads).unwrap();
    let migration_ns = started.elapsed().as_nanos();
    assert_eq!(result.begin_address, cutoff);
    let checkpoint_started = Instant::now();
    let token = store.checkpoint().unwrap();
    let checkpoint_ns = checkpoint_started.elapsed().as_nanos();
    drop(store);
    let tails = ["cold/data/checkpoints", "cold/index/checkpoints"].map(|p| {
        let dirs = CheckpointDirs { root: root.join(p) };
        let mut entries = std::fs::read_dir(dirs.root.join("cpr-checkpoints")).unwrap();
        let path = entries.next().unwrap().unwrap().path();
        assert!(entries.next().is_none());
        LogMetadata::read(&path).unwrap().final_address.control() - 64
    });
    let mut store = Store::open(config).unwrap();
    let recover_started = Instant::now();
    assert_eq!(store.recover(token).unwrap().len(), 1);
    let recover_ns = recover_started.elapsed().as_nanos();
    let mut session = store.try_start_session().unwrap();
    let mut checksum = 0;
    for (i, key) in (0..81920).step_by(7).enumerate() {
        request.key = BenchKey(key);
        let status = session.read(&mut request, i as u64 + 1);
        let (status, result) = if status == Status::Pending {
            assert!(session.complete_pending(true));
            request.done.take().unwrap()
        } else {
            (status, request.output)
        };
        assert_eq!(status, Status::Ok);
        assert_eq!(result, key + 1);
        checksum += result;
    }
    println!(
        "{{\"migration_ns\":{migration_ns},\"checkpoint_ns\":{checkpoint_ns},\"recover_ns\":{recover_ns},\"data_bytes\":{},\"index_bytes\":{},\"threads\":{threads},\"checksum\":{checksum}}}",
        tails[0], tails[1]
    );
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert!(
        args.len() == 4 || args.len() == 5,
        "usage: f2_bench WORKLOAD DIRECTORY REQUESTS [THREADS]"
    );
    let root = Path::new(&args[2]);
    let requests: u64 = args[3].parse().unwrap();
    let threads: usize = if args.len() == 5 {
        args[4].parse().unwrap()
    } else {
        1
    };
    assert!(requests > 0 && threads > 0 && (args[1] != "rmw" || requests <= 8192));
    assert!(args[1] == "migrate" || requests.is_multiple_of(threads as u64));
    match args[1].as_str() {
        "migrate" => migrate(root, threads),
        "resident" => run::<0>(root, 8192, requests, false, threads),
        "index" => run::<0>(root, 1_200_000, requests, false, threads),
        "both" => run::<63>(root, 1_200_000, requests, false, threads),
        "rmw" => run::<63>(root, 1_200_000, requests, true, threads),
        _ => panic!("unknown workload"),
    }
}
