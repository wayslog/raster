//! Shared latency accounting and device setup for the paired benchmark drivers.
use raster::core::device::{Device, FileDevice, IoBackend, MAX_IO_THREADS};
use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

#[allow(dead_code)]
#[derive(Default)]
pub struct Samples {
    pub values: Vec<u64>,
    pub pending: usize,
}

#[allow(dead_code)]
#[derive(Clone)]
pub struct Sample {
    started: Instant,
    samples: Rc<RefCell<Samples>>,
}

#[allow(dead_code)]
impl Sample {
    pub fn start(samples: &Rc<RefCell<Samples>>) -> Self {
        let samples = samples.clone();
        Self {
            started: Instant::now(),
            samples,
        }
    }

    pub fn finish(slot: &mut Option<Self>, pending: bool) {
        if let Some(sample) = slot.take() {
            let elapsed = sample.started.elapsed().as_nanos() as u64;
            let mut samples = sample.samples.borrow_mut();
            samples.values.push(elapsed);
            samples.pending += usize::from(pending);
        }
    }
}

#[allow(dead_code)]
pub fn bench_direct() -> bool {
    match std::env::var("RASTER_BENCH_DIRECT") {
        Ok(v) if v.is_empty() || v == "0" => false,
        Ok(v) if v == "1" => true,
        Ok(v) => panic!("invalid RASTER_BENCH_DIRECT: {v:?} (expected \"0\" or \"1\")"),
        Err(std::env::VarError::NotPresent) => false,
        Err(err) => panic!("invalid RASTER_BENCH_DIRECT: {err}"),
    }
}

#[allow(dead_code)]
pub fn bench_io_backend() -> IoBackend {
    match std::env::var("RASTER_BENCH_IO_BACKEND") {
        Ok(v) if v.is_empty() || v == "thread_pool" => IoBackend::ThreadPool,
        Ok(v) if v == "io_uring" => IoBackend::IoUring,
        Ok(v) => panic!(
            "invalid RASTER_BENCH_IO_BACKEND: {v:?} (expected \"thread_pool\" or \"io_uring\")"
        ),
        Err(std::env::VarError::NotPresent) => IoBackend::ThreadPool,
        Err(err) => panic!("invalid RASTER_BENCH_IO_BACKEND: {err}"),
    }
}

#[allow(dead_code)]
pub fn bench_io_threads(default: usize) -> usize {
    let threads = match std::env::var("RASTER_BENCH_IO_THREADS") {
        Ok(v) if !v.is_empty() => v
            .parse::<usize>()
            .unwrap_or_else(|err| panic!("invalid RASTER_BENCH_IO_THREADS {v:?}: {err}")),
        Ok(_) | Err(std::env::VarError::NotPresent) => default,
        Err(err) => panic!("invalid RASTER_BENCH_IO_THREADS: {err}"),
    };
    assert!(
        (1..=MAX_IO_THREADS).contains(&threads),
        "RASTER_BENCH_IO_THREADS must be in 1..={MAX_IO_THREADS}, got {threads}"
    );
    threads
}

#[allow(dead_code)]
pub fn open_bench_device(
    dir: impl AsRef<Path>,
    segment_bits: u32,
    io_threads: usize,
) -> Arc<dyn Device> {
    let direct = bench_direct();
    match bench_io_backend() {
        IoBackend::IoUring => {
            #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
            {
                let _ = io_threads;
                Arc::new(
                    raster::core::IoUringDevice::open_with(dir.as_ref(), segment_bits, direct)
                        .expect("open IoUringDevice"),
                )
            }
            #[cfg(not(all(target_os = "linux", feature = "io_uring", not(miri))))]
            {
                let _ = (dir, segment_bits, io_threads, direct);
                panic!("RASTER_BENCH_IO_BACKEND=io_uring requires Linux with --features io_uring");
            }
        }
        IoBackend::ThreadPool => Arc::new(
            FileDevice::open_with(dir.as_ref(), segment_bits, io_threads, direct)
                .expect("open FileDevice"),
        ),
    }
}
