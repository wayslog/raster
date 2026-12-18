//! Storage device abstraction and concrete file-backed backends (FASTER `device/*`).
//!
//! Devices run I/O asynchronously and invoke completion callbacks on an I/O
//! thread (or inline on buffered Unix/Windows reads and writes). Callbacks must
//! only touch thread-safe state.

pub(crate) mod aligned_buf;
pub(crate) mod buffer_pool;
mod file_device;
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub mod io_uring;
pub(crate) mod piece_io;
pub(crate) mod segment_cache;
#[cfg(all(windows, not(miri)))]
pub(crate) mod windows_io;

pub use file_device::FileDevice;
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub use io_uring::IoUringDevice;
pub use segment_cache::DEFAULT_MAX_OPEN_SEGMENTS;

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvError, RecvTimeoutError};
use std::time::Duration;

pub type WriteCallback = Box<dyn FnOnce(io::Result<()>) + Send>;
pub type ReadCallback = Box<dyn FnOnce(io::Result<Vec<u8>>) + Send>;
pub type ReadSliceCallback = Box<dyn FnOnce(io::Result<&[u8]>) + Send>;
pub type ReadChunkCallback = Box<dyn FnMut(io::Result<&[u8]>) + Send>;

fn split_read(len: usize, chunk: usize, mut done: ReadChunkCallback) -> ReadSliceCallback {
    Box::new(move |result| match result {
        Ok(bytes) if bytes.len() != len => done(Err(io::ErrorKind::UnexpectedEof.into())),
        Ok(bytes) if bytes.is_empty() => done(Ok(bytes)),
        Ok(bytes) => {
            for part in bytes.chunks(chunk) {
                done(Ok(part));
            }
        }
        Err(error) => done(Err(error)),
    })
}

pub trait Device: Send + Sync + 'static {
    /// Writes `len` bytes from `data` at `offset`.
    ///
    /// # Safety
    /// `data..data + len` must stay valid and unmodified until `done` runs.
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback);
    /// Completes with exactly `len` initialized bytes, or an I/O error. The
    /// engine treats a successful short read as `UnexpectedEof`, not a retry.
    fn read_async(&self, offset: u64, len: usize, done: ReadCallback);
    /// Reads the same range as `read_async`. The slice is valid until the callback returns.
    fn read_slice_async(&self, offset: u64, len: usize, done: ReadSliceCallback) {
        self.read_async(
            offset,
            len,
            Box::new(move |result| match result {
                Ok(bytes) => done(Ok(&bytes)),
                Err(err) => done(Err(err)),
            }),
        );
    }
    /// Reads consecutive chunks in order. A short final chunk is allowed only at
    /// the end of the requested range. An error terminates the stream.
    fn read_chunks_async(
        &self,
        offset: u64,
        len: usize,
        chunk: usize,
        mut done: ReadChunkCallback,
    ) {
        if chunk == 0 {
            return done(Err(io::ErrorKind::InvalidInput.into()));
        }
        self.read_slice_async(offset, len, split_read(len, chunk, done));
    }
    /// Makes completed writes durable before publishing a joint checkpoint.
    fn sync(&self) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "device cannot sync writes",
        ))
    }

    /// Drops storage below `offset`; `done` receives the offset actually
    /// truncated to (it may be lower, e.g. a segment boundary). Callers must
    /// ensure no I/O below `offset` is in flight.
    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        let _ = offset;
        done(0);
    }

    /// Opportunistically reaps completed asynchronous I/Os on the calling thread.
    /// Returns `true` if at least one completion was processed.
    fn try_complete(&self) -> bool {
        false
    }

    /// Returns `true` when the device already widens reads to [`SECTOR`] boundaries (e.g. `O_DIRECT`).
    fn is_direct(&self) -> bool {
        false
    }

    /// Returns cumulative I/O transfer statistics for this device when supported.
    #[cfg(feature = "stats")]
    fn io_stats(&self) -> Option<crate::stats::IoStats> {
        None
    }

    /// Resets cumulative I/O transfer statistics for this device.
    #[cfg(feature = "stats")]
    fn reset_io_stats(&self) {}
}

impl dyn Device {
    pub(crate) fn wait_for_completion<T>(&self, rx: Receiver<T>) -> Result<T, RecvError> {
        loop {
            match rx.try_recv() {
                Ok(value) => return Ok(value),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return Err(RecvError),
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
            }
            if !self.try_complete() {
                match rx.recv_timeout(Duration::from_millis(1)) {
                    Ok(value) => return Ok(value),
                    Err(RecvTimeoutError::Disconnected) => return Err(RecvError),
                    Err(RecvTimeoutError::Timeout) => {}
                }
            }
        }
    }
}

/// Discards writes; reads complete with an error because nothing was stored.
pub struct NullDevice;

impl Device for NullDevice {
    unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
        done(Ok(()));
    }
    fn read_async(&self, _: u64, _: usize, done: ReadCallback) {
        done(Err(io::Error::new(
            io::ErrorKind::NotFound,
            "null device stores nothing",
        )));
    }
}

/// Alignment and length granularity of unbuffered I/O.
pub const SECTOR: u64 = 512;

/// Minimum allowed `segment_bits` (512-byte sector alignment for `O_DIRECT`).
pub const MIN_SEGMENT_BITS: u32 = 9;
/// Maximum allowed `segment_bits` (avoids shift overflow).
pub const MAX_SEGMENT_BITS: u32 = 62;
/// Maximum allowed `io_threads` for `FileDevice`.
pub const MAX_IO_THREADS: usize = 256;
/// Default maximum concurrent in-flight async reads per store (`0` disables throttling).
pub const DEFAULT_MAX_PENDING_IOS: usize = 128;

/// Asynchronous storage I/O backend selection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoBackend {
    /// Portable worker-thread backend (`FileDevice`).
    #[default]
    ThreadPool,
    /// Linux kernel `io_uring` asynchronous backend (`IoUringDevice`).
    IoUring,
}

/// Device and frame allocation options for file-backed stores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceOptions {
    /// Allocate and zero all log frames upfront when `true`; lazily on demand when `false`.
    pub pre_allocate: bool,
    /// Enable unbuffered direct I/O (`O_DIRECT` on Linux, `FILE_FLAG_NO_BUFFERING` on Windows). Default: `false`.
    pub direct: bool,
    /// log2 of segment file size in bytes (range `9..=62`). Default: `30` (1 GiB).
    pub segment_bits: u32,
    /// Number of I/O worker threads (range `1..=256`). Default: `8`.
    pub io_threads: usize,
    /// Asynchronous I/O backend. Default: `IoBackend::ThreadPool`.
    pub io_backend: IoBackend,
    /// Maximum concurrent in-flight async reads per store (`0` disables throttling).
    pub max_pending_ios: usize,
    /// Maximum open segment file descriptors retained per device (`0` uses [`DEFAULT_MAX_OPEN_SEGMENTS`]).
    pub max_open_segments: usize,
}

impl Default for DeviceOptions {
    fn default() -> Self {
        Self {
            pre_allocate: false,
            direct: false,
            segment_bits: 30,
            io_threads: 8,
            io_backend: IoBackend::ThreadPool,
            max_pending_ios: DEFAULT_MAX_PENDING_IOS,
            max_open_segments: DEFAULT_MAX_OPEN_SEGMENTS,
        }
    }
}

impl DeviceOptions {
    /// Validates `segment_bits` (`9..=62`) and `io_threads` (`1..=256`).
    pub fn validate(&self) -> io::Result<()> {
        validate_device_params(self.segment_bits, self.io_threads)
    }
}

pub(crate) fn open_device(dir: &Path, options: DeviceOptions) -> io::Result<Arc<dyn Device>> {
    match options.io_backend {
        IoBackend::ThreadPool => Ok(Arc::new(FileDevice::open_with_options(
            dir,
            options.segment_bits,
            options.io_threads,
            options.direct,
            options.max_open_segments,
        )?)),
        IoBackend::IoUring => {
            #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
            {
                Ok(Arc::new(io_uring::IoUringDevice::open_with_options(
                    dir,
                    options.segment_bits,
                    options.direct,
                    options.max_open_segments,
                )?))
            }
            #[cfg(not(all(target_os = "linux", feature = "io_uring", not(miri))))]
            {
                let _ = dir;
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "io_uring backend requires Linux with the `io_uring` Cargo feature",
                ))
            }
        }
    }
}

pub(crate) fn validate_device_params(segment_bits: u32, io_threads: usize) -> io::Result<()> {
    if !(MIN_SEGMENT_BITS..=MAX_SEGMENT_BITS).contains(&segment_bits) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "segment_bits must be between {MIN_SEGMENT_BITS} and {MAX_SEGMENT_BITS}, got {segment_bits}"
            ),
        ));
    }
    if !(1..=MAX_IO_THREADS).contains(&io_threads) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("io_threads must be between 1 and {MAX_IO_THREADS}, got {io_threads}"),
        ));
    }
    Ok(())
}
