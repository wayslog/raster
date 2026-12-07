//! Storage devices (FASTER `device/*`).
//!
//! Devices run I/O asynchronously and invoke the completion callback on an I/O
//! thread. Callbacks must only touch thread-safe state.
use super::buffer_pool::AlignedBufferPool;
use super::file_io::{CachedSegment, SegmentCache};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

pub use super::file_io::DEFAULT_MAX_OPEN_SEGMENTS;

pub type WriteCallback = Box<dyn FnOnce(io::Result<()>) + Send>;
pub type ReadCallback = Box<dyn FnOnce(io::Result<Vec<u8>>) + Send>;

pub trait Device: Send + Sync + 'static {
    /// Writes `len` bytes from `data` at `offset`.
    ///
    /// # Safety
    /// `data..data + len` must stay valid and unmodified until `done` runs.
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback);
    /// Completes with exactly len initialized bytes, or an I/O error. The
    /// engine treats a successful short read as UnexpectedEof, not a retry.
    fn read_async(&self, offset: u64, len: usize, done: ReadCallback);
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
    fn io_stats(&self) -> Option<super::stats::IoStats> {
        None
    }

    /// Resets cumulative I/O transfer statistics for this device.
    #[cfg(feature = "stats")]
    fn reset_io_stats(&self) {}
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

type Job = Box<dyn FnOnce() + Send>;

struct Queue {
    jobs: Mutex<(Vec<Job>, bool)>,
    ready: Condvar,
}

/// Log stored in fixed-size segment files, served by a pool of I/O threads
/// (or an IOCP backend for direct unbuffered I/O on Windows).
pub struct FileDevice {
    inner: Arc<FileInner>,
    queue: Arc<Queue>,
    workers: Vec<JoinHandle<()>>,
    #[cfg(all(windows, not(miri)))]
    windows_iocp: Option<super::windows_io::WindowsIocpDevice>,
}

struct FileInner {
    direct: bool,
    segment_bits: u32,
    segments: SegmentCache,
    pool: Arc<AlignedBufferPool>,
    #[cfg(feature = "stats")]
    io_stats: super::stats::IoStatsCounters,
}

struct SendPtr(*const u8);
// SAFETY: the caller of `write_async` keeps the buffer alive until completion.
unsafe impl Send for SendPtr {}
impl SendPtr {
    fn get(&self) -> *const u8 {
        self.0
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
                Ok(Arc::new(super::io_uring::IoUringDevice::open_with_options(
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

impl FileInner {
    fn open_segment_file(&self, path: &Path, create: bool) -> io::Result<File> {
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(create)
            .truncate(false);
        #[cfg(target_os = "linux")]
        if self.direct {
            use std::os::unix::fs::OpenOptionsExt;
            #[cfg(target_arch = "aarch64")]
            const O_DIRECT: i32 = 0o200000;
            #[cfg(not(target_arch = "aarch64"))]
            const O_DIRECT: i32 = 0o40000;
            options.custom_flags(O_DIRECT);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            const FILE_FLAG_RANDOM_ACCESS: u32 = 0x1000_0000;
            const FILE_SHARE_READ: u32 = 1;
            const FILE_SHARE_WRITE: u32 = 2;
            const FILE_SHARE_DELETE: u32 = 4;
            options
                .custom_flags(FILE_FLAG_RANDOM_ACCESS)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE);
        }
        options.open(path)
    }

    fn segment(&self, index: u64, create: bool) -> io::Result<Arc<CachedSegment>> {
        self.segments
            .get_or_open(index, |path| self.open_segment_file(path, create))
    }

    /// Splits `[offset, offset + len)` at segment boundaries.
    fn for_each_piece(
        &self,
        offset: u64,
        len: usize,
        create: bool,
        mut f: impl FnMut(&CachedSegment, u64, usize, usize) -> io::Result<()>,
    ) -> io::Result<()> {
        if offset.checked_add(len as u64).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "device offset overflow",
            ));
        }
        let segment_size = 1u64 << self.segment_bits;
        let mut done = 0usize;
        while done < len {
            let at = offset + done as u64;
            let in_segment = at & (segment_size - 1);
            let piece = (segment_size - in_segment).min((len - done) as u64) as usize;
            let seg = self.segment(at >> self.segment_bits, create)?;
            f(&seg, in_segment, done, piece)?;
            done += piece;
        }
        Ok(())
    }

    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if !self.direct {
            let mut buffer = vec![0u8; len];
            self.for_each_piece(offset, len, false, |seg, at, from, piece| {
                super::file_io::read_exact_at(&seg.file, &mut buffer[from..from + piece], at)
            })?;
            #[cfg(feature = "stats")]
            self.io_stats.record_read(len as u64);
            return Ok(buffer);
        }
        let start = offset & !(SECTOR - 1);
        let end = offset
            .checked_add(len as u64)
            .and_then(|v| v.checked_next_multiple_of(SECTOR))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "direct read offset overflow")
            })?;
        let total = (end - start) as usize;
        let mut aligned = self.pool.acquire(total);
        self.for_each_piece(start, total, false, |seg, at, from, piece| {
            super::file_io::read_exact_at(
                &seg.file,
                &mut aligned.as_mut_slice()[from..from + piece],
                at,
            )
        })?;
        #[cfg(feature = "stats")]
        self.io_stats.record_read(total as u64);
        let skip = (offset - start) as usize;
        Ok(aligned.as_slice()[skip..skip + len].to_vec())
    }
}

/// Sector-aligned, zero-initialized heap buffer for unbuffered I/O.
pub(crate) struct AlignedBuffer {
    ptr: *mut u8,
    layout: std::alloc::Layout,
}

impl AlignedBuffer {
    pub(crate) fn new(len: usize) -> Self {
        let align = (SECTOR as usize).max(4096);
        let layout = std::alloc::Layout::from_size_align(len, align).expect("buffer layout");
        if len == 0 {
            return Self {
                ptr: std::ptr::NonNull::dangling().as_ptr(),
                layout,
            };
        }
        // SAFETY: `len > 0` and `align` is a power of two.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Self { ptr, layout }
    }
    pub(crate) fn len(&self) -> usize {
        self.layout.size()
    }
    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.ptr
    }
    pub(crate) fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: owned, initialized allocation of `len` bytes (or dangling for len == 0).
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

// SAFETY: the buffer is uniquely owned heap memory.
unsafe impl Send for AlignedBuffer {}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        if self.layout.size() > 0 {
            // SAFETY: allocated in `new` with this non-zero layout.
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }
}

impl FileDevice {
    pub fn open(
        directory: impl Into<PathBuf>,
        segment_bits: u32,
        threads: usize,
    ) -> io::Result<Self> {
        Self::open_with(directory, segment_bits, threads, false)
    }

    /// With `direct`, bypasses the OS page cache (`O_DIRECT` on Linux,
    /// `FILE_FLAG_NO_BUFFERING` on Windows), like FASTER's default unbuffered
    /// files. Page writes are already sector aligned; reads are widened to
    /// sector boundaries.
    pub fn open_with(
        directory: impl Into<PathBuf>,
        segment_bits: u32,
        threads: usize,
        direct: bool,
    ) -> io::Result<Self> {
        Self::open_with_options(
            directory,
            segment_bits,
            threads,
            direct,
            DEFAULT_MAX_OPEN_SEGMENTS,
        )
    }

    /// Opens a segmented file device with an explicit LRU cap on open segment
    /// file descriptors (`0` uses [`DEFAULT_MAX_OPEN_SEGMENTS`]).
    pub fn open_with_options(
        directory: impl Into<PathBuf>,
        segment_bits: u32,
        threads: usize,
        direct: bool,
        max_open_segments: usize,
    ) -> io::Result<Self> {
        validate_device_params(segment_bits, threads.max(1))?;
        let directory = directory.into();
        std::fs::create_dir_all(&directory)?;
        let requested_direct = direct && cfg!(any(target_os = "linux", all(windows, not(miri))));
        let queue = Arc::new(Queue {
            jobs: Mutex::new((Vec::new(), false)),
            ready: Condvar::new(),
        });

        #[cfg(all(windows, not(miri)))]
        if requested_direct
            && let Some(effective_sector) = super::windows_io::probe_direct(&directory)
        {
            let windows_iocp = super::windows_io::WindowsIocpDevice::open(
                directory.clone(),
                segment_bits,
                threads,
                effective_sector,
                max_open_segments,
            )?;
            return Ok(Self {
                inner: Arc::new(FileInner {
                    direct: true,
                    segment_bits,
                    segments: SegmentCache::empty_stub(directory, max_open_segments),
                    pool: AlignedBufferPool::new(),
                    #[cfg(feature = "stats")]
                    io_stats: super::stats::IoStatsCounters::default(),
                }),
                queue,
                workers: Vec::new(),
                windows_iocp: Some(windows_iocp),
            });
        }

        let actual_direct = requested_direct && cfg!(target_os = "linux");
        if direct && !actual_direct {
            super::observe::trace_warn!(
                directory = ?directory,
                "direct I/O requested but unavailable on this platform/filesystem; falling back to buffered I/O"
            );
        }
        let spawn_workers = cfg!(not(windows)) || actual_direct;
        let workers = if spawn_workers {
            (0..threads.max(1))
                .map(|_| {
                    let queue = queue.clone();
                    std::thread::spawn(move || {
                        loop {
                            let job = {
                                let mut guard =
                                    queue.jobs.lock().unwrap_or_else(|e| e.into_inner());
                                loop {
                                    if let Some(job) = guard.0.pop() {
                                        break job;
                                    }
                                    if guard.1 {
                                        return;
                                    }
                                    guard =
                                        queue.ready.wait(guard).unwrap_or_else(|e| e.into_inner());
                                }
                            };
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                        }
                    })
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok(Self {
            inner: Arc::new(FileInner {
                direct: actual_direct,
                segment_bits,
                segments: SegmentCache::new(directory, max_open_segments),
                pool: AlignedBufferPool::new(),
                #[cfg(feature = "stats")]
                io_stats: super::stats::IoStatsCounters::default(),
            }),
            queue,
            workers,
            #[cfg(all(windows, not(miri)))]
            windows_iocp: None,
        })
    }

    /// Number of segment file descriptors currently retained in this device's LRU cache.
    pub fn cached_segments(&self) -> usize {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            return iocp.cached_segments();
        }
        self.inner.segments.cached_len()
    }

    /// Returns cumulative I/O transfer statistics for this device.
    #[cfg(feature = "stats")]
    pub fn io_stats(&self) -> super::stats::IoStats {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            return iocp.io_stats();
        }
        self.inner.io_stats.snapshot()
    }

    /// Resets cumulative I/O transfer statistics for this device.
    #[cfg(feature = "stats")]
    pub fn reset_io_stats(&self) {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            iocp.reset_io_stats();
            return;
        }
        self.inner.io_stats.reset();
    }

    fn submit(&self, job: Job) {
        self.queue
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .push(job);
        self.queue.ready.notify_one();
    }
}

impl Device for FileDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            // SAFETY: caller keeps `data..data + len` valid and unmodified until `done` runs.
            unsafe { iocp.write_async(offset, data, len, done) };
            return;
        }
        if len == 0 {
            return done(Ok(()));
        }
        if !self.inner.direct {
            // Like libaio on a buffered file, copy into the page cache on the
            // caller instead of waking another thread.
            // SAFETY: the caller keeps the buffer valid until `done` runs.
            let bytes = unsafe { std::slice::from_raw_parts(data, len) };
            let result = self
                .inner
                .for_each_piece(offset, len, true, |seg, at, from, piece| {
                    super::file_io::write_all_at(&seg.file, &bytes[from..from + piece], at)?;
                    seg.finish_write()
                });
            #[cfg(feature = "stats")]
            if result.is_ok() {
                self.inner.io_stats.record_write(len as u64);
            }
            return done(result);
        }
        let inner = self.inner.clone();
        let data = SendPtr(data);
        struct WriteDoneGuard(Option<WriteCallback>);
        impl Drop for WriteDoneGuard {
            fn drop(&mut self) {
                if let Some(cb) = self.0.take() {
                    cb(Err(io::Error::other("device write worker panicked")));
                }
            }
        }
        self.submit(Box::new(move || {
            let mut guard = WriteDoneGuard(Some(done));
            // SAFETY: the caller keeps the buffer valid until `done` runs.
            let bytes = unsafe { std::slice::from_raw_parts(data.get(), len) };
            let result = inner.for_each_piece(offset, len, true, |seg, at, from, piece| {
                super::file_io::write_all_at(&seg.file, &bytes[from..from + piece], at)?;
                seg.finish_write()
            });
            #[cfg(feature = "stats")]
            if result.is_ok() {
                inner.io_stats.record_write(len as u64);
            }
            if let Some(cb) = guard.0.take() {
                cb(result);
            }
        }));
    }

    fn sync(&self) -> io::Result<()> {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            return iocp.sync();
        }
        self.inner
            .segments
            .sync(|path| self.inner.open_segment_file(path, false))
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            iocp.truncate(offset, done);
            return;
        }
        let first_kept = offset >> self.inner.segment_bits;
        self.inner.segments.truncate(first_kept);
        done(first_kept << self.inner.segment_bits);
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            iocp.read_async(offset, len, done);
            return;
        }
        if !self.inner.direct {
            // Buffered reads are served from the page cache; like libaio on a
            // buffered file, complete them on the caller instead of handing
            // them to another thread. The caller still sees `Pending`.
            return done(self.inner.read(offset, len));
        }
        let inner = self.inner.clone();
        struct ReadDoneGuard(Option<ReadCallback>);
        impl Drop for ReadDoneGuard {
            fn drop(&mut self) {
                if let Some(cb) = self.0.take() {
                    cb(Err(io::Error::other("device read worker panicked")));
                }
            }
        }
        self.submit(Box::new(move || {
            let mut guard = ReadDoneGuard(Some(done));
            let result = inner.read(offset, len);
            if let Some(cb) = guard.0.take() {
                cb(result);
            }
        }));
    }

    fn try_complete(&self) -> bool {
        #[cfg(all(windows, not(miri)))]
        if let Some(iocp) = &self.windows_iocp {
            return iocp.try_complete();
        }
        false
    }

    fn is_direct(&self) -> bool {
        self.inner.direct
    }

    #[cfg(feature = "stats")]
    fn io_stats(&self) -> Option<super::stats::IoStats> {
        Some(self.io_stats())
    }

    #[cfg(feature = "stats")]
    fn reset_io_stats(&self) {
        FileDevice::reset_io_stats(self);
    }
}

impl Drop for FileDevice {
    fn drop(&mut self) {
        self.queue.jobs.lock().unwrap_or_else(|e| e.into_inner()).1 = true;
        self.queue.ready.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn round_trip(direct: bool) {
        let dir =
            std::env::temp_dir().join(format!("raster-device-{direct}-{}", std::process::id()));
        let device = FileDevice::open_with(&dir, 13, 2, direct).unwrap();
        // Sector-aligned source buffer and offset, as page flushes are.
        let mut data = AlignedBuffer::new(12_288);
        for (i, byte) in data.as_mut().iter_mut().enumerate() {
            *byte = i as u8;
        }
        let (tx, rx) = mpsc::channel();
        // SAFETY: `data` outlives the wait below.
        unsafe {
            device.write_async(
                4096,
                data.ptr,
                data.len(),
                Box::new(move |r| tx.send(r).unwrap()),
            )
        };
        rx.recv().unwrap().unwrap();
        let (tx, rx) = mpsc::channel();
        // Unaligned read spanning a segment boundary.
        device.read_async(8000, 300, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(rx.recv().unwrap().unwrap(), &data.as_mut()[3904..4204]);
        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn buffered_round_trip_across_segments() {
        round_trip(false);
    }

    #[test]
    fn direct_round_trip_across_segments() {
        round_trip(true);
    }

    #[cfg(feature = "stats")]
    #[test]
    fn io_stats_track_successful_transfers_before_callback() {
        let dir = std::env::temp_dir().join(format!("raster-device-stats-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let device = Arc::new(FileDevice::open_with(&dir, 13, 2, false).unwrap());
        assert_eq!(device.io_stats(), super::super::stats::IoStats::default());
        assert!(Device::io_stats(device.as_ref()).is_some());
        assert!(NullDevice.io_stats().is_none());

        let data = vec![42u8; 4096];
        let (tx, rx) = mpsc::channel();
        let dev_cb = device.clone();
        // SAFETY: `data` outlives the wait below.
        unsafe {
            device.write_async(
                0,
                data.as_ptr(),
                data.len(),
                Box::new(move |r| {
                    let observed = dev_cb.io_stats();
                    tx.send((r, observed)).unwrap();
                }),
            );
        }
        let (res, observed_in_cb) = rx.recv().unwrap();
        res.unwrap();
        assert_eq!(observed_in_cb.write_count, 1);
        assert_eq!(observed_in_cb.bytes_written, 4096);

        // Zero-length transfers do not increment counters.
        let (tx, rx) = mpsc::channel();
        // SAFETY: zero-length write never dereferences `data`.
        unsafe {
            device.write_async(0, data.as_ptr(), 0, Box::new(move |r| tx.send(r).unwrap()));
        }
        rx.recv().unwrap().unwrap();
        let (tx, rx) = mpsc::channel();
        device.read_async(0, 0, Box::new(move |r| tx.send(r).unwrap()));
        assert!(rx.recv().unwrap().unwrap().is_empty());
        assert_eq!(device.io_stats().write_count, 1);
        assert_eq!(device.io_stats().read_count, 0);

        // Successful read increments counters before callback; failed read does not.
        let (tx, rx) = mpsc::channel();
        let dev_cb = device.clone();
        device.read_async(
            128,
            256,
            Box::new(move |r| {
                let observed = dev_cb.io_stats();
                tx.send((r, observed)).unwrap();
            }),
        );
        let (res, observed_in_cb) = rx.recv().unwrap();
        assert_eq!(res.unwrap().len(), 256);
        assert_eq!(observed_in_cb.read_count, 1);
        assert_eq!(observed_in_cb.bytes_read, 256);

        let (tx, rx) = mpsc::channel();
        device.read_async(10_000, 128, Box::new(move |r| tx.send(r).unwrap()));
        assert!(rx.recv().unwrap().is_err());
        assert_eq!(device.io_stats().read_count, 1);
        assert_eq!(device.io_stats().bytes_read, 256);

        Device::reset_io_stats(device.as_ref());
        assert_eq!(device.io_stats(), super::super::stats::IoStats::default());

        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(all(windows, not(miri)))]
    #[test]
    fn windows_direct_short_mid_sector_eof_returns_unexpected_eof() {
        let dir =
            std::env::temp_dir().join(format!("raster-win-direct-eof-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let device = FileDevice::open_with(&dir, 13, 2, true).unwrap();
        if !device.is_direct() {
            drop(device);
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }

        std::fs::write(dir.join("log.0"), vec![0xABu8; 600]).unwrap();

        let (tx, rx) = mpsc::channel();
        device.read_async(0, 800, Box::new(move |r| tx.send(r).unwrap()));
        let err = rx.recv().unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        let (tx, rx) = mpsc::channel();
        device.read_async(0, 512, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(rx.recv().unwrap().unwrap(), vec![0xABu8; 512]);

        let (tx, rx) = mpsc::channel();
        device.read_async(512, 512, Box::new(move |r| tx.send(r).unwrap()));
        let err = rx.recv().unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        let (tx, rx) = mpsc::channel();
        device.read_async(1024, 512, Box::new(move |r| tx.send(r).unwrap()));
        let err = rx.recv().unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(all(windows, not(miri)))]
    #[test]
    fn windows_direct_unaligned_write_rejected_with_invalid_input() {
        let dir =
            std::env::temp_dir().join(format!("raster-win-direct-align-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let device = FileDevice::open_with(&dir, 13, 2, true).unwrap();
        if !device.is_direct() {
            drop(device);
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }

        let buf = AlignedBuffer::new(1024);
        // SAFETY: `buf` owns 1024 bytes, so `add(1)` is in-bounds for 512 bytes.
        let unaligned_ptr = unsafe { buf.as_ptr().add(1) };
        for (offset, ptr, len) in [
            (1u64, buf.as_ptr(), 512usize),
            (0u64, buf.as_ptr(), 500usize),
            (0u64, unaligned_ptr, 512usize),
        ] {
            let (tx, rx) = mpsc::channel();
            // SAFETY: `buf` outlives the synchronous validation / callback below.
            unsafe {
                device.write_async(offset, ptr, len, Box::new(move |r| tx.send(r).unwrap()));
            }
            let err = rx.recv().unwrap().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }

        #[cfg(feature = "stats")]
        assert_eq!(device.io_stats(), super::super::stats::IoStats::default());

        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(all(windows, not(miri)))]
    #[test]
    fn windows_direct_multi_segment_try_complete_sync_truncate() {
        let dir =
            std::env::temp_dir().join(format!("raster-win-direct-ops-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let device = Arc::new(FileDevice::open_with(&dir, 13, 2, true).unwrap());
        if !device.is_direct() {
            drop(device);
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }

        let mut data = AlignedBuffer::new(12_288);
        for (i, byte) in data.as_mut().iter_mut().enumerate() {
            *byte = (i.wrapping_mul(7) ^ 0x5A) as u8;
        }

        let (tx, rx) = mpsc::channel();
        // SAFETY: `data` outlives the wait below.
        unsafe {
            device.write_async(
                4096,
                data.as_ptr(),
                data.len(),
                Box::new(move |r| tx.send(r).unwrap()),
            );
        }
        rx.recv().unwrap().unwrap();
        device.sync().unwrap();

        let (tx, rx) = mpsc::channel();
        device.read_async(8000, 300, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(rx.recv().unwrap().unwrap(), &data.as_mut()[3904..4204]);

        let done = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (tx, rx) = mpsc::channel();
        for i in 0..8usize {
            let done_cb = done.clone();
            let tx_cb = tx.clone();
            let off = 4096 + (i as u64) * 512;
            device.read_async(
                off,
                512,
                Box::new(move |r| {
                    done_cb.fetch_add(1, std::sync::atomic::Ordering::Release);
                    tx_cb.send((i, r)).unwrap();
                }),
            );
        }
        drop(tx);
        while done.load(std::sync::atomic::Ordering::Acquire) < 8 {
            if !device.try_complete() {
                std::thread::yield_now();
            }
        }
        for (i, res) in rx.iter() {
            assert_eq!(res.unwrap(), &data.as_mut()[i * 512..(i + 1) * 512]);
        }

        #[cfg(feature = "stats")]
        {
            let stats = Device::io_stats(device.as_ref()).unwrap();
            assert_eq!(stats.write_count, 1);
            assert_eq!(stats.bytes_written, 12_288);
            assert_eq!(stats.read_count, 9);
            assert_eq!(stats.bytes_read, 1024 + 8 * 512);
            Device::reset_io_stats(device.as_ref());
            assert_eq!(device.io_stats(), super::super::stats::IoStats::default());
        }

        let (tx, rx) = mpsc::channel();
        device.truncate(8192, Box::new(move |at| tx.send(at).unwrap()));
        assert_eq!(rx.recv().unwrap(), 8192);
        assert!(!dir.join("log.0").exists());
        assert!(dir.join("log.1").exists());

        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(all(windows, not(miri)))]
    #[test]
    fn windows_direct_self_drop_in_callback_does_not_deadlock() {
        let dir =
            std::env::temp_dir().join(format!("raster-win-direct-selfdrop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let device = Arc::new(FileDevice::open_with(&dir, 13, 2, true).unwrap());
        if !device.is_direct() {
            drop(device);
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }

        let data = AlignedBuffer::new(4096);
        let (tx, rx) = mpsc::channel();
        // SAFETY: `data` outlives the wait below.
        unsafe {
            device.write_async(
                0,
                data.as_ptr(),
                data.len(),
                Box::new(move |r| tx.send(r).unwrap()),
            );
        }
        rx.recv().unwrap().unwrap();

        let (tx, rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel();
        let dev_cb = device.clone();
        device.read_async(
            0,
            4096,
            Box::new(move |r| {
                go_rx.recv().unwrap();
                drop(dev_cb);
                tx.send(r).unwrap();
            }),
        );
        drop(device);
        go_tx.send(()).unwrap();
        assert_eq!(rx.recv().unwrap().unwrap().len(), 4096);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn worker_thread_survives_panicking_job() {
        if cfg!(windows) {
            return;
        }
        let dir = std::env::temp_dir().join(format!("raster-worker-panic-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let dev = FileDevice::open(&dir, 20, 1).unwrap();
        let (tx1, rx1) = mpsc::channel();
        dev.submit(Box::new(move || {
            let _ = tx1.send(());
            panic!("intentional worker job panic");
        }));
        rx1.recv_timeout(std::time::Duration::from_secs(5))
            .expect("first job executed");
        let (tx2, rx2) = mpsc::channel();
        dev.submit(Box::new(move || {
            let _ = tx2.send(42u64);
        }));
        assert_eq!(
            rx2.recv_timeout(std::time::Duration::from_secs(5))
                .expect("worker thread survived prior panic"),
            42
        );
        drop(dev);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
