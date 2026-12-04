//! Windows IOCP asynchronous direct-I/O backend for [`super::device::FileDevice`].
//!
//! Uses direct Win32 `kernel32` FFI bindings (`CreateIoCompletionPort`,
//! `GetQueuedCompletionStatus`, `PostQueuedCompletionStatus`, `ReadFile`,
//! `WriteFile`, `GetFileInformationByHandleEx`, `CloseHandle`) with zero
//! external crate dependencies so offline `--locked` builds stay self-contained.

use super::buffer_pool::{AlignedBufferPool, PooledAlignedBuffer};
use super::device::{AlignedBuffer, ReadCallback, SECTOR, WriteCallback, validate_device_params};
use super::file_io::{sync_dir, write_all_at};
use std::collections::HashMap;
use std::ffi::c_void;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{JoinHandle, ThreadId};

type Handle = *mut c_void;

const INVALID_HANDLE_VALUE: Handle = -1isize as Handle;

/// Maximum per-Win32 `ReadFile`/`WriteFile` transfer size (4 KiB aligned, fits in `u32`).
const MAX_WIN32_RW: usize = 0x7fff_f000;
const IO_KEY: usize = 0;
const SHUTDOWN_KEY: usize = 1;
const INFINITE: u32 = 0xFFFF_FFFF;

const ERROR_IO_PENDING: u32 = 997;
const ERROR_HANDLE_EOF: u32 = 38;

const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
const FILE_FLAG_RANDOM_ACCESS: u32 = 0x1000_0000;
const FILE_SHARE_READ: u32 = 1;
const FILE_SHARE_WRITE: u32 = 2;
const FILE_SHARE_DELETE: u32 = 4;
const FILE_STORAGE_INFO_CLASS: u32 = 16;

#[repr(C)]
#[allow(dead_code)]
struct Overlapped {
    internal: usize,
    internal_high: usize,
    offset: u32,
    offset_high: u32,
    h_event: *mut c_void,
}

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
struct FileStorageInfo {
    logical_bytes_per_sector: u32,
    physical_bytes_per_sector_for_atomicity: u32,
    physical_bytes_per_sector_for_performance: u32,
    file_system_effective_physical_bytes_per_sector_for_atomicity: u32,
    flags: u32,
    byte_offset_for_sector_alignment: u32,
    byte_offset_for_partition_alignment: u32,
}

const _: () = {
    assert!(std::mem::size_of::<Overlapped>() == 3 * std::mem::size_of::<usize>() + 8);
    assert!(std::mem::size_of::<FileStorageInfo>() == 28);
};

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateIoCompletionPort(
        file_handle: Handle,
        existing_completion_port: Handle,
        completion_key: usize,
        number_of_concurrent_threads: u32,
    ) -> Handle;

    fn GetQueuedCompletionStatus(
        completion_port: Handle,
        lp_number_of_bytes_transferred: *mut u32,
        lp_completion_key: *mut usize,
        lp_overlapped: *mut *mut Overlapped,
        dw_milliseconds: u32,
    ) -> i32;

    fn PostQueuedCompletionStatus(
        completion_port: Handle,
        dw_number_of_bytes_transferred: u32,
        dw_completion_key: usize,
        lp_overlapped: *mut Overlapped,
    ) -> i32;

    fn ReadFile(
        h_file: Handle,
        lp_buffer: *mut c_void,
        n_number_of_bytes_to_read: u32,
        lp_number_of_bytes_read: *mut u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;

    fn WriteFile(
        h_file: Handle,
        lp_buffer: *const c_void,
        n_number_of_bytes_to_write: u32,
        lp_number_of_bytes_written: *mut u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;

    fn CloseHandle(h_object: Handle) -> i32;

    fn GetFileInformationByHandleEx(
        h_file: Handle,
        file_information_class: u32,
        lp_file_information: *mut c_void,
        dw_buffer_size: u32,
    ) -> i32;
}

/// Probes whether `directory` supports unbuffered direct I/O compatible with
/// [`SECTOR`]-aligned `HybridLog` flushes (`logical_bytes_per_sector <= SECTOR`).
///
/// Returns `Some(effective_sector)` when direct I/O succeeds, or `None` to
/// degrade cleanly to buffered mode without allocating an IOCP or threads.
pub(crate) fn probe_direct(directory: &Path) -> Option<u64> {
    static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe_path = directory.join(format!(".raster-direct-probe-{}-{seq}", std::process::id()));

    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_RANDOM_ACCESS)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .open(&probe_path)
    {
        Ok(file) => file,
        Err(_) => {
            let _ = std::fs::remove_file(&probe_path);
            return None;
        }
    };

    let mut effective_sector = SECTOR;
    let mut info = FileStorageInfo::default();
    // SAFETY: `file` is an open handle and `FileStorageInfo` matches `FileStorageInfo` (16).
    let info_ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FILE_STORAGE_INFO_CLASS,
            (&raw mut info).cast::<c_void>(),
            std::mem::size_of::<FileStorageInfo>() as u32,
        ) != 0
    };
    if info_ok {
        let logical = info.logical_bytes_per_sector as u64;
        if logical == 0 || !logical.is_power_of_two() || logical > SECTOR {
            drop(file);
            let _ = std::fs::remove_file(&probe_path);
            return None;
        }
        effective_sector = logical.max(SECTOR);
    }

    // Verify a 512-byte aligned write from a 4096-byte aligned buffer succeeds
    // under `FILE_FLAG_NO_BUFFERING`.
    let aligned = AlignedBuffer::new(effective_sector as usize);
    // SAFETY: `aligned.as_ptr()` points to `effective_sector` initialized bytes.
    let write_slice =
        unsafe { std::slice::from_raw_parts(aligned.as_ptr(), effective_sector as usize) };
    let write_ok = write_all_at(&file, write_slice, 0).is_ok();

    drop(file);
    let _ = std::fs::remove_file(&probe_path);

    if write_ok {
        Some(effective_sector)
    } else {
        None
    }
}

struct IocpHandle(Handle);

// SAFETY: A Win32 I/O completion port handle is thread-safe across threads.
unsafe impl Send for IocpHandle {}
// SAFETY: A Win32 I/O completion port handle is thread-safe for concurrent
// `CreateIoCompletionPort`, `GetQueuedCompletionStatus`, and `PostQueuedCompletionStatus`.
unsafe impl Sync for IocpHandle {}

impl Drop for IocpHandle {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` is an owned Win32 IOCP handle dropped only after
            // all in-flight operations and worker threads have drained.
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

struct InFlightGuard<'a> {
    in_flight: &'a AtomicUsize,
    armed: bool,
}

impl<'a> InFlightGuard<'a> {
    fn new(in_flight: &'a AtomicUsize) -> Self {
        Self {
            in_flight,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }

    fn release_now(mut self) {
        if self.armed {
            self.armed = false;
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[repr(C)]
struct IoOp {
    overlapped: Overlapped,
    base_offset: u64,
    bytes_done: usize,
    piece_len: usize,
    current_file: Option<Arc<File>>,
    kind: OpKind,
}

enum OpKind {
    Read {
        buffer: PooledAlignedBuffer,
        skip: usize,
        requested_len: usize,
        total_len: usize,
        done: Option<ReadCallback>,
    },
    Write {
        data: *const u8,
        total_len: usize,
        done: Option<WriteCallback>,
    },
}

// SAFETY: `IoOp` uniquely owns its `PooledAlignedBuffer`, `Arc<File>`, and
// completion callback; for `OpKind::Write`, the caller of `write_async`
// guarantees `data..data + total_len` stays valid until `done` runs.
unsafe impl Send for IoOp {}

impl IoOp {
    fn is_read(&self) -> bool {
        matches!(self.kind, OpKind::Read { .. })
    }

    fn total_len(&self) -> usize {
        match &self.kind {
            OpKind::Read { total_len, .. } => *total_len,
            OpKind::Write { total_len, .. } => *total_len,
        }
    }
}

struct WindowsIocpInner {
    directory: PathBuf,
    segment_bits: u32,
    effective_sector: u64,
    segments: Mutex<HashMap<u64, Arc<File>>>,
    pool: Arc<AlignedBufferPool>,
    in_flight: AtomicUsize,
    closing: AtomicBool,
    #[cfg(feature = "stats")]
    io_stats: super::stats::IoStatsCounters,
    // Declared last so `IocpHandle` drops after `segments` and all other fields.
    iocp: IocpHandle,
}

impl WindowsIocpInner {
    fn segment(&self, index: u64) -> io::Result<Arc<File>> {
        let mut segments = self.segments.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(file) = segments.get(&index) {
            return Ok(file.clone());
        }
        let path = self.directory.join(format!("log.{index}"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(FILE_FLAG_OVERLAPPED | FILE_FLAG_NO_BUFFERING | FILE_FLAG_RANDOM_ACCESS)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(path)?;
        // SAFETY: `file` is a valid overlapped handle and `self.iocp.0` is a
        // live IOCP handle bound before exposing `file` in `self.segments`.
        let bound = unsafe { CreateIoCompletionPort(file.as_raw_handle(), self.iocp.0, IO_KEY, 0) };
        if bound.is_null() {
            return Err(io::Error::last_os_error());
        }
        let file = Arc::new(file);
        segments.insert(index, file.clone());
        Ok(file)
    }

    fn fail_op(&self, mut op: Box<IoOp>, guard: InFlightGuard<'_>, err: io::Error) {
        enum Callback {
            Read(ReadCallback),
            Write(WriteCallback),
        }
        let callback = match &mut op.kind {
            OpKind::Read { done, .. } => Callback::Read(done.take().expect("read callback")),
            OpKind::Write { done, .. } => Callback::Write(done.take().expect("write callback")),
        };
        // Drop `current_file` and any `PooledAlignedBuffer` and release `in_flight`
        // strictly BEFORE invoking `done(Err(err))`.
        drop(op);
        guard.release_now();
        match callback {
            Callback::Read(cb) => cb(Err(err)),
            Callback::Write(cb) => cb(Err(err)),
        }
    }

    fn succeed_op(&self, mut op: Box<IoOp>, guard: InFlightGuard<'_>) {
        match &mut op.kind {
            OpKind::Read {
                buffer,
                skip,
                requested_len,
                total_len,
                done,
            } => {
                #[cfg(feature = "stats")]
                let total = *total_len;
                #[cfg(not(feature = "stats"))]
                let _ = total_len;
                let data = buffer.as_slice()[*skip..*skip + *requested_len].to_vec();
                let cb = done.take().expect("read callback");
                drop(op);
                #[cfg(feature = "stats")]
                self.io_stats.record_read(total as u64);
                guard.release_now();
                cb(Ok(data));
            }
            OpKind::Write {
                total_len, done, ..
            } => {
                #[cfg(feature = "stats")]
                let total = *total_len;
                #[cfg(not(feature = "stats"))]
                let _ = total_len;
                let cb = done.take().expect("write callback");
                drop(op);
                #[cfg(feature = "stats")]
                self.io_stats.record_write(total as u64);
                guard.release_now();
                cb(Ok(()));
            }
        }
    }

    fn submit_op(&self, op: Box<IoOp>) {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        let guard = InFlightGuard::new(&self.in_flight);
        self.submit_piece(op, guard, false);
    }

    fn submit_piece(&self, mut op: Box<IoOp>, guard: InFlightGuard<'_>, reuse_file: bool) {
        let segment_size = 1u64 << self.segment_bits;
        let at = op.base_offset + op.bytes_done as u64;
        let seg_idx = at >> self.segment_bits;
        let in_segment = at & (segment_size - 1);
        let remaining = op.total_len() - op.bytes_done;
        let piece_len = (segment_size - in_segment)
            .min(remaining as u64)
            .min(MAX_WIN32_RW as u64) as usize;

        let handle = if reuse_file && let Some(file) = op.current_file.as_ref() {
            file.as_raw_handle()
        } else {
            let file = match self.segment(seg_idx) {
                Ok(file) => file,
                Err(err) => {
                    self.fail_op(op, guard, err);
                    return;
                }
            };
            let handle = file.as_raw_handle();
            op.current_file = Some(file);
            handle
        };

        op.piece_len = piece_len;
        let bytes_done = op.bytes_done;
        enum IoBuf {
            Read(*mut c_void),
            Write(*const c_void),
        }
        let io_buf = match &mut op.kind {
            OpKind::Read { buffer, .. } => {
                // SAFETY: `bytes_done + piece_len <= total_len <= buffer.capacity()`.
                let ptr = unsafe { buffer.as_mut_ptr().add(bytes_done) };
                IoBuf::Read(ptr.cast::<c_void>())
            }
            OpKind::Write { data, .. } => {
                // SAFETY: `bytes_done + piece_len <= total_len`, within caller's buffer.
                let ptr = unsafe { data.add(bytes_done) };
                IoBuf::Write(ptr.cast::<c_void>())
            }
        };
        let is_read = matches!(io_buf, IoBuf::Read(_));
        let raw_op = Box::into_raw(op);

        // SAFETY: `raw_op` is uniquely owned and `overlapped` is the first field of
        // `#[repr(C)] IoOp`. Zeroing `internal`, `internal_high`, and `h_event` on
        // every submission satisfies Win32 `OVERLAPPED` requirements.
        unsafe {
            (&raw mut (*raw_op).overlapped).write(Overlapped {
                internal: 0,
                internal_high: 0,
                offset: in_segment as u32,
                offset_high: (in_segment >> 32) as u32,
                h_event: std::ptr::null_mut(),
            });
        }

        let overlapped_ptr = raw_op.cast::<Overlapped>();
        let ok = match io_buf {
            IoBuf::Read(buf_ptr) => {
                // SAFETY: `handle` is bound to `self.iocp`, `buf_ptr` stays valid
                // inside `op` until reaped, and `overlapped_ptr` preserves full `IoOp`
                // allocation provenance.
                unsafe {
                    ReadFile(
                        handle,
                        buf_ptr,
                        piece_len as u32,
                        std::ptr::null_mut(),
                        overlapped_ptr,
                    )
                }
            }
            IoBuf::Write(data_ptr) => {
                // SAFETY: `handle` is bound to `self.iocp`, `data_ptr` stays valid
                // until `done` executes, and `overlapped_ptr` preserves full `IoOp`
                // allocation provenance.
                unsafe {
                    WriteFile(
                        handle,
                        data_ptr,
                        piece_len as u32,
                        std::ptr::null_mut(),
                        overlapped_ptr,
                    )
                }
            }
        };

        if ok != 0 {
            // Synchronous completion still posts an IOCP packet when
            // `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS` is not enabled.
            guard.disarm();
            return;
        }

        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
            guard.disarm();
            return;
        }

        // Synchronous failure: no IOCP completion packet was queued.
        // SAFETY: `ReadFile`/`WriteFile` returned 0 with an error other than
        // `ERROR_IO_PENDING`, so ownership of `raw_op` returns to us.
        let op = unsafe { Box::from_raw(raw_op) };
        let mapped = if is_read && err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
            io::Error::from(io::ErrorKind::UnexpectedEof)
        } else {
            err
        };
        self.fail_op(op, guard, mapped);
    }

    fn handle_completion(
        &self,
        overlapped: *mut Overlapped,
        bytes: u32,
        failed: Option<io::Error>,
    ) {
        // SAFETY: Every non-null `overlapped` with `IO_KEY` came from
        // `Box::into_raw(op)` in `submit_piece` and is delivered once by IOCP.
        let mut op = unsafe { Box::from_raw(overlapped.cast::<IoOp>()) };
        let guard = InFlightGuard::new(&self.in_flight);

        if let Some(err) = failed {
            let mapped = if op.is_read() && err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
                io::Error::from(io::ErrorKind::UnexpectedEof)
            } else {
                err
            };
            self.fail_op(op, guard, mapped);
            return;
        }

        let transferred = bytes as usize;
        if transferred == 0 {
            let kind = if op.is_read() {
                io::ErrorKind::UnexpectedEof
            } else {
                io::ErrorKind::WriteZero
            };
            self.fail_op(op, guard, io::Error::from(kind));
            return;
        }

        if transferred > op.piece_len {
            self.fail_op(
                op,
                guard,
                io::Error::other("IOCP returned more bytes than requested"),
            );
            return;
        }

        if op.is_read()
            && transferred < op.piece_len
            && !(transferred as u64).is_multiple_of(self.effective_sector)
        {
            // Short direct read ending mid-sector means EOF was reached; retrying
            // at an unaligned offset would fail with `ERROR_INVALID_PARAMETER`.
            self.fail_op(op, guard, io::Error::from(io::ErrorKind::UnexpectedEof));
            return;
        }

        let prev_seg = (op.base_offset + op.bytes_done as u64) >> self.segment_bits;
        op.bytes_done += transferred;
        if op.bytes_done < op.total_len() {
            let next_seg = (op.base_offset + op.bytes_done as u64) >> self.segment_bits;
            let same_segment = prev_seg == next_seg;
            if !same_segment {
                op.current_file = None;
            }
            self.submit_piece(op, guard, same_segment);
        } else {
            self.succeed_op(op, guard);
        }
    }

    /// Non-blocking drain used ONLY when `WindowsIocpDevice::drop` runs
    /// re-entrantly on one of its own IOCP worker threads. Non-worker threads
    /// must never call `GetQueuedCompletionStatus`, because Windows NT attaches
    /// the caller's `ETHREAD.Queue` to this `KQUEUE` and consumes a concurrency
    /// slot while the caller executes in user mode, which can starve workers.
    fn drain_worker_completions(&self) -> bool {
        const MAX_BATCH: usize = 64;
        let mut processed = 0usize;
        while processed < MAX_BATCH && !self.closing.load(Ordering::Acquire) {
            let mut bytes: u32 = 0;
            let mut key: usize = 0;
            let mut overlapped: *mut Overlapped = std::ptr::null_mut();
            // SAFETY: `self.iocp.0` is live for the lifetime of `self`, and all
            // output pointers are valid. Timeout `0` polls non-blockingly.
            let ok = unsafe {
                GetQueuedCompletionStatus(
                    self.iocp.0,
                    &raw mut bytes,
                    &raw mut key,
                    &raw mut overlapped,
                    0,
                )
            };
            if ok == 0 {
                let err = io::Error::last_os_error();
                if overlapped.is_null() || key == SHUTDOWN_KEY {
                    break;
                }
                processed += 1;
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.handle_completion(overlapped, bytes, Some(err));
                }));
            } else if key == SHUTDOWN_KEY || overlapped.is_null() {
                break;
            } else {
                processed += 1;
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.handle_completion(overlapped, bytes, None);
                }));
            }
        }
        processed > 0
    }

    fn worker_loop(&self) {
        loop {
            if self.closing.load(Ordering::Acquire) {
                break;
            }
            let mut bytes: u32 = 0;
            let mut key: usize = 0;
            let mut overlapped: *mut Overlapped = std::ptr::null_mut();
            // SAFETY: `self.iocp.0` is valid for the lifetime of `WindowsIocpInner`,
            // which every worker retains via `Arc`.
            let ok = unsafe {
                GetQueuedCompletionStatus(
                    self.iocp.0,
                    &raw mut bytes,
                    &raw mut key,
                    &raw mut overlapped,
                    INFINITE,
                )
            };
            if ok == 0 {
                let err = io::Error::last_os_error();
                if overlapped.is_null() {
                    if self.closing.load(Ordering::Acquire) {
                        break;
                    }
                    continue;
                }
                if key == SHUTDOWN_KEY {
                    break;
                }
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.handle_completion(overlapped, bytes, Some(err));
                }));
            } else if key == SHUTDOWN_KEY {
                break;
            } else if overlapped.is_null() {
                if self.closing.load(Ordering::Acquire) {
                    break;
                }
            } else {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.handle_completion(overlapped, bytes, None);
                }));
            }

            if self.closing.load(Ordering::Acquire) {
                break;
            }
        }
    }
}

struct WorkerThread {
    handle: JoinHandle<()>,
    tid: Arc<OnceLock<ThreadId>>,
}

/// Windows IOCP-backed unbuffered storage implementation used by
/// [`super::device::FileDevice`] when `direct = true`.
pub(crate) struct WindowsIocpDevice {
    inner: Arc<WindowsIocpInner>,
    workers: Vec<WorkerThread>,
}

impl WindowsIocpDevice {
    pub(crate) fn open(
        directory: PathBuf,
        segment_bits: u32,
        threads: usize,
        effective_sector: u64,
    ) -> io::Result<Self> {
        let worker_count = threads.max(1);
        validate_device_params(segment_bits, worker_count)?;

        // SAFETY: `INVALID_HANDLE_VALUE` with a null existing port creates a
        // new standalone I/O completion port (`0` allows up to system CPU count
        // concurrent active workers).
        let raw_iocp =
            unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 0) };
        if raw_iocp.is_null() {
            return Err(io::Error::last_os_error());
        }

        let inner = Arc::new(WindowsIocpInner {
            directory,
            segment_bits,
            effective_sector,
            segments: Mutex::new(HashMap::new()),
            pool: AlignedBufferPool::new(),
            in_flight: AtomicUsize::new(0),
            closing: AtomicBool::new(false),
            #[cfg(feature = "stats")]
            io_stats: super::stats::IoStatsCounters::default(),
            iocp: IocpHandle(raw_iocp),
        });

        let mut device = Self {
            inner,
            workers: Vec::with_capacity(worker_count),
        };
        for idx in 0..worker_count {
            let tid = Arc::new(OnceLock::new());
            let tid_worker = tid.clone();
            let inner_worker = device.inner.clone();
            let handle = std::thread::Builder::new()
                .name(format!("raster-iocp-{idx}"))
                .spawn(move || {
                    let _ = tid_worker.set(std::thread::current().id());
                    inner_worker.worker_loop();
                })?;
            let _ = tid.set(handle.thread().id());
            device.workers.push(WorkerThread { handle, tid });
        }
        Ok(device)
    }

    /// # Safety
    /// `data..data + len` must remain valid and unmodified until `done` runs.
    pub(crate) unsafe fn write_async(
        &self,
        offset: u64,
        data: *const u8,
        len: usize,
        done: WriteCallback,
    ) {
        if len == 0 {
            return done(Ok(()));
        }
        if offset.checked_add(len as u64).is_none() {
            return done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "write offset overflow",
            )));
        }
        let sector = self.inner.effective_sector;
        if !offset.is_multiple_of(sector)
            || !(len as u64).is_multiple_of(sector)
            || !(data as usize).is_multiple_of(sector as usize)
        {
            return done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "direct write offset, length, and buffer must be sector-aligned",
            )));
        }
        let op = Box::new(IoOp {
            overlapped: Overlapped {
                internal: 0,
                internal_high: 0,
                offset: 0,
                offset_high: 0,
                h_event: std::ptr::null_mut(),
            },
            base_offset: offset,
            bytes_done: 0,
            piece_len: 0,
            current_file: None,
            kind: OpKind::Write {
                data,
                total_len: len,
                done: Some(done),
            },
        });
        self.inner.submit_op(op);
    }

    pub(crate) fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        if len == 0 {
            return done(Ok(Vec::new()));
        }
        let sector = self.inner.effective_sector;
        let start = offset & !(sector - 1);
        let Some(end) = offset
            .checked_add(len as u64)
            .and_then(|v| v.checked_next_multiple_of(sector))
        else {
            return done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "direct read offset overflow",
            )));
        };
        let Ok(total_len) = usize::try_from(end - start) else {
            return done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "direct read length overflow",
            )));
        };
        let skip = (offset - start) as usize;
        let buffer = self.inner.pool.acquire(total_len);
        let op = Box::new(IoOp {
            overlapped: Overlapped {
                internal: 0,
                internal_high: 0,
                offset: 0,
                offset_high: 0,
                h_event: std::ptr::null_mut(),
            },
            base_offset: start,
            bytes_done: 0,
            piece_len: 0,
            current_file: None,
            kind: OpKind::Read {
                buffer,
                skip,
                requested_len: len,
                total_len,
                done: Some(done),
            },
        });
        self.inner.submit_op(op);
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        let files: Vec<Arc<File>> = self
            .inner
            .segments
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        for segment in files {
            segment.sync_all()?;
        }
        sync_dir(&self.inner.directory)
    }

    pub(crate) fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        let first_kept = offset >> self.inner.segment_bits;
        let mut segments = self
            .inner
            .segments
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut index = 0;
        while index < first_kept {
            segments.remove(&index);
            let _ = std::fs::remove_file(self.inner.directory.join(format!("log.{index}")));
            index += 1;
        }
        drop(segments);
        done(first_kept << self.inner.segment_bits);
    }

    /// Returns `false`: dedicated `raster-iocp-*` worker threads continuously
    /// drain the completion port. Calling `GetQueuedCompletionStatus` from
    /// arbitrary caller threads attaches their `ETHREAD.Queue` to the IOCP
    /// `KQUEUE` and can starve workers when caller threads spin in user space.
    pub(crate) fn try_complete(&self) -> bool {
        false
    }

    #[cfg(feature = "stats")]
    pub(crate) fn io_stats(&self) -> super::stats::IoStats {
        self.inner.io_stats.snapshot()
    }

    #[cfg(feature = "stats")]
    pub(crate) fn reset_io_stats(&self) {
        self.inner.io_stats.reset();
    }
}

impl Drop for WindowsIocpDevice {
    fn drop(&mut self) {
        let current_tid = std::thread::current().id();
        let on_worker = self
            .workers
            .iter()
            .any(|worker| worker.tid.get().is_some_and(|&tid| tid == current_tid));
        while self.inner.in_flight.load(Ordering::Acquire) != 0 {
            if !(on_worker && self.inner.drain_worker_completions()) {
                std::thread::yield_now();
            }
        }
        self.inner.closing.store(true, Ordering::Release);
        self.inner
            .segments
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clear();
        for _ in 0..self.workers.len() {
            // SAFETY: `self.inner.iocp.0` remains valid until every worker exits
            // and drops its `Arc<WindowsIocpInner>`.
            let _ = unsafe {
                PostQueuedCompletionStatus(self.inner.iocp.0, 0, SHUTDOWN_KEY, std::ptr::null_mut())
            };
        }
        for worker in self.workers.drain(..) {
            let is_self = worker.tid.get().is_some_and(|&tid| tid == current_tid);
            if !is_self {
                let _ = worker.handle.join();
            }
        }
    }
}
