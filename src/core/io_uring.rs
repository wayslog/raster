//! Linux kernel `io_uring` asynchronous [`Device`] backend.
//!
//! Uses direct Linux syscalls (`io_uring_setup` / `io_uring_enter`) and ring
//! `mmap` buffers with zero external crate dependencies so offline `--locked`
//! builds stay self-contained.
use super::buffer_pool::{AlignedBufferPool, PooledAlignedBuffer};
use super::device::{
    DEFAULT_MAX_OPEN_SEGMENTS, Device, ReadCallback, SECTOR, WriteCallback, validate_device_params,
};
use super::file_io::{CachedSegment, SegmentCache};
use std::collections::VecDeque;
use std::ffi::{c_int, c_long, c_ulong, c_void};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{JoinHandle, ThreadId};

const SYS_IO_URING_SETUP: c_long = 425;
const SYS_IO_URING_ENTER: c_long = 426;

const EINTR: i32 = 4;
const EAGAIN: i32 = 11;
const EBUSY: i32 = 16;

const PROT_READ: c_int = 0x1;
const PROT_WRITE: c_int = 0x2;
const MAP_SHARED: c_int = 0x01;
const MAP_POPULATE: c_int = 0x08000;
const MAP_FAILED: *mut c_void = (!0usize) as *mut c_void;

const IORING_OFF_SQ_RING: i64 = 0;
const IORING_OFF_CQ_RING: i64 = 0x8000_0000;
const IORING_OFF_SQES: i64 = 0x1000_0000;

const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
const IORING_SQ_CQ_OVERFLOW: u32 = 1 << 1;

const IORING_OP_NOP: u8 = 0;
const IORING_OP_FSYNC: u8 = 3;
const IORING_OP_READ: u8 = 22;
const IORING_OP_WRITE: u8 = 23;

/// Linux `MAX_RW_COUNT` cap so SQE `len` never overflows `u32` or kernel limits.
const MAX_RW_COUNT: usize = 0x7fff_f000;
/// Submission queue depth requested from `io_uring_setup`.
const RING_ENTRIES: u32 = 1024;
/// Sentinel `user_data` used for shutdown and neutralized SQE NOPs.
const SHUTDOWN_USER_DATA: u64 = 0;

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
struct IoSqringOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    flags: u32,
    dropped: u32,
    array: u32,
    resv1: u32,
    user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
struct IoCqringOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    overflow: u32,
    cqes: u32,
    flags: u32,
    resv1: u32,
    user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
struct IoUringParams {
    sq_entries: u32,
    cq_entries: u32,
    flags: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
    features: u32,
    wq_fd: u32,
    resv: [u32; 3],
    sq_off: IoSqringOffsets,
    cq_off: IoCqringOffsets,
}

#[repr(C)]
#[allow(dead_code)]
struct IoUringSqe {
    opcode: u8,
    flags: u8,
    ioprio: u16,
    fd: i32,
    off: u64,
    addr: u64,
    len: u32,
    rw_flags: u32,
    user_data: u64,
    buf_index: u16,
    personality: u16,
    splice_fd_in: i32,
    addr3: u64,
    __pad2: [u64; 1],
}

#[repr(C)]
#[allow(dead_code)]
struct IoUringCqe {
    user_data: u64,
    res: i32,
    flags: u32,
}

const _: () = {
    assert!(std::mem::size_of::<IoSqringOffsets>() == 40);
    assert!(std::mem::size_of::<IoCqringOffsets>() == 40);
    assert!(std::mem::size_of::<IoUringParams>() == 120);
    assert!(std::mem::size_of::<IoUringSqe>() == 64);
    assert!(std::mem::size_of::<IoUringCqe>() == 16);
};

unsafe extern "C" {
    fn syscall(num: c_long, ...) -> c_long;
    fn mmap(
        addr: *mut c_void,
        length: usize,
        prot: c_int,
        flags: c_int,
        fd: c_int,
        offset: i64,
    ) -> *mut c_void;
    fn munmap(addr: *mut c_void, length: usize) -> c_int;
    fn close(fd: c_int) -> c_int;
}

fn io_uring_setup(entries: u32, params: &mut IoUringParams) -> io::Result<c_int> {
    // SAFETY: `params` is a valid, properly aligned `IoUringParams` buffer
    // initialized by the caller for `io_uring_setup(2)`.
    let ret = unsafe {
        syscall(
            SYS_IO_URING_SETUP,
            entries as c_ulong,
            params as *mut IoUringParams,
        )
    };
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret as c_int)
    }
}

fn io_uring_enter(fd: c_int, to_submit: u32, min_complete: u32, flags: u32) -> io::Result<u32> {
    // SAFETY: `fd` is an open io_uring descriptor owned by `RingMappings`.
    // All 6 arguments are passed explicitly per the Linux `io_uring_enter(2)` ABI
    // (null sigset pointer and zero sigset size).
    let ret = unsafe {
        syscall(
            SYS_IO_URING_ENTER,
            fd as c_long,
            to_submit as c_ulong,
            min_complete as c_ulong,
            flags as c_ulong,
            std::ptr::null::<u8>(),
            0usize,
        )
    };
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret as u32)
    }
}

/// Owns the `io_uring` file descriptor and its `mmap` regions, releasing them
/// cleanly on error during initialization and on final drop.
struct RingMappings {
    fd: c_int,
    sq_ptr: *mut u8,
    sq_len: usize,
    cq_ptr: *mut u8,
    /// `0` when `IORING_FEAT_SINGLE_MMAP` shares the SQ mapping, avoiding double-`munmap`.
    cq_len: usize,
    sqes_ptr: *mut u8,
    sqes_len: usize,
}

// SAFETY: The file descriptor and `mmap` regions are kernel-shared ring buffers
// synchronized via `SqState` / `CqState` mutexes and release/acquire atomics.
unsafe impl Send for RingMappings {}
// SAFETY: See above.
unsafe impl Sync for RingMappings {}

impl RingMappings {
    fn map(fd: c_int, params: &IoUringParams) -> io::Result<Self> {
        let mut mappings = Self {
            fd,
            sq_ptr: std::ptr::null_mut(),
            sq_len: 0,
            cq_ptr: std::ptr::null_mut(),
            cq_len: 0,
            sqes_ptr: std::ptr::null_mut(),
            sqes_len: 0,
        };

        let sring_sz =
            params.sq_off.array as usize + params.sq_entries as usize * std::mem::size_of::<u32>();
        let cring_sz = params.cq_off.cqes as usize
            + params.cq_entries as usize * std::mem::size_of::<IoUringCqe>();
        let single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
        let sq_map_len = if single_mmap {
            sring_sz.max(cring_sz)
        } else {
            sring_sz
        };

        // SAFETY: Mapping the kernel SQ ring for open descriptor `fd`.
        let sq_raw = unsafe {
            mmap(
                std::ptr::null_mut(),
                sq_map_len,
                PROT_READ | PROT_WRITE,
                MAP_SHARED | MAP_POPULATE,
                fd,
                IORING_OFF_SQ_RING,
            )
        };
        if sq_raw == MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        mappings.sq_ptr = sq_raw.cast::<u8>();
        mappings.sq_len = sq_map_len;

        if single_mmap {
            mappings.cq_ptr = mappings.sq_ptr;
            mappings.cq_len = 0;
        } else {
            // SAFETY: Mapping the separate kernel CQ ring for open descriptor `fd`.
            let cq_raw = unsafe {
                mmap(
                    std::ptr::null_mut(),
                    cring_sz,
                    PROT_READ | PROT_WRITE,
                    MAP_SHARED | MAP_POPULATE,
                    fd,
                    IORING_OFF_CQ_RING,
                )
            };
            if cq_raw == MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            mappings.cq_ptr = cq_raw.cast::<u8>();
            mappings.cq_len = cring_sz;
        }

        let sqes_sz = params.sq_entries as usize * std::mem::size_of::<IoUringSqe>();
        // SAFETY: Mapping the kernel SQE array for open descriptor `fd`.
        let sqes_raw = unsafe {
            mmap(
                std::ptr::null_mut(),
                sqes_sz,
                PROT_READ | PROT_WRITE,
                MAP_SHARED | MAP_POPULATE,
                fd,
                IORING_OFF_SQES,
            )
        };
        if sqes_raw == MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        mappings.sqes_ptr = sqes_raw.cast::<u8>();
        mappings.sqes_len = sqes_sz;

        Ok(mappings)
    }
}

impl Drop for RingMappings {
    fn drop(&mut self) {
        if !self.sqes_ptr.is_null() && self.sqes_len > 0 {
            // SAFETY: `sqes_ptr` was mapped with `sqes_len` in `RingMappings::map`.
            unsafe {
                munmap(self.sqes_ptr.cast::<c_void>(), self.sqes_len);
            }
        }
        if !self.cq_ptr.is_null() && self.cq_len > 0 {
            // SAFETY: `cq_ptr` was separately mapped with `cq_len` (`cq_len == 0` for single mmap).
            unsafe {
                munmap(self.cq_ptr.cast::<c_void>(), self.cq_len);
            }
        }
        if !self.sq_ptr.is_null() && self.sq_len > 0 {
            // SAFETY: `sq_ptr` was mapped with `sq_len` in `RingMappings::map`.
            unsafe {
                munmap(self.sq_ptr.cast::<c_void>(), self.sq_len);
            }
        }
        if self.fd >= 0 {
            // SAFETY: `fd` is owned exclusively by this `RingMappings`.
            unsafe {
                close(self.fd);
            }
        }
    }
}

struct RingPtrs {
    sq_head: *const AtomicU32,
    sq_tail: *const AtomicU32,
    cq_head: *const AtomicU32,
    cq_tail: *const AtomicU32,
}

// SAFETY: `RingPtrs` only holds immutable pointers into the kernel ring `mmap`
// regions owned by `RingInner.mappings`, which drops last.
unsafe impl Send for RingPtrs {}
// SAFETY: See above.
unsafe impl Sync for RingPtrs {}

struct SqState {
    flags: *const AtomicU32,
    ring_mask: u32,
    ring_entries: u32,
    array: *mut u32,
    sqes: *mut IoUringSqe,
    local_tail: u32,
}

// SAFETY: `SqState` is guarded by a `Mutex` and its pointers reference the live
// `RingMappings` owned by `RingInner`.
unsafe impl Send for SqState {}

struct CqState {
    ring_mask: u32,
    cqes: *const IoUringCqe,
    /// CQEs popped from the kernel ring but not yet dispatched to `handle_cqe`.
    /// Stored under `self.cq` rather than a stack-local batch so re-entrant
    /// `reap_cqes_once(false)` from `IoUringDevice::drop` inside a callback
    /// can drain sibling completions without deadlocking.
    staged: VecDeque<(u64, i32)>,
}

// SAFETY: `CqState` is guarded by a `Mutex` and its pointers reference the live
// `RingMappings` owned by `RingInner`.
unsafe impl Send for CqState {}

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

struct OpState {
    base_offset: u64,
    bytes_done: usize,
    piece_len: usize,
    /// Keeps the active segment descriptor open until the kernel CQE returns.
    current_file: Option<Arc<CachedSegment>>,
    kind: OpKind,
}

// SAFETY: Read buffers and callbacks are `Send`; write callers guarantee the
// source pointer stays valid and unmodified until `done` runs.
unsafe impl Send for OpState {}

impl OpState {
    fn is_read(&self) -> bool {
        matches!(self.kind, OpKind::Read { .. })
    }

    fn total_len(&self) -> usize {
        match &self.kind {
            OpKind::Read { total_len, .. } | OpKind::Write { total_len, .. } => *total_len,
        }
    }

    fn opcode_and_addr(&mut self) -> (u8, u64) {
        let done = self.bytes_done;
        match &mut self.kind {
            OpKind::Read { buffer, .. } => {
                // SAFETY: `done < total_len <= buffer.len()`.
                let ptr = unsafe { buffer.as_mut_ptr().add(done) };
                (IORING_OP_READ, ptr as u64)
            }
            OpKind::Write { data, .. } => {
                // SAFETY: `done < total_len` within the caller-owned write buffer.
                let ptr = unsafe { data.add(done) };
                (IORING_OP_WRITE, ptr as u64)
            }
        }
    }

    fn finish_err(mut self, err: io::Error) {
        self.current_file = None;
        match self.kind {
            OpKind::Read { buffer, done, .. } => {
                drop(buffer);
                if let Some(cb) = done {
                    cb(Err(err));
                }
            }
            OpKind::Write { done, .. } => {
                if let Some(cb) = done {
                    cb(Err(err));
                }
            }
        }
    }

    fn finish_ok(mut self) {
        self.current_file = None;
        match self.kind {
            OpKind::Read {
                buffer,
                skip,
                requested_len,
                done,
                ..
            } => {
                let out = buffer.as_slice()[skip..skip + requested_len].to_vec();
                drop(buffer);
                if let Some(cb) = done {
                    cb(Ok(out));
                }
            }
            OpKind::Write { done, .. } => {
                if let Some(cb) = done {
                    cb(Ok(()));
                }
            }
        }
    }
}

/// Ensures `in_flight` is decremented on every exit path unless the operation
/// is handed back to the kernel ring via a successful SQE submission.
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

    fn disarm(&mut self) {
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

struct RingInner {
    direct: bool,
    segment_bits: u32,
    segments: SegmentCache,
    ptrs: RingPtrs,
    sq: Mutex<SqState>,
    sq_submit: Mutex<()>,
    cq: Mutex<CqState>,
    staged_count: AtomicUsize,
    in_flight: AtomicUsize,
    closing: AtomicBool,
    reaper_tid: OnceLock<ThreadId>,
    pool: Arc<AlignedBufferPool>,
    #[cfg(feature = "stats")]
    io_stats: super::stats::IoStatsCounters,
    // Declared last so `ptrs`, `sq`, `sq_submit`, and `cq` drop before `mappings`
    // unmaps rings and closes `fd`.
    mappings: RingMappings,
}

impl RingInner {
    fn open_segment_file(&self, path: &Path, create: bool) -> io::Result<File> {
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(create)
            .truncate(false);
        if self.direct {
            use std::os::unix::fs::OpenOptionsExt;
            #[cfg(target_arch = "aarch64")]
            const O_DIRECT: i32 = 0o200000;
            #[cfg(not(target_arch = "aarch64"))]
            const O_DIRECT: i32 = 0o40000;
            options.custom_flags(O_DIRECT);
        }
        options.open(path)
    }

    fn segment(&self, index: u64, create: bool) -> io::Result<Arc<CachedSegment>> {
        self.segments
            .get_or_open(index, |path| self.open_segment_file(path, create))
    }

    fn backoff_while_submitting(&self) {
        // Never reap CQEs once shutdown is flagged so `Drop`'s shutdown NOP
        // submission cannot steal a wakeup CQE from the reaper thread.
        if self.closing.load(Ordering::Acquire) || !self.reap_cqes_once(false) {
            std::thread::yield_now();
        }
    }

    fn submit_sqe(
        &self,
        opcode: u8,
        fd: i32,
        off: u64,
        addr: u64,
        len: u32,
        user_data: u64,
    ) -> io::Result<()> {
        let my_tail = {
            let mut sq = self.sq.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                // SAFETY: `ptrs.sq_head` and `sq.flags` point into the live SQ ring mapping.
                let (khead, flags) = unsafe {
                    (
                        (*self.ptrs.sq_head).load(Ordering::Acquire),
                        (*sq.flags).load(Ordering::Acquire),
                    )
                };
                let pending_sq = sq.local_tail.wrapping_sub(khead);
                let cq_overflow = (flags & IORING_SQ_CQ_OVERFLOW) != 0;
                if pending_sq < sq.ring_entries && !cq_overflow {
                    let tail = sq.local_tail;
                    let idx = tail & sq.ring_mask;
                    // SAFETY: `idx < sq.ring_entries`, we hold `self.sq`, and `pending_sq < ring_entries`
                    // guarantees the kernel has already consumed the previous occupant of slot `idx`.
                    unsafe {
                        let sqe = sq.sqes.add(idx as usize);
                        std::ptr::write_bytes(sqe, 0, 1);
                        (*sqe).opcode = opcode;
                        (*sqe).fd = fd;
                        (*sqe).off = off;
                        (*sqe).addr = addr;
                        (*sqe).len = len;
                        (*sqe).user_data = user_data;
                        *sq.array.add(idx as usize) = idx;
                    }
                    let next_tail = tail.wrapping_add(1);
                    sq.local_tail = next_tail;
                    // SAFETY: Release store publishes the initialized SQE and array entry to the kernel.
                    unsafe { (*self.ptrs.sq_tail).store(next_tail, Ordering::Release) };
                    break next_tail;
                }
                // SQ full or CQ overflow: release `sq` lock before reaping CQEs so completion
                // callbacks that re-submit retries or continuations cannot deadlock.
                drop(sq);
                self.backoff_while_submitting();
                sq = self.sq.lock().unwrap_or_else(|e| e.into_inner());
            }
        };

        let mut sq_submit = self.sq_submit.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            // SAFETY: `ptrs.sq_head` points into the live SQ ring mapping.
            let khead = unsafe { (*self.ptrs.sq_head).load(Ordering::Acquire) };
            // If another submitter already pushed our queued SQE into the kernel,
            // we are done with zero syscalls.
            if (khead.wrapping_sub(my_tail) as i32) >= 0 {
                return Ok(());
            }
            // SAFETY: `ptrs.sq_tail` points into the live SQ ring mapping.
            let tail = unsafe { (*self.ptrs.sq_tail).load(Ordering::Acquire) };
            let to_submit = tail.wrapping_sub(khead);
            if to_submit == 0 {
                return Ok(());
            }
            match io_uring_enter(self.mappings.fd, to_submit, 0, 0) {
                Ok(submitted) => {
                    // SAFETY: `ptrs.sq_head` points into the live SQ ring mapping.
                    let khead_after = unsafe { (*self.ptrs.sq_head).load(Ordering::Acquire) };
                    if (khead_after.wrapping_sub(my_tail) as i32) >= 0 {
                        return Ok(());
                    }
                    if submitted == 0 {
                        drop(sq_submit);
                        self.backoff_while_submitting();
                        sq_submit = self.sq_submit.lock().unwrap_or_else(|e| e.into_inner());
                    }
                }
                Err(err) => {
                    let raw = err.raw_os_error();
                    if raw == Some(EINTR) {
                        continue;
                    }
                    if raw == Some(EBUSY) || raw == Some(EAGAIN) {
                        drop(sq_submit);
                        self.backoff_while_submitting();
                        sq_submit = self.sq_submit.lock().unwrap_or_else(|e| e.into_inner());
                        continue;
                    }
                    // Strict lock order: `sq_submit` -> `sq`.
                    let mut sq = self.sq.lock().unwrap_or_else(|e| e.into_inner());
                    // SAFETY: `ptrs.sq_head` points into the live SQ ring mapping.
                    let khead_now = unsafe { (*self.ptrs.sq_head).load(Ordering::Acquire) };
                    if (khead_now.wrapping_sub(my_tail) as i32) >= 0 {
                        // Already consumed by the kernel; a CQE will arrive for it.
                        return Ok(());
                    }
                    if sq.local_tail == my_tail {
                        let prev_tail = my_tail.wrapping_sub(1);
                        sq.local_tail = prev_tail;
                        // SAFETY: Without SQPOLL, the kernel only reads `sq_tail` during
                        // `io_uring_enter`, and we hold both `self.sq_submit` and `self.sq`,
                        // so rolling back is safe.
                        unsafe { (*self.ptrs.sq_tail).store(prev_tail, Ordering::Release) };
                    } else {
                        // Another thread queued SQEs after ours while `sq` was unlocked.
                        // Replace our unconsumed slot with an inert NOP (leaving
                        // `sq.array[idx] == idx`) so reclaiming `OpState` cannot cause a
                        // use-after-free on a later submit.
                        let idx = my_tail.wrapping_sub(1) & sq.ring_mask;
                        // SAFETY: `khead_now` has not reached `my_tail` and we hold both
                        // `self.sq_submit` and `self.sq`.
                        unsafe {
                            let sqe = sq.sqes.add(idx as usize);
                            std::ptr::write_bytes(sqe, 0, 1);
                            (*sqe).opcode = IORING_OP_NOP;
                            (*sqe).user_data = SHUTDOWN_USER_DATA;
                        }
                    }
                    return Err(err);
                }
            }
        }
    }

    fn submit_op(&self, op: Box<OpState>) {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        let guard = InFlightGuard::new(&self.in_flight);
        self.submit_piece(op, guard, false);
    }

    fn submit_piece(&self, mut op: Box<OpState>, mut guard: InFlightGuard<'_>, reuse_file: bool) {
        let segment_size = 1u64 << self.segment_bits;
        let at = op.base_offset + op.bytes_done as u64;
        let seg_idx = at >> self.segment_bits;
        let in_segment = at & (segment_size - 1);
        let remaining = op.total_len() - op.bytes_done;
        let piece_len = (segment_size - in_segment)
            .min(remaining as u64)
            .min(MAX_RW_COUNT as u64) as usize;

        let raw_fd = if reuse_file && let Some(seg) = op.current_file.as_ref() {
            seg.file.as_raw_fd()
        } else {
            let create = matches!(op.kind, OpKind::Write { .. });
            let seg = match self.segment(seg_idx, create) {
                Ok(seg) => seg,
                Err(err) => {
                    guard.release_now();
                    op.finish_err(err);
                    return;
                }
            };
            let fd = seg.file.as_raw_fd();
            op.current_file = Some(seg);
            fd
        };

        op.piece_len = piece_len;
        let (opcode, addr) = op.opcode_and_addr();
        let raw_op = Box::into_raw(op);

        match self.submit_sqe(
            opcode,
            raw_fd,
            in_segment,
            addr,
            piece_len as u32,
            raw_op as u64,
        ) {
            Ok(()) => {
                // Ownership of `raw_op` and the `in_flight` count transfers to the kernel SQE.
                guard.disarm();
            }
            Err(err) => {
                // SAFETY: `submit_sqe` only returns `Err` when our SQE was rolled back
                // or neutralized to an inert NOP, so no CQE will reference `raw_op`.
                let op = unsafe { Box::from_raw(raw_op) };
                guard.release_now();
                op.finish_err(err);
            }
        }
    }

    fn reap_cqes_once(&self, drain_all: bool) -> bool {
        const MAX_BATCH: usize = 64;
        let mut processed = 0usize;
        loop {
            if !drain_all {
                if processed >= MAX_BATCH {
                    break;
                }
                // Lock-free empty check: FIRST check `cq_head == cq_tail`, and ONLY
                // when equal check `staged_count == 0`. Observing `cq_head` via
                // Acquire synchronizes with the Release store to `staged_count`
                // published prior to `cq_head` under `self.cq`.
                // SAFETY: `ptrs.cq_head` and `ptrs.cq_tail` point into the live CQ ring mapping.
                let ring_empty = unsafe {
                    (*self.ptrs.cq_head).load(Ordering::Acquire)
                        == (*self.ptrs.cq_tail).load(Ordering::Acquire)
                };
                if ring_empty && self.staged_count.load(Ordering::Acquire) == 0 {
                    break;
                }
            }
            let next = {
                let mut cq = if drain_all {
                    self.cq.lock().unwrap_or_else(|e| e.into_inner())
                } else {
                    match self.cq.try_lock() {
                        Ok(guard) => guard,
                        Err(std::sync::TryLockError::Poisoned(err)) => err.into_inner(),
                        Err(std::sync::TryLockError::WouldBlock) => return processed > 0,
                    }
                };
                let mut head_to_store = None;
                if cq.staged.is_empty() {
                    // SAFETY: `ptrs.cq_head` and `ptrs.cq_tail` point into the live CQ ring mapping.
                    let (mut head, tail) = unsafe {
                        (
                            (*self.ptrs.cq_head).load(Ordering::Relaxed),
                            (*self.ptrs.cq_tail).load(Ordering::Acquire),
                        )
                    };
                    let mut pulled = 0usize;
                    while head != tail && pulled < MAX_BATCH {
                        let idx = (head & cq.ring_mask) as usize;
                        // SAFETY: `idx < cq.ring_entries`, and the kernel published CQE `idx`
                        // prior to advancing `cq_tail` with Release semantics.
                        let cqe = unsafe { &*cq.cqes.add(idx) };
                        cq.staged.push_back((cqe.user_data, cqe.res));
                        pulled += 1;
                        head = head.wrapping_add(1);
                    }
                    if pulled > 0 {
                        head_to_store = Some(head);
                    }
                }
                let next = cq.staged.pop_front();
                self.staged_count.store(cq.staged.len(), Ordering::Release);
                if let Some(head) = head_to_store {
                    // SAFETY: Release store publishes consumption of the CQEs to the kernel
                    // strictly AFTER `staged_count` is updated.
                    unsafe { (*self.ptrs.cq_head).store(head, Ordering::Release) };
                }
                next
            };
            let Some((user_data, res)) = next else {
                break;
            };
            processed += 1;
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.handle_cqe(user_data, res);
            }));
        }
        processed > 0
    }

    fn handle_cqe(&self, user_data: u64, res: i32) {
        if user_data == SHUTDOWN_USER_DATA {
            return;
        }
        // SAFETY: Every non-zero `user_data` was created by `Box::into_raw(op)` in
        // `submit_piece` and is delivered by the kernel exactly once.
        let mut op = unsafe { Box::from_raw(user_data as *mut OpState) };
        let guard = InFlightGuard::new(&self.in_flight);

        if res == -EINTR || res == -EAGAIN {
            self.submit_piece(op, guard, true);
            return;
        }
        if res < 0 {
            guard.release_now();
            op.finish_err(io::Error::from_raw_os_error(-res));
            return;
        }
        if res == 0 {
            let kind = if op.is_read() {
                io::ErrorKind::UnexpectedEof
            } else {
                io::ErrorKind::WriteZero
            };
            guard.release_now();
            op.finish_err(io::Error::from(kind));
            return;
        }

        let transferred = res as usize;
        if transferred > op.piece_len {
            guard.release_now();
            op.finish_err(io::Error::other(
                "io_uring returned more bytes than requested",
            ));
            return;
        }
        if op.is_read()
            && self.direct
            && transferred < op.piece_len
            && !transferred.is_multiple_of(SECTOR as usize)
        {
            // A short `O_DIRECT` read ending mid-sector means EOF was reached;
            // re-submitting at an unaligned offset would fail with EINVAL.
            guard.release_now();
            op.finish_err(io::Error::from(io::ErrorKind::UnexpectedEof));
            return;
        }

        let prev_seg = (op.base_offset + op.bytes_done as u64) >> self.segment_bits;
        op.bytes_done += transferred;
        if op.bytes_done < op.total_len() {
            let next_seg = (op.base_offset + op.bytes_done as u64) >> self.segment_bits;
            let same_segment = prev_seg == next_seg;
            if !same_segment {
                if !op.is_read()
                    && let Some(seg) = op.current_file.as_ref()
                    && let Err(err) = seg.finish_write()
                {
                    guard.release_now();
                    op.finish_err(err);
                    return;
                }
                op.current_file = None;
            }
            self.submit_piece(op, guard, same_segment);
        } else {
            if !op.is_read()
                && let Some(seg) = op.current_file.as_ref()
                && let Err(err) = seg.finish_write()
            {
                guard.release_now();
                op.finish_err(err);
                return;
            }
            guard.release_now();
            #[cfg(feature = "stats")]
            match &op.kind {
                OpKind::Read { total_len, .. } => {
                    self.io_stats.record_read(*total_len as u64);
                }
                OpKind::Write { total_len, .. } => {
                    self.io_stats.record_write(*total_len as u64);
                }
            }
            op.finish_ok();
        }
    }

    fn reaper_loop(&self) {
        loop {
            self.reap_cqes_once(true);
            if self.closing.load(Ordering::Acquire) && self.in_flight.load(Ordering::Acquire) == 0 {
                break;
            }
            if let Err(err) = io_uring_enter(self.mappings.fd, 0, 1, IORING_ENTER_GETEVENTS) {
                let raw = err.raw_os_error();
                if raw != Some(EINTR) && raw != Some(EAGAIN) {
                    std::thread::yield_now();
                }
            }
        }
    }
}

/// Linux `io_uring`-backed segmented storage device.
pub struct IoUringDevice {
    inner: Arc<RingInner>,
    reaper: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for IoUringDevice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IoUringDevice")
            .field("directory", &self.inner.segments.directory())
            .field("direct", &self.inner.direct)
            .field("segment_bits", &self.inner.segment_bits)
            .finish()
    }
}

impl IoUringDevice {
    /// Opens an `io_uring` device in buffered mode.
    pub fn open(directory: impl Into<PathBuf>, segment_bits: u32) -> io::Result<Self> {
        Self::open_with(directory, segment_bits, false)
    }

    /// Opens an `io_uring` device, optionally using `O_DIRECT` unbuffered I/O.
    pub fn open_with(
        directory: impl Into<PathBuf>,
        segment_bits: u32,
        direct: bool,
    ) -> io::Result<Self> {
        Self::open_with_options(directory, segment_bits, direct, DEFAULT_MAX_OPEN_SEGMENTS)
    }

    /// Opens an `io_uring` device with an explicit LRU cap on open segment file
    /// descriptors (`0` uses [`DEFAULT_MAX_OPEN_SEGMENTS`]).
    pub fn open_with_options(
        directory: impl Into<PathBuf>,
        segment_bits: u32,
        direct: bool,
        max_open_segments: usize,
    ) -> io::Result<Self> {
        validate_device_params(segment_bits, 1)?;
        let directory = directory.into();
        std::fs::create_dir_all(&directory)?;

        let mut params = IoUringParams::default();
        let fd = io_uring_setup(RING_ENTRIES, &mut params)?;
        let mappings = RingMappings::map(fd, &params)?;

        // SAFETY: Offsets in `params.sq_off` and `params.cq_off` were populated by
        // the kernel for `mappings.sq_ptr` and `mappings.cq_ptr`.
        let (ptrs, sq_state, cq_state) = unsafe {
            let sq_head = mappings
                .sq_ptr
                .add(params.sq_off.head as usize)
                .cast::<AtomicU32>();
            let sq_tail = mappings
                .sq_ptr
                .add(params.sq_off.tail as usize)
                .cast::<AtomicU32>();
            let sq_flags = mappings
                .sq_ptr
                .add(params.sq_off.flags as usize)
                .cast::<AtomicU32>();
            let sq_ring_mask = *mappings
                .sq_ptr
                .add(params.sq_off.ring_mask as usize)
                .cast::<u32>();
            let sq_ring_entries = *mappings
                .sq_ptr
                .add(params.sq_off.ring_entries as usize)
                .cast::<u32>();
            let sq_array = mappings
                .sq_ptr
                .add(params.sq_off.array as usize)
                .cast::<u32>();
            let sqes = mappings.sqes_ptr.cast::<IoUringSqe>();
            let local_tail = (*sq_tail).load(Ordering::Relaxed);

            let cq_head = mappings
                .cq_ptr
                .add(params.cq_off.head as usize)
                .cast::<AtomicU32>();
            let cq_tail = mappings
                .cq_ptr
                .add(params.cq_off.tail as usize)
                .cast::<AtomicU32>();
            let cq_ring_mask = *mappings
                .cq_ptr
                .add(params.cq_off.ring_mask as usize)
                .cast::<u32>();
            let cqes = mappings
                .cq_ptr
                .add(params.cq_off.cqes as usize)
                .cast::<IoUringCqe>();

            (
                RingPtrs {
                    sq_head,
                    sq_tail,
                    cq_head,
                    cq_tail,
                },
                SqState {
                    flags: sq_flags,
                    ring_mask: sq_ring_mask,
                    ring_entries: sq_ring_entries,
                    array: sq_array,
                    sqes,
                    local_tail,
                },
                CqState {
                    ring_mask: cq_ring_mask,
                    cqes,
                    staged: VecDeque::with_capacity(64),
                },
            )
        };

        let inner = Arc::new(RingInner {
            direct,
            segment_bits,
            segments: SegmentCache::new(directory, max_open_segments),
            ptrs,
            sq: Mutex::new(sq_state),
            sq_submit: Mutex::new(()),
            cq: Mutex::new(cq_state),
            staged_count: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            closing: AtomicBool::new(false),
            reaper_tid: OnceLock::new(),
            pool: AlignedBufferPool::new(),
            #[cfg(feature = "stats")]
            io_stats: super::stats::IoStatsCounters::default(),
            mappings,
        });

        let reaper_inner = inner.clone();
        let handle = std::thread::Builder::new()
            .name("raster-io-uring".into())
            .spawn(move || reaper_inner.reaper_loop())?;
        let _ = inner.reaper_tid.set(handle.thread().id());

        Ok(Self {
            inner,
            reaper: Some(handle),
        })
    }

    /// Number of segment file descriptors currently retained in this device's LRU cache.
    pub fn cached_segments(&self) -> usize {
        self.inner.segments.cached_len()
    }

    /// Returns cumulative I/O transfer statistics for this device.
    #[cfg(feature = "stats")]
    pub fn io_stats(&self) -> super::stats::IoStats {
        self.inner.io_stats.snapshot()
    }

    /// Resets cumulative I/O transfer statistics for this device.
    #[cfg(feature = "stats")]
    pub fn reset_io_stats(&self) {
        self.inner.io_stats.reset();
    }
}

impl Device for IoUringDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        if len == 0 {
            return done(Ok(()));
        }
        if offset.checked_add(len as u64).is_none() {
            return done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "write offset overflow",
            )));
        }
        let op = Box::new(OpState {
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

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        if len == 0 {
            return done(Ok(Vec::new()));
        }
        let (base_offset, skip, total_len) = if self.inner.direct {
            let start = offset & !(SECTOR - 1);
            let Some(end) = offset
                .checked_add(len as u64)
                .and_then(|v| v.checked_next_multiple_of(SECTOR))
            else {
                return done(Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "direct read offset overflow",
                )));
            };
            (start, (offset - start) as usize, (end - start) as usize)
        } else {
            if offset.checked_add(len as u64).is_none() {
                return done(Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "read offset overflow",
                )));
            }
            (offset, 0, len)
        };
        let buffer = self.inner.pool.acquire(total_len);
        let op = Box::new(OpState {
            base_offset,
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

    fn sync(&self) -> io::Result<()> {
        self.inner
            .segments
            .sync(|path| self.inner.open_segment_file(path, false))
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        let first_kept = offset >> self.inner.segment_bits;
        self.inner.segments.truncate(first_kept);
        done(first_kept << self.inner.segment_bits);
    }

    fn try_complete(&self) -> bool {
        self.inner.reap_cqes_once(false)
    }

    fn is_direct(&self) -> bool {
        self.inner.direct
    }

    #[cfg(feature = "stats")]
    fn io_stats(&self) -> Option<super::stats::IoStats> {
        Some(self.inner.io_stats.snapshot())
    }

    #[cfg(feature = "stats")]
    fn reset_io_stats(&self) {
        self.inner.io_stats.reset();
    }
}

impl Drop for IoUringDevice {
    fn drop(&mut self) {
        // Drain all user I/Os before signaling shutdown. Do not reap CQEs after
        // storing `closing = true` and submitting the shutdown NOP, so `drop`
        // cannot steal the wakeup CQE from the reaper thread.
        while self.inner.in_flight.load(Ordering::Acquire) != 0 {
            if !self.inner.reap_cqes_once(false) {
                std::thread::yield_now();
            }
        }
        self.inner.closing.store(true, Ordering::Release);
        let _ = self
            .inner
            .submit_sqe(IORING_OP_NOP, -1, 0, 0, 0, SHUTDOWN_USER_DATA);
        if let Some(handle) = self.reaper.take() {
            let is_reaper = self
                .inner
                .reaper_tid
                .get()
                .is_some_and(|&tid| tid == std::thread::current().id());
            if !is_reaper {
                let _ = handle.join();
            }
        }
    }
}

/// Single-threaded, zero-background-thread `io_uring` writer used to overlap
/// CPU chunk encoding with asynchronous `O_DIRECT` file writes (e.g. index checkpoints).
pub(crate) struct DirectWriter {
    file_fd: c_int,
    sq_head: *const AtomicU32,
    sq_tail: *const AtomicU32,
    sq_mask: u32,
    sq_entries: u32,
    sq_array: *mut u32,
    sqes: *mut IoUringSqe,
    cq_head: *const AtomicU32,
    cq_tail: *const AtomicU32,
    cq_mask: u32,
    cqes: *const IoUringCqe,
    local_tail: u32,
    in_flight: usize,
    // Declared last so `Drop` drains all in-flight CQEs before `mappings` unmaps and closes `fd`.
    mappings: RingMappings,
}

// SAFETY: `DirectWriter` uniquely owns its `RingMappings` and all raw ring
// pointers point into those mappings; callers serialize `&mut self` access.
unsafe impl Send for DirectWriter {}

impl DirectWriter {
    pub(crate) fn new(file_fd: c_int) -> io::Result<Self> {
        let mut params = IoUringParams::default();
        let fd = io_uring_setup(16, &mut params)?;
        let mappings = RingMappings::map(fd, &params)?;
        // SAFETY: Offsets in `params.sq_off` and `params.cq_off` were populated by
        // the kernel for `mappings.sq_ptr` and `mappings.cq_ptr`.
        unsafe {
            let sq_head = mappings
                .sq_ptr
                .add(params.sq_off.head as usize)
                .cast::<AtomicU32>();
            let sq_tail = mappings
                .sq_ptr
                .add(params.sq_off.tail as usize)
                .cast::<AtomicU32>();
            let sq_mask = *mappings
                .sq_ptr
                .add(params.sq_off.ring_mask as usize)
                .cast::<u32>();
            let sq_entries = *mappings
                .sq_ptr
                .add(params.sq_off.ring_entries as usize)
                .cast::<u32>();
            let sq_array = mappings
                .sq_ptr
                .add(params.sq_off.array as usize)
                .cast::<u32>();
            let sqes = mappings.sqes_ptr.cast::<IoUringSqe>();
            let local_tail = (*sq_tail).load(Ordering::Relaxed);
            let cq_head = mappings
                .cq_ptr
                .add(params.cq_off.head as usize)
                .cast::<AtomicU32>();
            let cq_tail = mappings
                .cq_ptr
                .add(params.cq_off.tail as usize)
                .cast::<AtomicU32>();
            let cq_mask = *mappings
                .cq_ptr
                .add(params.cq_off.ring_mask as usize)
                .cast::<u32>();
            let cqes = mappings
                .cq_ptr
                .add(params.cq_off.cqes as usize)
                .cast::<IoUringCqe>();
            Ok(Self {
                file_fd,
                sq_head,
                sq_tail,
                sq_mask,
                sq_entries,
                sq_array,
                sqes,
                cq_head,
                cq_tail,
                cq_mask,
                cqes,
                local_tail,
                in_flight: 0,
                mappings,
            })
        }
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// Submits one asynchronous `IORING_OP_WRITE` on `self.file_fd`.
    ///
    /// # Safety
    /// The caller must keep `ptr..ptr + len` valid and unmodified until the
    /// matching completion for `slot_id` is returned by [`Self::wait_one`] or
    /// [`Self::try_complete_one`] (or [`Self`] is dropped, which drains all
    /// in-flight CQEs first).
    pub(crate) unsafe fn submit_write(
        &mut self,
        offset: u64,
        ptr: *const u8,
        len: usize,
        slot_id: u64,
    ) -> io::Result<()> {
        debug_assert!(len > 0 && len <= MAX_RW_COUNT);
        // SAFETY: Caller guarantees buffer lifetime until CQE completion or drop.
        unsafe { self.submit_sqe_raw(IORING_OP_WRITE, offset, ptr as u64, len as u32, slot_id) }
    }

    /// Submits one asynchronous `IORING_OP_FSYNC` on `self.file_fd`.
    pub(crate) fn submit_fsync(&mut self, slot_id: u64) -> io::Result<()> {
        // SAFETY: `IORING_OP_FSYNC` references no user memory buffer.
        unsafe { self.submit_sqe_raw(IORING_OP_FSYNC, 0, 0, 0, slot_id) }
    }

    unsafe fn submit_sqe_raw(
        &mut self,
        opcode: u8,
        offset: u64,
        addr: u64,
        len: u32,
        slot_id: u64,
    ) -> io::Result<()> {
        debug_assert!(self.in_flight < self.sq_entries as usize);
        // SAFETY: `sq_head` points into the live SQ mapping; single-threaded owner.
        let khead = unsafe { (*self.sq_head).load(Ordering::Acquire) };
        if self.local_tail.wrapping_sub(khead) >= self.sq_entries {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "direct writer SQ full",
            ));
        }
        let tail = self.local_tail;
        let idx = tail & self.sq_mask;
        // SAFETY: `idx < self.sq_entries` and we have exclusive access to `self`.
        unsafe {
            let sqe = self.sqes.add(idx as usize);
            std::ptr::write_bytes(sqe, 0, 1);
            (*sqe).opcode = opcode;
            (*sqe).fd = self.file_fd;
            (*sqe).off = offset;
            (*sqe).addr = addr;
            (*sqe).len = len;
            (*sqe).user_data = slot_id;
            *self.sq_array.add(idx as usize) = idx;
            let next_tail = tail.wrapping_add(1);
            self.local_tail = next_tail;
            (*self.sq_tail).store(next_tail, Ordering::Release);
        }
        loop {
            match io_uring_enter(self.mappings.fd, 1, 0, 0) {
                Ok(submitted) if submitted >= 1 => {
                    self.in_flight += 1;
                    return Ok(());
                }
                Ok(_) => {
                    // SAFETY: `sq_head` points into the live SQ mapping.
                    let khead_now = unsafe { (*self.sq_head).load(Ordering::Acquire) };
                    if (khead_now.wrapping_sub(self.local_tail) as i32) >= 0 {
                        self.in_flight += 1;
                        return Ok(());
                    }
                    std::thread::yield_now();
                }
                Err(err) if err.raw_os_error() == Some(EINTR) => continue,
                Err(err) => {
                    // Roll back unconsumed SQE so caller can safely free its buffer.
                    // SAFETY: `sq_head`/`sq_tail` point into the live SQ mapping.
                    let khead_now = unsafe { (*self.sq_head).load(Ordering::Acquire) };
                    if (khead_now.wrapping_sub(self.local_tail) as i32) >= 0 {
                        self.in_flight += 1;
                        return Ok(());
                    }
                    self.local_tail = tail;
                    // SAFETY: Without SQPOLL, the kernel only reads `sq_tail` during
                    // `io_uring_enter`, and `&mut self` guarantees exclusive access.
                    unsafe { (*self.sq_tail).store(tail, Ordering::Release) };
                    return Err(err);
                }
            }
        }
    }

    /// Reaps one completed CQE without making a syscall if the CQ ring is empty.
    pub(crate) fn try_complete_one(&mut self) -> io::Result<Option<(u64, usize)>> {
        // SAFETY: `cq_head` and `cq_tail` point into the live CQ mapping.
        let (head, tail) = unsafe {
            (
                (*self.cq_head).load(Ordering::Relaxed),
                (*self.cq_tail).load(Ordering::Acquire),
            )
        };
        if head == tail {
            return Ok(None);
        }
        let idx = (head & self.cq_mask) as usize;
        // SAFETY: `idx < cq_entries` and kernel published the CQE before `cq_tail`.
        let (user_data, res) = unsafe {
            let cqe = &*self.cqes.add(idx);
            (cqe.user_data, cqe.res)
        };
        // SAFETY: Release store publishes consumption of the CQE to the kernel.
        unsafe { (*self.cq_head).store(head.wrapping_add(1), Ordering::Release) };
        self.in_flight -= 1;
        if res < 0 {
            return Err(io::Error::from_raw_os_error(-res));
        }
        Ok(Some((user_data, res as usize)))
    }

    pub(crate) fn wait_one(&mut self) -> io::Result<(u64, usize)> {
        debug_assert!(self.in_flight > 0);
        loop {
            if let Some(done) = self.try_complete_one()? {
                return Ok(done);
            }
            if let Err(err) = io_uring_enter(self.mappings.fd, 0, 1, IORING_ENTER_GETEVENTS) {
                let raw = err.raw_os_error();
                if raw != Some(EINTR) && raw != Some(EAGAIN) {
                    return Err(err);
                }
            }
        }
    }
}

impl Drop for DirectWriter {
    fn drop(&mut self) {
        while self.in_flight > 0 {
            let before = self.in_flight;
            if self.wait_one().is_err() && self.in_flight == before {
                // Only abort draining if `io_uring_enter` itself failed; CQE-level
                // I/O errors already decremented `in_flight` and must keep draining
                // any remaining in-flight writes before caller buffers are freed.
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::device::AlignedBuffer;
    use std::sync::mpsc;

    fn io_uring_available() -> bool {
        let mut params = IoUringParams::default();
        match io_uring_setup(8, &mut params) {
            Ok(fd) => {
                // SAFETY: `fd` was just returned by `io_uring_setup`.
                unsafe {
                    close(fd);
                }
                true
            }
            Err(_) => false,
        }
    }

    #[test]
    fn io_uring_rejects_invalid_segment_bits() {
        let dir = std::env::temp_dir().join(format!("raster-uring-bad-{}", std::process::id()));
        let err = IoUringDevice::open_with(&dir, 8, false).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let err = IoUringDevice::open_with(&dir, 63, false).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn io_uring_buffered_round_trip_across_segments() {
        if !io_uring_available() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("raster-uring-rt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let device = IoUringDevice::open_with(&dir, 13, false).unwrap();

        let mut data = AlignedBuffer::new(12_288);
        for (i, byte) in data.as_mut().iter_mut().enumerate() {
            *byte = (i.wrapping_mul(31) ^ 0x5A) as u8;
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

        let (tx, rx) = mpsc::channel();
        device.read_async(8000, 300, Box::new(move |r| tx.send(r).unwrap()));
        let read = rx.recv().unwrap().unwrap();
        assert_eq!(read, &data.as_mut()[3904..4204]);

        // Zero-length read and write short-circuit cleanly.
        let (tx, rx) = mpsc::channel();
        // SAFETY: zero-length write never dereferences `data`.
        unsafe {
            device.write_async(0, data.as_ptr(), 0, Box::new(move |r| tx.send(r).unwrap()));
        }
        rx.recv().unwrap().unwrap();
        let (tx, rx) = mpsc::channel();
        device.read_async(0, 0, Box::new(move |r| tx.send(r).unwrap()));
        assert!(rx.recv().unwrap().unwrap().is_empty());

        drop(device);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn io_uring_caps_open_segments_and_truncates_incrementally() {
        if !io_uring_available() {
            return;
        }
        let dir =
            std::env::temp_dir().join(format!("raster-uring-cap-trunc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let seg_bits = 12; // 4 KiB segments
        let seg_size = 1u64 << seg_bits;
        let max_open = 4usize;

        {
            let dev = IoUringDevice::open_with_options(&dir, seg_bits, false, max_open).unwrap();
            let mut buf = AlignedBuffer::new(512);
            for seg in 0..16u64 {
                buf.as_mut()[..8].copy_from_slice(&seg.to_le_bytes());
                let (tx, rx) = mpsc::channel();
                // SAFETY: `buf` stays alive and unmodified until `rx.recv()` completes.
                unsafe {
                    dev.write_async(
                        seg * seg_size,
                        buf.as_ptr(),
                        512,
                        Box::new(move |r| tx.send(r).unwrap()),
                    );
                }
                rx.recv().unwrap().unwrap();
                assert!(dev.cached_segments() <= max_open);
            }
            dev.sync().unwrap();
            assert!(dev.cached_segments() <= max_open);

            // High sparse truncate completes incrementally.
            let start = std::time::Instant::now();
            let (tx, rx) = mpsc::channel();
            dev.truncate(
                1_000_000 * seg_size,
                Box::new(move |off| {
                    let _ = tx.send(off);
                }),
            );
            assert_eq!(rx.recv().unwrap(), 1_000_000 * seg_size);
            assert!(start.elapsed() < std::time::Duration::from_secs(2));
        }

        // Reopen and verify all segments above were unlinked and new high ones truncate.
        std::fs::write(dir.join("log.1000000"), vec![0u8; 512]).unwrap();
        std::fs::write(dir.join("log.1000001"), vec![0u8; 512]).unwrap();
        let dev = IoUringDevice::open_with_options(&dir, seg_bits, false, max_open).unwrap();
        let (tx, rx) = mpsc::channel();
        dev.truncate(
            1_000_001 * seg_size,
            Box::new(move |off| {
                let _ = tx.send(off);
            }),
        );
        assert_eq!(rx.recv().unwrap(), 1_000_001 * seg_size);
        assert!(!dir.join("log.1000000").exists());
        assert!(dir.join("log.1000001").exists());

        drop(dev);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
