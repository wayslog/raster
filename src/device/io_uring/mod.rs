//! Linux kernel `io_uring` asynchronous [`Device`] backend.
//!
//! Uses direct Linux syscalls (`io_uring_setup` / `io_uring_enter`) and ring
//! `mmap` buffers with zero external crate dependencies so offline `--locked`
//! builds stay self-contained.

mod direct_writer;
mod sys;

pub(crate) use direct_writer::DirectWriter;

use super::buffer_pool::{AlignedBufferPool, PooledAlignedBuffer};
use super::piece_io::{DirectReadPlan, PieceAdvance, SegmentPieceCursor, apply_linux_direct_flag};
use super::segment_cache::{CachedSegment, DEFAULT_MAX_OPEN_SEGMENTS, SegmentCache};
use super::{Device, ReadCallback, SECTOR, WriteCallback, validate_device_params};
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread::{JoinHandle, ThreadId};
use sys::{
    EAGAIN, EBUSY, EINTR, IORING_ENTER_GETEVENTS, IORING_OP_NOP, IORING_OP_READ, IORING_OP_WRITE,
    IORING_SQ_CQ_OVERFLOW, IoUringCqe, IoUringParams, IoUringSqe, MAX_RW_COUNT, RingMappings,
    io_uring_enter, io_uring_setup,
};

/// Submission queue depth requested from `io_uring_setup`.
const RING_ENTRIES: u32 = 1024;
/// Sentinel `user_data` used for shutdown and neutralized SQE NOPs.
const SHUTDOWN_USER_DATA: u64 = 0;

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
        #[cfg(feature = "stats")]
        total_len: usize,
        done: Option<ReadCallback>,
    },
    Write {
        data: *const u8,
        #[cfg(feature = "stats")]
        total_len: usize,
        done: Option<WriteCallback>,
    },
}

struct OpState {
    cursor: SegmentPieceCursor,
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

    fn opcode_and_addr(&mut self) -> (u8, u64) {
        let done = self.cursor.bytes_done();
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
    io_stats: crate::stats::IoStatsCounters,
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
        apply_linux_direct_flag(&mut options, self.direct);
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
            let mut sq = self.sq.lock().unwrap_or_else(PoisonError::into_inner);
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
                sq = self.sq.lock().unwrap_or_else(PoisonError::into_inner);
            }
        };

        let mut sq_submit = self
            .sq_submit
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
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
                        sq_submit = self
                            .sq_submit
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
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
                        sq_submit = self
                            .sq_submit
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        continue;
                    }
                    // Strict lock order: `sq_submit` -> `sq`.
                    let mut sq = self.sq.lock().unwrap_or_else(PoisonError::into_inner);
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
        let piece = op
            .cursor
            .current_piece()
            .expect("submit_piece called with remaining bytes");
        let seg_idx = piece.segment_index;
        let in_segment = piece.in_segment_offset;
        let piece_len = piece.len;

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
                    self.cq.lock().unwrap_or_else(PoisonError::into_inner)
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

        let transferred = res as usize;
        let step = match op.cursor.advance(
            op.piece_len,
            transferred,
            op.is_read(),
            self.direct.then_some(SECTOR),
        ) {
            Ok(step) => step,
            Err(err) => {
                guard.release_now();
                op.finish_err(err);
                return;
            }
        };

        match step {
            PieceAdvance::Continue { same_segment } => {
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
            }
            PieceAdvance::Finished => {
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

/// Asynchronous segmented file device backed by Linux `io_uring`.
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
            io_stats: crate::stats::IoStatsCounters::default(),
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
    pub fn io_stats(&self) -> crate::stats::IoStats {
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
        let cursor =
            match SegmentPieceCursor::new(offset, len, self.inner.segment_bits, MAX_RW_COUNT) {
                Ok(cursor) => cursor,
                Err(err) => return done(Err(err)),
            };
        let op = Box::new(OpState {
            cursor,
            piece_len: 0,
            current_file: None,
            kind: OpKind::Write {
                data,
                #[cfg(feature = "stats")]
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
            match DirectReadPlan::compute(offset, len, SECTOR) {
                Ok(plan) => (plan.aligned_start, plan.head_skip, plan.aligned_len),
                Err(err) => return done(Err(err)),
            }
        } else {
            (offset, 0, len)
        };
        let cursor = match SegmentPieceCursor::new(
            base_offset,
            total_len,
            self.inner.segment_bits,
            MAX_RW_COUNT,
        ) {
            Ok(cursor) => cursor,
            Err(err) => return done(Err(err)),
        };
        let buffer = self.inner.pool.acquire(total_len);
        let op = Box::new(OpState {
            cursor,
            piece_len: 0,
            current_file: None,
            kind: OpKind::Read {
                buffer,
                skip,
                requested_len: len,
                #[cfg(feature = "stats")]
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
    fn io_stats(&self) -> Option<crate::stats::IoStats> {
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

#[cfg(test)]
mod tests {
    use super::super::aligned_buf::AlignedBuf;
    use super::sys::close;
    use super::*;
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
        let err = IoUringDevice::open(&dir, 8).unwrap_err();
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
        let device = IoUringDevice::open(&dir, 13).unwrap();
        let debug = format!("{device:?}");
        assert!(debug.contains("direct: false") && debug.contains("segment_bits: 13"));

        let mut data = AlignedBuf::new_direct(12_288);
        for (i, byte) in data.as_mut_slice().iter_mut().enumerate() {
            *byte = (i.wrapping_mul(31) ^ 0x5A) as u8;
        }

        let write = |offset| {
            let (tx, rx) = mpsc::channel();
            // SAFETY: `data` outlives the wait below.
            unsafe {
                device.write_async(
                    offset,
                    data.as_ptr(),
                    data.len(),
                    Box::new(move |r| tx.send(r).unwrap()),
                );
            }
            rx.recv().unwrap()
        };
        let (tx, rx) = mpsc::channel();
        device.read_async(0, 512, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(
            rx.recv().unwrap().unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let unavailable = dir.join("log.log0");
        std::fs::create_dir(&unavailable).unwrap();
        assert_eq!(write(4096).unwrap_err().kind(), io::ErrorKind::IsADirectory);
        assert_eq!(
            write(u64::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(device.inner.in_flight.load(Ordering::Acquire), 0);
        std::fs::remove_dir(unavailable).unwrap();
        device
            .inner
            .segments
            .get_or_open(1, |_| OpenOptions::new().write(true).open("/dev/full"))
            .unwrap();
        assert_eq!(write(4096).unwrap_err().kind(), io::ErrorKind::StorageFull);
        assert_eq!(device.inner.in_flight.load(Ordering::Acquire), 0);
        assert_eq!(
            std::fs::read(dir.join("log.log0")).unwrap()[4096..],
            data.as_slice()[..4096]
        );
        device.inner.segments.clear();
        write(4096).unwrap();

        let (tx, rx) = mpsc::channel();
        device.read_async(8000, 300, Box::new(move |r| tx.send(r).unwrap()));
        let read = rx.recv().unwrap().unwrap();
        assert_eq!(read, &data.as_slice()[3904..4204]);
        let (tx, rx) = mpsc::channel();
        device.read_async(16_380, 8, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(
            rx.recv().unwrap().unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let (tx, rx) = mpsc::channel();
        device.read_async(u64::MAX, 8, Box::new(move |r| tx.send(r).unwrap()));
        assert_eq!(
            rx.recv().unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(device.inner.in_flight.load(Ordering::Acquire), 0);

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

        #[cfg(feature = "stats")]
        {
            let stats = device.io_stats();
            assert_eq!((stats.write_count, stats.bytes_written), (1, 12_288));
            assert_eq!((stats.read_count, stats.bytes_read), (1, 300));
            device.reset_io_stats();
            assert_eq!(device.io_stats(), crate::stats::IoStats::default());
        }

        drop(device);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn interrupted_and_partial_completions_resume_on_the_original_file() {
        if !io_uring_available() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("raster-uring-retry-{}", crate::Guid::new()));
        let device = IoUringDevice::open(&dir, 12).unwrap();
        let inner = &device.inner;
        for result in [-EAGAIN, -EINTR, 3, 0] {
            let path = dir.join("log.log0");
            std::fs::write(&path, b"raster").unwrap();
            let segment = inner.segment(0, false).unwrap();
            inner.segments.clear();
            std::fs::remove_file(&path).unwrap();
            let (tx, rx) = mpsc::channel();
            let mut buffer = inner.pool.acquire(6);
            if result == 3 {
                buffer.as_mut_slice()[..3].copy_from_slice(b"win");
            }
            let op = Box::new(OpState {
                cursor: SegmentPieceCursor::new(0, 6, 12, MAX_RW_COUNT).unwrap(),
                piece_len: 6,
                current_file: Some(segment),
                kind: OpKind::Read {
                    buffer,
                    skip: 0,
                    requested_len: 6,
                    #[cfg(feature = "stats")]
                    total_len: 6,
                    done: Some(Box::new(move |r| tx.send(r).unwrap())),
                },
            });
            inner.in_flight.fetch_add(1, Ordering::AcqRel);
            inner.handle_cqe(Box::into_raw(op) as u64, result);
            let output = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
            match result {
                0 => assert_eq!(output.unwrap_err().kind(), io::ErrorKind::UnexpectedEof),
                3 => assert_eq!(output.unwrap(), b"winter"),
                _ => assert_eq!(output.unwrap(), b"raster"),
            }
            assert_eq!(inner.in_flight.load(Ordering::Acquire), 0);
            assert!(!path.exists());
        }
        #[cfg(feature = "stats")]
        assert_eq!(device.io_stats().bytes_read, 18);
        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn evicted_segment_sync_failure_stops_single_and_multi_segment_writes() {
        if !io_uring_available() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("raster-uring-evict-{}", crate::Guid::new()));
        let device = IoUringDevice::open_with_options(&dir, 12, false, 1).unwrap();
        let inner = &device.inner;
        static DATA: [u8; 8192] = [0; 8192];
        for len in [4096, 8192] {
            let segment = inner
                .segments
                .get_or_open(0, |_| OpenOptions::new().write(true).open("/dev/null"))
                .unwrap();
            let (tx, rx) = mpsc::channel();
            let op = Box::new(OpState {
                cursor: SegmentPieceCursor::new(0, len, 12, MAX_RW_COUNT).unwrap(),
                piece_len: 4096,
                current_file: Some(segment),
                kind: OpKind::Write {
                    data: DATA.as_ptr(),
                    #[cfg(feature = "stats")]
                    total_len: len,
                    done: Some(Box::new(move |r| tx.send(r).unwrap())),
                },
            });
            inner.in_flight.fetch_add(1, Ordering::AcqRel);
            inner.segment(2, true).unwrap();
            inner.handle_cqe(Box::into_raw(op) as u64, 4096);
            let error = rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(inner.in_flight.load(Ordering::Acquire), 0);
            assert!(!dir.join("log.log1").exists());
        }
        #[cfg(feature = "stats")]
        assert_eq!(device.io_stats().write_count, 0);
        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn checkpoint_writer_reaps_failed_completions_before_drop() {
        if !io_uring_available() {
            return;
        }
        let (socket, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
        let mut writer = DirectWriter::new(socket.as_raw_fd()).unwrap();
        for slot in 0..3 {
            writer.submit_fsync(slot).unwrap();
        }
        assert_eq!(writer.in_flight(), 3);
        assert_eq!(
            writer.wait_one().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(writer.in_flight(), 2);
        drop(writer);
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
            let mut buf = AlignedBuf::new_direct(512);
            for seg in 0..16u64 {
                buf.as_mut_slice()[..8].copy_from_slice(&seg.to_le_bytes());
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
        std::fs::write(dir.join("log.log1000000"), vec![0u8; 512]).unwrap();
        std::fs::write(dir.join("log.log1000001"), vec![0u8; 512]).unwrap();
        let dev = IoUringDevice::open_with_options(&dir, seg_bits, false, max_open).unwrap();
        let (tx, rx) = mpsc::channel();
        dev.truncate(
            1_000_001 * seg_size,
            Box::new(move |off| {
                let _ = tx.send(off);
            }),
        );
        assert_eq!(rx.recv().unwrap(), 1_000_001 * seg_size);
        assert!(!dir.join("log.log1000000").exists());
        assert!(dir.join("log.log1000001").exists());

        drop(dev);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
