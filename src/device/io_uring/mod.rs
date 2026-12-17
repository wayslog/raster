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
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread::JoinHandle;
use std::time::Duration;
use sys::{
    EAGAIN, EBUSY, EINTR, IORING_ENTER_GETEVENTS, IORING_OP_NOP, IORING_OP_READ,
    IORING_OP_READ_FIXED, IORING_OP_WRITE, IORING_SQ_CQ_OVERFLOW, IoUringCqe, IoUringParams,
    IoUringSqe, MAX_RW_COUNT, PollFd, RingMappings, io_uring_enter, io_uring_setup,
};

const FIXED_READ_SIZE: usize = 4096;
const RING_COUNT: usize = 4;
const RING_ENTRIES: u32 = 1024 / RING_COUNT as u32;

thread_local! {
    static RING_INDEX: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % RING_COUNT
    };
}

/// Sentinel `user_data` used for the shutdown NOP.
const SHUTDOWN_USER_DATA: u64 = 0;

struct RingPtrs {
    sq_flags: *const AtomicU32,
    sq_head: *const AtomicU32,
    sq_tail: *const AtomicU32,
    cq_head: *const AtomicU32,
    cq_tail: *const AtomicU32,
    cq_flags: *const AtomicU32,
}

// SAFETY: `RingPtrs` only holds immutable pointers into the kernel ring `mmap`
// regions owned by `RingInner.mappings`, which outlives the pointers.
unsafe impl Send for RingPtrs {}
// SAFETY: See above.
unsafe impl Sync for RingPtrs {}

struct SqState {
    sqes: *mut IoUringSqe,
    local_tail: u32,
}

// SAFETY: `SqState` is guarded by a `Mutex` and its pointers reference the live
// `RingMappings` owned by `RingInner`.
unsafe impl Send for SqState {}

struct CqState {
    ring_mask: u32,
    cqes: *const IoUringCqe,
}

// SAFETY: `CqState` is guarded by a `Mutex` and its pointers reference the live
// `RingMappings` owned by `RingInner`.
unsafe impl Send for CqState {}

enum ReadOutput {
    Owned(ReadCallback),
    Borrowed(super::ReadSliceCallback),
    Chunks {
        next: u64,
        end: u64,
        emit: super::ReadChunkCallback,
    },
}

impl ReadOutput {
    fn fail(self, error: io::Error) {
        match self {
            Self::Owned(cb) => cb(Err(error)),
            Self::Borrowed(cb) => cb(Err(error)),
            Self::Chunks { mut emit, .. } => emit(Err(error)),
        }
    }
}

enum OpKind {
    Read {
        buffer: PooledAlignedBuffer,
        fixed: bool,
        skip: usize,
        requested_len: usize,
        #[cfg(feature = "stats")]
        total_len: usize,
        done: Option<ReadOutput>,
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
    last_read: Weak<CachedSegment>,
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
            OpKind::Read { buffer, fixed, .. } => {
                // SAFETY: `done < total_len <= buffer.len()`.
                let ptr = unsafe { buffer.as_mut_ptr().add(done) };
                (
                    if *fixed {
                        IORING_OP_READ_FIXED
                    } else {
                        IORING_OP_READ
                    },
                    ptr as u64,
                )
            }
            OpKind::Write { data, .. } => {
                // SAFETY: `done < total_len` within the caller-owned write buffer.
                let ptr = unsafe { data.add(done) };
                (IORING_OP_WRITE, ptr as u64)
            }
        }
    }

    #[inline]
    fn finish(mut self: Box<Self>, ring: &RingInner, result: io::Result<()>) {
        self.current_file = None;
        match &mut self.kind {
            OpKind::Read {
                buffer,
                fixed,
                skip,
                requested_len,
                done,
                ..
            } => {
                let bytes = result.map(|()| &buffer.as_slice()[*skip..*skip + *requested_len]);
                let cb = match done.take() {
                    Some(ReadOutput::Borrowed(cb)) => {
                        if !*fixed {
                            return cb(bytes);
                        }
                        let result = catch_unwind(AssertUnwindSafe(|| cb(bytes)));
                        ring.fixed.put(self);
                        if let Err(panic) = result {
                            resume_unwind(panic);
                        }
                        return;
                    }
                    Some(ReadOutput::Chunks { mut emit, .. }) => return emit(bytes),
                    Some(ReadOutput::Owned(cb)) => Some(cb),
                    None => None,
                };
                let output = bytes.map(<[u8]>::to_vec);
                if *fixed {
                    ring.fixed.put(self);
                } else {
                    drop(self);
                }
                if let Some(cb) = cb {
                    cb(output);
                }
            }
            OpKind::Write { done, .. } => {
                if let Some(cb) = done.take() {
                    cb(result);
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

struct Shared {
    direct: bool,
    segment_bits: u32,
    segments: SegmentCache,
    pool: Arc<AlignedBufferPool>,
    closing: AtomicBool,
    #[cfg(feature = "stats")]
    io_stats: crate::stats::IoStatsCounters,
}

// The kernel keeps this buffer registered until the ring closes. A null slot
// means registration was unavailable or one request owns the buffer.
struct RegisteredSlot(AtomicPtr<OpState>);

impl RegisteredSlot {
    fn new(slot: Option<Box<OpState>>) -> Self {
        Self(AtomicPtr::new(
            slot.map_or(std::ptr::null_mut(), Box::into_raw),
        ))
    }

    fn take(&self) -> Option<Box<OpState>> {
        let raw = self.0.swap(std::ptr::null_mut(), Ordering::Acquire);
        // SAFETY: Only one caller can claim a non-null boxed state until its owner restores it.
        (!raw.is_null()).then(|| unsafe { Box::from_raw(raw) })
    }

    fn put(&self, op: Box<OpState>) {
        debug_assert!(self.0.load(Ordering::Relaxed).is_null());
        self.0.store(Box::into_raw(op), Ordering::Release);
    }
}

impl Drop for RegisteredSlot {
    fn drop(&mut self) {
        drop(self.take());
    }
}

#[repr(align(64))]
struct RingInner {
    shared: Arc<Shared>,
    ptrs: RingPtrs,
    sq: Mutex<SqState>,
    cq: Mutex<CqState>,
    in_flight: AtomicUsize,
    // Close the ring before freeing its registered buffer.
    mappings: RingMappings,
    fixed: RegisteredSlot,
}

impl Shared {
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

    fn reap_notifications(&self, rings: &[RingInner], mut event: File) -> io::Result<()> {
        const FOREGROUND_BATCH: u32 = 16;
        const FOREGROUND_SPINS: usize = 24;
        const REAPER_DELAY: Duration = Duration::from_micros(75);
        let mut heads = [0; RING_COUNT];
        let mut foreground = 0u32;
        let mut muted = false;
        let mut restoring = false;
        let can_mute = self.direct && rings.iter().all(|ring| !ring.ptrs.cq_flags.is_null());
        while !self.closing.load(Ordering::Acquire) {
            let previous = heads;
            let active = foreground >= FOREGROUND_BATCH;
            if can_mute && muted != active {
                muted = active;
                for ring in rings {
                    // SAFETY: Each CQ flags field is supported and mapped for this reaper.
                    let flags = unsafe { &*ring.ptrs.cq_flags };
                    const IORING_CQ_EVENTFD_DISABLED: u32 = 1;
                    if muted {
                        flags.fetch_or(IORING_CQ_EVENTFD_DISABLED, Ordering::SeqCst);
                    } else {
                        flags.fetch_and(!IORING_CQ_EVENTFD_DISABLED, Ordering::SeqCst);
                    }
                }
                // Completions posted while muted may not have signaled the eventfd.
                // Drain outstanding work before blocking on it again.
                restoring = !muted;
                if !muted {
                    continue;
                }
            }
            if muted {
                std::thread::sleep(REAPER_DELAY);
            } else if restoring
                && rings
                    .iter()
                    .any(|ring| ring.in_flight.load(Ordering::Acquire) > 0)
            {
                std::thread::sleep(Duration::from_micros(16));
            } else {
                restoring = false;
                if active {
                    std::thread::sleep(REAPER_DELAY);
                }
                event.read_exact(&mut [0; 8])?;
            }
            // A single notification can cover more than one batch on several rings.
            loop {
                let mut claimed = false;
                for (ring, last) in rings.iter().zip(&mut heads) {
                    let head = ring.completion_head();
                    foreground = foreground.saturating_add(head.wrapping_sub(*last));
                    if muted && ring.has_completions() {
                        for _ in 0..FOREGROUND_SPINS {
                            if head != ring.completion_head() {
                                break;
                            }
                            std::hint::spin_loop();
                        }
                    }
                    if ring.reap_cqes_once() {
                        claimed = true;
                        *last = ring.completion_head();
                    } else {
                        *last = head;
                    }
                }
                if claimed {
                    foreground = 0;
                }
                if !rings
                    .iter()
                    .any(|ring| ring.has_completions() || ring.has_overflow())
                {
                    break;
                }
                if !claimed {
                    std::thread::yield_now();
                }
            }
            if muted && previous == heads {
                foreground = 0;
            }
        }
        Ok(())
    }

    fn reaper_loop(&self, rings: &[RingInner], event: Option<File>) {
        if let Some(event) = event
            && self.reap_notifications(rings, event).is_ok()
        {
            return;
        }
        let mut entries: Vec<_> = rings
            .iter()
            .map(|ring| PollFd::new(ring.mappings.fd))
            .collect();
        while !self.closing.load(Ordering::Acquire) {
            if let Err(err) = PollFd::wait(&mut entries) {
                if err.kind() != io::ErrorKind::Interrupted {
                    std::thread::yield_now();
                }
                continue;
            }
            for (ring, entry) in rings.iter().zip(&entries) {
                if entry.ready() {
                    ring.reap_cqes_once();
                }
            }
        }
    }
}

impl RingInner {
    fn new(shared: Arc<Shared>) -> io::Result<Self> {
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
            let sq_ring_entries = *mappings
                .sq_ptr
                .add(params.sq_off.ring_entries as usize)
                .cast::<u32>();
            let sq_array = mappings
                .sq_ptr
                .add(params.sq_off.array as usize)
                .cast::<u32>();
            for idx in 0..sq_ring_entries {
                sq_array.add(idx as usize).write(0);
            }
            let sqes = mappings.sqes_ptr.cast::<IoUringSqe>();
            std::ptr::write_bytes(sqes, 0, 1);
            let local_tail = (*sq_tail).load(Ordering::Relaxed);

            let cq_head = mappings
                .cq_ptr
                .add(params.cq_off.head as usize)
                .cast::<AtomicU32>();
            let cq_tail = mappings
                .cq_ptr
                .add(params.cq_off.tail as usize)
                .cast::<AtomicU32>();
            let cq_flags = if params.cq_off.flags == 0 {
                std::ptr::null()
            } else {
                mappings
                    .cq_ptr
                    .add(params.cq_off.flags as usize)
                    .cast::<AtomicU32>() as *const AtomicU32
            };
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
                    sq_flags,
                    sq_tail,
                    cq_head,
                    cq_tail,
                    cq_flags,
                },
                SqState { sqes, local_tail },
                CqState {
                    ring_mask: cq_ring_mask,
                    cqes,
                },
            )
        };

        let fixed = if shared.direct {
            let mut buffer = shared.pool.acquire(FIXED_READ_SIZE);
            let cursor =
                SegmentPieceCursor::new(0, FIXED_READ_SIZE, shared.segment_bits, MAX_RW_COUNT)?;
            sys::register_buffer(fd, buffer.as_mut_slice()).then(|| {
                Box::new(OpState {
                    cursor,
                    piece_len: 0,
                    current_file: None,
                    last_read: Weak::new(),
                    kind: OpKind::Read {
                        buffer,
                        fixed: true,
                        skip: 0,
                        requested_len: FIXED_READ_SIZE,
                        #[cfg(feature = "stats")]
                        total_len: FIXED_READ_SIZE,
                        done: None,
                    },
                })
            })
        } else {
            None
        };
        Ok(Self {
            shared,
            ptrs,
            sq: Mutex::new(sq_state),
            cq: Mutex::new(cq_state),
            in_flight: AtomicUsize::new(0),
            fixed: RegisteredSlot::new(fixed),
            mappings,
        })
    }

    fn take_fixed(&self, len: usize) -> Option<Box<OpState>> {
        if self.shared.direct && len <= FIXED_READ_SIZE {
            self.fixed.take()
        } else {
            None
        }
    }

    fn backoff_while_submitting(&self) {
        // Never reap CQEs once shutdown is flagged so `Drop`'s shutdown NOP
        // submission cannot steal a wakeup CQE from the reaper thread.
        if self.shared.closing.load(Ordering::Acquire) || !self.reap_cqes_once() {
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
        loop {
            let mut sq = self.sq.lock().unwrap_or_else(PoisonError::into_inner);
            if self.has_overflow() {
                drop(sq);
                self.backoff_while_submitting();
                continue;
            }
            let tail = sq.local_tail;
            let next = tail.wrapping_add(1);
            // SAFETY: With SQPOLL off, the SQ lock is held until consumption
            // or withdrawal. Every array entry can reuse the same SQE.
            unsafe {
                let sqe = sq.sqes;
                (*sqe).opcode = opcode;
                (*sqe).fd = fd;
                (*sqe).off = off;
                (*sqe).addr = addr;
                (*sqe).len = len;
                (*sqe).user_data = user_data;
                (*self.ptrs.sq_tail).store(next, Ordering::Release);
            }
            let result = io_uring_enter(self.mappings.fd, 1, 0, 0);
            // SAFETY: The kernel publishes SQ consumption through the mapped
            // head, even if a signal interrupts the submitting syscall.
            if unsafe { (*self.ptrs.sq_head).load(Ordering::Acquire) } == next {
                sq.local_tail = next;
                return Ok(());
            }
            // SAFETY: Without SQPOLL the kernel cannot consume this entry
            // after enter returns. No other submitter can pass the SQ lock.
            unsafe { (*self.ptrs.sq_tail).store(tail, Ordering::Release) };
            drop(sq);
            if let Err(err) = result {
                match err.raw_os_error() {
                    Some(EINTR) => continue,
                    Some(EBUSY | EAGAIN) => {}
                    _ => return Err(err),
                }
            }
            self.backoff_while_submitting();
        }
    }

    #[inline]
    fn submit_op(&self, op: Box<OpState>) {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        let guard = InFlightGuard::new(&self.in_flight);
        self.submit_piece(op, guard, false);
    }

    #[inline]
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
            let fixed = matches!(op.kind, OpKind::Read { fixed: true, .. });
            let cached = if fixed {
                self.shared.segments.cached_read(&op.last_read, seg_idx)
            } else {
                None
            };
            let seg = if let Some(seg) = cached {
                seg
            } else {
                match self.shared.segment(seg_idx, create) {
                    Ok(seg) => seg,
                    Err(err) => {
                        guard.release_now();
                        op.finish(self, Err(err));
                        return;
                    }
                }
            };
            if fixed && op.last_read.as_ptr() != Arc::as_ptr(&seg) {
                op.last_read = Arc::downgrade(&seg);
            }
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
                // SAFETY: `submit_sqe` only returns `Err` after withdrawing the SQE,
                // so no CQE will reference `raw_op`.
                let op = unsafe { Box::from_raw(raw_op) };
                guard.release_now();
                op.finish(self, Err(err));
            }
        }
    }

    fn completion_head(&self) -> u32 {
        // SAFETY: The head belongs to this ring's live CQ mapping.
        unsafe { (*self.ptrs.cq_head).load(Ordering::Acquire) }
    }

    fn has_completions(&self) -> bool {
        // SAFETY: The kernel publishes completed entries through the mapped tail.
        self.completion_head() != unsafe { (*self.ptrs.cq_tail).load(Ordering::Acquire) }
    }

    fn has_overflow(&self) -> bool {
        // SAFETY: The SQ flags remain mapped while the ring is open.
        unsafe { (*self.ptrs.sq_flags).load(Ordering::Acquire) & IORING_SQ_CQ_OVERFLOW != 0 }
    }

    #[inline]
    fn reap_cqes_once(&self) -> bool {
        const MAX_BATCH: usize = 64;
        let mut processed = 0;
        while processed < MAX_BATCH {
            if !self.has_completions() {
                if self.has_overflow() {
                    let _ = io_uring_enter(self.mappings.fd, 0, 0, IORING_ENTER_GETEVENTS);
                    if self.has_completions() {
                        continue;
                    }
                }
                break;
            }
            let (user_data, res) = {
                let cq = match self.cq.try_lock() {
                    Ok(guard) => guard,
                    Err(std::sync::TryLockError::Poisoned(err)) => err.into_inner(),
                    Err(std::sync::TryLockError::WouldBlock) => break,
                };
                // SAFETY: The CQ lock serializes consumers. Acquire observes the
                // kernel's entry. Copy it before releasing its slot and leave
                // siblings on the ring for reentrant callbacks, including drop.
                unsafe {
                    let head = (*self.ptrs.cq_head).load(Ordering::Relaxed);
                    let tail = (*self.ptrs.cq_tail).load(Ordering::Acquire);
                    if head == tail {
                        break;
                    }
                    let cqe = &*cq.cqes.add((head & cq.ring_mask) as usize);
                    let event = (cqe.user_data, cqe.res);
                    (*self.ptrs.cq_head).store(head.wrapping_add(1), Ordering::Release);
                    event
                }
            };
            processed += 1;
            let _ = catch_unwind(AssertUnwindSafe(|| {
                self.handle_cqe(user_data, res);
            }));
        }
        processed > 0
    }

    #[inline]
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
            op.finish(self, Err(io::Error::from_raw_os_error(-res)));
            return;
        }

        let transferred = res as usize;
        let step = if transferred == op.cursor.total_len() && transferred == op.piece_len {
            PieceAdvance::Finished
        } else {
            match op.cursor.advance(
                op.piece_len,
                transferred,
                op.is_read(),
                self.shared.direct.then_some(SECTOR),
            ) {
                Ok(step) => step,
                Err(err) => {
                    guard.release_now();
                    op.finish(self, Err(err));
                    return;
                }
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
                        op.finish(self, Err(err));
                        return;
                    }
                    op.current_file = None;
                }
                self.submit_piece(op, guard, same_segment);
            }
            PieceAdvance::Finished => {
                if let OpKind::Read {
                    buffer,
                    requested_len,
                    done: Some(ReadOutput::Chunks { next, end, emit }),
                    ..
                } = &mut op.kind
                    && *next < *end
                {
                    #[cfg(feature = "stats")]
                    self.shared.io_stats.record_read(*requested_len as u64);
                    emit(Ok(buffer.as_slice()));
                    let offset = *next;
                    *next += *requested_len as u64;
                    op.cursor = SegmentPieceCursor::new(
                        offset,
                        *requested_len,
                        self.shared.segment_bits,
                        MAX_RW_COUNT,
                    )
                    .expect("validated chunk range");
                    self.submit_piece(op, guard, false);
                    return;
                }
                if !op.is_read()
                    && let Some(seg) = op.current_file.as_ref()
                    && let Err(err) = seg.finish_write()
                {
                    guard.release_now();
                    op.finish(self, Err(err));
                    return;
                }
                guard.release_now();
                #[cfg(feature = "stats")]
                match &op.kind {
                    OpKind::Read { total_len, .. } => {
                        self.shared.io_stats.record_read(*total_len as u64);
                    }
                    OpKind::Write { total_len, .. } => {
                        self.shared.io_stats.record_write(*total_len as u64);
                    }
                }
                op.finish(self, Ok(()));
            }
        }
    }
}

/// Asynchronous segmented file device backed by Linux `io_uring`.
pub struct IoUringDevice {
    inner: Arc<Shared>,
    rings: Arc<[RingInner]>,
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

        let inner = Arc::new(Shared {
            direct,
            segment_bits,
            segments: SegmentCache::new(directory, max_open_segments),
            pool: AlignedBufferPool::new(),
            closing: AtomicBool::new(false),
            #[cfg(feature = "stats")]
            io_stats: crate::stats::IoStatsCounters::default(),
        });
        let rings: Arc<[RingInner]> = (0..RING_COUNT)
            .map(|_| RingInner::new(inner.clone()))
            .collect::<io::Result<_>>()?;
        let fds: [_; RING_COUNT] = std::array::from_fn(|i| rings[i].mappings.fd);
        let event = sys::completion_event(&fds);
        let reaper_inner = inner.clone();
        let reaper_rings = rings.clone();
        let handle = std::thread::Builder::new()
            .name("raster-io-uring".into())
            .spawn(move || reaper_inner.reaper_loop(&reaper_rings, event))?;

        Ok(Self {
            inner,
            rings,
            reaper: Some(handle),
        })
    }

    fn ring(&self) -> &RingInner {
        &self.rings[RING_INDEX.with(|&i| i)]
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

    #[inline]
    fn submit_read(&self, offset: u64, len: usize, done: ReadOutput) {
        let (base_offset, skip, total_len) = if self.inner.direct {
            match DirectReadPlan::compute(offset, len, SECTOR) {
                Ok(plan) => (plan.aligned_start, plan.head_skip, plan.aligned_len),
                Err(err) => return done.fail(err),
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
            Err(err) => return done.fail(err),
        };
        let ring = self.ring();
        if let Some(mut state) = ring.take_fixed(total_len) {
            state.cursor = cursor;
            let OpKind::Read {
                skip: start,
                requested_len,
                #[cfg(feature = "stats")]
                    total_len: submitted,
                done: callback,
                ..
            } = &mut state.kind
            else {
                unreachable!()
            };
            *start = skip;
            *requested_len = len;
            #[cfg(feature = "stats")]
            {
                *submitted = total_len;
            }
            *callback = Some(done);
            return ring.submit_op(state);
        }
        let buffer = if matches!(done, ReadOutput::Chunks { .. }) {
            self.inner.pool.acquire_window(total_len)
        } else {
            self.inner.pool.acquire(total_len)
        };
        let op = Box::new(OpState {
            cursor,
            piece_len: 0,
            current_file: None,
            last_read: Weak::new(),
            kind: OpKind::Read {
                buffer,
                fixed: false,
                skip,
                requested_len: len,
                #[cfg(feature = "stats")]
                total_len,
                done: Some(done),
            },
        });
        ring.submit_op(op);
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
            last_read: Weak::new(),
            kind: OpKind::Write {
                data,
                #[cfg(feature = "stats")]
                total_len: len,
                done: Some(done),
            },
        });
        self.ring().submit_op(op);
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        if len == 0 {
            return done(Ok(Vec::new()));
        }
        self.submit_read(offset, len, ReadOutput::Owned(done))
    }

    fn read_slice_async(&self, offset: u64, len: usize, done: super::ReadSliceCallback) {
        if len == 0 {
            return done(Ok(&[]));
        }
        self.submit_read(offset, len, ReadOutput::Borrowed(done))
    }

    fn read_chunks_async(
        &self,
        offset: u64,
        len: usize,
        chunk: usize,
        mut done: super::ReadChunkCallback,
    ) {
        if chunk == 0 {
            return done(Err(io::ErrorKind::InvalidInput.into()));
        }
        let Some(end) = offset.checked_add(len as u64) else {
            return done(Err(io::ErrorKind::InvalidInput.into()));
        };
        // A final stream with just one chunk can share the same backing
        // allocation as the other streams in this read.
        if len < chunk
            || chunk <= FIXED_READ_SIZE
            || !chunk.is_power_of_two()
            || !len.is_multiple_of(chunk)
            || !offset.is_multiple_of(SECTOR)
        {
            return self.read_slice_async(offset, len, super::split_read(len, chunk, done));
        }
        self.submit_read(
            offset,
            chunk,
            ReadOutput::Chunks {
                next: offset + chunk as u64,
                end,
                emit: done,
            },
        );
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

    #[inline]
    fn try_complete(&self) -> bool {
        let local = self.ring();
        if self.inner.direct
            && local.in_flight.load(Ordering::Relaxed) != 0
            && !local.has_overflow()
        {
            let head = local.completion_head();
            for _ in 0..32 {
                // SAFETY: Only the producer tail is sampled here. Reaping acquires it again.
                if head != unsafe { (*local.ptrs.cq_tail).load(Ordering::Relaxed) } {
                    break;
                }
                std::hint::spin_loop();
            }
        }
        if local.reap_cqes_once() {
            return true;
        }
        self.rings.iter().any(|ring| {
            !std::ptr::eq(local, ring)
                && (ring.has_completions() || ring.has_overflow())
                && ring.reap_cqes_once()
        })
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
        for ring in &*self.rings {
            while ring.in_flight.load(Ordering::Acquire) != 0 {
                if !ring.reap_cqes_once() {
                    std::thread::yield_now();
                }
            }
        }
        self.inner.closing.store(true, Ordering::Release);
        let _ = self.rings[0].submit_sqe(IORING_OP_NOP, -1, 0, 0, 0, SHUTDOWN_USER_DATA);
        if let Some(handle) = self.reaper.take()
            && handle.thread().id() != std::thread::current().id()
        {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests;
