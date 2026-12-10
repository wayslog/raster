//! Single-threaded zero-background-thread `io_uring` `DirectWriter` used for
//! asynchronous `O_DIRECT` hash-index checkpoints.

use super::sys::{
    EAGAIN, EINTR, IORING_ENTER_GETEVENTS, IORING_OP_FSYNC, IORING_OP_WRITE, IoUringCqe,
    IoUringParams, IoUringSqe, MAX_RW_COUNT, RingMappings, io_uring_enter, io_uring_setup,
};
use std::ffi::c_int;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};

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
