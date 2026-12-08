//! Raw Linux `io_uring` ABI structs, syscall wrappers, and `RingMappings`.

use std::ffi::{c_int, c_long, c_ulong, c_void};
use std::io;

pub(super) const SYS_IO_URING_SETUP: c_long = 425;
pub(super) const SYS_IO_URING_ENTER: c_long = 426;

pub(super) const EINTR: i32 = 4;
pub(super) const EAGAIN: i32 = 11;
pub(super) const EBUSY: i32 = 16;

const PROT_READ: c_int = 0x1;
const PROT_WRITE: c_int = 0x2;
const MAP_SHARED: c_int = 0x01;
const MAP_POPULATE: c_int = 0x08000;
const MAP_FAILED: *mut c_void = (!0usize) as *mut c_void;

const IORING_OFF_SQ_RING: i64 = 0;
const IORING_OFF_CQ_RING: i64 = 0x8000_0000;
const IORING_OFF_SQES: i64 = 0x1000_0000;

pub(super) const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
pub(super) const IORING_SQ_CQ_OVERFLOW: u32 = 1 << 1;

pub(super) const IORING_OP_NOP: u8 = 0;
pub(super) const IORING_OP_FSYNC: u8 = 3;
pub(super) const IORING_OP_READ: u8 = 22;
pub(super) const IORING_OP_WRITE: u8 = 23;

/// Linux `MAX_RW_COUNT` cap so SQE `len` never overflows `u32` or kernel limits.
pub(super) const MAX_RW_COUNT: usize = 0x7fff_f000;

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
pub(super) struct IoSqringOffsets {
    pub(super) head: u32,
    pub(super) tail: u32,
    pub(super) ring_mask: u32,
    pub(super) ring_entries: u32,
    pub(super) flags: u32,
    pub(super) dropped: u32,
    pub(super) array: u32,
    pub(super) resv1: u32,
    pub(super) user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
pub(super) struct IoCqringOffsets {
    pub(super) head: u32,
    pub(super) tail: u32,
    pub(super) ring_mask: u32,
    pub(super) ring_entries: u32,
    pub(super) overflow: u32,
    pub(super) cqes: u32,
    pub(super) flags: u32,
    pub(super) resv1: u32,
    pub(super) user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
#[allow(dead_code)]
pub(super) struct IoUringParams {
    pub(super) sq_entries: u32,
    pub(super) cq_entries: u32,
    pub(super) flags: u32,
    pub(super) sq_thread_cpu: u32,
    pub(super) sq_thread_idle: u32,
    pub(super) features: u32,
    pub(super) wq_fd: u32,
    pub(super) resv: [u32; 3],
    pub(super) sq_off: IoSqringOffsets,
    pub(super) cq_off: IoCqringOffsets,
}

#[repr(C)]
#[allow(dead_code)]
pub(super) struct IoUringSqe {
    pub(super) opcode: u8,
    pub(super) flags: u8,
    pub(super) ioprio: u16,
    pub(super) fd: i32,
    pub(super) off: u64,
    pub(super) addr: u64,
    pub(super) len: u32,
    pub(super) rw_flags: u32,
    pub(super) user_data: u64,
    pub(super) buf_index: u16,
    pub(super) personality: u16,
    pub(super) splice_fd_in: i32,
    pub(super) addr3: u64,
    pub(super) __pad2: [u64; 1],
}

#[repr(C)]
#[allow(dead_code)]
pub(super) struct IoUringCqe {
    pub(super) user_data: u64,
    pub(super) res: i32,
    pub(super) flags: u32,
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
    pub(super) fn close(fd: c_int) -> c_int;
}

pub(super) fn io_uring_setup(entries: u32, params: &mut IoUringParams) -> io::Result<c_int> {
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

pub(super) fn io_uring_enter(
    fd: c_int,
    to_submit: u32,
    min_complete: u32,
    flags: u32,
) -> io::Result<u32> {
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
pub(super) struct RingMappings {
    pub(super) fd: c_int,
    pub(super) sq_ptr: *mut u8,
    sq_len: usize,
    pub(super) cq_ptr: *mut u8,
    /// `0` when `IORING_FEAT_SINGLE_MMAP` shares the SQ mapping, avoiding double-`munmap`.
    cq_len: usize,
    pub(super) sqes_ptr: *mut u8,
    sqes_len: usize,
}

// SAFETY: The file descriptor and `mmap` regions are kernel-shared ring buffers
// synchronized via `SqState` / `CqState` mutexes and release/acquire atomics.
unsafe impl Send for RingMappings {}
// SAFETY: See above.
unsafe impl Sync for RingMappings {}

impl RingMappings {
    pub(super) fn map(fd: c_int, params: &IoUringParams) -> io::Result<Self> {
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
