//! Crate-internal zero-I/O concurrency, checksum, reclamation, and tracing primitives.

pub(crate) mod checksum;
pub(crate) mod epoch;
pub(crate) mod notify;
pub(crate) mod observe;
pub(crate) mod reclaim;

/// Non-dereferencing hint for the next cache line needed by the caller.
#[inline(always)]
pub(crate) fn prefetch_read(ptr: *const u8) {
    #[cfg(all(not(miri), any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: SSE is part of the x86-64 baseline. The hint cannot fault.
        unsafe {
            std::arch::x86_64::_mm_prefetch(ptr.cast(), std::arch::x86_64::_MM_HINT_T0);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: PRFM is a cache hint that does not dereference the pointer.
        unsafe {
            std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) ptr, options(readonly, nostack, preserves_flags));
            std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
        }
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    let _ = ptr;
}
