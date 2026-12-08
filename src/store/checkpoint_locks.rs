//! Per-bucket CPR locks (FASTER `checkpoint_locks.h`).
//!
//! Each word holds `{old_count: u32, new_count: u32}`. Version-v operations
//! share the old side, version-v+1 operations share the new side, and the two
//! sides exclude each other, so v and v+1 never interleave on one key.
use std::sync::atomic::{AtomicU64, Ordering};

const NEW_ONE: u64 = 1 << 32;
const OLD_MASK: u64 = NEW_ONE - 1;

pub struct CheckpointLocks {
    words: Box<[AtomicU64]>,
    mask: u64,
}

impl CheckpointLocks {
    /// One lock per index bucket; `buckets` must be a power of two.
    pub fn new(buckets: u64) -> Self {
        assert!(
            buckets.is_power_of_two(),
            "bucket count must be a power of two"
        );
        let len = usize::try_from(buckets).expect("bucket count fits usize");
        let layout = std::alloc::Layout::array::<AtomicU64>(len)
            .expect("checkpoint locks allocation layout overflow");
        // SAFETY: `len >= 1` (since `buckets` is a power of two), so `layout.size() > 0`.
        // An all-zero byte pattern is a valid `AtomicU64::new(0)`.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        let slice = std::ptr::slice_from_raw_parts_mut(ptr.cast::<AtomicU64>(), len);
        // SAFETY: `ptr` was allocated with `Layout::array::<AtomicU64>(len)` via the
        // global allocator, which matches the layout used by `Box<[AtomicU64]>` on drop.
        let words = unsafe { Box::from_raw(slice) };
        Self {
            words,
            mask: buckets - 1,
        }
    }

    #[inline(always)]
    fn word(&self, hash: u64) -> &AtomicU64 {
        &self.words[(hash & self.mask) as usize]
    }

    fn try_lock(&self, hash: u64, one: u64, blocked_by: impl Fn(u64) -> bool) -> bool {
        let word = self.word(hash);
        let mut current = word.load(Ordering::Acquire);
        loop {
            if blocked_by(current) {
                return false;
            }
            match word.compare_exchange_weak(
                current,
                current + one,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
    }

    pub fn try_lock_old(&self, hash: u64) -> bool {
        self.try_lock(hash, 1, |word| word >= NEW_ONE)
    }

    pub fn try_lock_new(&self, hash: u64) -> bool {
        self.try_lock(hash, NEW_ONE, |word| word & OLD_MASK != 0)
    }

    pub fn unlock_old(&self, hash: u64) {
        let previous = self.word(hash).fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous & OLD_MASK != 0);
    }

    pub fn unlock_new(&self, hash: u64) {
        let previous = self.word(hash).fetch_sub(NEW_ONE, Ordering::AcqRel);
        debug_assert!(previous >= NEW_ONE);
    }

    pub fn old_locked(&self, hash: u64) -> bool {
        self.word(hash).load(Ordering::Acquire) & OLD_MASK != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sides_share_internally_and_exclude_each_other() {
        let locks = CheckpointLocks::new(4);
        assert!(locks.try_lock_old(1) && locks.try_lock_old(5));
        assert!(locks.old_locked(1));
        assert!(!locks.try_lock_new(1), "new side blocked by old holders");
        assert!(locks.try_lock_new(2), "other buckets are independent");
        locks.unlock_old(1);
        locks.unlock_old(5);
        assert!(locks.try_lock_new(1) && locks.try_lock_new(1));
        assert!(!locks.try_lock_old(1));
        locks.unlock_new(1);
        locks.unlock_new(1);
        assert!(locks.try_lock_old(1));
    }

    #[test]
    fn single_bucket_locks_zero_initialized() {
        let locks = CheckpointLocks::new(1);
        assert!(!locks.old_locked(0));
        assert!(locks.try_lock_old(0));
        assert!(locks.old_locked(0));
        locks.unlock_old(0);
        assert!(locks.try_lock_new(0));
        locks.unlock_new(0);
    }

    #[test]
    #[should_panic(expected = "bucket count must be a power of two")]
    fn rejects_non_power_of_two_buckets() {
        let _ = CheckpointLocks::new(3);
    }
}
