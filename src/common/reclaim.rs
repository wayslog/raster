//! Slow-path hybrid-log prefix pinning across multi-log tiers (`DiskPin`, `ReclaimTracker`).
//!
//! Lower-level single-store sessions and pending disk reads depend only on this
//! zero-I/O primitive rather than upward on `tier::f2`.

use crate::types::address::{Address, AtomicAddress};
use crate::types::record::FIRST_VALID_OFFSET;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering, fence};

/// Per-log slow-path pin handle pairing a log's pin address with its slot's
/// single-thread `pinned` summary flag.
#[derive(Clone, Copy)]
pub(crate) struct DiskPin<'a> {
    address: &'a AtomicAddress,
    pinned: &'a AtomicBool,
}

impl<'a> DiskPin<'a> {
    #[inline]
    pub(crate) const fn new(address: &'a AtomicAddress, pinned: &'a AtomicBool) -> Self {
        Self { address, pinned }
    }
}

/// Pins `pin` to `log_begin.load()` if not already pinned.
/// Returns `(pinned_begin, freshly_pinned)`.
#[cold]
#[inline(never)]
pub(crate) fn pin_log(pin: DiskPin<'_>, log_begin: &AtomicAddress) -> (Address, bool) {
    let existing = pin.address.load();
    if existing != Address::MAX {
        return (existing, false);
    }
    let begin = log_begin.load();
    pin.address.store(begin);
    pin.pinned.store(true, Ordering::Relaxed);
    fence(Ordering::SeqCst);
    (begin, true)
}

/// Pins `disk_pin` on the slow/disk path before issuing `read_async`.
/// Returns `false` if `log_begin` advanced before a fresh pin took effect (or
/// if `address` is already below the pinned floor), signalling the caller to retry.
#[cold]
#[inline(never)]
pub(crate) fn pin_for_disk(
    disk_pin: Option<DiskPin<'_>>,
    log_begin: &AtomicAddress,
    address: Address,
) -> bool {
    let Some(pin) = disk_pin else {
        return true;
    };
    let (pinned, freshly_pinned) = pin_log(pin, log_begin);
    !((freshly_pinned && log_begin.load() != pinned) || address < pinned)
}

#[repr(align(128))]
pub(crate) struct PinSlot {
    in_use: AtomicBool,
    /// Single-thread summary flag owned by the session holding this slot;
    /// avoids `RefCell` borrows and pin scans on the resident fast path.
    pinned: AtomicBool,
    hot: AtomicAddress,
    cold_data: AtomicAddress,
    cold_index: AtomicAddress,
}

impl PinSlot {
    fn new() -> Self {
        Self {
            in_use: AtomicBool::new(false),
            pinned: AtomicBool::new(false),
            hot: AtomicAddress::new(Address::MAX),
            cold_data: AtomicAddress::new(Address::MAX),
            cold_index: AtomicAddress::new(Address::MAX),
        }
    }

    pub(crate) fn hot_pin(&self) -> DiskPin<'_> {
        DiskPin::new(&self.hot, &self.pinned)
    }

    pub(crate) fn cold_data_pin(&self) -> DiskPin<'_> {
        DiskPin::new(&self.cold_data, &self.pinned)
    }

    pub(crate) fn cold_index_pin(&self) -> DiskPin<'_> {
        DiskPin::new(&self.cold_index, &self.pinned)
    }
}

/// Lock-free slot table tracking active slow-path disk pins across hot, cold-data,
/// and cold-index hybrid logs so uncheckpointed segments can be truncated safely.
pub(crate) struct ReclaimTracker {
    slots: Box<[PinSlot]>,
    pub(crate) deferred_truncate: AtomicBool,
    pub(crate) truncate_state: Mutex<[Address; 3]>,
}

impl ReclaimTracker {
    pub(crate) fn new(capacity: usize) -> Self {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        Self {
            slots: (0..capacity.max(1)).map(|_| PinSlot::new()).collect(),
            deferred_truncate: AtomicBool::new(false),
            truncate_state: Mutex::new([start; 3]),
        }
    }

    pub(crate) fn reserve(&self) -> Option<usize> {
        self.slots.iter().position(|slot| {
            slot.in_use
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        })
    }

    pub(crate) fn slot(&self, index: usize) -> &PinSlot {
        &self.slots[index]
    }

    #[inline(always)]
    pub(crate) fn is_pinned(&self, index: usize) -> bool {
        self.slots[index].pinned.load(Ordering::Relaxed)
    }

    /// Clears any active pins on `index`. Returns `true` if a deferred
    /// truncation is pending and the caller should invoke `try_truncate_logs`.
    #[cold]
    #[inline(never)]
    pub(crate) fn clear_pins(&self, index: usize) -> bool {
        let slot = &self.slots[index];
        slot.hot.store(Address::MAX);
        slot.cold_data.store(Address::MAX);
        slot.cold_index.store(Address::MAX);
        slot.pinned.store(false, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        self.deferred_truncate.load(Ordering::Acquire)
    }

    pub(crate) fn release(&self, index: usize) -> bool {
        let slot = &self.slots[index];
        slot.hot.store(Address::MAX);
        slot.cold_data.store(Address::MAX);
        slot.cold_index.store(Address::MAX);
        slot.pinned.store(false, Ordering::Relaxed);
        slot.in_use.store(false, Ordering::Release);
        fence(Ordering::SeqCst);
        self.deferred_truncate.load(Ordering::Acquire)
    }

    pub(crate) fn min_pins(&self) -> [Address; 3] {
        let mut mins = [Address::MAX; 3];
        for slot in self.slots.iter() {
            mins[0] = mins[0].min(slot.hot.load());
            mins[1] = mins[1].min(slot.cold_data.load());
            mins[2] = mins[2].min(slot.cold_index.load());
        }
        mins
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_slot_exhaustion_min_pins_and_deferred_truncate() {
        let tracker = ReclaimTracker::new(2);
        let s0 = tracker.reserve().expect("slot 0");
        let s1 = tracker.reserve().expect("slot 1");
        assert!(tracker.reserve().is_none(), "capacity 2 must exhaust");
        assert_eq!(tracker.min_pins(), [Address::MAX; 3]);

        let hot_begin = AtomicAddress::new(Address::new(2, 64));
        let cold_begin = AtomicAddress::new(Address::new(4, 128));
        let idx_begin = AtomicAddress::new(Address::new(1, 0));

        assert!(!tracker.is_pinned(s0));
        assert_eq!(
            pin_log(tracker.slot(s0).hot_pin(), &hot_begin),
            (Address::new(2, 64), true)
        );
        // Second pin on the same slot returns existing address with freshly_pinned = false.
        hot_begin.store(Address::new(5, 0));
        assert_eq!(
            pin_log(tracker.slot(s0).hot_pin(), &hot_begin),
            (Address::new(2, 64), false)
        );
        assert!(tracker.is_pinned(s0));

        assert_eq!(
            pin_log(tracker.slot(s1).hot_pin(), &hot_begin),
            (Address::new(5, 0), true)
        );
        assert_eq!(
            pin_log(tracker.slot(s1).cold_data_pin(), &cold_begin),
            (Address::new(4, 128), true)
        );
        assert_eq!(
            pin_log(tracker.slot(s0).cold_index_pin(), &idx_begin),
            (Address::new(1, 0), true)
        );
        assert_eq!(
            tracker.min_pins(),
            [
                Address::new(2, 64),
                Address::new(4, 128),
                Address::new(1, 0)
            ]
        );

        // `clear_pins` reflects `deferred_truncate` flag.
        assert!(!tracker.clear_pins(s0));
        assert!(!tracker.is_pinned(s0));
        assert_eq!(
            tracker.min_pins(),
            [Address::new(5, 0), Address::new(4, 128), Address::MAX]
        );

        tracker.deferred_truncate.store(true, Ordering::Release);
        assert!(tracker.release(s1));
        assert_eq!(tracker.min_pins(), [Address::MAX; 3]);
        // Slot 1 is reusable after release.
        let s1_again = tracker.reserve().expect("reused slot 1");
        assert_eq!(s1_again, s1);
        assert!(tracker.release(s0));
        assert!(tracker.release(s1_again));
    }

    #[test]
    fn pin_for_disk_detects_below_floor_and_none_passthrough() {
        let log_begin = AtomicAddress::new(Address::new(3, 64));
        assert!(pin_for_disk(None, &log_begin, Address::new(0, 64)));

        let tracker = ReclaimTracker::new(1);
        let idx = tracker.reserve().unwrap();
        let pin = tracker.slot(idx).hot_pin();

        // Address below current log_begin is rejected immediately while pinning.
        assert!(!pin_for_disk(Some(pin), &log_begin, Address::new(2, 0)));
        assert!(tracker.is_pinned(idx));

        // Subsequent pin_for_disk at or above pinned floor succeeds even if log_begin advances.
        log_begin.store(Address::new(4, 0));
        assert!(pin_for_disk(Some(pin), &log_begin, Address::new(3, 64)));
        assert!(!pin_for_disk(Some(pin), &log_begin, Address::new(3, 0)));
    }
}
