//! CPR version gating, operation mode, and per-bucket lock guards.
use super::FasterKvCore;
use super::checkpoint_locks::CheckpointLocks;
use super::state::{Phase, is_next_record_version, record_matches_version};
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
use crate::types::record::RecordInfo;

/// Version status of an index entry relative to the active CPR checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EntryVersion {
    /// Absent (`Address::INVALID`) or allocated before `cpr_start_tail` (`<= v`).
    Prior,
    /// Allocated at/after `cpr_start_tail` and resident in memory (`v` or `v + 1`).
    Resident(u32),
    /// Allocated at/after `cpr_start_tail` and already evicted below `head`.
    Evicted,
}

impl EntryVersion {
    /// True if a `v + 1` session (`InProgress`..=`PersistenceCallback`) must
    /// treat the entry as belonging to `<= v` (forcing RCU and lock checks).
    #[inline(always)]
    pub(super) fn is_older_than(self, session_version: u32) -> bool {
        match self {
            Self::Prior | Self::Evicted => true,
            Self::Resident(record) => !record_matches_version(record, session_version),
        }
    }
}

/// How an operation runs relative to the checkpoint state machine.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OpMode {
    pub phase: Phase,
    /// REST without a read cache: no CPR rules and no cached entries.
    pub plain: bool,
    /// Version stamped on new records and compared with existing ones.
    pub version: u32,
    /// The request already holds the old-side lock for its key: it was
    /// marked in PREPARE and must still complete as a version-v operation.
    pub holds_old: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Gate {
    Normal,
    ForceRcu,
    Shift,
    RetryLater,
}

/// Releases a checkpoint lock side at the end of an attempt.
pub(super) struct LockGuard<'a> {
    locks: Option<&'a CheckpointLocks>,
    hash: u64,
    new_side: bool,
}

impl<'a> LockGuard<'a> {
    pub(super) fn none() -> Self {
        Self {
            locks: None,
            hash: 0,
            new_side: false,
        }
    }

    fn old(locks: &'a CheckpointLocks, hash: u64) -> Self {
        Self {
            locks: Some(locks),
            hash,
            new_side: false,
        }
    }

    fn new(locks: &'a CheckpointLocks, hash: u64) -> Self {
        Self {
            locks: Some(locks),
            hash,
            new_side: true,
        }
    }

    /// Hands a held old-side lock over to a pending request.
    fn keep_old(mut self) -> bool {
        let kept = self.locks.is_some() && !self.new_side;
        if kept {
            self.locks = None;
        }
        kept
    }
}

impl Drop for LockGuard<'_> {
    fn drop(&mut self) {
        if let Some(locks) = self.locks {
            if self.new_side {
                locks.unlock_new(self.hash);
            } else {
                locks.unlock_old(self.hash);
            }
        }
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    /// Version classification of the newest record at `entry` relative to the
    /// active CPR checkpoint's `cpr_start_tail`.
    #[inline(always)]
    pub(super) fn latest_version(&self, entry: Address, head: Address) -> EntryVersion {
        if entry < self.cpr_start_tail.load() {
            EntryVersion::Prior
        } else if entry >= head {
            EntryVersion::Resident(self.record(entry).info().version())
        } else {
            EntryVersion::Evicted
        }
    }

    /// Re-reads the current index slot's version under a held checkpoint lock.
    #[inline(always)]
    pub(super) fn locked_latest_version(&self, hash: u64) -> EntryVersion {
        self.index.find(hash).map_or(EntryVersion::Prior, |slot| {
            let entry = self.skip_read_cache(slot.entry.address());
            self.latest_version(entry, self.hlog.head.load())
        })
    }

    /// True if a `Phase::Prepare` session at version `v` observing `latest`
    /// must shift to `v + 1`.
    ///
    /// For `EntryVersion::Evicted`, checks the global state phase after the
    /// index `Acquire` load: if global state is still in `Phase::Prepare`, no
    /// `v + 1` writer exists yet so the evicted record cannot be `v + 1` (and
    /// shifting would deadlock on the `Prepare` barrier). If global state has
    /// already moved to `InProgress` or later, shifting advances immediately.
    #[inline(always)]
    pub(super) fn entry_requires_shift(&self, latest: EntryVersion, session_version: u32) -> bool {
        match latest {
            EntryVersion::Prior => false,
            EntryVersion::Resident(record) => is_next_record_version(record, session_version),
            EntryVersion::Evicted => self.state.load().phase != Phase::Prepare,
        }
    }

    /// CPR rules for an update outside REST (FASTER InternalUpsert/Rmw/Delete).
    #[cold]
    pub(super) fn cpr_gate(
        &self,
        mode: OpMode,
        hash: u64,
        latest: EntryVersion,
    ) -> (Gate, LockGuard<'_>) {
        // The table exists from checkpoint start until every session has left
        // PERSISTENCE_CALLBACK, the only phase that needs no locks.
        let locks = || {
            self.locks()
                .expect("checkpoint locks exist before WAIT_FLUSH")
        };
        match mode.phase {
            Phase::Prepare if mode.holds_old => (Gate::Normal, LockGuard::none()),
            Phase::Prepare => {
                if !locks().try_lock_old(hash) {
                    return (Gate::Shift, LockGuard::none());
                }
                let guard = LockGuard::old(locks(), hash);
                // A new-version writer can publish and release its lock after
                // our index snapshot but before we acquire the old side.
                // Recheck while holding the lock before admitting a v request.
                let locked_latest = self.locked_latest_version(hash);
                if self.entry_requires_shift(latest, mode.version)
                    || self.entry_requires_shift(locked_latest, mode.version)
                {
                    (Gate::Shift, guard)
                } else {
                    (Gate::Normal, guard)
                }
            }
            Phase::InProgress if latest.is_older_than(mode.version) => {
                if locks().try_lock_new(hash) {
                    (Gate::ForceRcu, LockGuard::new(locks(), hash))
                } else {
                    (Gate::RetryLater, LockGuard::none())
                }
            }
            Phase::WaitPending if latest.is_older_than(mode.version) => {
                if locks().old_locked(hash) {
                    (Gate::RetryLater, LockGuard::none())
                } else {
                    (Gate::ForceRcu, LockGuard::none())
                }
            }
            Phase::WaitFlush | Phase::PersistenceCallback if latest.is_older_than(mode.version) => {
                (Gate::ForceRcu, LockGuard::none())
            }
            _ => (Gate::Normal, LockGuard::none()),
        }
    }

    /// Takes the old-side lock for a request about to go pending in PREPARE.
    /// Returns `Some(marked)`, or `None` if the session must shift to v+1.
    #[inline]
    pub(super) fn mark_pending(
        &self,
        mode: OpMode,
        hash: u64,
        guard: LockGuard<'_>,
    ) -> Option<bool> {
        if mode.phase != Phase::Prepare {
            return Some(mode.holds_old);
        }
        if mode.holds_old || guard.keep_old() {
            return Some(true);
        }
        let locks = self.locks().expect("checkpoint locks exist outside REST");
        locks.try_lock_old(hash).then_some(true)
    }

    /// Returns whether an in-place mutation (`put_atomic_ptr`, `rmw_atomic_ptr`,
    /// or `set_tombstone`) on `address` is safe with respect to CPR checkpoint
    /// snapshot atomicity.
    ///
    /// Even when a hash-tag collision chain's head is already at `v + 1` (causing
    /// `cpr_gate` to return `Gate::Normal`), a matched record deeper in the chain
    /// may still belong to version `v` (or precede `cpr_start_tail`) and must not
    /// be mutated in place during `v + 1`.
    #[inline(always)]
    pub(super) fn cpr_allows_in_place(
        &self,
        mode: OpMode,
        address: Address,
        info: RecordInfo,
    ) -> bool {
        !matches!(
            mode.phase,
            Phase::InProgress | Phase::WaitPending | Phase::WaitFlush | Phase::PersistenceCallback
        ) || (address >= self.cpr_start_tail.load()
            && record_matches_version(info.version(), mode.version))
    }
}

#[cfg(all(test, not(feature = "stats")))]
const _: () = {
    assert!(std::mem::size_of::<OpMode>() == 8);
    assert!(std::mem::size_of::<RecordInfo>() == 8);
    assert!(std::mem::size_of::<Address>() == 8);
};
