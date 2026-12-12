//! Concurrent F2 joint-checkpoint state machine, lazy compaction wait window,
//! and per-session `LogCallback` delivery accounting.

use crate::store::Status;
use crate::store::cpr::LogCallback;
use crate::types::address::Address;
use crate::types::guid::Guid;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Default lazy compaction wait window between hot and cold checkpoints
/// (matching C++ FASTER's `kLazyCompactionMaxWait`).
pub const DEFAULT_LAZY_COMPACTION_WAIT: Duration = Duration::from_secs(2);

/// Global phase of an F2 joint checkpoint or recovery lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum F2CheckpointPhase {
    Rest = 0,
    HotStoreCheckpoint = 1,
    ColdStoreCheckpoint = 2,
    Recover = 3,
}

impl F2CheckpointPhase {
    #[inline(always)]
    pub(crate) fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Rest,
            1 => Self::HotStoreCheckpoint,
            2 => Self::ColdStoreCheckpoint,
            _ => Self::Recover,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StoreCheckpointStatus {
    Idle,
    Requested,
    Active,
    Finished,
    Failed,
}

#[derive(Default)]
pub(crate) struct LazyWaitState {
    pub(crate) compaction_completed: bool,
    pub(crate) skip_wait: bool,
    pub(crate) abort_wait: bool,
}

pub(crate) struct CheckpointRuntime {
    pub(crate) joint_token: Guid,
    pub(crate) callback: Option<LogCallback>,
    pub(crate) hot_driver_guid: Option<Guid>,
    pub(crate) hot_checkpoint_ceiling: Option<Address>,
    pub(crate) cold_status: StoreCheckpointStatus,
    pub(crate) joint_result: Status,
    pub(crate) last_result: Status,
    pub(crate) pending_callbacks: HashMap<Guid, u64>,
    pub(crate) abandoned_guids: HashSet<Guid>,
    pub(crate) callbacks_remaining: usize,
    pub(crate) started_at: Option<Instant>,
}

impl Default for CheckpointRuntime {
    fn default() -> Self {
        Self {
            joint_token: Guid(0),
            callback: None,
            hot_driver_guid: None,
            hot_checkpoint_ceiling: None,
            cold_status: StoreCheckpointStatus::Idle,
            joint_result: Status::Ok,
            last_result: Status::Ok,
            pending_callbacks: HashMap::new(),
            abandoned_guids: HashSet::new(),
            callbacks_remaining: 0,
            started_at: None,
        }
    }
}

pub(crate) struct F2CheckpointState {
    pub(crate) phase: AtomicU8,
    pub(crate) lazy_lock: Mutex<LazyWaitState>,
    pub(crate) lazy_cv: Condvar,
    pub(crate) done_cv: Condvar,
    pub(crate) runtime: Mutex<CheckpointRuntime>,
    /// Strict leaf `(seq, Condvar)` woken whenever `phase` returns to `Rest`
    /// or an `F2Session` releases its slots. Never held across any other lock.
    admission_wait: (Mutex<u64>, Condvar),
}

impl Default for F2CheckpointState {
    fn default() -> Self {
        Self {
            phase: AtomicU8::new(F2CheckpointPhase::Rest as u8),
            lazy_lock: Mutex::default(),
            lazy_cv: Condvar::new(),
            done_cv: Condvar::new(),
            runtime: Mutex::default(),
            admission_wait: (Mutex::new(0), Condvar::new()),
        }
    }
}

impl F2CheckpointState {
    #[inline(always)]
    pub(crate) fn phase(&self) -> F2CheckpointPhase {
        F2CheckpointPhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    pub(crate) fn admission_seq(&self) -> u64 {
        *self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn wait_admission_change(&self, seq: u64, wait: Duration) {
        let guard = self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *guard == seq {
            let _ = self
                .admission_wait
                .1
                .wait_timeout(guard, wait)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub(crate) fn notify_admission_waiters(&self) {
        let mut seq = self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *seq = seq.wrapping_add(1);
        self.admission_wait.1.notify_all();
    }

    pub(crate) fn is_pending_for(&self, guid: Guid) -> bool {
        match self.phase() {
            F2CheckpointPhase::HotStoreCheckpoint => true,
            F2CheckpointPhase::ColdStoreCheckpoint => self
                .runtime
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pending_callbacks
                .contains_key(&guid),
            F2CheckpointPhase::Rest | F2CheckpointPhase::Recover => false,
        }
    }

    pub(crate) fn hot_compaction_ceiling(&self) -> Option<Address> {
        if self.phase() != F2CheckpointPhase::ColdStoreCheckpoint {
            return None;
        }
        let rt = self.runtime.lock().unwrap_or_else(PoisonError::into_inner);
        if rt.cold_status == StoreCheckpointStatus::Requested {
            rt.hot_checkpoint_ceiling
        } else {
            None
        }
    }

    pub(crate) fn notify_compaction_done(&self) {
        if self.phase() != F2CheckpointPhase::ColdStoreCheckpoint {
            return;
        }
        let mut lazy = self
            .lazy_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        lazy.compaction_completed = true;
        self.lazy_cv.notify_all();
    }

    pub(crate) fn wake_lazy_for_core_mut(&self) {
        let mut lazy = self
            .lazy_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        lazy.skip_wait = true;
        self.lazy_cv.notify_all();
    }

    pub(crate) fn clear_core_mut_wake(&self) {
        let mut lazy = self
            .lazy_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        lazy.skip_wait = false;
    }

    pub(crate) fn abort_lazy_for_drop(&self) {
        let mut lazy = self
            .lazy_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        lazy.abort_wait = true;
        self.lazy_cv.notify_all();
    }

    /// Cancels any pending callback accounting for a user session whose
    /// `Drop` unwound prematurely (e.g. a user operation callback panicked
    /// during `F2Session::drop`), preventing `callbacks_remaining` from wedging.
    pub(crate) fn cancel_dropped_session_callback(&self, guid: Guid) {
        if self.phase() == F2CheckpointPhase::Rest {
            return;
        }
        let mut rt = self.runtime.lock().unwrap_or_else(PoisonError::into_inner);
        rt.abandoned_guids.insert(guid);
        if rt.pending_callbacks.remove(&guid).is_some()
            && matches!(
                rt.cold_status,
                StoreCheckpointStatus::Finished | StoreCheckpointStatus::Failed
            )
        {
            rt.callbacks_remaining = rt.callbacks_remaining.saturating_sub(1);
            if rt.callbacks_remaining == 0 {
                rt.callback = None;
                rt.hot_driver_guid = None;
                rt.hot_checkpoint_ceiling = None;
                rt.cold_status = StoreCheckpointStatus::Idle;
                self.phase
                    .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
                self.done_cv.notify_all();
                drop(rt);
                self.notify_admission_waiters();
            }
        }
    }

    /// Delivers the joint checkpoint `LogCallback` on the calling `F2Session`
    /// thread once the cold checkpoint has reached a terminal state.
    #[inline(always)]
    pub(crate) fn heavy_enter(&self, guid: Guid) {
        if self.phase() == F2CheckpointPhase::Rest {
            return;
        }
        self.heavy_enter_slow(guid);
    }

    #[cold]
    #[inline(never)]
    fn heavy_enter_slow(&self, guid: Guid) {
        let delivery = {
            let mut rt = self.runtime.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(
                rt.cold_status,
                StoreCheckpointStatus::Finished | StoreCheckpointStatus::Failed
            ) {
                rt.pending_callbacks
                    .remove(&guid)
                    .map(|psn| (rt.callback.clone(), rt.joint_result, psn))
            } else {
                None
            }
        };
        let Some((cb, status, psn)) = delivery else {
            return;
        };
        struct CallbackCompleteGuard<'a>(&'a F2CheckpointState);
        impl Drop for CallbackCompleteGuard<'_> {
            fn drop(&mut self) {
                let mut rt = self
                    .0
                    .runtime
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                rt.callbacks_remaining = rt.callbacks_remaining.saturating_sub(1);
                if rt.callbacks_remaining == 0 {
                    rt.callback = None;
                    rt.hot_driver_guid = None;
                    rt.hot_checkpoint_ceiling = None;
                    rt.cold_status = StoreCheckpointStatus::Idle;
                    self.0
                        .phase
                        .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
                    self.0.done_cv.notify_all();
                    drop(rt);
                    self.0.notify_admission_waiters();
                }
            }
        }
        let _guard = CallbackCompleteGuard(self);
        if let Some(cb) = cb {
            cb(status, psn);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn hot_compaction_ceiling_is_gated_by_phase_and_cold_status() {
        let state = F2CheckpointState::default();
        assert_eq!(state.hot_compaction_ceiling(), None);

        {
            let mut rt = state.runtime.lock().unwrap();
            rt.hot_checkpoint_ceiling = Some(Address::new(3, 64));
            rt.cold_status = StoreCheckpointStatus::Requested;
        }
        // Still Rest -> None
        assert_eq!(state.hot_compaction_ceiling(), None);

        state.phase.store(
            F2CheckpointPhase::HotStoreCheckpoint as u8,
            Ordering::Release,
        );
        assert_eq!(state.hot_compaction_ceiling(), None);

        state.phase.store(
            F2CheckpointPhase::ColdStoreCheckpoint as u8,
            Ordering::Release,
        );
        assert_eq!(state.hot_compaction_ceiling(), Some(Address::new(3, 64)));

        // Once ColdStoreCheckpoint enters Active, ceiling lifts.
        state.runtime.lock().unwrap().cold_status = StoreCheckpointStatus::Active;
        assert_eq!(state.hot_compaction_ceiling(), None);
    }

    #[test]
    fn cancel_dropped_session_interleaved_with_last_heavy_enter_returns_to_rest() {
        let state = F2CheckpointState::default();
        let g1 = Guid::new();
        let g2 = Guid::new();
        let delivered = Arc::new(Mutex::new(Vec::new()));
        let cb_log = delivered.clone();

        {
            let mut rt = state.runtime.lock().unwrap();
            rt.callback = Some(Arc::new(move |status, serial| {
                cb_log.lock().unwrap().push((status, serial));
            }));
            rt.joint_result = Status::Ok;
            rt.cold_status = StoreCheckpointStatus::Finished;
            rt.pending_callbacks.insert(g1, 11);
            rt.pending_callbacks.insert(g2, 22);
            rt.callbacks_remaining = 2;
        }
        state.phase.store(
            F2CheckpointPhase::ColdStoreCheckpoint as u8,
            Ordering::Release,
        );

        assert!(state.is_pending_for(g1));
        assert!(state.is_pending_for(g2));

        // Session 1 cancels on drop; phase stays ColdStoreCheckpoint until g2 delivers.
        state.cancel_dropped_session_callback(g1);
        assert_eq!(state.phase(), F2CheckpointPhase::ColdStoreCheckpoint);
        assert!(!state.is_pending_for(g1));
        assert!(state.is_pending_for(g2));

        // Session 2 delivers callback -> transitions back to Rest.
        state.heavy_enter(g2);
        assert_eq!(state.phase(), F2CheckpointPhase::Rest);
        assert_eq!(*delivered.lock().unwrap(), vec![(Status::Ok, 22)]);

        // Now test reverse order: g1 delivers first, then g2 cancels on drop as the last participant.
        {
            let mut rt = state.runtime.lock().unwrap();
            rt.joint_result = Status::IoError;
            rt.cold_status = StoreCheckpointStatus::Failed;
            rt.pending_callbacks.insert(g1, 33);
            rt.pending_callbacks.insert(g2, 44);
            rt.callbacks_remaining = 2;
        }
        state.phase.store(
            F2CheckpointPhase::ColdStoreCheckpoint as u8,
            Ordering::Release,
        );
        state.heavy_enter(g1);
        assert_eq!(state.phase(), F2CheckpointPhase::ColdStoreCheckpoint);
        state.cancel_dropped_session_callback(g2);
        assert_eq!(state.phase(), F2CheckpointPhase::Rest);
    }

    #[test]
    fn lazy_flags_and_admission_seq_advance_cleanly() {
        let state = F2CheckpointState::default();
        let seq0 = state.admission_seq();
        state.notify_admission_waiters();
        assert_eq!(state.admission_seq(), seq0.wrapping_add(1));

        // notify_compaction_done is a no-op outside ColdStoreCheckpoint.
        state.notify_compaction_done();
        assert!(!state.lazy_lock.lock().unwrap().compaction_completed);

        state.phase.store(
            F2CheckpointPhase::ColdStoreCheckpoint as u8,
            Ordering::Release,
        );
        state.notify_compaction_done();
        assert!(state.lazy_lock.lock().unwrap().compaction_completed);

        state.wake_lazy_for_core_mut();
        assert!(state.lazy_lock.lock().unwrap().skip_wait);
        state.clear_core_mut_wake();
        assert!(!state.lazy_lock.lock().unwrap().skip_wait);

        state.abort_lazy_for_drop();
        assert!(state.lazy_lock.lock().unwrap().abort_wait);
    }
}
