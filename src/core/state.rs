//! System state machine (FASTER `state_transitions.h`, `phase.h`).
//!
//! `{action, phase, version}` lives in one atomic word. Only a successful CAS
//! moves the global state, so global side effects run exactly once; the
//! version increments only on the PREPARE -> IN_PROGRESS edge.
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Action {
    None = 0,
    CheckpointFull = 1,
    CheckpointIndex = 2,
    CheckpointHybridLog = 3,
    Recover = 4,
    Gc = 5,
    GrowIndex = 6,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    Rest = 0,
    PrepIndexCheckpoint = 1,
    IndexCheckpoint = 2,
    Prepare = 3,
    InProgress = 4,
    WaitPending = 5,
    WaitFlush = 6,
    PersistenceCallback = 7,
    GcIoPending = 8,
    GcInProgress = 9,
    GrowPrepare = 10,
    GrowInProgress = 11,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SystemState {
    pub action: Action,
    pub phase: Phase,
    pub version: u32,
    /// Incremented by every action start, so a session can tell that it
    /// missed the REST between two actions, even of the same kind.
    pub generation: u16,
}

impl SystemState {
    pub const fn rest(version: u32) -> Self {
        Self {
            action: Action::None,
            phase: Phase::Rest,
            version,
            generation: 0,
        }
    }

    /// The REST state of a new run of `action`.
    pub fn start(self, action: Action) -> Self {
        Self {
            action,
            generation: self.generation.wrapping_add(1),
            ..self
        }
    }

    fn pack(self) -> u64 {
        self.action as u64
            | (self.phase as u64) << 8
            | (self.generation as u64) << 16
            | (self.version as u64) << 32
    }

    fn unpack(word: u64) -> Self {
        let action = match word as u8 {
            0 => Action::None,
            1 => Action::CheckpointFull,
            2 => Action::CheckpointIndex,
            3 => Action::CheckpointHybridLog,
            4 => Action::Recover,
            5 => Action::Gc,
            _ => Action::GrowIndex,
        };
        let phase = match (word >> 8) as u8 {
            0 => Phase::Rest,
            1 => Phase::PrepIndexCheckpoint,
            2 => Phase::IndexCheckpoint,
            3 => Phase::Prepare,
            4 => Phase::InProgress,
            5 => Phase::WaitPending,
            6 => Phase::WaitFlush,
            7 => Phase::PersistenceCallback,
            8 => Phase::GcIoPending,
            9 => Phase::GcInProgress,
            10 => Phase::GrowPrepare,
            _ => Phase::GrowInProgress,
        };
        Self {
            action,
            phase,
            version: (word >> 32) as u32,
            generation: (word >> 16) as u16,
        }
    }

    /// The state that follows `self` for its action.
    pub fn next(self) -> Self {
        use Phase::*;
        let (phase, bump) = match (self.action, self.phase) {
            (Action::CheckpointFull, Rest) => (PrepIndexCheckpoint, false),
            (Action::CheckpointFull, PrepIndexCheckpoint) => (IndexCheckpoint, false),
            (Action::CheckpointFull, IndexCheckpoint) => (Prepare, false),
            (Action::CheckpointIndex, Rest) => (PrepIndexCheckpoint, false),
            (Action::CheckpointIndex, PrepIndexCheckpoint) => (IndexCheckpoint, false),
            (Action::CheckpointIndex, IndexCheckpoint) => (Rest, false),
            (Action::CheckpointHybridLog, Rest) => (Prepare, false),
            (Action::CheckpointFull | Action::CheckpointHybridLog, Prepare) => (InProgress, true),
            (Action::CheckpointFull | Action::CheckpointHybridLog, InProgress) => {
                (WaitPending, false)
            }
            (Action::CheckpointFull | Action::CheckpointHybridLog, WaitPending) => {
                (WaitFlush, false)
            }
            (Action::CheckpointFull | Action::CheckpointHybridLog, WaitFlush) => {
                (PersistenceCallback, false)
            }
            (Action::CheckpointFull | Action::CheckpointHybridLog, PersistenceCallback) => {
                (Rest, false)
            }
            (Action::Gc, Rest) => (GcIoPending, false),
            (Action::Gc, GcIoPending) => (GcInProgress, false),
            (Action::Gc, GcInProgress) => (Rest, false),
            (Action::GrowIndex, Rest) => (GrowPrepare, false),
            (Action::GrowIndex, GrowPrepare) => (GrowInProgress, false),
            (Action::GrowIndex, GrowInProgress) => (Rest, false),
            other => unreachable!("no transition from {other:?}"),
        };
        let action = if phase == Rest {
            Action::None
        } else {
            self.action
        };
        Self {
            action,
            phase,
            version: self.version.wrapping_add(bump as u32),
            generation: self.generation,
        }
    }
}

#[derive(Debug)]
pub struct AtomicSystemState(AtomicU64);

impl AtomicSystemState {
    pub fn new(state: SystemState) -> Self {
        Self(AtomicU64::new(state.pack()))
    }
    #[inline]
    pub fn load(&self) -> SystemState {
        SystemState::unpack(self.0.load(Ordering::Acquire))
    }
    pub fn store(&self, state: SystemState) {
        self.0.store(state.pack(), Ordering::SeqCst)
    }
    pub fn compare_exchange(&self, current: SystemState, next: SystemState) -> bool {
        self.0
            .compare_exchange(
                current.pack(),
                next.pack(),
                Ordering::SeqCst,
                Ordering::Acquire,
            )
            .is_ok()
    }
}

/// Record headers keep 13 version bits (`0..=8191`).
pub const RECORD_VERSION_BITS: u32 = 13;
const RECORD_VERSION_MASK: u32 = (1u32 << RECORD_VERSION_BITS) - 1;

/// True if a 13-bit record header version matches `version`.
#[inline(always)]
pub fn record_matches_version(record: u32, version: u32) -> bool {
    (record & RECORD_VERSION_MASK) == (version & RECORD_VERSION_MASK)
}

/// True if a 13-bit record header version equals `version + 1` (modulo `2^13`).
///
/// Exact within any CPR checkpoint interval `[prepare_tail, final_address)`
/// where only versions `v` and `v + 1` can be allocated.
#[inline(always)]
pub fn is_next_record_version(record: u32, version: u32) -> bool {
    record_matches_version(record, version.wrapping_add(1))
}

/// Half-window modular comparison over 13-bit record versions.
///
/// Prefer [`is_next_record_version`] and [`record_matches_version`] together
/// with address-boundary partitioning (`cpr_prepare_tail` / `checkpoint_start_address`)
/// so records older than 4,096 checkpoints cannot flip polarity.
#[inline(always)]
pub fn record_newer(record: u32, version: u32) -> bool {
    let delta = record.wrapping_sub(version) & RECORD_VERSION_MASK;
    delta != 0 && delta < (1 << (RECORD_VERSION_BITS - 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_checkpoint_sequence_bumps_version_once() {
        let mut state = SystemState {
            action: Action::CheckpointFull,
            ..SystemState::rest(7)
        };
        let mut phases = vec![];
        loop {
            state = state.next();
            phases.push((state.phase, state.version));
            if state.phase == Phase::Rest {
                break;
            }
        }
        use Phase::*;
        assert_eq!(
            phases,
            vec![
                (PrepIndexCheckpoint, 7),
                (IndexCheckpoint, 7),
                (Prepare, 7),
                (InProgress, 8),
                (WaitPending, 8),
                (WaitFlush, 8),
                (PersistenceCallback, 8),
                (Rest, 8)
            ]
        );
        assert_eq!(state.action, Action::None);
    }

    #[test]
    fn pack_round_trip_and_cas() {
        let state = SystemState {
            action: Action::CheckpointHybridLog,
            phase: Phase::WaitFlush,
            version: u32::MAX,
            generation: u16::MAX,
        };
        let atomic = AtomicSystemState::new(state);
        assert_eq!(atomic.load(), state);
        assert!(!atomic.compare_exchange(SystemState::rest(0), state.next()));
        assert!(atomic.compare_exchange(state, state.next()));
        assert_eq!(atomic.load().phase, Phase::PersistenceCallback);
    }

    #[test]
    fn record_versions_compare_across_wrap() {
        assert!(record_newer(8, 7));
        assert!(!record_newer(7, 7));
        assert!(!record_newer(6, 7));
        let v = (1 << RECORD_VERSION_BITS) - 1;
        assert!(
            record_newer((v + 1) & v, v),
            "8191 -> 0 wraps in the header"
        );
        assert!(is_next_record_version(0, v));
        assert!(!is_next_record_version(v, v));
        assert!(!is_next_record_version(1, 4098));
        assert!(is_next_record_version(4099, 4098));
        assert!(record_matches_version(0, 8192));
        assert!(is_next_record_version(0, u32::MAX));
    }

    #[test]
    fn system_state_wraps_u32_max_version_cleanly() {
        let state = SystemState {
            action: Action::CheckpointHybridLog,
            phase: Phase::Prepare,
            version: u32::MAX,
            generation: 1,
        };
        let next = state.next();
        assert_eq!(next.phase, Phase::InProgress);
        assert_eq!(next.version, 0);
    }
}
