//! Bounded session-serial history persisted across F2 checkpoint generations.

use crate::common::epoch::MAX_CONFIGURABLE_SLOTS;
use crate::types::guid::Guid;
use std::collections::{BTreeMap, HashSet, VecDeque};

/// Default maximum number of session serials retained per F2 checkpoint epoch.
pub const DEFAULT_MAX_COMPLETED_SESSIONS: usize = 1024;

pub(crate) struct SessionHistory {
    pub(crate) completed: BTreeMap<Guid, (u64, u64)>,
    pub(crate) order: VecDeque<(u64, Guid)>,
    pub(crate) next_seq: u64,
    pub(crate) max_completed: usize,
    evicted_count: u64,
    pub(crate) resumable: BTreeMap<Guid, u64>,
}

impl Default for SessionHistory {
    fn default() -> Self {
        Self::with_max_completed(DEFAULT_MAX_COMPLETED_SESSIONS)
    }
}

pub(crate) struct SessionSnapshot {
    /// Completed sessions sorted by `seq` ascending (newest last).
    completed: Vec<(u64, Guid, u64)>,
    /// Un-resumed recovered sessions carried forward from prior recovery.
    resumable: BTreeMap<Guid, u64>,
    pub(crate) snapshot_seq: u64,
    pub(super) max_completed: usize,
}

pub(crate) struct MergedSessions {
    pub(crate) sessions: BTreeMap<Guid, u64>,
    /// Same session pairs ordered by retention priority (active participating
    /// first, then newest completed, then carried-forward resumable), so CPR
    /// `extra_sessions` truncation at `MAX_CONFIGURABLE_SLOTS` drops oldest
    /// historical entries first rather than random GUIDs.
    pub(crate) priority_ordered: Vec<(Guid, u64)>,
    remove_from_resumable: Vec<Guid>,
    pub(crate) evicted: u64,
}

impl SessionSnapshot {
    pub(crate) fn merge(
        &self,
        participating: impl IntoIterator<Item = (Guid, u64)>,
    ) -> MergedSessions {
        let mut sessions = BTreeMap::new();
        let mut priority_ordered = Vec::new();
        let mut superseded = HashSet::new();
        let mut remove_from_resumable = Vec::new();
        let mut evicted = 0u64;

        // Priority 1: Active participating sessions are always persisted.
        for (guid, serial) in participating {
            if superseded.insert(guid) {
                priority_ordered.push((guid, serial));
            } else if let Some(slot) = priority_ordered.iter_mut().find(|(g, _)| *g == guid) {
                slot.1 = serial;
            }
            sessions.insert(guid, serial);
            if self.resumable.contains_key(&guid) {
                remove_from_resumable.push(guid);
            }
        }

        // Priority 2: Recently completed sessions, newest `seq` first.
        for &(_seq, guid, serial) in self.completed.iter().rev() {
            if !superseded.insert(guid) {
                continue;
            }
            if self.resumable.contains_key(&guid) {
                remove_from_resumable.push(guid);
            }
            if sessions.len() < self.max_completed {
                sessions.insert(guid, serial);
                priority_ordered.push((guid, serial));
            } else {
                evicted = evicted.saturating_add(1);
            }
        }

        // Priority 3: Un-resumed recovered sessions carried forward.
        for (&guid, &serial) in &self.resumable {
            if !superseded.insert(guid) {
                continue;
            }
            if sessions.len() < self.max_completed {
                sessions.insert(guid, serial);
                priority_ordered.push((guid, serial));
            } else {
                evicted = evicted.saturating_add(1);
                remove_from_resumable.push(guid);
            }
        }

        MergedSessions {
            sessions,
            priority_ordered,
            remove_from_resumable,
            evicted,
        }
    }
}

impl SessionHistory {
    pub(crate) fn with_max_completed(max_completed: usize) -> Self {
        let limit = if max_completed == 0 {
            DEFAULT_MAX_COMPLETED_SESSIONS
        } else {
            max_completed.min(MAX_CONFIGURABLE_SLOTS)
        };
        Self {
            completed: BTreeMap::new(),
            order: VecDeque::new(),
            next_seq: 0,
            max_completed: limit,
            evicted_count: 0,
            resumable: BTreeMap::new(),
        }
    }

    pub(crate) fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    pub(crate) fn record(&mut self, guid: Guid, serial: u64) {
        self.resumable.remove(&guid);
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.completed.insert(guid, (serial, seq));
        self.order.push_back((seq, guid));
        while self.completed.len() > self.max_completed {
            let Some((old_seq, old_guid)) = self.order.pop_front() else {
                break;
            };
            if self
                .completed
                .get(&old_guid)
                .is_some_and(|&(_, current_seq)| current_seq == old_seq)
            {
                self.completed.remove(&old_guid);
                self.evicted_count = self.evicted_count.saturating_add(1);
            }
        }
        if self.order.len() > self.max_completed.saturating_mul(2) {
            self.order.retain(|&(seq, guid)| {
                self.completed
                    .get(&guid)
                    .is_some_and(|&(_, current_seq)| current_seq == seq)
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn snapshot_completed(&self) -> BTreeMap<Guid, u64> {
        self.completed
            .iter()
            .map(|(&guid, &(serial, _))| (guid, serial))
            .collect()
    }

    pub(crate) fn snapshot_for_checkpoint(&self) -> SessionSnapshot {
        let mut completed: Vec<(u64, Guid, u64)> = self
            .completed
            .iter()
            .map(|(&guid, &(serial, seq))| (seq, guid, serial))
            .collect();
        completed.sort_unstable_by_key(|&(seq, _, _)| seq);
        SessionSnapshot {
            completed,
            resumable: self.resumable.clone(),
            snapshot_seq: self.next_seq,
            max_completed: self.max_completed,
        }
    }

    pub(crate) fn clear_completed(&mut self) {
        self.completed.clear();
        self.order.clear();
    }

    pub(crate) fn clear_completed_up_to(&mut self, snapshot_seq: u64) {
        self.completed
            .retain(|_, &mut (_, seq)| seq >= snapshot_seq);
        self.order.retain(|&(seq, guid)| {
            seq >= snapshot_seq
                && self
                    .completed
                    .get(&guid)
                    .is_some_and(|&(_, current_seq)| current_seq == seq)
        });
    }

    pub(crate) fn commit_checkpoint(
        &mut self,
        snapshot_seq: u64,
        merged: &MergedSessions,
        quiescent: bool,
    ) {
        if quiescent {
            self.clear_completed();
        } else {
            self.clear_completed_up_to(snapshot_seq);
        }
        for guid in &merged.remove_from_resumable {
            self.resumable.remove(guid);
        }
        self.evicted_count = self.evicted_count.saturating_add(merged.evicted);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_queue_compacts_past_double_threshold_and_preserves_post_snapshot_entries() {
        let mut history = SessionHistory::with_max_completed(4);
        let repeated = Guid::new();
        // Repeatedly overwrite the same GUID to grow stale entries in `order` past `2 * 4 = 8`.
        for serial in 1..=12u64 {
            history.record(repeated, serial);
        }
        assert_eq!(history.completed.len(), 1);
        assert!(
            history.order.len() <= 8,
            "stale entries must be compacted past 2 * max_completed"
        );
        assert_eq!(history.evicted_count(), 0);

        // Concurrent checkpoint snapshot followed by a newer post-snapshot completion.
        let before = Guid::new();
        history.record(before, 100);
        let snap = history.snapshot_for_checkpoint();
        let after = Guid::new();
        history.record(after, 200);

        let merged = snap.merge(std::iter::empty());
        history.commit_checkpoint(snap.snapshot_seq, &merged, false);

        // `repeated` and `before` were below `snapshot_seq` and cleared; `after` must remain.
        assert!(!history.completed.contains_key(&repeated));
        assert!(!history.completed.contains_key(&before));
        assert_eq!(
            history.completed.get(&after).map(|&(serial, _)| serial),
            Some(200)
        );
        assert_eq!(history.order.len(), 1);
    }
}
