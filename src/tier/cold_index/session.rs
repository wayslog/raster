//! Session wrapper for [`ColdIndex`](super::ColdIndex).

#[cfg(feature = "stats")]
use super::chunk::ColdIndexOutcome;
use super::chunk::{
    Change, Chunk, ChunkKey, ColdIndexEntry, ColdIndexResult, ColdIndexUpdate, Request,
    slot_for_hash,
};
use crate::common::notify::{__sealed::PendingDriver, CompletePendingFuture, PendingNotifier};
use crate::common::reclaim::DiskPin;
use crate::store::session::tier_ext::IndexHit;
use crate::store::{Session, Status};
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::kv::ReadContext;
use crate::types::options::RmwOptions;

pub struct ColdIndexSession<'a> {
    pub(super) session: Session<'a, ChunkKey, Chunk>,
    pub(super) mask: u64,
    #[cfg(feature = "stats")]
    pub(super) stats: std::sync::Arc<crate::stats::IndexOpCounters>,
}

impl PendingDriver for ColdIndexSession<'_> {
    fn register_waker(&self, waker: &std::task::Waker) {
        PendingDriver::register_waker(&self.session, waker);
    }

    fn clear_waker(&self) {
        PendingDriver::clear_waker(&self.session);
    }

    fn notifier_seq(&self) -> u64 {
        PendingDriver::notifier_seq(&self.session)
    }

    fn wait_notifier(&self, seen_seq: u64, timeout: Option<std::time::Duration>) {
        PendingDriver::wait_notifier(&self.session, seen_seq, timeout);
    }

    fn step_nonblocking(&mut self) -> bool {
        PendingDriver::step_nonblocking(&mut self.session)
    }

    fn should_yield_immediately(&self) -> bool {
        PendingDriver::should_yield_immediately(&self.session)
    }

    fn in_phase_barrier(&self) -> bool {
        PendingDriver::in_phase_barrier(&self.session)
    }

    fn has_in_flight_disk_io(&self) -> bool {
        PendingDriver::has_in_flight_disk_io(&self.session)
    }
}

impl<'a> ColdIndexSession<'a> {
    pub fn guid(&self) -> Guid {
        self.session.guid()
    }

    pub fn refresh(&mut self) {
        self.session.refresh();
    }

    pub(crate) fn park_epoch(&self) {
        self.session.park_epoch();
    }

    pub(in crate::tier) fn bucket_hint(&self) -> crate::index::BucketHint {
        self.session.bucket_hint()
    }

    #[inline]
    pub(crate) fn epoch_scope(&self) -> crate::common::epoch::EpochGuard<'a> {
        self.session.epoch_scope()
    }

    pub(crate) fn pending_count(&self) -> usize {
        self.session.pending_count()
    }

    pub(in crate::tier) fn idle_while_parked(&self) -> bool {
        self.session.idle_while_parked()
    }

    pub(crate) fn in_checkpoint(&self) -> bool {
        self.session.in_checkpoint()
    }

    pub(crate) fn set_disk_pin(&mut self, pin: DiskPin<'a>) {
        self.session.set_disk_pin(pin);
    }

    pub(crate) fn set_notifier(&mut self, notifier: std::sync::Arc<PendingNotifier>) {
        self.session.set_notifier(notifier);
    }

    pub(crate) fn has_in_flight_disk_io(&self) -> bool {
        self.session.has_in_flight_disk_io()
    }

    pub(crate) fn has_retry(&self) -> bool {
        self.session.has_retry()
    }

    /// Compacts `[begin, safe_head)` of the cold index log, advances `begin`,
    /// and reclaims inner hash table entries below the new boundary.
    ///
    /// Callers must hold an active (unparked) epoch scope on this session.
    pub(crate) fn compact_prefix(&mut self, threads: usize) -> Result<Address, Status> {
        self.session.compact_prefix_and_gc_index(threads)
    }

    pub fn complete_pending(&mut self, wait: bool) -> bool {
        self.session.complete_pending(wait)
    }

    /// Non-busy-spin bounded wait for pending cold-index operations.
    pub fn complete_pending_wait(&mut self, timeout: Option<std::time::Duration>) -> bool {
        self.session.complete_pending_wait(timeout)
    }

    /// Runtime-agnostic `Future` driving pending cold-index operations via `Waker`.
    pub fn complete_pending_future(&mut self) -> CompletePendingFuture<'_, Self> {
        CompletePendingFuture::new(self)
    }

    /// Try a complete in-memory lookup before building an asynchronous request.
    #[inline(always)]
    pub(in crate::tier) fn cached_lookup(
        &mut self,
        hash: u64,
        serial: u64,
    ) -> Option<IndexHit<ColdIndexResult>> {
        #[cfg(feature = "stats")]
        if self.stats.enabled() {
            return None;
        }
        let mut probe = Request::new(hash, self.mask, Change::Read, |_| {
            unreachable!("cache probe cannot suspend")
        });
        let slot = slot_for_hash(hash);
        Some(
            match self.session.read_index_head(&mut probe, slot, serial)? {
                IndexHit::Resident(()) => IndexHit::Resident(probe.read_result()),
                IndexHit::Packed(word) => IndexHit::Packed(
                    ColdIndexEntry::decode_for_slot(word, slot)
                        .map(super::chunk::ColdIndexOutcome::Entry),
                ),
            },
        )
    }

    /// Returns the outcome immediately or calls `complete` once after Pending.
    pub fn lookup<F>(&mut self, hash: u64, serial: u64, complete: F) -> ColdIndexResult
    where
        F: FnOnce(ColdIndexResult) + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.stats.enabled().then(|| self.stats.clone());
        #[cfg(feature = "stats")]
        if let Some(ref s) = tracker {
            s.record_find_call();
        }
        #[cfg(feature = "stats")]
        let complete = {
            let tracker = tracker.clone();
            move |res: ColdIndexResult| {
                if let Some(ref s) = tracker
                    && matches!(
                        res,
                        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(_)))
                    )
                {
                    s.record_find_success();
                }
                complete(res);
            }
        };
        let mut request = Request::new(hash, self.mask, Change::Read, complete);
        let status = self.session.read_configured::<false, true, false, _, _>(
            &mut request,
            serial,
            None,
            ReadContext::on_complete,
        );
        let res = request.result(status);
        #[cfg(feature = "stats")]
        if let Some(ref s) = tracker
            && matches!(
                res,
                Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(_)))
            )
        {
            s.record_find_success();
        }
        res
    }

    /// Uses the same completion contract as lookup. A CAS conflict returns
    /// the entry observed by the update.
    pub fn update<F>(
        &mut self,
        hash: u64,
        update: ColdIndexUpdate,
        serial: u64,
        complete: F,
    ) -> ColdIndexResult
    where
        F: FnOnce(ColdIndexResult) + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.stats.enabled().then(|| self.stats.clone());
        let slot = slot_for_hash(hash);
        let change = match update {
            ColdIndexUpdate::Reserve => Change::Reserve,
            ColdIndexUpdate::CompareExchange { expected, address } => Change::CompareExchange {
                expected: expected.word_for_slot(slot)?,
                desired: ColdIndexEntry::Published(address).word_for_slot(slot)?,
            },
            ColdIndexUpdate::Set(Address::INVALID) => {
                Change::Set(ColdIndexEntry::Reserved.word_for_slot(slot)?)
            }
            ColdIndexUpdate::Set(address) => {
                Change::Set(ColdIndexEntry::Published(address).word_for_slot(slot)?)
            }
        };
        #[cfg(feature = "stats")]
        let is_cas = matches!(change, Change::CompareExchange { .. });
        #[cfg(feature = "stats")]
        if let Some(ref s) = tracker {
            match update {
                ColdIndexUpdate::Reserve => s.record_find_or_create_unchecked(),
                ColdIndexUpdate::CompareExchange { .. } => s.record_try_update_call(),
                ColdIndexUpdate::Set(_) => s.record_update_unchecked(),
            }
        }
        #[cfg(feature = "stats")]
        let complete = {
            let tracker = tracker.clone();
            move |res: ColdIndexResult| {
                if is_cas
                    && let Some(ref s) = tracker
                    && matches!(res, Ok(ColdIndexOutcome::Entry(_)))
                {
                    s.record_try_update_success();
                }
                complete(res);
            }
        };
        let create_if_not_exists =
            !matches!(change, Change::CompareExchange { expected, .. } if expected != 0);
        let mut request = Request::new(hash, self.mask, change, complete);
        let status = self.session.rmw_with_options(
            &mut request,
            serial,
            RmwOptions {
                create_if_not_exists,
            },
        );
        let res = request.result(status);
        #[cfg(feature = "stats")]
        if is_cas
            && let Some(ref s) = tracker
            && matches!(res, Ok(ColdIndexOutcome::Entry(_)))
        {
            s.record_try_update_success();
        }
        res
    }
}
