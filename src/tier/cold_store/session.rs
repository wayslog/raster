//! Session operations and async state machine for [`ColdStore`](super::ColdStore).

use super::super::cold_index::{
    ColdIndexEntry, ColdIndexOutcome, ColdIndexResult, ColdIndexSession, ColdIndexUpdate,
};
#[cfg(feature = "stats")]
use super::contexts::ColdReadCallback;
use super::contexts::{ColdRmwRead, Mutation, Presence, Tombstone};
use crate::common::notify::{
    __sealed::PendingDriver, CompletePendingFuture, ContinuationQueue, PendingEntries,
    PendingNotifier, drive_pending_wait,
};
use crate::common::reclaim::{DiskPin, pin_log};
use crate::store::session::tier_ext::IndexHit;
use crate::store::{Session, Status};
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::kv::{DeleteContext, Key, ReadContext, RmwContext, UpsertContext, Value};
use crate::types::options::{DeleteOptions, RmwOptions};
use crate::types::record::{AlignedUninitBlock, Layout};
use std::ops::ControlFlow;
#[cfg(feature = "stats")]
use std::rc::Rc;
use std::sync::Arc;
use std::task::Waker;
use std::time::Duration;

type ColdCallback<K, V> = Box<dyn FnOnce(&mut ColdStoreSession<'_, K, V>)>;

enum Continuation<K: Key, V: Value> {
    Index(u64, ColdIndexResult),
    Callback(ColdCallback<K, V>),
}
type PendingIndexOp<K, V> = Box<dyn FnOnce(&mut ColdStoreSession<'_, K, V>, ColdIndexResult)>;

pub struct ColdStoreSession<'a, K: Key, V: Value> {
    index: ColdIndexSession<'a>,
    pub(in crate::tier) buckets: crate::index::BucketHint,
    data: Session<'a, K, V>,
    ready: ContinuationQueue<Continuation<K, V>>,
    pending_index_ops: PendingEntries<PendingIndexOp<K, V>>,
    next_index_op: u64,
    cold_data_pin: Option<DiskPin<'a>>,
    notifier: Arc<PendingNotifier>,
}

impl<'a, K: Key, V: Value> ColdStoreSession<'a, K, V> {
    pub(super) fn new(
        index: ColdIndexSession<'a>,
        data: Session<'a, K, V>,
        notifier: Arc<PendingNotifier>,
    ) -> Self {
        Self {
            buckets: index.bucket_hint(),
            index,
            data,
            ready: ContinuationQueue::default(),
            pending_index_ops: PendingEntries::new(),
            next_index_op: 0,
            cold_data_pin: None,
            notifier,
        }
    }

    pub fn guid(&self) -> Guid {
        self.data.guid()
    }

    pub(crate) fn set_notifier(&mut self, notifier: Arc<PendingNotifier>) {
        self.index.set_notifier(notifier.clone());
        self.data.set_notifier(notifier.clone());
        self.notifier = notifier;
    }

    pub(crate) fn has_in_flight_disk_io(&self) -> bool {
        self.index.has_in_flight_disk_io() || self.data.has_in_flight_disk_io()
    }

    pub(crate) fn has_queued_ready_or_retry(&self) -> bool {
        !self.ready.is_empty() || self.index.has_retry() || self.data.has_retry()
    }

    pub(crate) fn set_disk_pins(&mut self, data_pin: DiskPin<'a>, index_pin: DiskPin<'a>) {
        self.data.set_disk_pin(data_pin);
        self.index.set_disk_pin(index_pin);
        self.cold_data_pin = Some(data_pin);
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.index.pending_count() != 0
            || self.data.pending_count() != 0
            || !self.ready.is_empty()
            || !self.pending_index_ops.is_empty()
    }

    pub(crate) fn in_checkpoint(&self) -> bool {
        self.index.in_checkpoint() || self.data.in_checkpoint()
    }

    pub(crate) fn compact_index_prefix(&mut self, threads: usize) -> Result<Address, Status> {
        self.with_index(|index| index.compact_prefix(threads))
    }

    /// Looks up the chain head, then reads the matching data record.
    pub fn read<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        ctx.clear_read_result();
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats_counters().enabled().then(|| {
            Rc::new(crate::stats::ColdOpTracker::new(
                crate::stats::StatsOpKind::Read,
            ))
        });
        let status = self.read_inner(
            ctx,
            serial,
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(self.data.store().stats_counters(), false);
        }
        status
    }

    fn read_inner<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        loop {
            // Snapshot `begin` before `index.lookup` so that even if compaction
            // advances `begin` before `read_cold`, `read_from_entry` enters the
            // slow path instead of returning a premature `NotFound`.
            let hash = ctx.key_hash();
            self.buckets.prefetch(hash);
            let begin_before = self.data.store().hlog().begin.load();
            enum Completion {
                Buffered { resident: bool },
                Awaiting(u64),
            }
            let (completion, result) = {
                let _guard = self.index.epoch_scope();
                match self.index.cached_lookup(hash, serial) {
                    Some(IndexHit::Resident(result)) => (None, result),
                    Some(IndexHit::Packed(result)) => {
                        let log = self.data.store().hlog();
                        let resident = if let Ok(ColdIndexOutcome::Entry(
                            ColdIndexEntry::Published(address),
                        )) = result
                            && address >= log.head.load()
                        {
                            log.prefetch_for_read(address, Layout::<K, V>::min_io_size());
                            true
                        } else {
                            false
                        };
                        (Some(Completion::Buffered { resident }), result)
                    }
                    None => {
                        let (id, callback) = self.index_op_callback();
                        let result = self.index.lookup(hash, serial, callback);
                        let completion =
                            (result == Err(Status::Pending)).then_some(Completion::Awaiting(id));
                        (completion, result)
                    }
                }
            };
            if let Some(completion) = completion {
                #[cfg(feature = "stats")]
                if let Some(ref tracker) = tracker {
                    tracker.mark_pending(self.data.store().stats_counters());
                }
                // A resident target leaves only its logical address in the queue.
                // If it moves to disk before the callback, read_cold takes the
                // pin and restarts the lookup if compaction advanced begin.
                let needs_retry = !matches!(completion, Completion::Buffered { resident: true })
                    && self.cold_data_pin.is_some_and(|pin| {
                        let begin = &self.data.store().hlog().begin;
                        let (pinned, fresh) = pin_log(pin, begin);
                        fresh && (begin.load() != pinned || pinned != begin_before)
                    });
                let mut pending = ctx.clone();
                let mut resume = move |session: &mut ColdStoreSession<'_, K, V>, result| {
                    let outcome = if needs_retry {
                        ControlFlow::Continue(())
                    } else {
                        Self::read_index_result(
                            &mut session.data,
                            &mut pending,
                            result,
                            begin_before,
                            #[cfg(feature = "stats")]
                            &session.ready,
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        )
                    };
                    let status = match outcome {
                        ControlFlow::Break(status) => status,
                        ControlFlow::Continue(()) => session.read_inner(
                            &mut pending,
                            serial,
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        ),
                    };
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = tracker {
                            tracker.finish(session.data.store().stats_counters(), false);
                        }
                        pending.on_complete(status);
                    }
                };
                if let Completion::Awaiting(id) = completion {
                    self.pending_index_ops.insert(id, Box::new(resume));
                } else {
                    // The copied index entry needs one deferred callback, but
                    // no completion ID or pending table slot.
                    self.ready
                        .push(Continuation::Callback(Box::new(move |session| {
                            resume(session, result)
                        })));
                }
                return Status::Pending;
            }
            match Self::read_index_result(
                &mut self.data,
                ctx,
                result,
                begin_before,
                #[cfg(feature = "stats")]
                &self.ready,
                #[cfg(feature = "stats")]
                tracker.clone(),
            ) {
                ControlFlow::Break(status) => return status,
                ControlFlow::Continue(()) => continue,
            }
        }
    }

    #[inline]
    fn read_index_result<C>(
        data: &mut Session<'_, K, V>,
        ctx: &mut C,
        result: ColdIndexResult,
        begin: Address,
        #[cfg(feature = "stats")] ready: &ContinuationQueue<Continuation<K, V>>,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status>
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        match result {
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(entry))) => {
                let _guard = data.epoch_scope();
                #[cfg(feature = "stats")]
                {
                    if let Some(tracker) = tracker {
                        let ready = ready.clone();
                        let cb_tracker = tracker.clone();
                        let mut probe = ColdReadCallback {
                            ctx: Some(ctx.clone()),
                            complete: move |mut pending: C, status| {
                                let cb_tracker = cb_tracker.clone();
                                ready.push(Continuation::Callback(Box::new(move |session| {
                                    cb_tracker.finish(session.data.store().stats_counters(), false);
                                    pending.on_complete(status);
                                })));
                            },
                        };
                        let flow = data.read_cold(&mut probe, entry, begin, Some(tracker));
                        if !matches!(flow, ControlFlow::Break(Status::Pending)) {
                            *ctx = probe.ctx.take().expect("synchronous cold read");
                        }
                        flow
                    } else {
                        data.read_cold(ctx, entry, begin, None)
                    }
                }
                #[cfg(not(feature = "stats"))]
                {
                    data.read_cold(ctx, entry, begin)
                }
            }
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Empty | ColdIndexEntry::Reserved)) => {
                ControlFlow::Break(Status::NotFound)
            }
            Ok(ColdIndexOutcome::Conflict(_)) => unreachable!("lookup does not update the index"),
            Err(status) => ControlFlow::Break(status),
        }
    }

    /// Appends a record and conditionally publishes its address in the cold index.
    pub fn upsert<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        ctx.clear_write_status();
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats_counters().enabled().then(|| {
            Rc::new(crate::stats::ColdOpTracker::new(
                crate::stats::StatsOpKind::Upsert,
            ))
        });
        let status = self.mutate_inner(
            ctx,
            serial,
            Mutation::Upsert,
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(self.data.store().stats_counters(), false);
        }
        status
    }

    /// Reads the current value (if any), appends the modified value, and publishes
    /// it via `ColdIndex` CAS. Retries automatically on concurrent slot updates.
    pub fn rmw<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        self.rmw_with_options(ctx, serial, RmwOptions::default())
    }

    /// Like [`ColdStoreSession::rmw`], honoring [`RmwOptions::create_if_not_exists`].
    pub fn rmw_with_options<C>(&mut self, ctx: &mut C, serial: u64, options: RmwOptions) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        ctx.clear_write_status();
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats_counters().enabled().then(|| {
            Rc::new(crate::stats::ColdOpTracker::new(
                crate::stats::StatsOpKind::Rmw,
            ))
        });
        let status = self.rmw_with_options_inner(
            ctx,
            serial,
            options,
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(self.data.store().stats_counters(), false);
        }
        status
    }

    fn rmw_with_options_inner<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        options: RmwOptions,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let begin_before = self.data.store().hlog().begin.load();
        let ready = self.ready.clone();
        let mut pending = ctx.clone();
        #[cfg(feature = "stats")]
        let cb_tracker = tracker.clone();
        let result = self.with_index(|index| {
            index.lookup(ctx.key_hash(), serial, move |result| {
                ready.push(Continuation::Callback(Box::new(move |session| {
                    let status = session.rmw_after_index(
                        &mut pending,
                        serial,
                        options,
                        begin_before,
                        result,
                        #[cfg(feature = "stats")]
                        cb_tracker.clone(),
                    );
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = cb_tracker {
                            tracker.finish(session.data.store().stats_counters(), false);
                        }
                        pending.on_complete(status);
                    }
                })));
            })
        });
        self.rmw_after_index(
            ctx,
            serial,
            options,
            begin_before,
            result,
            #[cfg(feature = "stats")]
            tracker,
        )
    }

    fn rmw_after_index<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        options: RmwOptions,
        mut begin_before: Address,
        mut result: ColdIndexResult,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        loop {
            let expected = match result {
                Ok(ColdIndexOutcome::Entry(entry) | ColdIndexOutcome::Conflict(entry)) => entry,
                Err(Status::Pending) => {
                    #[cfg(feature = "stats")]
                    if let Some(ref tracker) = tracker {
                        tracker.mark_pending(self.data.store().stats_counters());
                    }
                    return Status::Pending;
                }
                Err(status) => return status,
            };
            match expected {
                ColdIndexEntry::Empty | ColdIndexEntry::Reserved => {
                    if !options.create_if_not_exists {
                        return Status::NotFound;
                    }
                    // SAFETY: `None` carries no pointer.
                    match unsafe {
                        self.publish_rmw_record(
                            ctx,
                            expected,
                            None,
                            serial,
                            options,
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        )
                    } {
                        ControlFlow::Continue(observed) => {
                            begin_before = self.data.store().hlog().begin.load();
                            result = Ok(ColdIndexOutcome::Conflict(observed));
                        }
                        ControlFlow::Break(status) => return status,
                    }
                }
                ColdIndexEntry::Published(head) => {
                    let ready = self.ready.clone();
                    #[cfg(feature = "stats")]
                    let cb_tracker = tracker.clone();
                    let mut read = ColdRmwRead {
                        ctx: ctx.clone(),
                        words: Vec::new(),
                        complete: move |ctx: &mut C, mut words: Vec<AlignedUninitBlock>, status| {
                            let mut pending = ctx.clone();
                            #[cfg(feature = "stats")]
                            let cb_tracker = cb_tracker.clone();
                            ready.push(Continuation::Callback(Box::new(move |session| {
                                let status = session.rmw_after_read(
                                    &mut pending,
                                    expected,
                                    serial,
                                    options,
                                    status,
                                    &mut words,
                                    #[cfg(feature = "stats")]
                                    cb_tracker.clone(),
                                );
                                if status != Status::Pending {
                                    #[cfg(feature = "stats")]
                                    if let Some(ref tracker) = cb_tracker {
                                        tracker
                                            .finish(session.data.store().stats_counters(), false);
                                    }
                                    pending.on_complete(status);
                                }
                            })));
                        },
                    };
                    let read_flow = self.with_data(|data| {
                        data.read_cold(
                            &mut read,
                            head,
                            begin_before,
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        )
                    });
                    match read_flow {
                        ControlFlow::Continue(()) => {
                            return self.rmw_with_options_inner(
                                ctx,
                                serial,
                                options,
                                #[cfg(feature = "stats")]
                                tracker,
                            );
                        }
                        ControlFlow::Break(Status::Pending) => return Status::Pending,
                        ControlFlow::Break(status) => {
                            match self.rmw_finish_read(
                                ctx,
                                expected,
                                serial,
                                options,
                                status,
                                &mut read.words,
                                #[cfg(feature = "stats")]
                                tracker.clone(),
                            ) {
                                ControlFlow::Continue(observed) => {
                                    begin_before = self.data.store().hlog().begin.load();
                                    result = Ok(ColdIndexOutcome::Conflict(observed));
                                }
                                ControlFlow::Break(final_status) => return final_status,
                            }
                        }
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rmw_after_read<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        serial: u64,
        options: RmwOptions,
        status: Status,
        words: &mut [AlignedUninitBlock],
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        match self.rmw_finish_read(
            ctx,
            expected,
            serial,
            options,
            status,
            words,
            #[cfg(feature = "stats")]
            tracker.clone(),
        ) {
            ControlFlow::Break(status) => status,
            ControlFlow::Continue(observed) => {
                let begin = self.data.store().hlog().begin.load();
                self.rmw_after_index(
                    ctx,
                    serial,
                    options,
                    begin,
                    Ok(ColdIndexOutcome::Conflict(observed)),
                    #[cfg(feature = "stats")]
                    tracker,
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rmw_finish_read<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        serial: u64,
        options: RmwOptions,
        status: Status,
        words: &mut [AlignedUninitBlock],
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status, ColdIndexEntry>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        match status {
            Status::Ok => {
                let value = words.as_mut_ptr().cast::<V>() as *const V;
                // SAFETY: A successful cold read copied a complete `V` into
                // 64-byte-aligned mutable storage (`as_mut_ptr()` preserves
                // provenance for `V` with `UnsafeCell` and inline tails) that
                // lives through the append.
                unsafe {
                    self.publish_rmw_record(
                        ctx,
                        expected,
                        Some(value),
                        serial,
                        options,
                        #[cfg(feature = "stats")]
                        tracker,
                    )
                }
            }
            Status::NotFound => {
                if !options.create_if_not_exists {
                    ControlFlow::Break(Status::NotFound)
                } else {
                    // SAFETY: `None` carries no pointer.
                    unsafe {
                        self.publish_rmw_record(
                            ctx,
                            expected,
                            None,
                            serial,
                            options,
                            #[cfg(feature = "stats")]
                            tracker,
                        )
                    }
                }
            }
            other => ControlFlow::Break(other),
        }
    }

    unsafe fn publish_rmw_record<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        source: Option<*const V>,
        serial: u64,
        options: RmwOptions,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status, ColdIndexEntry>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let previous = match expected {
            ColdIndexEntry::Published(address) => address,
            ColdIndexEntry::Empty | ColdIndexEntry::Reserved => Address::INVALID,
        };
        // SAFETY: caller upholds `source` validity through this append.
        let address = match self
            .with_data(|data| unsafe { data.append_cold_rmw_record(ctx, previous, source) })
        {
            Ok(address) => address,
            Err(status) => return ControlFlow::Break(status),
        };
        let ready = self.ready.clone();
        let mut pending = ctx.clone();
        #[cfg(feature = "stats")]
        let cb_tracker = tracker.clone();
        let result = self.with_index(|index| {
            index.update(
                ctx.key_hash(),
                ColdIndexUpdate::CompareExchange { expected, address },
                serial,
                move |result| {
                    ready.push(Continuation::Callback(Box::new(move |session| {
                        let status = match session.finish_publication(
                            address,
                            result,
                            #[cfg(feature = "stats")]
                            cb_tracker.as_deref(),
                        ) {
                            ControlFlow::Continue(observed) => {
                                let begin = session.data.store().hlog().begin.load();
                                session.rmw_after_index(
                                    &mut pending,
                                    serial,
                                    options,
                                    begin,
                                    Ok(ColdIndexOutcome::Conflict(observed)),
                                    #[cfg(feature = "stats")]
                                    cb_tracker.clone(),
                                )
                            }
                            ControlFlow::Break(status) => status,
                        };
                        if status != Status::Pending {
                            #[cfg(feature = "stats")]
                            if let Some(ref tracker) = cb_tracker {
                                tracker.finish(session.data.store().stats_counters(), false);
                            }
                            pending.on_complete(status);
                        }
                    })));
                },
            )
        });
        if result == Err(Status::Pending) {
            #[cfg(feature = "stats")]
            if let Some(ref tracker) = tracker {
                tracker.mark_pending(self.data.store().stats_counters());
            }
            return ControlFlow::Break(Status::Pending);
        }
        self.finish_publication(
            address,
            result,
            #[cfg(feature = "stats")]
            tracker.as_deref(),
        )
    }

    pub fn delete<C>(&mut self, ctx: &C, serial: u64, options: DeleteOptions) -> Status
    where
        C: DeleteContext<K> + Clone + 'static,
    {
        ctx.clear_write_status();
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats_counters().enabled().then(|| {
            Rc::new(crate::stats::ColdOpTracker::new(
                crate::stats::StatsOpKind::Delete,
            ))
        });
        let status = self.mutate_inner(
            &mut Tombstone(ctx.clone()),
            serial,
            Mutation::Delete {
                force: options.force_tombstone,
            },
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(self.data.store().stats_counters(), false);
        }
        status
    }

    /// Observes the slot used by `conditional_insert`. The returned head may
    /// belong to a different key that shares the slot.
    pub fn lookup_head<F>(&mut self, hash: u64, serial: u64, complete: F) -> ColdIndexResult
    where
        F: FnOnce(ColdIndexResult) + Clone + 'static,
    {
        self.with_index(|index| index.lookup(hash, serial, complete))
    }

    /// Publishes a new record only if the slot still holds the caller's
    /// snapshot. A competing update returns `Status::Aborted`.
    pub fn conditional_insert<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        serial: u64,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        ctx.clear_write_status();
        self.copy_if_head(ctx, expected, false, serial)
    }

    pub(crate) fn copy_if_head<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        tombstone: bool,
        serial: u64,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats_counters().enabled().then(|| {
            Rc::new(crate::stats::ColdOpTracker::new(
                crate::stats::StatsOpKind::ConditionalInsert,
            ))
        });
        let status = self.apply_mutation(
            ctx,
            Mutation::Conditional {
                expected,
                tombstone,
            },
            serial,
            Ok(ColdIndexOutcome::Entry(expected)),
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(self.data.store().stats_counters(), status == Status::Ok);
        }
        status
    }

    pub(crate) fn data_session(&self) -> &Session<'_, K, V> {
        &self.data
    }

    fn resume_ready(&mut self, action: Continuation<K, V>) {
        match action {
            Continuation::Index(id, result) => {
                if let Some(op) = self.pending_index_ops.remove(id) {
                    op(self, result);
                }
            }
            Continuation::Callback(resume) => resume(self),
        }
    }

    fn index_op_callback(&mut self) -> (u64, impl FnOnce(ColdIndexResult) + Clone + 'static) {
        let op_id = self.next_index_op;
        self.next_index_op = self.next_index_op.wrapping_add(1);
        let ready = self.ready.clone();
        let callback = move |result| {
            ready.push(Continuation::Index(op_id, result));
        };
        (op_id, callback)
    }

    fn mutate_inner<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        mutation: Mutation,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        let (op_id, callback) = self.index_op_callback();
        let result = self.with_index(|index| index.lookup(ctx.key_hash(), serial, callback));
        if result == Err(Status::Pending) {
            #[cfg(feature = "stats")]
            if let Some(ref tracker) = tracker {
                tracker.mark_pending(self.data.store().stats_counters());
            }
            let mut pending = ctx.clone();
            self.pending_index_ops.insert(
                op_id,
                Box::new(move |session, result| {
                    let status = session.apply_mutation(
                        &mut pending,
                        mutation,
                        serial,
                        result,
                        #[cfg(feature = "stats")]
                        tracker.clone(),
                    );
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = tracker {
                            tracker.finish(session.data.store().stats_counters(), false);
                        }
                        pending.on_complete(status);
                    }
                }),
            );
            return Status::Pending;
        }
        self.apply_mutation(
            ctx,
            mutation,
            serial,
            result,
            #[cfg(feature = "stats")]
            tracker,
        )
    }

    fn apply_mutation<C>(
        &mut self,
        ctx: &mut C,
        mutation: Mutation,
        serial: u64,
        mut result: ColdIndexResult,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        loop {
            let expected = match result {
                Ok(ColdIndexOutcome::Entry(entry) | ColdIndexOutcome::Conflict(entry)) => entry,
                Err(status) => return status,
            };
            if let Mutation::Conditional {
                expected: snapshot, ..
            } = mutation
            {
                if expected != snapshot {
                    return Status::Aborted;
                }
                if let ColdIndexEntry::Published(address) = snapshot {
                    let log = self.data.store().hlog();
                    if address < Address::new(0, crate::log::FIRST_VALID_OFFSET)
                        || !log.valid_record_boundary(address)
                    {
                        return Status::InvalidArgument;
                    }
                    if address >= log.tail() {
                        return Status::Aborted;
                    }
                }
            }
            if let Mutation::Delete { force: false } = mutation {
                let status = self.check_delete_target(
                    ctx,
                    expected,
                    serial,
                    #[cfg(feature = "stats")]
                    tracker.clone(),
                );
                if status != Status::Ok {
                    return status;
                }
            }
            result = match self.publish_record(
                ctx,
                mutation,
                expected,
                serial,
                #[cfg(feature = "stats")]
                tracker.clone(),
            ) {
                ControlFlow::Continue(observed) => Ok(ColdIndexOutcome::Conflict(observed)),
                ControlFlow::Break(status) => return status,
            };
        }
    }

    fn check_delete_target<C>(
        &mut self,
        ctx: &C,
        expected: ColdIndexEntry,
        serial: u64,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        let ColdIndexEntry::Published(address) = expected else {
            return Status::NotFound;
        };
        let ready = self.ready.clone();
        #[cfg(feature = "stats")]
        let cb_tracker = tracker.clone();
        let mut probe = Presence {
            ctx: ctx.clone(),
            complete: move |ctx: &mut C, status| {
                let mut pending = ctx.clone();
                #[cfg(feature = "stats")]
                let cb_tracker = cb_tracker.clone();
                ready.push(Continuation::Callback(Box::new(move |session| {
                    let status = if status == Status::Ok {
                        let mutation = Mutation::Delete { force: false };
                        match session.publish_record(
                            &mut pending,
                            mutation,
                            expected,
                            serial,
                            #[cfg(feature = "stats")]
                            cb_tracker.clone(),
                        ) {
                            ControlFlow::Continue(entry) => session.apply_mutation(
                                &mut pending,
                                mutation,
                                serial,
                                Ok(ColdIndexOutcome::Conflict(entry)),
                                #[cfg(feature = "stats")]
                                cb_tracker.clone(),
                            ),
                            ControlFlow::Break(status) => status,
                        }
                    } else {
                        status
                    };
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = cb_tracker {
                            tracker.finish(session.data.store().stats_counters(), false);
                        }
                        pending.on_complete(status);
                    }
                })));
            },
        };
        self.with_data(|data| {
            let begin = data.store().hlog().begin.load();
            match data.read_cold(
                &mut probe,
                address,
                begin,
                #[cfg(feature = "stats")]
                tracker,
            ) {
                ControlFlow::Break(status) => status,
                ControlFlow::Continue(()) => {
                    unreachable!("check_delete_target is not used with F2 disk pins")
                }
            }
        })
    }

    fn publish_record<C>(
        &mut self,
        ctx: &mut C,
        mutation: Mutation,
        expected: ColdIndexEntry,
        serial: u64,
        #[cfg(feature = "stats")] tracker: Option<Rc<crate::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status, ColdIndexEntry>
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        let previous = match expected {
            ColdIndexEntry::Published(address) => address,
            ColdIndexEntry::Empty | ColdIndexEntry::Reserved => Address::INVALID,
        };
        let tombstone = matches!(
            mutation,
            Mutation::Delete { .. }
                | Mutation::Conditional {
                    tombstone: true,
                    ..
                }
        );
        let address = match self.with_data(|data| data.append_cold_record(ctx, previous, tombstone))
        {
            Ok(address) => address,
            Err(status) => return ControlFlow::Break(status),
        };
        let (op_id, callback) = self.index_op_callback();
        let result = self.with_index(|index| {
            index.update(
                ctx.key_hash(),
                ColdIndexUpdate::CompareExchange { expected, address },
                serial,
                callback,
            )
        });
        if result == Err(Status::Pending) {
            #[cfg(feature = "stats")]
            if let Some(ref tracker) = tracker {
                tracker.mark_pending(self.data.store().stats_counters());
            }
            let mut pending = ctx.clone();
            self.pending_index_ops.insert(
                op_id,
                Box::new(move |session, result| {
                    let status = match session.finish_publication(
                        address,
                        result,
                        #[cfg(feature = "stats")]
                        tracker.as_deref(),
                    ) {
                        ControlFlow::Continue(observed) => session.apply_mutation(
                            &mut pending,
                            mutation,
                            serial,
                            Ok(ColdIndexOutcome::Conflict(observed)),
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        ),
                        ControlFlow::Break(status) => status,
                    };
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = tracker {
                            let copied = matches!(mutation, Mutation::Conditional { .. })
                                && status == Status::Ok;
                            tracker.finish(session.data.store().stats_counters(), copied);
                        }
                        pending.on_complete(status);
                    }
                }),
            );
            return ControlFlow::Break(Status::Pending);
        }
        self.finish_publication(
            address,
            result,
            #[cfg(feature = "stats")]
            tracker.as_deref(),
        )
    }

    fn finish_publication(
        &mut self,
        address: Address,
        result: ColdIndexResult,
        #[cfg(feature = "stats")] tracker: Option<&crate::stats::ColdOpTracker>,
    ) -> ControlFlow<Status, ColdIndexEntry> {
        match result {
            Ok(ColdIndexOutcome::Entry(_)) => ControlFlow::Break(Status::Ok),
            Err(Status::Pending) => ControlFlow::Break(Status::Pending),
            Ok(ColdIndexOutcome::Conflict(entry)) => {
                self.with_data(|data| data.invalidate_cold_append(address));
                #[cfg(feature = "stats")]
                if let Some(tracker) = tracker {
                    tracker.record_invalidation();
                }
                ControlFlow::Continue(entry)
            }
            Err(status) => {
                self.with_data(|data| data.invalidate_cold_append(address));
                #[cfg(feature = "stats")]
                if let Some(tracker) = tracker {
                    tracker.record_invalidation();
                }
                ControlFlow::Break(status)
            }
        }
    }

    // Each nested session is parked while the other may wait for a page.
    // Pending operations retain owned state and log addresses between calls.
    fn with_index<T>(&mut self, operation: impl FnOnce(&mut ColdIndexSession<'_>) -> T) -> T {
        let _guard = self.index.epoch_scope();
        operation(&mut self.index)
    }

    fn with_data<T>(&mut self, operation: impl FnOnce(&mut Session<'_, K, V>) -> T) -> T {
        let _guard = self.data.epoch_scope();
        operation(&mut self.data)
    }

    pub fn refresh(&mut self) {
        self.with_index(|index| index.refresh());
        self.with_data(|data| data.refresh());
    }

    pub fn complete_pending(&mut self, wait: bool) -> bool {
        const MAX_SPIN_ITERS: u32 = 32;
        let mut spins = 0u32;
        loop {
            let index_before = self.index.pending_count();
            let data_before = self.data.pending_count();
            let index_done = self.index.idle_while_parked()
                || self.with_index(|index| index.complete_pending(false));
            let ran_ready = self
                .ready
                .clone()
                .drain_with(|action| self.resume_ready(action));
            let data_done = self.data.idle_while_parked()
                || self.with_data(|data| data.complete_pending(false));
            if index_done
                && self.index.pending_count() == 0
                && data_done
                && self.data.pending_count() == 0
                && self.ready.is_empty()
                && self.pending_index_ops.is_empty()
            {
                return true;
            }
            if !wait {
                return false;
            }
            let progressed = ran_ready
                || self.index.pending_count() != index_before
                || self.data.pending_count() != data_before
                || !self.ready.is_empty();
            if progressed {
                spins = 0;
            } else if spins < MAX_SPIN_ITERS {
                spins += 1;
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }

    /// Non-busy-spin bounded wait for pending cold-store operations.
    ///
    /// Returns `true` when all pending operations finish and both layers are at
    /// `Phase::Rest`; returns `false` if `timeout` elapses first.
    pub fn complete_pending_wait(&mut self, timeout: Option<Duration>) -> bool {
        drive_pending_wait(self, timeout)
    }

    /// Runtime-agnostic [`std::future::Future`] driving pending cold-store operations via
    /// [`std::task::Waker`] notifications from async device I/O callbacks.
    pub fn complete_pending_future(&mut self) -> CompletePendingFuture<'_, Self> {
        CompletePendingFuture::new(self)
    }
}

impl<K: Key, V: Value> Drop for ColdStoreSession<'_, K, V> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.ready.clear();
            drop(self.pending_index_ops.drain());
        } else {
            self.complete_pending(true);
        }
    }
}

impl<K: Key, V: Value> PendingDriver for ColdStoreSession<'_, K, V> {
    fn register_waker(&self, waker: &Waker) {
        self.notifier.register_waker(waker);
    }

    fn clear_waker(&self) {
        self.notifier.clear_waker();
    }

    fn notifier_seq(&self) -> u64 {
        self.notifier.seq()
    }

    fn wait_notifier(&self, seen_seq: u64, timeout: Option<Duration>) {
        self.notifier.wait_timeout(seen_seq, timeout);
    }

    fn step_nonblocking(&mut self) -> bool {
        self.complete_pending(false)
    }

    fn should_yield_immediately(&self) -> bool {
        self.has_queued_ready_or_retry()
    }

    fn in_phase_barrier(&self) -> bool {
        self.in_checkpoint()
    }

    fn has_in_flight_disk_io(&self) -> bool {
        ColdStoreSession::has_in_flight_disk_io(self)
    }
}
