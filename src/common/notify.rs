//! Runtime-agnostic asynchronous completion notification, `Future` adapter,
//! bounded condition-variable wait, and unwind-safe continuation queue.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

#[derive(Default)]
struct NotifyState {
    seq: u64,
    waker: Option<Waker>,
}

/// Cold-path completion notifier shared between a session (or multi-store session)
/// and its asynchronous device I/O callbacks. Never touched on synchronous hits.
#[derive(Default)]
pub(crate) struct PendingNotifier {
    seq: AtomicU64,
    state: Mutex<NotifyState>,
    cvar: Condvar,
}

impl PendingNotifier {
    #[inline]
    pub(crate) fn seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Signals that at least one asynchronous I/O response was enqueued.
    ///
    /// Drops the internal mutex strictly before calling `Waker::wake()` so an
    /// executor waker can never deadlock on `PendingNotifier`.
    pub(crate) fn notify(&self) {
        let waker = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.seq = guard.seq.wrapping_add(1);
            self.seq.store(guard.seq, Ordering::Release);
            let w = guard.waker.take();
            self.cvar.notify_all();
            w
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Registers `waker` to be woken on the next [`Self::notify`], dropping
    /// any replaced waker outside the lock.
    pub(crate) fn register_waker(&self, waker: &Waker) {
        let displaced = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.waker.as_ref().is_some_and(|w| w.will_wake(waker)) {
                None
            } else {
                guard.waker.replace(waker.clone())
            }
        };
        drop(displaced);
    }

    /// Clears any registered waker (e.g. on `Future::drop`), dropping it outside the lock.
    pub(crate) fn clear_waker(&self) {
        let displaced = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.waker.take()
        };
        drop(displaced);
    }

    /// Blocks until `seq != seen_seq` or `timeout` elapses (`None` waits unboundedly).
    pub(crate) fn wait_timeout(&self, seen_seq: u64, timeout: Option<Duration>) {
        if timeout == Some(Duration::ZERO) || self.seq() != seen_seq {
            return;
        }
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.seq != seen_seq {
            return;
        }
        match timeout {
            Some(dur) => {
                let _ = self
                    .cvar
                    .wait_timeout(guard, dur)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            None => {
                drop(
                    self.cvar
                        .wait(guard)
                        .unwrap_or_else(PoisonError::into_inner),
                );
            }
        }
    }
}

#[doc(hidden)]
pub mod __sealed {
    use std::task::Waker;
    use std::time::Duration;

    pub trait PendingDriver {
        fn register_waker(&self, waker: &Waker);
        fn clear_waker(&self);
        fn notifier_seq(&self) -> u64;
        fn wait_notifier(&self, seen_seq: u64, timeout: Option<Duration>);
        fn step_nonblocking(&mut self) -> bool;
        fn should_yield_immediately(&self) -> bool;
        fn in_phase_barrier(&self) -> bool;
        fn has_in_flight_disk_io(&self) -> bool;
    }
}

/// Sealed marker trait implemented by thread-pinned sessions that support
/// asynchronous pending completion (`Session`, `ColdIndexSession`,
/// `ColdStoreSession`, `F2Session`).
pub trait PendingSession: __sealed::PendingDriver {}

impl<T: __sealed::PendingDriver + ?Sized> PendingSession for T {}

/// Drives `driver` until all pending operations and phase barriers complete or
/// `timeout` elapses, parking on `PendingNotifier`'s condition variable instead
/// of busy-spinning while awaiting asynchronous device I/O.
pub(crate) fn drive_pending_wait<S: __sealed::PendingDriver + ?Sized>(
    driver: &mut S,
    timeout: Option<Duration>,
) -> bool {
    let deadline = timeout.and_then(|dur| Instant::now().checked_add(dur));
    loop {
        let before_seq = driver.notifier_seq();
        if driver.step_nonblocking() {
            return true;
        }
        if timeout == Some(Duration::ZERO) {
            return false;
        }
        let remaining = match deadline {
            Some(dl) => match dl.checked_duration_since(Instant::now()) {
                Some(rem) if !rem.is_zero() => Some(rem),
                _ => return false,
            },
            None => None,
        };
        if driver.notifier_seq() != before_seq {
            continue;
        }
        if driver.should_yield_immediately() {
            std::thread::yield_now();
            continue;
        }
        if driver.in_phase_barrier() {
            let step = remaining.map_or(Duration::from_millis(1), |r| {
                r.min(Duration::from_millis(1))
            });
            driver.wait_notifier(before_seq, Some(step));
        } else if driver.has_in_flight_disk_io() {
            driver.wait_notifier(before_seq, remaining);
        } else {
            std::thread::yield_now();
        }
    }
}

/// Runtime-agnostic [`Future`] driving pending operations on any RasterKV
/// session (`Session`, `ColdIndexSession`, `ColdStoreSession`, or `F2Session`).
///
/// Registers the polling task's [`Waker`] on the session's async I/O notifier
/// before draining pending work, sleeping with zero CPU while waiting on device
/// I/O and yielding cooperatively when retries or checkpoint/grow transitions
/// are active. Dropping the future before completion clears the registered waker.
pub struct CompletePendingFuture<'s, S: PendingSession + ?Sized> {
    session: &'s mut S,
}

impl<'s, S: PendingSession + ?Sized> CompletePendingFuture<'s, S> {
    #[inline]
    pub(crate) fn new(session: &'s mut S) -> Self {
        Self { session }
    }
}

impl<S: PendingSession + ?Sized> Future for CompletePendingFuture<'_, S> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let session = &mut *this.session;
        session.register_waker(cx.waker());
        let before_seq = session.notifier_seq();
        if session.step_nonblocking() {
            session.clear_waker();
            return Poll::Ready(());
        }
        if session.notifier_seq() != before_seq
            || session.should_yield_immediately()
            || session.in_phase_barrier()
            || !session.has_in_flight_disk_io()
        {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

impl<S: PendingSession + ?Sized> Drop for CompletePendingFuture<'_, S> {
    fn drop(&mut self) {
        self.session.clear_waker();
    }
}

/// Single-threaded deferred continuation queue that preserves unexecuted
/// continuations if an earlier callback unwinds.
pub(crate) struct ContinuationQueue<C> {
    queue: Rc<RefCell<Vec<C>>>,
}

impl<C> Default for ContinuationQueue<C> {
    fn default() -> Self {
        Self {
            queue: Rc::new(RefCell::new(Vec::new())),
        }
    }
}

impl<C> Clone for ContinuationQueue<C> {
    fn clone(&self) -> Self {
        Self {
            queue: Rc::clone(&self.queue),
        }
    }
}

impl<C> ContinuationQueue<C> {
    #[inline]
    pub(crate) fn push(&self, item: C) {
        self.queue.borrow_mut().push(item);
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.queue.borrow().is_empty()
    }

    #[inline]
    pub(crate) fn clear(&self) {
        self.queue.borrow_mut().clear();
    }

    /// Takes all currently queued items and passes each to `run`, restoring any
    /// unexecuted suffix back into the queue if `run` unwinds.
    /// Returns `true` if at least one item ran.
    pub(crate) fn drain_with(&self, mut run: impl FnMut(C)) -> bool {
        let ready = std::mem::take(&mut *self.queue.borrow_mut());
        let ran = !ready.is_empty();
        if ran {
            struct RestoreReady<T> {
                queue: Rc<RefCell<Vec<T>>>,
                remaining: std::vec::IntoIter<T>,
            }
            impl<T> Drop for RestoreReady<T> {
                fn drop(&mut self) {
                    if self.remaining.len() > 0 {
                        self.queue.borrow_mut().extend(&mut self.remaining);
                    }
                }
            }
            let mut cursor = RestoreReady {
                queue: Rc::clone(&self.queue),
                remaining: ready.into_iter(),
            };
            for item in cursor.remaining.by_ref() {
                run(item);
            }
        }
        ran
    }
}
