//! Zero-`unsafe` operation contexts (`BytesRead`, `BytesUpsert`, `BytesRmw`, `BytesDelete`)
//! for `SpanByteKey` paired with `SpanByte` or `AtomicSpanByte`.

use super::atomic_span::AtomicSpanByte;
use super::span::{SpanByte, SpanByteKey, checked_inline_size, write_span_key};
use crate::types::kv::{
    DeleteContext, KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot, faster_hash,
};
use crate::types::status::Status;
use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

type CompletedRead = Rc<RefCell<Option<(Status, Option<Vec<u8>>)>>>;
type UpdateFn = Arc<dyn Fn(&[u8]) -> Vec<u8>>;

/// Shared shallow-key implementation for contexts owning a `key: Vec<u8>` and `dummy_key: SpanByteKey`.
macro_rules! impl_span_key_context {
    ([$($generics:tt)*] $target:ty $(, $status:ident)?) => {
        // SAFETY: The context owns the full key bytes, keeps them stable across clones,
        // and implements all shallow-key operations without dereferencing `dummy_key`.
        unsafe impl<$($generics)*> KeyContext<SpanByteKey> for $target {
            #[inline]
            fn key(&self) -> &SpanByteKey {
                &self.dummy_key
            }

            $(
                fn clear_write_status(&self) {
                    self.$status.set(None);
                }
            )?

            #[inline]
            fn key_hash(&self) -> u64 {
                faster_hash(&self.key)
            }

            #[inline]
            fn key_size(&self) -> u32 {
                checked_inline_size(SpanByteKey::HEADER_SIZE, self.key.len(), "SpanByteKey size")
            }

            #[inline]
            unsafe fn write_key(&self, dst: *mut SpanByteKey) {
                // SAFETY: caller guarantees aligned, writable `key_size()` bytes.
                unsafe { write_span_key(&self.key, dst) };
            }

            #[inline]
            unsafe fn key_equals_ptr(&self, stored: *const SpanByteKey) -> bool {
                // SAFETY: caller guarantees a complete, aligned, initialized key.
                unsafe { SpanByteKey::as_bytes_ptr(stored) == self.key.as_slice() }
            }
        }
    };
}

/// Safe read context for [`SpanByteKey`] with [`SpanByte`] or [`AtomicSpanByte`].
pub struct BytesRead<V = SpanByte> {
    key: Vec<u8>,
    dummy_key: SpanByteKey,
    value: Option<Vec<u8>>,
    completed: CompletedRead,
    _value: PhantomData<V>,
}

impl<V> Clone for BytesRead<V> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            dummy_key: SpanByteKey::EMPTY,
            value: self.value.clone(),
            completed: Rc::clone(&self.completed),
            _value: PhantomData,
        }
    }
}

impl<V> BytesRead<V> {
    /// Creates a read context for `key`.
    ///
    /// # Panics
    /// Panics if `4 + key.len()` exceeds `u32::MAX`.
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        let key = key.into();
        let _ = checked_inline_size(SpanByteKey::HEADER_SIZE, key.len(), "SpanByteKey size");
        Self {
            key,
            dummy_key: SpanByteKey::EMPTY,
            value: None,
            completed: Rc::new(RefCell::new(None)),
            _value: PhantomData,
        }
    }

    /// The requested key bytes.
    #[inline]
    pub fn key_bytes(&self) -> &[u8] {
        &self.key
    }

    /// Value bytes populated by a **synchronous** `Status::Ok` read (`Some(&[])`
    /// for an empty stored value; `None` if not found or pending).
    #[inline]
    pub fn bytes(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Asynchronous completion result populated **only** by `on_complete` after
    /// `complete_pending` finishes a `Status::Pending` read. Returns `None` for
    /// synchronous completions.
    pub fn result(&self) -> Option<(Status, Option<Vec<u8>>)> {
        self.completed.borrow().clone()
    }

    /// Takes the asynchronous `on_complete` result (populated only for
    /// `Status::Pending` completions).
    pub fn take_result(&self) -> Option<(Status, Option<Vec<u8>>)> {
        self.completed.borrow_mut().take()
    }

    fn clear_result(&mut self) {
        self.value = None;
        self.completed.take();
    }

    fn finish_read(&mut self, status: Status) {
        let value = if status == Status::Ok {
            self.value.take()
        } else {
            self.value = None;
            None
        };
        *self.completed.borrow_mut() = Some((status, value));
    }
}

impl_span_key_context!([V] BytesRead<V>);

impl ReadContext<SpanByteKey, SpanByte> for BytesRead<SpanByte> {
    fn clear_read_result(&mut self) {
        self.clear_result();
    }

    fn get(&mut self, _: &SpanByte) {
        unreachable!("BytesRead reads via get_from_log with full-record provenance");
    }

    unsafe fn get_from_log(&mut self, value: *const SpanByte, _atomic: bool) {
        // SAFETY: caller guarantees a complete, live, aligned `SpanByte`.
        self.value = Some(unsafe { SpanByte::as_bytes_ptr(value) }.to_vec());
    }

    fn on_complete(&mut self, status: Status) {
        self.finish_read(status);
    }
}

impl ReadContext<SpanByteKey, AtomicSpanByte> for BytesRead<AtomicSpanByte> {
    fn clear_read_result(&mut self) {
        self.clear_result();
    }

    fn get(&mut self, _: &AtomicSpanByte) {
        unreachable!("BytesRead reads via get_from_log with full-record provenance");
    }

    unsafe fn get_from_log(&mut self, value: *const AtomicSpanByte, _atomic: bool) {
        // SAFETY: caller guarantees a complete, live, aligned `AtomicSpanByte`.
        self.value = Some(unsafe { AtomicSpanByte::snapshot_ptr(value) });
    }

    fn on_complete(&mut self, status: Status) {
        self.finish_read(status);
    }
}

/// Safe upsert context for [`SpanByteKey`] with [`SpanByte`] or [`AtomicSpanByte`].
pub struct BytesUpsert<V = SpanByte> {
    key: Vec<u8>,
    dummy_key: SpanByteKey,
    value: Vec<u8>,
    min_capacity: usize,
    status: Rc<Cell<Option<Status>>>,
    _value: PhantomData<V>,
}

impl<V> Clone for BytesUpsert<V> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            dummy_key: SpanByteKey::EMPTY,
            value: self.value.clone(),
            min_capacity: self.min_capacity,
            status: Rc::clone(&self.status),
            _value: PhantomData,
        }
    }
}

impl<V> BytesUpsert<V> {
    /// Asynchronous completion status populated **only** by `on_complete` when
    /// an upsert returned `Status::Pending`. Returns `None` for synchronous calls.
    pub fn status(&self) -> Option<Status> {
        self.status.get()
    }
}

impl BytesUpsert<SpanByte> {
    /// Creates an append-only upsert context for `(key, value)`.
    ///
    /// # Panics
    /// Panics if key or value inline sizes exceed `u32::MAX`.
    pub fn new(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        let key = key.into();
        let value = value.into();
        let _ = checked_inline_size(SpanByteKey::HEADER_SIZE, key.len(), "SpanByteKey size");
        let _ = checked_inline_size(SpanByte::HEADER_SIZE, value.len(), "SpanByte size");
        Self {
            key,
            dummy_key: SpanByteKey::EMPTY,
            value,
            min_capacity: 0,
            status: Rc::new(Cell::new(None)),
            _value: PhantomData,
        }
    }
}

impl BytesUpsert<AtomicSpanByte> {
    /// Creates an in-place-capable upsert context for `(key, value)`.
    ///
    /// # Panics
    /// Panics if key or value inline sizes exceed `u32::MAX`.
    pub fn new(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        let key = key.into();
        let value = value.into();
        let _ = checked_inline_size(SpanByteKey::HEADER_SIZE, key.len(), "SpanByteKey size");
        let _ = checked_inline_size(
            AtomicSpanByte::HEADER_SIZE,
            value.len(),
            "AtomicSpanByte size",
        );
        Self {
            key,
            dummy_key: SpanByteKey::EMPTY,
            value,
            min_capacity: 0,
            status: Rc::new(Cell::new(None)),
            _value: PhantomData,
        }
    }

    /// Reserves at least `capacity` payload bytes when allocating a new
    /// [`AtomicSpanByte`] record so future updates up to `capacity` bytes
    /// succeed in place.
    ///
    /// # Panics
    /// Panics if `16 + max(value.len(), capacity)` exceeds `u32::MAX`.
    pub fn with_min_capacity(mut self, capacity: usize) -> Self {
        let cap = self.value.len().max(capacity);
        let _ = checked_inline_size(AtomicSpanByte::HEADER_SIZE, cap, "AtomicSpanByte capacity");
        self.min_capacity = capacity;
        self
    }
}

impl_span_key_context!([V] BytesUpsert<V>, status);

// SAFETY: `put` initializes every byte of `value_size()`; `SpanByte` is
// append-only (`put_atomic_ptr` returns `false`).
unsafe impl UpsertContext<SpanByteKey, SpanByte> for BytesUpsert<SpanByte> {
    fn value_size(&self) -> u32 {
        checked_inline_size(SpanByte::HEADER_SIZE, self.value.len(), "SpanByte size")
    }

    fn put(&mut self, slot: ValueSlot<'_, SpanByte>) {
        SpanByte::write_into(&self.value, slot);
    }

    fn put_atomic(&mut self, _: &SpanByte) -> bool {
        false
    }

    unsafe fn put_atomic_ptr(&mut self, _: *const SpanByte) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}

// SAFETY: `put` initializes the full `16 + capacity` allocation including slack
// bytes; `put_atomic_ptr` synchronizes in-place updates via `AtomicSpanByte`'s
// seqlock and sets `REPLACED` before returning `false` on growth.
unsafe impl UpsertContext<SpanByteKey, AtomicSpanByte> for BytesUpsert<AtomicSpanByte> {
    fn value_size(&self) -> u32 {
        let cap = self.value.len().max(self.min_capacity);
        checked_inline_size(AtomicSpanByte::HEADER_SIZE, cap, "AtomicSpanByte size")
    }

    fn put(&mut self, slot: ValueSlot<'_, AtomicSpanByte>) {
        let cap = self.value.len().max(self.min_capacity);
        AtomicSpanByte::write_into(&self.value, cap, slot);
    }

    fn put_atomic(&mut self, _: &AtomicSpanByte) -> bool {
        unreachable!("BytesUpsert updates via put_atomic_ptr with full-record provenance")
    }

    unsafe fn put_atomic_ptr(&mut self, value: *const AtomicSpanByte) -> bool {
        // SAFETY: caller guarantees a live, complete, mutable-region value.
        unsafe { AtomicSpanByte::try_update_ptr(value, &self.value) }
    }

    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}

/// Safe read-modify-write context for [`SpanByteKey`] with [`SpanByte`] or
/// [`AtomicSpanByte`].
pub struct BytesRmw<V = AtomicSpanByte> {
    key: Vec<u8>,
    dummy_key: SpanByteKey,
    initial: Vec<u8>,
    update: UpdateFn,
    min_capacity: usize,
    staged: RefCell<Option<Vec<u8>>>,
    status: Rc<Cell<Option<Status>>>,
    _value: PhantomData<V>,
}

impl<V> Clone for BytesRmw<V> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            dummy_key: SpanByteKey::EMPTY,
            initial: self.initial.clone(),
            update: Arc::clone(&self.update),
            min_capacity: self.min_capacity,
            staged: RefCell::new(None),
            status: Rc::clone(&self.status),
            _value: PhantomData,
        }
    }
}

impl<V> BytesRmw<V> {
    /// Asynchronous completion status populated **only** by `on_complete` when
    /// an RMW returned `Status::Pending`. Returns `None` for synchronous calls.
    pub fn status(&self) -> Option<Status> {
        self.status.get()
    }
}

impl BytesRmw<SpanByte> {
    /// Creates an append-only RMW context for `key`.
    ///
    /// If `key` does not exist, `initial` is written; otherwise `update`
    /// transforms the current bytes into the new value.
    ///
    /// # Panics
    /// Panics if key or initial value inline sizes exceed `u32::MAX`.
    pub fn new(
        key: impl Into<Vec<u8>>,
        initial: impl Into<Vec<u8>>,
        update: impl Fn(&[u8]) -> Vec<u8> + 'static,
    ) -> Self {
        let key = key.into();
        let initial = initial.into();
        let _ = checked_inline_size(SpanByteKey::HEADER_SIZE, key.len(), "SpanByteKey size");
        let _ = checked_inline_size(SpanByte::HEADER_SIZE, initial.len(), "SpanByte size");
        Self {
            key,
            dummy_key: SpanByteKey::EMPTY,
            initial,
            update: Arc::new(update),
            min_capacity: 0,
            staged: RefCell::new(None),
            status: Rc::new(Cell::new(None)),
            _value: PhantomData,
        }
    }
}

impl BytesRmw<AtomicSpanByte> {
    /// Creates an in-place-capable RMW context for `key`.
    ///
    /// If `key` does not exist, `initial` is written; otherwise `update`
    /// transforms the current bytes in place if they fit within capacity, or
    /// appends a new record if they grow.
    ///
    /// # Panics
    /// Panics if key or initial value inline sizes exceed `u32::MAX`.
    pub fn new(
        key: impl Into<Vec<u8>>,
        initial: impl Into<Vec<u8>>,
        update: impl Fn(&[u8]) -> Vec<u8> + 'static,
    ) -> Self {
        let key = key.into();
        let initial = initial.into();
        let _ = checked_inline_size(SpanByteKey::HEADER_SIZE, key.len(), "SpanByteKey size");
        let _ = checked_inline_size(
            AtomicSpanByte::HEADER_SIZE,
            initial.len(),
            "AtomicSpanByte size",
        );
        Self {
            key,
            dummy_key: SpanByteKey::EMPTY,
            initial,
            update: Arc::new(update),
            min_capacity: 0,
            staged: RefCell::new(None),
            status: Rc::new(Cell::new(None)),
            _value: PhantomData,
        }
    }

    /// Reserves at least `capacity` payload bytes on new allocations so future
    /// RMWs up to `capacity` bytes succeed in place.
    ///
    /// # Panics
    /// Panics if `16 + max(initial.len(), capacity)` exceeds `u32::MAX`.
    pub fn with_min_capacity(mut self, capacity: usize) -> Self {
        let cap = self.initial.len().max(capacity);
        let _ = checked_inline_size(AtomicSpanByte::HEADER_SIZE, cap, "AtomicSpanByte capacity");
        self.min_capacity = capacity;
        self
    }
}

impl_span_key_context!([V] BytesRmw<V>, status);

// SAFETY: initial and copy paths initialize every byte matching the reported
// size; `copy_value_size_ptr` always recomputes `staged` so retries never reuse
// stale outputs from an evicted source.
unsafe impl RmwContext<SpanByteKey, SpanByte> for BytesRmw<SpanByte> {
    fn initial_value_size(&self) -> u32 {
        checked_inline_size(SpanByte::HEADER_SIZE, self.initial.len(), "SpanByte size")
    }

    fn copy_value_size(&self, _: &SpanByte) -> u32 {
        unreachable!("BytesRmw sizes via copy_value_size_ptr with full-record provenance")
    }

    unsafe fn copy_value_size_ptr(&self, old: *const SpanByte) -> u32 {
        // SAFETY: caller guarantees a complete, aligned, live `SpanByte`.
        let next = (self.update)(unsafe { SpanByte::as_bytes_ptr(old) });
        let size = checked_inline_size(SpanByte::HEADER_SIZE, next.len(), "SpanByte size");
        *self.staged.borrow_mut() = Some(next);
        size
    }

    fn rmw_initial(&mut self, slot: ValueSlot<'_, SpanByte>) {
        SpanByte::write_into(&self.initial, slot);
    }

    fn rmw_copy(&mut self, _: &SpanByte, _: ValueSlot<'_, SpanByte>) {
        unreachable!("BytesRmw copies via rmw_copy_ptr with full-record provenance")
    }

    unsafe fn rmw_copy_ptr(&mut self, old: *const SpanByte, slot: ValueSlot<'_, SpanByte>) {
        let next = self.staged.borrow_mut().take().unwrap_or_else(|| {
            // SAFETY: caller guarantees a complete, aligned, live `SpanByte`.
            let bytes = unsafe { SpanByte::as_bytes_ptr(old) };
            (self.update)(bytes)
        });
        SpanByte::write_into(&next, slot);
    }

    fn rmw_atomic(&mut self, _: &SpanByte) -> bool {
        false
    }

    unsafe fn rmw_atomic_ptr(&mut self, _: *const SpanByte) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}

// SAFETY: initial and copy paths initialize the full `16 + capacity` slot;
// `rmw_atomic_ptr` uses `AtomicSpanByte`'s seqlock and sets `REPLACED` before
// returning `false` on growth; `copy_value_size_ptr` always recomputes `staged`.
unsafe impl RmwContext<SpanByteKey, AtomicSpanByte> for BytesRmw<AtomicSpanByte> {
    fn initial_value_size(&self) -> u32 {
        let cap = self.initial.len().max(self.min_capacity);
        checked_inline_size(AtomicSpanByte::HEADER_SIZE, cap, "AtomicSpanByte size")
    }

    fn copy_value_size(&self, _: &AtomicSpanByte) -> u32 {
        unreachable!("BytesRmw sizes via copy_value_size_ptr with full-record provenance")
    }

    unsafe fn copy_value_size_ptr(&self, old: *const AtomicSpanByte) -> u32 {
        // SAFETY: caller guarantees a complete, aligned, live `AtomicSpanByte`.
        let current = unsafe { AtomicSpanByte::snapshot_ptr(old) };
        let next = (self.update)(&current);
        let cap = next.len().max(self.min_capacity);
        let size = checked_inline_size(AtomicSpanByte::HEADER_SIZE, cap, "AtomicSpanByte size");
        *self.staged.borrow_mut() = Some(next);
        size
    }

    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicSpanByte>) {
        let cap = self.initial.len().max(self.min_capacity);
        AtomicSpanByte::write_into(&self.initial, cap, slot);
    }

    fn rmw_copy(&mut self, _: &AtomicSpanByte, _: ValueSlot<'_, AtomicSpanByte>) {
        unreachable!("BytesRmw copies via rmw_copy_ptr with full-record provenance")
    }

    unsafe fn rmw_copy_ptr(
        &mut self,
        old: *const AtomicSpanByte,
        slot: ValueSlot<'_, AtomicSpanByte>,
    ) {
        let next = self.staged.borrow_mut().take().unwrap_or_else(|| {
            // SAFETY: caller guarantees a complete, aligned, live `AtomicSpanByte`.
            let current = unsafe { AtomicSpanByte::snapshot_ptr(old) };
            (self.update)(&current)
        });
        let cap = next.len().max(self.min_capacity);
        AtomicSpanByte::write_into(&next, cap, slot);
    }

    fn rmw_atomic(&mut self, _: &AtomicSpanByte) -> bool {
        unreachable!("BytesRmw mutates via rmw_atomic_ptr with full-record provenance")
    }

    unsafe fn rmw_atomic_ptr(&mut self, value: *const AtomicSpanByte) -> bool {
        // SAFETY: caller guarantees a live, complete, mutable-region value.
        unsafe { AtomicSpanByte::try_rmw_ptr(value, |cur| (self.update)(cur)) }
    }

    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}

/// Safe delete context for [`SpanByteKey`].
pub struct BytesDelete {
    key: Vec<u8>,
    dummy_key: SpanByteKey,
    status: Rc<Cell<Option<Status>>>,
}

impl Clone for BytesDelete {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            dummy_key: SpanByteKey::EMPTY,
            status: Rc::clone(&self.status),
        }
    }
}

impl BytesDelete {
    /// Creates a delete context for `key`.
    ///
    /// # Panics
    /// Panics if `4 + key.len()` exceeds `u32::MAX`.
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        let key = key.into();
        let _ = checked_inline_size(SpanByteKey::HEADER_SIZE, key.len(), "SpanByteKey size");
        Self {
            key,
            dummy_key: SpanByteKey::EMPTY,
            status: Rc::new(Cell::new(None)),
        }
    }

    /// Asynchronous completion status populated **only** by `on_complete` when
    /// a delete returned `Status::Pending`. Returns `None` for synchronous calls.
    pub fn status(&self) -> Option<Status> {
        self.status.get()
    }
}

impl_span_key_context!([] BytesDelete, status);

// SAFETY: `value_size()` returns `None` (fixed value header size), which every
// `Value` implementation (including `SpanByte` and `AtomicSpanByte`) supports.
unsafe impl DeleteContext<SpanByteKey> for BytesDelete {
    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::record::AlignedCellBlock;
    use std::cell::UnsafeCell;

    fn alloc_span(bytes: &[u8]) -> Vec<AlignedCellBlock> {
        let total = SpanByte::HEADER_SIZE + bytes.len();
        let blocks = total.div_ceil(64);
        let mut buf: Vec<AlignedCellBlock> = (0..blocks)
            .map(|_| AlignedCellBlock(std::array::from_fn(|_| UnsafeCell::new(0))))
            .collect();
        let ptr = buf.as_mut_ptr().cast::<SpanByte>();
        // SAFETY: `buf` is 64-byte aligned with `total` exclusive writable bytes.
        let slot = unsafe { ValueSlot::new(ptr, total as u32) };
        SpanByte::write_into(bytes, slot);
        buf
    }

    #[test]
    fn bytes_rmw_recomputes_staged_output_on_retry_with_new_source() {
        let old1 = alloc_span(b"v1");
        let old2 = alloc_span(b"longer-v2");
        let mut rmw = BytesRmw::<SpanByte>::new(b"k", b"init", |cur| {
            let mut next = cur.to_vec();
            next.extend_from_slice(b"+");
            next
        });

        // First sizing attempt stages `v1+` (simulating an attempt whose CAS aborts).
        // SAFETY: `old1` holds a live `SpanByte`.
        let sz1 = unsafe { rmw.copy_value_size_ptr(old1.as_ptr().cast::<SpanByte>()) };
        assert_eq!(sz1 as usize, SpanByte::HEADER_SIZE + 3);

        // Retry with a newer source `old2` MUST overwrite staged output instead of reusing `v1+`.
        // SAFETY: `old2` holds a live `SpanByte`.
        let sz2 = unsafe { rmw.copy_value_size_ptr(old2.as_ptr().cast::<SpanByte>()) };
        assert_eq!(sz2 as usize, SpanByte::HEADER_SIZE + 10);

        let mut dst: Vec<AlignedCellBlock> = (0..(sz2 as usize).div_ceil(64))
            .map(|_| AlignedCellBlock(std::array::from_fn(|_| UnsafeCell::new(0))))
            .collect();
        // SAFETY: `dst` has `sz2` exclusive writable bytes.
        let slot = unsafe { ValueSlot::new(dst.as_mut_ptr().cast::<SpanByte>(), sz2) };
        // SAFETY: `old2` is live and `slot` matches `sz2`.
        unsafe { rmw.rmw_copy_ptr(old2.as_ptr().cast::<SpanByte>(), slot) };
        // SAFETY: `dst` now holds an initialized `SpanByte`.
        let actual1 = unsafe { SpanByte::as_bytes_ptr(dst.as_ptr().cast::<SpanByte>()) };
        assert_eq!(actual1, b"longer-v2+");

        // Calling `rmw_copy_ptr` directly without prior `copy_value_size_ptr` falls back cleanly.
        let mut dst2: Vec<AlignedCellBlock> = (0..(sz1 as usize).div_ceil(64))
            .map(|_| AlignedCellBlock(std::array::from_fn(|_| UnsafeCell::new(0))))
            .collect();
        // SAFETY: `dst2` has `sz1` exclusive writable bytes.
        let slot2 = unsafe { ValueSlot::new(dst2.as_mut_ptr().cast::<SpanByte>(), sz1) };
        // SAFETY: `old1` is live and `slot2` matches `sz1`.
        unsafe { rmw.rmw_copy_ptr(old1.as_ptr().cast::<SpanByte>(), slot2) };
        // SAFETY: `dst2` now holds an initialized `SpanByte`.
        let actual2 = unsafe { SpanByte::as_bytes_ptr(dst2.as_ptr().cast::<SpanByte>()) };
        assert_eq!(actual2, b"v1+");

        // Cloning clears `staged` and preserves completion status handle.
        let cloned = rmw.clone();
        assert!(cloned.staged.borrow().is_none());
        rmw.on_complete(Status::Ok);
        assert_eq!(cloned.status(), Some(Status::Ok));
    }
}
