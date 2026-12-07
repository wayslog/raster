//! Built-in safe variable-length inline byte key/value types and operation contexts.
//!
//! This module provides audited, zero-user-`unsafe` equivalents of FASTER C++'s
//! `SpanByte` for variable-length byte slices:
//!
//! - [`SpanByteKey`]: inline variable-length byte key (`4`-byte length header +
//!   inline bytes).
//! - [`SpanByte`]: immutable append-on-update inline byte value (`4`-byte length
//!   header + inline bytes). Updates and RMWs always append a new record to the
//!   tail (zero locking overhead).
//! - [`AtomicSpanByte`]: concurrent in-place updatable inline byte value
//!   (`16`-byte generation/capacity/length header + inline atomic bytes).
//!   In-place updates fit within the record's fixed `capacity` using a seqlock;
//!   larger updates mark `REPLACED` and trigger an RCU append to the tail.
//! - [`BytesRead`], [`BytesUpsert`], [`BytesRmw`], [`BytesDelete`]: safe
//!   operation contexts working with both [`crate::core::FasterKv`] and
//!   [`crate::core::F2Kv`].
//!
//! Inline variable-length types have trailing bytes stored immediately after
//! their fixed headers inside the hybrid log. Always inspect scanned records
//! via [`ScannedRecord::key_bytes`], [`ScannedRecord::value_bytes`], or
//! [`ScannedRecord::value_snapshot`] (or via the `*_ptr` unsafe helpers when
//! writing custom contexts).

use super::kv::{
    DeleteContext, Key, KeyContext, ReadContext, RmwContext, UpsertContext, Value, ValueSlot,
    faster_hash,
};
use super::scan::ScannedRecord;
use super::store::Status;
use std::cell::{Cell, RefCell};
use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering, fence};

#[inline]
fn checked_inline_size(header: usize, payload: usize, label: &str) -> u32 {
    let total = header
        .checked_add(payload)
        .unwrap_or_else(|| panic!("{label} exceeds usize::MAX"));
    u32::try_from(total).unwrap_or_else(|_| panic!("{label} exceeds u32::MAX"))
}

#[inline]
unsafe fn write_span_key(bytes: &[u8], dst: *mut SpanByteKey) {
    let len = u32::try_from(bytes.len()).expect("SpanByteKey payload exceeds u32::MAX");
    // SAFETY: caller guarantees `dst` is aligned for `SpanByteKey` and writable
    // for `4 + bytes.len()` bytes with no overlap.
    unsafe {
        dst.write(SpanByteKey { len });
        if !bytes.is_empty() {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                dst.cast::<u8>().add(SpanByteKey::HEADER_SIZE),
                bytes.len(),
            );
        }
    }
}

/// Inline variable-length byte key (`4`-byte length header followed by inline bytes).
///
/// The payload bytes live immediately after this header inside the log record.
/// Inspect scanned keys safely with [`ScannedRecord::key_bytes`] or read from
/// a complete record pointer with [`SpanByteKey::as_bytes_ptr`].
#[repr(C)]
pub struct SpanByteKey {
    len: u32,
}

const _: () = {
    assert!(size_of::<SpanByteKey>() == 4);
    assert!(align_of::<SpanByteKey>() == 4);
};

impl SpanByteKey {
    /// Fixed header size in bytes (`4`).
    pub const HEADER_SIZE: usize = size_of::<Self>();

    /// Number of inline payload bytes.
    #[inline(always)]
    pub const fn len(&self) -> usize {
        self.len as usize
    }

    /// Whether the key has zero payload bytes.
    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Reads the inline key bytes from a complete, record-aligned pointer
    /// without truncating provenance to `size_of::<Self>()`.
    ///
    /// # Safety
    /// `this` must be aligned for `SpanByteKey` and point to a complete, live,
    /// initialized `SpanByteKey` allocation of `4 + (*this).len` bytes for `'a`.
    #[inline(always)]
    pub unsafe fn as_bytes_ptr<'a>(this: *const Self) -> &'a [u8] {
        // SAFETY: caller guarantees an aligned, complete key allocation.
        unsafe {
            let len = (*this).len as usize;
            std::slice::from_raw_parts(this.cast::<u8>().add(Self::HEADER_SIZE), len)
        }
    }
}

impl fmt::Debug for SpanByteKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpanByteKey")
            .field("len", &self.len)
            .finish()
    }
}

impl PartialEq for SpanByteKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        // Safe code cannot construct a standalone `SpanByteKey` with `len > 0`;
        // comparing via `&self` must never read beyond `size_of::<Self>()` under
        // Stacked/Tree Borrows. The engine compares stored keys via `Key::eq_ptr`.
        (self.len == 0 && other.len == 0) || std::ptr::eq(self, other)
    }
}

impl Eq for SpanByteKey {}

// SAFETY: `SpanByteKey`'s fixed 4-byte `u32` header accepts every bit pattern,
// owns no heap resources, and supports bytewise relocation. `size` / `size_ptr`
// inspect only the header and use saturating addition so corrupt headers never
// panic before `Record::required_bytes` rejects them. `hash_ptr` / `eq_ptr`
// preserve full-record provenance across the inline payload.
unsafe impl Key for SpanByteKey {
    #[inline(always)]
    fn size(&self) -> u32 {
        (Self::HEADER_SIZE as u32).saturating_add(self.len)
    }

    #[inline(always)]
    fn hash(&self) -> u64 {
        faster_hash(&[])
    }

    #[inline(always)]
    unsafe fn size_ptr(this: *const Self) -> u32 {
        // SAFETY: caller guarantees an aligned, live fixed header.
        (Self::HEADER_SIZE as u32).saturating_add(unsafe { (*this).len })
    }

    #[inline(always)]
    unsafe fn hash_ptr(this: *const Self) -> u64 {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        faster_hash(unsafe { Self::as_bytes_ptr(this) })
    }

    #[inline(always)]
    unsafe fn eq_ptr(lhs: *const Self, rhs: *const Self) -> bool {
        // SAFETY: caller guarantees complete, aligned, initialized keys.
        unsafe { Self::as_bytes_ptr(lhs) == Self::as_bytes_ptr(rhs) }
    }
}

/// Immutable append-on-update inline byte value (`4`-byte length header followed
/// by inline bytes).
///
/// Updates and RMWs always append a new record to the hybrid log tail, avoiding
/// per-record synchronization overhead. Use [`AtomicSpanByte`] if you need
/// concurrent in-place updates within pre-allocated capacity.
#[repr(C)]
pub struct SpanByte {
    len: u32,
}

const _: () = {
    assert!(size_of::<SpanByte>() == 4);
    assert!(align_of::<SpanByte>() == 4);
};

impl SpanByte {
    /// Fixed header size in bytes (`4`).
    pub const HEADER_SIZE: usize = size_of::<Self>();

    /// Number of inline payload bytes.
    #[inline(always)]
    pub const fn len(&self) -> usize {
        self.len as usize
    }

    /// Whether the value has zero payload bytes.
    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Reads the inline value bytes from a complete, record-aligned pointer
    /// without truncating provenance to `size_of::<Self>()`.
    ///
    /// # Safety
    /// `this` must be aligned for `SpanByte` and point to a complete, live,
    /// initialized `SpanByte` allocation of `4 + (*this).len` bytes for `'a`.
    #[inline(always)]
    pub unsafe fn as_bytes_ptr<'a>(this: *const Self) -> &'a [u8] {
        // SAFETY: caller guarantees an aligned, complete value allocation.
        unsafe {
            let len = (*this).len as usize;
            std::slice::from_raw_parts(this.cast::<u8>().add(Self::HEADER_SIZE), len)
        }
    }

    fn write_into(bytes: &[u8], mut slot: ValueSlot<'_, Self>) {
        let required = checked_inline_size(Self::HEADER_SIZE, bytes.len(), "SpanByte value size");
        assert_eq!(
            slot.len(),
            required,
            "SpanByte slot length mismatch: expected {required}, got {}",
            slot.len()
        );
        let dst = slot.as_mut_ptr();
        // SAFETY: `slot` exclusively owns `required` aligned writable bytes.
        unsafe {
            dst.write(Self {
                len: bytes.len() as u32,
            });
            if !bytes.is_empty() {
                std::ptr::copy_nonoverlapping(
                    bytes.as_ptr(),
                    dst.cast::<u8>().add(Self::HEADER_SIZE),
                    bytes.len(),
                );
            }
        }
    }
}

impl fmt::Debug for SpanByte {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpanByte").field("len", &self.len).finish()
    }
}

// SAFETY: `SpanByte`'s fixed 4-byte `u32` header accepts every bit pattern,
// owns no resources, and preserves its allocation size for the record's
// lifetime. `initialize_empty` initializes the header and every payload byte.
unsafe impl Value for SpanByte {
    #[inline(always)]
    fn size(&self) -> u32 {
        (Self::HEADER_SIZE as u32).saturating_add(self.len)
    }

    #[inline(always)]
    unsafe fn size_ptr(this: *const Self) -> u32 {
        // SAFETY: caller guarantees an aligned, live fixed header.
        (Self::HEADER_SIZE as u32).saturating_add(unsafe { (*this).len })
    }

    fn initialize_empty(mut slot: ValueSlot<'_, Self>) {
        let payload = (slot.len() as usize)
            .checked_sub(Self::HEADER_SIZE)
            .expect("SpanByte slot smaller than fixed header");
        let dst = slot.as_mut_ptr();
        // SAFETY: `slot` exclusively owns `slot.len()` aligned writable bytes.
        unsafe {
            dst.write(Self {
                len: payload as u32,
            });
            if payload > 0 {
                std::ptr::write_bytes(dst.cast::<u8>().add(Self::HEADER_SIZE), 0, payload);
            }
        }
    }
}

/// Concurrent in-place updatable inline byte value (`16`-byte header followed
/// by `capacity` inline atomic payload bytes).
///
/// The record's allocation size (`16 + capacity`) stays constant for the
/// record's lifetime. Concurrent readers take a consistent snapshot via a
/// seqlock (`generation`); writers that fit within `capacity` update in place
/// while larger writes set `REPLACED` and trigger an RCU append to the tail.
#[repr(C)]
pub struct AtomicSpanByte {
    generation: AtomicU64,
    capacity: u32,
    length: AtomicU32,
    _payload: [AtomicU8; 0],
}

const _: () = {
    assert!(size_of::<AtomicSpanByte>() == 16);
    assert!(align_of::<AtomicSpanByte>() == 8);
};

struct UnlockGuard<'a> {
    generation: &'a AtomicU64,
    base: u64,
    replaced: bool,
}

impl Drop for UnlockGuard<'_> {
    fn drop(&mut self) {
        let next = self.base.wrapping_add(1) & AtomicSpanByte::GEN_MASK;
        let word = if self.replaced {
            next | AtomicSpanByte::REPLACED
        } else {
            next
        };
        self.generation.store(word, Ordering::SeqCst);
    }
}

impl AtomicSpanByte {
    /// Fixed header size in bytes (`16`).
    pub const HEADER_SIZE: usize = size_of::<Self>();
    const LOCKED: u64 = 1 << 62;
    const REPLACED: u64 = 1 << 63;
    const GEN_MASK: u64 = !(Self::LOCKED | Self::REPLACED);

    /// Fixed inline payload capacity in bytes.
    #[inline(always)]
    pub const fn capacity(&self) -> usize {
        self.capacity as usize
    }

    /// Current logical byte length (clamped to [`Self::capacity`]).
    #[inline(always)]
    pub fn len(&self) -> usize {
        (self.length.load(Ordering::Acquire) as usize).min(self.capacity as usize)
    }

    /// Whether the current logical byte length is zero.
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline(always)]
    unsafe fn payload_ptr(this: *const Self) -> *const AtomicU8 {
        // SAFETY: caller guarantees `this` covers `16 + (*this).capacity` bytes.
        unsafe { this.cast::<u8>().add(Self::HEADER_SIZE).cast::<AtomicU8>() }
    }

    /// Takes a consistent snapshot of the inline bytes under concurrent writers.
    ///
    /// # Safety
    /// `this` must be aligned for `AtomicSpanByte` and point to a complete,
    /// live, initialized `AtomicSpanByte` allocation of `16 + (*this).capacity`
    /// bytes with valid read provenance across the payload.
    pub unsafe fn snapshot_ptr(this: *const Self) -> Vec<u8> {
        // SAFETY: caller guarantees `this` points to a complete live allocation.
        let (generation, capacity, length, payload) = unsafe {
            (
                &(*this).generation,
                (*this).capacity as usize,
                &(*this).length,
                Self::payload_ptr(this),
            )
        };
        let mut out = Vec::new();
        loop {
            let before = generation.load(Ordering::SeqCst);
            if before & Self::LOCKED != 0 {
                std::hint::spin_loop();
                continue;
            }
            let len = (length.load(Ordering::SeqCst) as usize).min(capacity);
            out.clear();
            out.reserve(len);
            for i in 0..len {
                // SAFETY: `i < len <= capacity`, so `payload.add(i)` is in bounds.
                let byte = unsafe { (&*payload.add(i)).load(Ordering::Relaxed) };
                out.push(byte);
            }
            // Prevent the Relaxed payload reads above from reordering after the
            // closing generation load on weakly-ordered architectures (ARM64).
            fence(Ordering::SeqCst);
            if generation.load(Ordering::SeqCst) == before {
                return out;
            }
            std::hint::spin_loop();
        }
    }

    /// Attempts an in-place update within `capacity`.
    ///
    /// Returns `true` if updated in place. Returns `false` if the record was
    /// already marked `REPLACED` or if `bytes.len() > capacity` (in which case
    /// `REPLACED` is set so later writers cannot race the caller's RCU copy).
    ///
    /// # Safety
    /// `this` must be aligned for `AtomicSpanByte` and point to a complete,
    /// live, initialized mutable-region `AtomicSpanByte` allocation with
    /// `SharedReadWrite` provenance over `16 + (*this).capacity` bytes.
    pub unsafe fn try_update_ptr(this: *const Self, bytes: &[u8]) -> bool {
        // SAFETY: caller guarantees `this` points to a live mutable record.
        let (generation, capacity, length, payload) = unsafe {
            (
                &(*this).generation,
                (*this).capacity as usize,
                &(*this).length,
                Self::payload_ptr(this),
            )
        };
        let Some(mut guard) = Self::lock(generation) else {
            return false;
        };
        if bytes.len() > capacity {
            guard.replaced = true;
            return false;
        }
        for (i, &byte) in bytes.iter().enumerate() {
            // SAFETY: `i < bytes.len() <= capacity`.
            unsafe { (&*payload.add(i)).store(byte, Ordering::Relaxed) };
        }
        length.store(bytes.len() as u32, Ordering::SeqCst);
        true
    }

    /// Attempts an in-place read-modify-write under the record's exclusive lock.
    ///
    /// Unwind-safe: if `f` panics, the lock is released without setting
    /// `REPLACED` so subsequent readers and writers are never deadlocked.
    ///
    /// # Safety
    /// Same safety requirements as [`Self::try_update_ptr`].
    pub unsafe fn try_rmw_ptr(this: *const Self, f: impl FnOnce(&[u8]) -> Vec<u8>) -> bool {
        // SAFETY: caller guarantees `this` points to a live mutable record.
        let (generation, capacity, length, payload) = unsafe {
            (
                &(*this).generation,
                (*this).capacity as usize,
                &(*this).length,
                Self::payload_ptr(this),
            )
        };
        let Some(mut guard) = Self::lock(generation) else {
            return false;
        };
        let cur_len = (length.load(Ordering::SeqCst) as usize).min(capacity);
        let mut current = Vec::with_capacity(cur_len);
        for i in 0..cur_len {
            // SAFETY: `i < cur_len <= capacity`.
            current.push(unsafe { (&*payload.add(i)).load(Ordering::Relaxed) });
        }
        let next = f(&current);
        if next.len() > capacity {
            guard.replaced = true;
            return false;
        }
        for (i, &byte) in next.iter().enumerate() {
            // SAFETY: `i < next.len() <= capacity`.
            unsafe { (&*payload.add(i)).store(byte, Ordering::Relaxed) };
        }
        length.store(next.len() as u32, Ordering::SeqCst);
        true
    }

    fn lock(generation: &AtomicU64) -> Option<UnlockGuard<'_>> {
        loop {
            let current = generation.load(Ordering::SeqCst);
            if current & Self::REPLACED != 0 {
                return None;
            }
            if current & Self::LOCKED != 0 {
                std::hint::spin_loop();
                continue;
            }
            if generation
                .compare_exchange_weak(
                    current,
                    current | Self::LOCKED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                // Boehm (2012) seqlock writer barrier: order the LOCKED publication
                // strictly before subsequent Relaxed payload byte stores against a
                // concurrent reader's `fence(SeqCst)` + closing `generation` load.
                fence(Ordering::SeqCst);
                return Some(UnlockGuard {
                    generation,
                    base: current,
                    replaced: false,
                });
            }
        }
    }

    fn write_into(bytes: &[u8], capacity: usize, mut slot: ValueSlot<'_, Self>) {
        assert!(capacity >= bytes.len(), "capacity smaller than value bytes");
        let required = checked_inline_size(Self::HEADER_SIZE, capacity, "AtomicSpanByte size");
        assert_eq!(
            slot.len(),
            required,
            "AtomicSpanByte slot length mismatch: expected {required}, got {}",
            slot.len()
        );
        let dst = slot.as_mut_ptr();
        // SAFETY: `slot` exclusively owns `required` aligned writable bytes.
        unsafe {
            dst.write(Self {
                generation: AtomicU64::new(0),
                capacity: capacity as u32,
                length: AtomicU32::new(bytes.len() as u32),
                _payload: [],
            });
            let payload_dst = dst.cast::<u8>().add(Self::HEADER_SIZE);
            if !bytes.is_empty() {
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), payload_dst, bytes.len());
            }
            let slack = capacity - bytes.len();
            if slack > 0 {
                std::ptr::write_bytes(payload_dst.add(bytes.len()), 0, slack);
            }
        }
    }
}

impl fmt::Debug for AtomicSpanByte {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomicSpanByte")
            .field("capacity", &self.capacity)
            .field("len", &self.len())
            .finish()
    }
}

// SAFETY: `AtomicSpanByte`'s fixed 16-byte header (`AtomicU64`, `u32`, `AtomicU32`)
// accepts every bit pattern, owns no resources, has zero padding bytes, and keeps
// its allocation size `16 + capacity` constant for the record's lifetime.
unsafe impl Value for AtomicSpanByte {
    #[inline(always)]
    fn size(&self) -> u32 {
        (Self::HEADER_SIZE as u32).saturating_add(self.capacity)
    }

    #[inline(always)]
    unsafe fn size_ptr(this: *const Self) -> u32 {
        // SAFETY: caller guarantees an aligned, live fixed header.
        (Self::HEADER_SIZE as u32).saturating_add(unsafe { (*this).capacity })
    }

    #[inline(always)]
    unsafe fn validate_persisted_ptr(this: *const Self) -> bool {
        // A persisted/immutable `AtomicSpanByte` must never have `LOCKED` set;
        // a corrupted `LOCKED` bit on disk would otherwise livelock readers
        // and writers forever while pinning epoch protection.
        // SAFETY: caller guarantees an aligned, live fixed header.
        unsafe { ((*this).generation.load(Ordering::Relaxed) & Self::LOCKED) == 0 }
    }

    fn initialize_empty(mut slot: ValueSlot<'_, Self>) {
        let capacity = (slot.len() as usize)
            .checked_sub(Self::HEADER_SIZE)
            .expect("AtomicSpanByte slot smaller than fixed header");
        let dst = slot.as_mut_ptr();
        // SAFETY: `slot` exclusively owns `slot.len()` aligned writable bytes.
        unsafe {
            dst.write(Self {
                generation: AtomicU64::new(0),
                capacity: capacity as u32,
                length: AtomicU32::new(0),
                _payload: [],
            });
            if capacity > 0 {
                std::ptr::write_bytes(dst.cast::<u8>().add(Self::HEADER_SIZE), 0, capacity);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Safe ScannedRecord accessors for variable-length byte types
// ---------------------------------------------------------------------------

impl<'p, V> ScannedRecord<'p, SpanByteKey, V> {
    /// Returns the scanned record's inline key bytes with full-record provenance.
    #[inline]
    pub fn key_bytes(&self) -> &'p [u8] {
        // SAFETY: `ScannedRecord` holds a validated, immutable record for `'p`,
        // and `self.key_ptr()` preserves full-record provenance from `self.raw`.
        unsafe { SpanByteKey::as_bytes_ptr(self.key_ptr()) }
    }
}

impl<'p, K: Key> ScannedRecord<'p, K, SpanByte> {
    /// Returns the scanned record's inline value bytes, or `None` for tombstones.
    #[inline]
    pub fn value_bytes(&self) -> Option<&'p [u8]> {
        let ptr = self.value_ptr()?;
        // SAFETY: `ScannedRecord` holds a validated, immutable non-tombstone
        // record for `'p`, and `ptr` preserves full-record provenance.
        Some(unsafe { SpanByte::as_bytes_ptr(ptr) })
    }
}

impl<K: Key> ScannedRecord<'_, K, AtomicSpanByte> {
    /// Returns a consistent snapshot of the scanned record's value bytes, or
    /// `None` for tombstones.
    #[inline]
    pub fn value_snapshot(&self) -> Option<Vec<u8>> {
        let ptr = self.value_ptr()?;
        // SAFETY: `ScannedRecord` holds a validated non-tombstone record whose
        // underlying page buffer retains full-record provenance.
        Some(unsafe { AtomicSpanByte::snapshot_ptr(ptr) })
    }
}

// ---------------------------------------------------------------------------
// Safe Operation Contexts (zero user `unsafe`)
// ---------------------------------------------------------------------------

type CompletedRead = Rc<RefCell<Option<(Status, Option<Vec<u8>>)>>>;
type UpdateFn = Arc<dyn Fn(&[u8]) -> Vec<u8>>;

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
            dummy_key: SpanByteKey { len: 0 },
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
            dummy_key: SpanByteKey { len: 0 },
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
    /// `Session::complete_pending` / `F2Session::complete_pending` finishes a
    /// `Status::Pending` read. Returns `None` for synchronous completions.
    pub fn result(&self) -> Option<(Status, Option<Vec<u8>>)> {
        self.completed.borrow().clone()
    }

    /// Takes the asynchronous `on_complete` result (populated only for
    /// `Status::Pending` completions).
    pub fn take_result(&self) -> Option<(Status, Option<Vec<u8>>)> {
        self.completed.borrow_mut().take()
    }
}

// SAFETY: `BytesRead` owns the full key bytes, keeps them stable across clones,
// and implements all shallow-key operations without dereferencing `dummy_key`.
unsafe impl<V> KeyContext<SpanByteKey> for BytesRead<V> {
    fn key(&self) -> &SpanByteKey {
        &self.dummy_key
    }

    fn key_hash(&self) -> u64 {
        faster_hash(&self.key)
    }

    fn key_size(&self) -> u32 {
        checked_inline_size(SpanByteKey::HEADER_SIZE, self.key.len(), "SpanByteKey size")
    }

    unsafe fn write_key(&self, dst: *mut SpanByteKey) {
        // SAFETY: caller guarantees aligned, writable `key_size()` bytes.
        unsafe { write_span_key(&self.key, dst) };
    }

    unsafe fn key_equals_ptr(&self, stored: *const SpanByteKey) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { SpanByteKey::as_bytes_ptr(stored) == self.key.as_slice() }
    }
}

impl ReadContext<SpanByteKey, SpanByte> for BytesRead<SpanByte> {
    fn get(&mut self, _: &SpanByte) {
        unreachable!("BytesRead reads via get_from_log with full-record provenance");
    }

    unsafe fn get_from_log(&mut self, value: *const SpanByte, _atomic: bool) {
        // SAFETY: caller guarantees a complete, live, aligned `SpanByte`.
        self.value = Some(unsafe { SpanByte::as_bytes_ptr(value) }.to_vec());
    }

    fn on_complete(&mut self, status: Status) {
        let value = if status == Status::Ok {
            self.value.take()
        } else {
            self.value = None;
            None
        };
        *self.completed.borrow_mut() = Some((status, value));
    }
}

impl ReadContext<SpanByteKey, AtomicSpanByte> for BytesRead<AtomicSpanByte> {
    fn get(&mut self, _: &AtomicSpanByte) {
        unreachable!("BytesRead reads via get_from_log with full-record provenance");
    }

    unsafe fn get_from_log(&mut self, value: *const AtomicSpanByte, _atomic: bool) {
        // SAFETY: caller guarantees a complete, live, aligned `AtomicSpanByte`.
        self.value = Some(unsafe { AtomicSpanByte::snapshot_ptr(value) });
    }

    fn on_complete(&mut self, status: Status) {
        let value = if status == Status::Ok {
            self.value.take()
        } else {
            self.value = None;
            None
        };
        *self.completed.borrow_mut() = Some((status, value));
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
            dummy_key: SpanByteKey { len: 0 },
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
            dummy_key: SpanByteKey { len: 0 },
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
            dummy_key: SpanByteKey { len: 0 },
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

// SAFETY: `BytesUpsert` owns the full key bytes, keeps them stable across clones,
// and implements all shallow-key operations without dereferencing `dummy_key`.
unsafe impl<V> KeyContext<SpanByteKey> for BytesUpsert<V> {
    fn key(&self) -> &SpanByteKey {
        &self.dummy_key
    }

    fn key_hash(&self) -> u64 {
        faster_hash(&self.key)
    }

    fn key_size(&self) -> u32 {
        checked_inline_size(SpanByteKey::HEADER_SIZE, self.key.len(), "SpanByteKey size")
    }

    unsafe fn write_key(&self, dst: *mut SpanByteKey) {
        // SAFETY: caller guarantees aligned, writable `key_size()` bytes.
        unsafe { write_span_key(&self.key, dst) };
    }

    unsafe fn key_equals_ptr(&self, stored: *const SpanByteKey) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { SpanByteKey::as_bytes_ptr(stored) == self.key.as_slice() }
    }
}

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
            dummy_key: SpanByteKey { len: 0 },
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
            dummy_key: SpanByteKey { len: 0 },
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
            dummy_key: SpanByteKey { len: 0 },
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

// SAFETY: `BytesRmw` owns the full key bytes, keeps them stable across clones,
// and implements all shallow-key operations without dereferencing `dummy_key`.
unsafe impl<V> KeyContext<SpanByteKey> for BytesRmw<V> {
    fn key(&self) -> &SpanByteKey {
        &self.dummy_key
    }

    fn key_hash(&self) -> u64 {
        faster_hash(&self.key)
    }

    fn key_size(&self) -> u32 {
        checked_inline_size(SpanByteKey::HEADER_SIZE, self.key.len(), "SpanByteKey size")
    }

    unsafe fn write_key(&self, dst: *mut SpanByteKey) {
        // SAFETY: caller guarantees aligned, writable `key_size()` bytes.
        unsafe { write_span_key(&self.key, dst) };
    }

    unsafe fn key_equals_ptr(&self, stored: *const SpanByteKey) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { SpanByteKey::as_bytes_ptr(stored) == self.key.as_slice() }
    }
}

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
            dummy_key: SpanByteKey { len: 0 },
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
            dummy_key: SpanByteKey { len: 0 },
            status: Rc::new(Cell::new(None)),
        }
    }

    /// Asynchronous completion status populated **only** by `on_complete` when
    /// a delete returned `Status::Pending`. Returns `None` for synchronous calls.
    pub fn status(&self) -> Option<Status> {
        self.status.get()
    }
}

// SAFETY: `BytesDelete` owns the full key bytes, keeps them stable across clones,
// and implements all shallow-key operations without dereferencing `dummy_key`.
unsafe impl KeyContext<SpanByteKey> for BytesDelete {
    fn key(&self) -> &SpanByteKey {
        &self.dummy_key
    }

    fn key_hash(&self) -> u64 {
        faster_hash(&self.key)
    }

    fn key_size(&self) -> u32 {
        checked_inline_size(SpanByteKey::HEADER_SIZE, self.key.len(), "SpanByteKey size")
    }

    unsafe fn write_key(&self, dst: *mut SpanByteKey) {
        // SAFETY: caller guarantees aligned, writable `key_size()` bytes.
        unsafe { write_span_key(&self.key, dst) };
    }

    unsafe fn key_equals_ptr(&self, stored: *const SpanByteKey) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { SpanByteKey::as_bytes_ptr(stored) == self.key.as_slice() }
    }
}

// SAFETY: `value_size()` returns `None` (fixed value header size), which every
// `Value` implementation (including `SpanByte` and `AtomicSpanByte`) supports.
unsafe impl DeleteContext<SpanByteKey> for BytesDelete {
    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}
