//! Internal helper request contexts used by [`ColdStoreSession`](super::ColdStoreSession).

use super::super::cold_index::ColdIndexEntry;
use crate::store::Status;
use crate::types::kv::{
    DeleteContext, Key, KeyContext, ReadContext, UpsertContext, Value, ValueSlot,
    delegate_key_context,
};
use crate::types::record::AlignedUninitBlock;

#[derive(Clone, Copy)]
pub(super) enum Mutation {
    Upsert,
    Delete {
        force: bool,
    },
    Conditional {
        expected: ColdIndexEntry,
        tombstone: bool,
    },
}

#[derive(Clone)]
pub(super) struct Tombstone<C>(pub(super) C);

delegate_key_context!([K: Key, C: DeleteContext<K>] Tombstone<C> => |self| self.0);

// SAFETY: The value initializes its own empty representation at the size
// selected by the delete context. Cold writes always append.
unsafe impl<K: Key, V: Value, C: DeleteContext<K>> UpsertContext<K, V> for Tombstone<C> {
    fn value_size(&self) -> u32 {
        self.0.value_size().unwrap_or(size_of::<V>() as u32)
    }
    fn put(&mut self, slot: ValueSlot<'_, V>) {
        V::initialize_empty(slot);
    }
    fn put_atomic(&mut self, _: &V) -> bool {
        false
    }
    fn on_complete(&mut self, status: Status) {
        self.0.on_complete(status);
    }
}

#[derive(Clone)]
pub(super) struct Presence<C, F> {
    pub(super) ctx: C,
    pub(super) complete: F,
}

delegate_key_context!([K: Key, C: KeyContext<K>, F] Presence<C, F> => |self| self.ctx);

impl<K: Key, V: Value, C: KeyContext<K>, F: FnMut(&mut C, Status)> ReadContext<K, V>
    for Presence<C, F>
{
    fn get(&mut self, _: &V) {}
    unsafe fn get_from_log(&mut self, _: *const V, _: bool) {}
    fn on_complete(&mut self, status: Status) {
        (self.complete)(&mut self.ctx, status);
    }
}

#[derive(Clone)]
pub(super) struct ColdRmwRead<C, F> {
    pub(super) ctx: C,
    pub(super) words: Vec<AlignedUninitBlock>,
    pub(super) complete: F,
}

delegate_key_context!([K: Key, C: KeyContext<K>, F] ColdRmwRead<C, F> => |self| self.ctx);

impl<K: Key, V: Value, C: KeyContext<K>, F: FnMut(&mut C, Vec<AlignedUninitBlock>, Status)>
    ReadContext<K, V> for ColdRmwRead<C, F>
{
    fn get(&mut self, _: &V) {
        unreachable!("cold reads supply the complete record allocation");
    }

    unsafe fn get_from_log(&mut self, value: *const V, _: bool) {
        // SAFETY: The caller protects the complete initialized value.
        let len = unsafe { V::size_ptr(value) } as usize;
        self.words = AlignedUninitBlock::alloc_bytes(len);
        if len > 0 {
            // SAFETY: ColdStore writes are strictly append-only. The complete
            // immutable allocation is readable during this callback and buffers are disjoint.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    value.cast::<u8>(),
                    self.words.as_mut_ptr().cast::<u8>(),
                    len,
                );
            }
        }
    }

    fn on_complete(&mut self, status: Status) {
        (self.complete)(&mut self.ctx, std::mem::take(&mut self.words), status);
    }
}

#[cfg(feature = "stats")]
#[derive(Clone)]
pub(super) struct ColdReadCallback<C, F> {
    pub(super) ctx: Option<C>,
    pub(super) complete: F,
}

#[cfg(feature = "stats")]
delegate_key_context!([K: Key, C: KeyContext<K>, F] ColdReadCallback<C, F> => |self| self.ctx.as_ref().expect("live cold read"));

#[cfg(feature = "stats")]
impl<K: Key, V: Value, C: ReadContext<K, V>, F: FnMut(C, Status)> ReadContext<K, V>
    for ColdReadCallback<C, F>
{
    fn get(&mut self, value: &V) {
        self.ctx.as_mut().expect("live cold read").get(value);
    }

    unsafe fn get_from_log(&mut self, value: *const V, atomic: bool) {
        // SAFETY: The caller protects the complete initialized value.
        unsafe {
            self.ctx
                .as_mut()
                .expect("live cold read")
                .get_from_log(value, atomic);
        }
    }

    fn on_complete(&mut self, status: Status) {
        let ctx = self.ctx.take().expect("cold read completed once");
        (self.complete)(ctx, status);
    }
}
