mod codec;
#[cfg(test)]
mod tests;

pub(in crate::store) use codec::CHUNK_BYTES;
#[cfg(test)]
use codec::{ExtraSlot, PackedRows};
use codec::{PackedBlock, PackedRow};

use super::{
    Block, BlockFill, BlockRead, ColdBlocks, Coverage, INDEX_PIECE, MAX_READ, MIN_LOCAL_READS,
    ReadHistory, Region, SMALL_BLOCK, SPAN, Slot, WaitingRead,
};
use crate::codec::cold_chunk::CHUNK_SLOTS_OFFSET;
use crate::device::aligned_buf::AlignedBuf;
use crate::log::{FIRST_VALID_OFFSET, HybridLog};
use crate::types::address::{Address, AtomicAddress};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

const TRACKERS: usize = 8;
const SLOW_TRACKERS: usize = 32;
const PARALLEL_PAGES: u64 = 2;

#[derive(Default)]
struct PageBuffer {
    boundary: Option<PackedBlock>,
    partial: Vec<u8>,
    stored: bool,
}

// Only the page with the reserved prefix needs to join rows across streams.
// Keep the packed tile and one row split between the two adjacent streams.
#[derive(Default)]
struct StreamBoundary {
    leading: PageBuffer,
    trailing: Box<[u8]>,
    offset: u64,
}

struct PageRead {
    boundaries: Option<Box<[StreamBoundary; 3]>>,
    fill: BlockFill,
    started: Instant,
    received: usize,
    mask: u64,
}

impl BlockFill {
    // A pair can become shared before another range is requested. Let
    // the first independent reader claim that pending prefetch once.
    pub(in crate::store) fn register_pages(&self, waiter: WaitingRead) -> Option<u64> {
        let mut spans = self
            .blocks
            .pending_spans
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = spans
            .iter_mut()
            .find(|s| s.offset == self.offset)
            .expect("reserved index range");
        current.waiters.push(waiter);
        let width = current.len;
        let peer = spans
            .iter_mut()
            .find(|s| s.awaiting_peer && s.offset != self.offset && s.len == width)?;
        peer.awaiting_peer = false;
        Some(peer.offset)
    }

    pub(in crate::store) fn read_pages<G: Send + 'static>(
        self,
        log: &HybridLog,
        len: usize,
        demand: bool,
        guards: [Option<G>; 4],
    ) {
        let offset = self.offset;
        debug_assert!(
            len as u64 == log.page_size() || len as u64 == log.page_size() * PARALLEL_PAGES
        );
        let single = len as u64 == log.page_size();
        let layout = self.blocks.index.as_ref().expect("index range");
        let divided = !single && guards[3].is_some();
        let chunk = if divided {
            (len / 64).min(SPAN as usize / 4)
        } else if single {
            // Keep four demand streams and optional read-ahead within
            // the same buffer budget. Contiguous reads can use wider I/O.
            let budget = if IndexLayout::scattered(layout.fetched.load(Ordering::Acquire)) {
                SPAN / 4
            } else {
                SPAN / 2
            };
            (len / 16).min(budget as usize)
        } else {
            SPAN as usize
        };
        let join_rows = single && offset == 0 && guards[3].is_some();
        let bounds = if guards[1].is_none() {
            [0, len, 0, 0, 0]
        } else if join_rows {
            // Issue the leading window once. Each remaining stream spans
            // five windows, so the three cuts have the same row alignment.
            let unit = len / 16;
            [0, unit, 6 * unit, 11 * unit, len]
        } else if single {
            layout.stream_bounds(offset, len)
        } else if divided {
            let page = len / 2;
            let center = |base| {
                (14..=18)
                    .map(|part| part * (page / 32))
                    .find(|cut| layout.first_row(base + *cut as u64).1 == 0)
                    .expect("aligned record boundary")
            };
            [
                0,
                center(offset),
                page,
                page + center(offset + page as u64),
                len,
            ]
        } else {
            [0, len / 2, len, 0, 0]
        };
        let blocks = self.blocks.clone();
        let trailing = if join_rows {
            layout.first_row(bounds[1] as u64).1
        } else {
            0
        };
        let mut read = PageRead::new(self);
        if join_rows {
            read.boundaries = Some(Box::default());
        }
        let pages = Arc::new(Mutex::new(read));
        for (lane, guard) in guards.into_iter().flatten().enumerate() {
            let blocks = blocks.clone();
            let mut part = PageBuffer::default();
            let mut stream = Some((guard, pages.clone()));
            let mut at = bounds[lane];
            let end = bounds[lane + 1];
            let stream_len = end - at;
            let joins_next = join_rows && lane < 3;
            let first = at;
            // Keep the leading stream at full width. Limit the second
            // stream independently of which waiter reserved the range.
            let chunk_size = if !single && !divided && demand && lane != 0 {
                chunk / 2
            } else {
                chunk
            };
            log.device.read_chunks_async(
                offset + at as u64,
                stream_len,
                chunk_size,
                Box::new(move |chunk| {
                    let Some((guard, pages)) = stream.take() else {
                        return;
                    };
                    let Some(bytes) = chunk.ok().filter(|b| b.len() == chunk_size) else {
                        drop(guard);
                        return;
                    };
                    let start = at;
                    at += bytes.len();
                    // Release the I/O permit before waking a waiter.
                    if at == end {
                        drop(guard)
                    } else {
                        stream = Some((guard, pages.clone()));
                    }
                    let mask = part.pack(
                        &blocks,
                        offset + start as u64,
                        bytes,
                        at == end && !joins_next,
                    );
                    let mut read = pages.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(edges) = &mut read.boundaries {
                        if lane > 0 && start == first {
                            edges[lane - 1].trailing = bytes[..trailing].into();
                        }
                        if joins_next && at == end {
                            edges[lane].offset = end as u64;
                            edges[lane].leading = std::mem::take(&mut part);
                        }
                    }
                    read.accept(start, bytes, len, mask);
                }),
            );
        }
    }
}

impl PageBuffer {
    fn complete_row(
        &mut self,
        blocks: &ColdBlocks,
        layout: &IndexLayout,
        offset: u64,
        bytes: &[u8],
    ) {
        // A split row is at most 319 bytes short. Keep only its prefix and
        // the compressed rows, then publish the completed tile exactly once.
        if let Some(block) = self.boundary.take() {
            self.partial
                .extend_from_slice(&bytes[..CHUNK_BYTES - self.partial.len()]);
            let start = block.start;
            let row = self.partial.as_slice().try_into().unwrap();
            if let Some(completed) = PackedBlock::extend_rows(
                Some(block),
                start,
                std::slice::from_ref(row),
                layout.capacity,
                PackedBlock::slot_mask,
            ) {
                self.stored |= blocks.install_packed(layout, offset - blocks.width, completed);
            }
            self.partial.clear();
        }
    }

    fn pack(&mut self, blocks: &ColdBlocks, offset: u64, bytes: &[u8], stream_end: bool) -> u64 {
        let layout = blocks.index.as_ref().expect("index range");
        let page = offset >> layout.page_bits;
        let width = blocks.width as usize;
        let page_end = (offset + bytes.len() as u64).is_multiple_of(1 << layout.page_bits);
        let pack = |at: u64, part: &[u8]| {
            let (address, skip) = layout.first_row(at);
            blocks.store_rows(layout, page, address.offset() as usize, &part[skip..])
        };
        self.complete_row(blocks, layout, offset, bytes);
        if page_end || stream_end {
            self.stored |= pack(offset, bytes);
            let mask = if self.stored {
                1 << (page - layout.recovered.start)
            } else {
                u64::MAX
            };
            self.stored = false;
            mask
        } else {
            let split = bytes.len() - width;
            self.stored |= pack(offset, &bytes[..split + CHUNK_BYTES - 1]);
            let base = offset + split as u64;
            let (start, skip) = layout.first_row(base);
            let (rows, tail) = bytes[split + skip..].as_chunks::<CHUNK_BYTES>();
            if let Some(block) = PackedBlock::encode(start, rows, layout.capacity) {
                if tail.is_empty() {
                    self.stored |= blocks.install_packed(layout, base, block);
                } else {
                    self.boundary = Some(block);
                    self.partial.extend_from_slice(tail);
                }
            }
            0
        }
    }
}

impl PageRead {
    fn new(fill: BlockFill) -> Self {
        Self {
            boundaries: None,
            fill,
            started: Instant::now(),
            received: 0,
            mask: 0,
        }
    }

    fn accept(&mut self, start: usize, bytes: &[u8], total: usize, mask: u64) {
        let blocks = &self.fill.blocks;
        let layout = blocks.index.as_ref().expect("index range");
        // A single page is available if any stream produced cached rows.
        if total != 1 << layout.page_bits || mask != u64::MAX {
            self.mask |= mask;
        }
        self.received += bytes.len();
        if self.received == total
            && let Some(mut edges) = self.boundaries.take()
        {
            // Both halves have arrived, in either order. Install the
            // completed tiles before publishing the page to its waiters.
            for edge in edges.iter_mut() {
                edge.leading
                    .complete_row(blocks, layout, edge.offset, &edge.trailing);
                if edge.leading.stored {
                    self.mask |= 1;
                }
            }
        }
        let mut spans = blocks
            .pending_spans
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let i = spans
            .iter()
            .position(|s| s.offset == self.fill.offset)
            .expect("reserved index range");
        spans[i].copy_chunk(start, bytes);
        if self.received == total {
            if total == 1 << layout.page_bits && self.mask != 0 {
                let nanos = self.started.elapsed().as_nanos() as u64;
                layout.fast_page_ns.fetch_min(nanos, Ordering::Relaxed);
                layout.slow_page_ns.fetch_max(nanos, Ordering::Relaxed);
            }
            layout.fetched.fetch_or(
                if self.mask == 0 { u64::MAX } else { self.mask },
                Ordering::Release,
            );
            let span = spans.swap_remove(i);
            drop(spans);
            if self.fill.release_reservation() {
                self.fill.blocks.try_apply_deferred_truncate();
            }
            for waiter in span.waiters {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    (waiter.deliver)(waiter.buffer);
                }));
            }
        }
    }
}

// Each packed tile has its own cache line. Readers only need the tile
// lock. Writers hold the parent slot before changing a tile or its size.
#[repr(align(64))]
#[derive(Default)]
struct IndexTile(Mutex<Option<PackedBlock>>);

pub(super) struct IndexSlot {
    history: ReadHistory<SLOW_TRACKERS>,
    slow_reads: u8,
    wide: bool,
    sizes: Box<[usize]>,
}

impl IndexSlot {
    pub(super) fn payload_len(&self) -> usize {
        self.sizes.iter().sum()
    }

    fn put(&mut self, layout: &IndexLayout, offset: u64, tile: usize, block: PackedBlock) {
        self.sizes[tile] = PackedBlock::HEADER
            + block.rows.bytes()
            + block.key_high().len()
            + size_of_val(block.extra());
        layout.replace_tile(layout.position_in_slot(offset, tile), Some(block));
    }

    pub(super) fn clear(self, layout: &IndexLayout, offset: u64) {
        for (i, size) in self.sizes.iter().enumerate() {
            if *size != 0 {
                layout.replace_tile(layout.position_in_slot(offset, i), None);
            }
        }
    }

    pub(super) fn observe_read(&mut self, elapsed: Duration) {
        self.slow_reads = (self.slow_reads << 1) | u8::from(elapsed >= Duration::from_millis(1));
    }

    pub(super) fn read_width(
        &mut self,
        layout: &IndexLayout,
        offset: u64,
        width: u64,
    ) -> Option<u64> {
        let can_split = layout.spans.is_some() && self.slow_reads == 0;
        if can_split && offset % INDEX_PIECE + CHUNK_BYTES as u64 > INDEX_PIECE {
            return None;
        }
        let dense = self.touch(layout, offset, width);
        let free_piece = can_split && self.sizes[layout.piece(offset)] == 0;
        if layout.spans.is_none() {
            return dense.then_some(width);
        }
        layout.read_span(offset, self.wide, free_piece, dense.then_some(width))
    }

    fn touch(&mut self, layout: &IndexLayout, offset: u64, width: u64) -> bool {
        let region = (offset >> layout.slot_shift) as usize;
        let previous = self.history.areas[region % TRACKERS];
        let conflict = previous.pieces != 0 && previous.base != offset & !(width - 1);
        self.wide = self.slow_reads.count_ones() >= 2 && (self.wide || conflict);
        let i = region % if self.wide { SLOW_TRACKERS } else { TRACKERS };
        let consecutive = self.wide && i == self.history.previous;
        let expand = self
            .history
            .should_expand(i, offset, width, u32::from(MIN_LOCAL_READS));
        self.history.observe(i, offset, width);
        expand || (consecutive && self.history.areas[i].pieces.count_ones() >= 2)
    }
}

impl Slot {
    fn has_index_tile(&self, layout: &IndexLayout, offset: u64) -> bool {
        self.packed
            .as_ref()
            .is_some_and(|index| index.sizes[layout.tile(offset)] != 0)
    }

    pub(super) fn index_slot(&mut self, layout: &IndexLayout) -> &mut IndexSlot {
        self.packed.get_or_insert_with(|| {
            Box::new(IndexSlot {
                history: Default::default(),
                slow_reads: 0,
                wide: false,
                sizes: vec![0; layout.tiles].into_boxed_slice(),
            })
        })
    }

    pub(super) fn store_piece(&mut self, layout: &IndexLayout, offset: u64, bytes: &[u8]) {
        let block = layout.pack_read(offset, bytes);
        layout.observe_pack(block.is_some());
        if let Some(block) = block {
            let index = self.index_slot(layout);
            let tile = layout.piece(offset);
            if index.sizes[tile] == 0 {
                index.put(layout, offset, tile, block);
                self.region = Region::Whole(Block::default());
            }
        }
    }

    pub(super) fn store_packed(&mut self, layout: &IndexLayout, offset: u64, block: PackedBlock) {
        self.region = Region::Whole(Block::default());
        self.index_slot(layout)
            .put(layout, offset, layout.tile(offset), block);
    }
}

#[derive(Default, Clone, Copy)]
struct Span {
    coverage: Coverage,
    visits: u8,
}

struct SpanHistory {
    ranges: Box<[Span]>,
    previous: Option<u64>,
    pressure: u64,
    slow: u128,
    distant: u64,
    failed: bool,
    packed: u8,
}

impl SpanHistory {
    fn new(tiles: usize) -> Self {
        Self {
            ranges: vec![Span::default(); tiles].into_boxed_slice(),
            previous: None,
            pressure: 0,
            slow: 0,
            distant: 0,
            failed: false,
            packed: 0,
        }
    }

    fn observe(&mut self, offset: u64, wide: bool) -> bool {
        let base = offset & !(SPAN - 1);
        let i = (base / SPAN) as usize % self.ranges.len();
        let prev = self.ranges[i].coverage;
        if prev.pieces != 0 && prev.base != base {
            self.ranges.fill(Span::default());
            self.pressure = 0;
        }
        let window = self.ranges.len() as u64 * SPAN / 4;
        let jump = self.previous.is_some_and(|p| p.abs_diff(base) >= window);
        self.distant = (self.distant << 1) | u64::from(jump);
        self.pressure = self.pressure << 1 | u64::from(wide);
        let area = &mut self.ranges[i];
        if self.previous != Some(base) {
            area.visits = area.visits.saturating_add(1);
        }
        self.previous = Some(base);
        area.coverage.base = base;
        area.coverage.pieces |= 1 << ((offset - base) / MAX_READ);
        if area.visits >= 4
            && area.coverage.pieces.count_ones() >= 4
            && self.pressure.count_ones() >= 4
            && self.packed.count_ones() >= 4
        {
            area.visits = 0;
            area.coverage.pieces = 0;
            return true;
        }
        false
    }
}

pub(super) struct IndexLayout {
    page_bits: u32,
    slot_shift: u32,
    width_shift: u32,
    directory: Box<[IndexTile]>,
    // Read-ahead only. Row lookups take the tile lock and check the address.
    occupied: Box<[AtomicBool]>,
    tiles: usize,
    capacity: usize,
    next_page: AtomicU64,
    recovered: std::ops::Range<u64>,
    fetched: AtomicU64,
    fast_page_ns: AtomicU64,
    slow_page_ns: AtomicU64,
    spans: Option<Mutex<SpanHistory>>,
    device: Option<Arc<dyn crate::device::Device>>,
    deferred_truncate: AtomicAddress,
    last_truncated: Mutex<Address>,
}

impl IndexLayout {
    // Successive full-width reads occupy successive directory entries.
    // The low bits select a slot, the next bits a tile within that slot.
    #[inline]
    fn position(&self, offset: u64) -> usize {
        ((offset >> self.width_shift) as usize) & (self.directory.len() - 1)
    }

    #[inline]
    fn position_in_slot(&self, offset: u64, tile: usize) -> usize {
        let shift = self.slot_shift - self.width_shift;
        let slot = self.position(offset) & ((1 << shift) - 1);
        (tile << shift) | slot
    }

    #[inline]
    fn lock_at(&self, pos: usize) -> std::sync::MutexGuard<'_, Option<PackedBlock>> {
        self.directory[pos]
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn replace_tile(&self, pos: usize, block: Option<PackedBlock>) {
        let mut guard = self.lock_at(pos);
        *guard = block;
        self.occupied[pos].store(guard.is_some(), Ordering::Relaxed);
    }

    #[inline(always)]
    fn with_row<T>(
        &self,
        address: Address,
        read: impl Fn(&PackedBlock, usize, PackedRow) -> T,
    ) -> Option<T> {
        let offset = (address.page() << self.page_bits) + address.offset();
        let primary = self.position(offset);
        let mut pos = primary;
        loop {
            let guard = self.lock_at(pos);
            if let Some(block) = guard.as_ref()
                && let Some((row, entry)) = block.locate(address)
            {
                return Some(read(block, row, entry));
            }
            // Only split reads can occupy an alternate tile. Release the
            // primary lock before looking at that tile.
            if pos != primary {
                return None;
            }
            pos = self.position_in_slot(offset, self.piece(offset));
            if pos == primary {
                return None;
            }
        }
    }

    fn read_span(
        &self,
        offset: u64,
        wide: bool,
        free_piece: bool,
        fallback: Option<u64>,
    ) -> Option<u64> {
        let mut history = self
            .spans
            .as_ref()?
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if history.observe(offset, wide) && history.slow.count_ones() >= 3 {
            return Some(SPAN);
        }
        if history.distant != 0 && history.slow.count_ones() < 3 {
            return None;
        }
        let area = &history.ranges[(offset / SPAN) as usize % history.ranges.len()];
        (free_piece
            && history.pressure == 0
            && history.distant == 0
            && !history.failed
            && area.coverage.pieces.count_ones() >= 2)
            .then_some(INDEX_PIECE)
            .or(fallback)
    }

    pub(super) fn observe_service(&self, duration: Duration) {
        if let Some(history) = &self.spans {
            let mut history = history.lock().unwrap_or_else(PoisonError::into_inner);
            history.slow = history.slow << 1 | u128::from(duration >= Duration::from_millis(1));
        }
    }

    pub(super) fn observe_pack(&self, packed: bool) {
        if let Some(history) = &self.spans {
            let mut history = history.lock().unwrap_or_else(PoisonError::into_inner);
            history.failed = !packed;
            history.packed = history.packed << 1 | u8::from(packed);
        }
    }

    fn piece(&self, offset: u64) -> usize {
        let part = (offset / INDEX_PIECE % 4) as usize;
        (self.tile(offset) + part * (self.tiles / 4)) & (self.tiles - 1)
    }

    pub(super) fn tile(&self, offset: u64) -> usize {
        ((offset >> self.slot_shift) as usize) & (self.tiles - 1)
    }

    fn address(&self, offset: u64) -> Address {
        Address::new(
            offset >> self.page_bits,
            offset & ((1 << self.page_bits) - 1),
        )
    }

    fn scattered(visited: u64) -> bool {
        (visited & !(visited << 1)).count_ones() > 1
    }

    fn extends_run(&self, page: u64) -> bool {
        let seen = self.fetched.load(Ordering::Acquire);
        if seen.count_ones() < 2 || Self::scattered(seen) {
            return false;
        }
        let cost = self
            .fast_page_ns
            .load(Ordering::Relaxed)
            .saturating_mul(PARALLEL_PAGES);
        if cost > self.slow_page_ns.load(Ordering::Relaxed) {
            return false;
        }
        let position = page - self.recovered.start;
        let neighbor = position ^ 1;
        if neighbor == 0 || neighbor + 1 >= self.recovered.end - self.recovered.start {
            return false;
        }
        position == u64::from(u64::BITS - seen.leading_zeros())
            || position + 1 == u64::from(seen.trailing_zeros())
    }

    fn stream_bounds(&self, offset: u64, len: usize) -> [usize; 5] {
        // A power-of-two chunk visits all five 64-byte positions in a
        // 320-byte record. Each stream starts at a tile and row boundary.
        let piece = len / 16;
        let first = (1..=5)
            .map(|i| i * piece)
            .find(|cut| self.first_row(offset + *cut as u64).1 == 0)
            .expect("aligned record boundary");
        [0, first, first + 5 * piece, first + 10 * piece, len]
    }

    fn first_row(&self, offset: u64) -> (Address, usize) {
        let page = offset >> self.page_bits;
        let within = offset - (page << self.page_bits);
        let first = if page == 0 { FIRST_VALID_OFFSET } else { 0 };
        let start = first
            + within
                .saturating_sub(first)
                .next_multiple_of(CHUNK_BYTES as u64);
        (Address::new(page, start), (start - within) as usize)
    }

    pub(super) fn pack_read(&self, offset: u64, bytes: &[u8]) -> Option<PackedBlock> {
        let (address, skip) = self.first_row(offset);
        let rows = bytes[skip..].as_chunks::<CHUNK_BYTES>().0;
        PackedBlock::encode(address, rows, self.capacity)
    }

    fn claim(&self, from: Address, to: Address) -> std::ops::Range<u64> {
        let next = self.next_page.fetch_max(to.page(), Ordering::Relaxed);
        from.page().max(next)..to.page()
    }
}

impl ColdBlocks {
    pub(in crate::store) fn pending_floor(&self) -> Address {
        let Some(layout) = &self.index else {
            return Address::MAX;
        };
        let span = self
            .pending_spans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|s| s.offset)
            .min();
        self.slots
            .iter()
            .filter_map(|slot| {
                slot.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .expansions
                    .iter()
                    .map(|s| s.offset)
                    .min()
            })
            .chain(span)
            .min()
            .map(|offset| layout.address(offset))
            .unwrap_or(Address::MAX)
    }

    #[inline]
    pub(in crate::store) fn index_tile_ready(&self, offset: u64) -> bool {
        let Some(layout) = &self.index else {
            return false;
        };
        layout.occupied[layout.position(offset)].load(Ordering::Relaxed)
    }

    pub(in crate::store) fn reserve_adjacent(
        self: &Arc<Self>,
        offset: u64,
        begin: &AtomicAddress,
        targeted: bool,
    ) -> Option<(super::BlockFill, Address, usize)> {
        let layout = self.index.as_ref()?;
        layout.spans.as_ref()?;
        let (offset, len) = if targeted {
            let aligned = offset & !(crate::device::SECTOR - 1);
            let end = (offset + CHUNK_BYTES as u64).next_multiple_of(crate::device::SECTOR);
            (aligned, (end - aligned) as usize)
        } else {
            (offset, MAX_READ as usize)
        };
        let start = layout.address(offset);
        let mut slot = self.slot(offset);
        let floor = begin.load();
        if start < floor && !(offset == 0 && floor == Address::new(0, FIRST_VALID_OFFSET)) {
            return None;
        }
        if !slot.expansions.is_empty()
            && (!targeted
                || slot.expansions.len() >= super::SECTOR_RESERVATIONS
                || slot
                    .expansions
                    .iter()
                    .any(|e| e.offset == offset || e.len as u64 > 2 * crate::device::SECTOR))
        {
            return None;
        }
        if slot.region.get(offset).slice(offset, len).is_some()
            || slot.has_index_tile(layout, offset)
        {
            return None;
        }
        slot.expansions.push(super::Expansion {
            offset,
            len,
            waiters: Vec::new(),
            consumed: std::array::from_fn(|_| 0..0),
            awaiting_peer: false,
        });
        Some((
            super::BlockFill::new(self.clone(), offset, super::Reservation::Block),
            start,
            len,
        ))
    }

    pub(in crate::store) fn enable_index(&mut self, page_bits: u32) {
        if self.width < SMALL_BLOCK {
            return;
        }
        let tiles = (self.width / SMALL_BLOCK) as usize;
        self.index = Some(IndexLayout {
            page_bits,
            width_shift: self.width.trailing_zeros(),
            occupied: (0..self.slots.len() * tiles)
                .map(|_| AtomicBool::new(false))
                .collect(),
            directory: (0..self.slots.len() * tiles)
                .map(|_| IndexTile::default())
                .collect(),
            slot_shift: self.width.trailing_zeros() + self.slots.len().trailing_zeros(),
            tiles,
            capacity: SMALL_BLOCK as usize,
            next_page: AtomicU64::new(0),
            recovered: 0..0,
            fetched: AtomicU64::new(0),
            fast_page_ns: AtomicU64::new(u64::MAX),
            slow_page_ns: AtomicU64::new(0),
            spans: (self.span_limit >= SPAN).then(|| {
                Mutex::new(SpanHistory::new(
                    tiles * self.slots.len() * self.width as usize / SPAN as usize,
                ))
            }),
            device: None,
            deferred_truncate: AtomicAddress::new(Address::INVALID),
            last_truncated: Mutex::new(Address::new(0, FIRST_VALID_OFFSET)),
        });
    }

    pub(in crate::store) fn set_index_device(&mut self, device: Arc<dyn crate::device::Device>) {
        if let Some(layout) = &mut self.index {
            layout.device = Some(device);
        }
    }

    pub(in crate::store) fn defer_truncate_to(&self, target: Address) {
        if let Some(layout) = &self.index {
            layout.deferred_truncate.monotonic_update(target);
            self.try_apply_deferred_truncate();
        }
    }

    pub(super) fn try_apply_deferred_truncate(&self) {
        let Some(layout) = &self.index else {
            return;
        };
        let desired = layout.deferred_truncate.load();
        if desired == Address::INVALID {
            return;
        }
        let safe = desired.min(self.pending_floor());
        let Some(ref device) = layout.device else {
            return;
        };
        let mut last = layout
            .last_truncated
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if safe > *last {
            let offset = (safe.page() << layout.page_bits) | safe.offset();
            device.truncate(offset, Box::new(|_| {}));
            *last = safe;
        }
    }

    pub(in crate::store) fn restore_index(
        &mut self,
        begin: Address,
        first_resident: u64,
        bytes: &[u8],
    ) {
        let Some(layout) = &mut self.index else {
            return;
        };
        let page_size = 1 << layout.page_bits;
        let capacity = self.width * self.slots.len() as u64 * layout.tiles as u64;
        let count = first_resident.saturating_sub(begin.page());
        if !self.contiguous_page
            || layout.spans.is_none()
            || page_size <= SPAN
            || count == 0
            || count > capacity / page_size
            || count > u64::BITS as u64
        {
            return;
        }
        let Some(sample) = bytes.get(..self.width as usize) else {
            return;
        };
        if layout
            .pack_read(first_resident * page_size, sample)
            .is_some()
        {
            layout.recovered = begin.page()..first_resident;
        }
    }

    pub(in crate::store) fn needs_index_page(&self, address: Address, begin: Address) -> bool {
        let Some(layout) = &self.index else {
            return false;
        };
        let page = address.page();
        let first = if page == 0 { FIRST_VALID_OFFSET } else { 0 };
        layout.recovered.contains(&page)
            && Address::new(page, first) >= begin
            && layout.next_page.load(Ordering::Relaxed) == 0
            && layout.fetched.load(Ordering::Acquire) & (1 << (page - layout.recovered.start)) == 0
    }

    pub(in crate::store) fn index_page_read(
        &self,
        address: Address,
        begin: Address,
        parallel: bool,
    ) -> BlockRead {
        let layout = self.index.as_ref().expect("recovered index");
        let mut first = address.page();
        let mut pages = 1;
        if parallel || layout.extends_run(first) {
            let base = first - (first - layout.recovered.start) % PARALLEL_PAGES;
            let end = (base + PARALLEL_PAGES).min(layout.recovered.end);
            if (base..end).all(|p| self.needs_index_page(Address::new(p, 0), begin)) {
                first = base;
                pages = end - base;
            }
        }
        BlockRead::Read {
            prefix: (((address.page() - first) << layout.page_bits) + address.offset()) as usize,
            len: (pages << layout.page_bits) as usize,
        }
    }

    pub(in crate::store) fn reserve_recovered_neighbor(
        self: &Arc<Self>,
        offset: u64,
        len: usize,
        begin: &AtomicAddress,
    ) -> Option<(super::BlockFill, Address)> {
        let layout = self.index.as_ref()?;
        let width = len as u64;
        let page_size = 1u64 << layout.page_bits;
        let pages = width / page_size;
        let single_neighbor = if width == page_size {
            // Once a jump separates two runs, cover an adjacent hole.
            // A hole at either end has only one possible neighbor.
            let position = (offset >> layout.page_bits) - layout.recovered.start;
            let seen = layout.fetched.load(Ordering::Acquire) | (1 << position);
            if !IndexLayout::scattered(seen) {
                return None;
            }
            let neighbor = position ^ 1;
            let count = layout.recovered.end - layout.recovered.start;
            let edge = neighbor == 0 || neighbor + 1 == count;
            let inside = neighbor >= u64::from(seen.trailing_zeros()) && seen >> neighbor != 0;
            if !edge && !inside {
                return None;
            }
            Some((layout.recovered.start + neighbor) << layout.page_bits)
        } else if width == PARALLEL_PAGES * page_size {
            None
        } else {
            return None;
        };
        let mut spans = self
            .pending_spans
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if spans.len() >= super::SPAN_READS {
            return None;
        }
        let current = spans
            .iter()
            .position(|s| s.offset == offset && s.len == len)?;
        let candidates = if let Some(next) = single_neighbor {
            [Some(next), None]
        } else {
            let active = spans.iter().any(|s| s.offset != offset && s.len == len);
            spans[current].awaiting_peer = !active;
            if !active {
                return None;
            }
            [offset.checked_sub(width), Some(offset + width)]
        };
        let floor = begin.load();
        for next in candidates.into_iter().flatten() {
            let page = next >> layout.page_bits;
            if page < layout.recovered.start
                || page + pages > layout.recovered.end
                || spans
                    .iter()
                    .any(|s| s.offset < next + width && next < s.offset + s.len as u64)
                || !(page..page + pages).all(|p| self.needs_index_page(Address::new(p, 0), floor))
            {
                continue;
            }
            spans.push(super::Expansion {
                offset: next,
                len,
                waiters: Vec::new(),
                consumed: std::array::from_fn(|_| 0..0),
                awaiting_peer: false,
            });
            let fill = super::BlockFill::new(self.clone(), next, super::Reservation::Span);
            return Some((fill, Address::new(page, 0)));
        }
        None
    }

    pub(super) fn store_index_span(&self, offset: u64, bytes: &[u8]) {
        let layout = self.index.as_ref().expect("cold index span");
        let page_size = 1 << layout.page_bits;
        let mut mask = 0;
        for (i, part) in bytes.chunks(page_size).enumerate() {
            let (address, skip) = layout.first_row(offset + (i * page_size) as u64);
            let page = address.page();
            let stored = self.store_rows(layout, page, address.offset() as usize, &part[skip..]);
            if part.len() == page_size && layout.recovered.contains(&page) {
                mask |= if stored {
                    1 << (page - layout.recovered.start)
                } else {
                    u64::MAX
                };
            }
        }
        if mask != 0 {
            layout.fetched.fetch_or(mask, Ordering::Release);
        }
    }

    fn install_packed(&self, layout: &IndexLayout, offset: u64, block: PackedBlock) -> bool {
        let mut slot = self.slot(offset);
        if !slot.expansions.is_empty() {
            return false;
        }
        slot.store_packed(layout, offset, block);
        true
    }

    fn store_rows(&self, layout: &IndexLayout, page: u64, first: usize, bytes: &[u8]) -> bool {
        let mut stored = false;
        let mut rows = bytes.as_chunks::<CHUNK_BYTES>().0;
        let mut at = first;
        while !rows.is_empty() {
            let offset = (page << layout.page_bits) + at as u64;
            let n = (self.width as usize - at % self.width as usize)
                .div_ceil(CHUNK_BYTES)
                .min(rows.len());
            let (records, rest) = rows.split_at(n);
            let start = Address::new(page, at as u64);
            rows = rest;
            at += n * CHUNK_BYTES;
            if let Some(block) = PackedBlock::encode(start, records, layout.capacity) {
                stored |= self.install_packed(layout, offset, block);
            }
        }
        stored
    }

    pub(in crate::store) fn retain_index(&self, log: &HybridLog, from: Address, to: Address) {
        let Some(layout) = self.index.as_ref() else {
            return;
        };
        for page in layout.claim(from, to) {
            let first = if page == 0 { FIRST_VALID_OFFSET } else { 0 };
            let base = log.get(Address::new(page, first));
            let len = (log.page_size() - first) as usize;
            // SAFETY: ColdIndex fills fixed records in zeroed frames. The head callback
            // covers flushed pages, and the allocating session pins them until refresh.
            let bytes = unsafe { std::slice::from_raw_parts(base, len) };
            self.store_rows(layout, page, first as usize, bytes);
        }
    }

    /// Read one word without allocating and reconstructing the 320-byte row.
    /// A different key needs a chain walk through the ordinary read path.
    pub(in crate::store) fn index_word(
        &self,
        address: Address,
        hash: u64,
        target: usize,
    ) -> Option<u64> {
        let layout = self.index.as_ref()?;
        layout.with_row(address, |block, row, entry| {
            let info =
                crate::types::record::RecordInfo::from_word(u64::from_ne_bytes(block.header));
            if info.is_null() || info.is_skip() || info.invalid() || info.tombstone() {
                return None;
            }
            let key_high = block.key_high().get(row).copied().unwrap_or(0);
            let (key, tag, slot, word) = entry.fields(block.upper, key_high);
            if (key | (u64::from(tag) << Address::ADDRESS_BITS)) != hash {
                return None;
            }
            // An extra word may override the main slot when its upper bits
            // differ from the shared prefix for this block.
            if let Some(extra) = block
                .extra_slots(row)
                .iter()
                .find(|e| usize::from(e.slot) == target)
            {
                return Some(u64::from_ne_bytes(extra.word));
            }
            Some(if slot == target { word } else { 0 })
        })?
    }

    pub(in crate::store) fn find_index(
        &self,
        address: Address,
        len: usize,
        align: usize,
    ) -> Option<AlignedBuf> {
        let layout = self.index.as_ref()?;
        if len != CHUNK_BYTES {
            return None;
        }
        layout.with_row(address, |block, row, entry| {
            let header = block.header;
            let upper = block.upper;
            let key_high = block.key_high().get(row).copied().unwrap_or(0);
            let extra = block.extra_slots(row);
            let mut record = entry.decode(&header, upper, key_high, align);
            for e in extra {
                let at = CHUNK_SLOTS_OFFSET + usize::from(e.slot) * 8;
                record.as_mut_slice()[at..at + 8].copy_from_slice(&e.word);
            }
            record
        })
    }
}
