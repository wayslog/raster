mod columns;
mod flushed;
mod packed;
use crate::device::SECTOR;
use crate::device::aligned_buf::{AlignedBuf, UninitAlignedBuf};
use crate::log::LogConfig;
pub(super) use packed::CHUNK_BYTES;
use std::borrow::Cow;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

const SMALL_BLOCK: u64 = 4096;
const MAX_READ: u64 = 128 << 10;
const INDEX_PIECE: u64 = MAX_READ / 4;
const SPAN: u64 = 32 * MAX_READ;
const SECTOR_RESERVATIONS: usize = 4;
pub(super) const SPAN_READS: usize = 4;
const NEARBY: u64 = 16 << 10;
const MIN_LOCAL_READS: u8 = 8;
const MAX_BYTES: u64 = 8 << 20;

#[derive(Clone, Copy, Default)]
pub(super) struct ReadPattern {
    previous: u64,
    consecutive: u8,
    steady: u8,
    origin: u64,
    returning: bool,
    step: i64,
    probing: bool,
}

impl ReadPattern {
    #[inline]
    pub(super) fn observe(&mut self, offset: u64, direct: bool) -> bool {
        let step = offset as i64 - self.previous as i64;
        let distance = step.unsigned_abs();
        let repeated = step == self.step;
        if distance >= MAX_READ {
            self.returning = self.steady >= MIN_LOCAL_READS
                && self.step.unsigned_abs() >= NEARBY
                && if self.step > 0 {
                    step < 0 && offset <= self.origin + MAX_READ
                } else {
                    step > 0 && offset + MAX_READ >= self.origin
                };
            self.origin = offset;
        }
        self.steady = if repeated && direct && (1..MAX_READ).contains(&distance) {
            self.steady.saturating_add(1)
        } else {
            0
        };
        self.step = step;
        self.previous = offset;
        self.consecutive = if (1..NEARBY).contains(&distance) {
            self.consecutive.saturating_add(1)
        } else {
            1
        };
        if self.consecutive >= MIN_LOCAL_READS {
            self.probing = false;
            return true;
        }
        if direct && self.consecutive == 3 && repeated && distance >= SMALL_BLOCK && !self.probing {
            self.probing = true;
            return true;
        }
        false
    }

    pub(super) fn distant_run(&self, blocks: &ColdBlocks) -> bool {
        self.steady >= 1
            && self.step.unsigned_abs() >= NEARBY
            && blocks.span_limit >= SPAN
            && blocks.index.is_some()
    }

    #[inline]
    pub(super) fn needs_prefetch(
        &self,
        blocks: &ColdBlocks,
        page_size: u64,
        sequential: bool,
    ) -> bool {
        let distant = self.distant_run(blocks);
        if distant && !self.revisiting() {
            return self
                .targets(page_size)
                .into_iter()
                .flatten()
                .any(|at| !blocks.index_tile_ready(at));
        }
        (sequential || distant)
            && self.adjacent(page_size).is_some_and(|offsets| {
                offsets
                    .into_iter()
                    .flatten()
                    .any(|at| !blocks.index_tile_ready(at))
            })
    }

    pub(super) fn revisiting(&self) -> bool {
        self.returning
    }

    pub(super) fn targets(&self, page_size: u64) -> [Option<u64>; 2] {
        let mut targets = [None; 2];
        let mut next = self.previous;
        for item in &mut targets {
            let Some(at) = next.checked_add_signed(self.step) else {
                break;
            };
            if at / page_size != self.previous / page_size
                || at % page_size + CHUNK_BYTES as u64 > page_size
            {
                break;
            }
            *item = Some(at);
            next = at;
        }
        targets
    }

    pub(super) fn adjacent(&self, page_size: u64) -> Option<[Option<u64>; 4]> {
        if self.steady < MIN_LOCAL_READS || page_size <= MAX_READ {
            return None;
        }
        let distance = self.step.unsigned_abs();
        let covered = u64::from(self.steady) * distance;
        if covered < MAX_READ / 2 {
            return None;
        }
        let base = self.previous & !(MAX_READ - 1);
        let position = self.previous - base;
        let used = if self.step > 0 {
            position
        } else {
            MAX_READ - 1 - position
        };
        if distance >= NEARBY {
            if self.steady > 2 * MIN_LOCAL_READS && used >= distance {
                return None;
            }
        } else if self.steady > MIN_LOCAL_READS
            && covered - distance >= MAX_READ / 2
            && !(distance..2 * distance).contains(&used)
        {
            return None;
        }
        let next = |from: u64| {
            let target = from.checked_add_signed(self.step.signum() * MAX_READ as i64)?;
            (target / page_size == base / page_size).then_some(target)
        };
        let mut offsets = [None; 4];
        let mut offset = base;
        for (i, out) in offsets.iter_mut().enumerate() {
            if i > 0 && (distance < SMALL_BLOCK / 2 || covered < MAX_READ * (i as u64 + 1)) {
                break;
            }
            let Some(at) = next(offset) else { break };
            *out = Some(at);
            offset = at;
        }
        Some(offsets)
    }
}

#[derive(Default, Clone, Copy)]
struct Coverage {
    base: u64,
    pieces: u32,
}

struct ReadHistory<const N: usize> {
    areas: [Coverage; N],
    previous: usize,
    revisits: u8,
}

impl<const N: usize> Default for ReadHistory<N> {
    fn default() -> Self {
        Self {
            areas: [Coverage::default(); N],
            previous: 0,
            revisits: 0,
        }
    }
}

impl<const N: usize> ReadHistory<N> {
    fn observe(&mut self, i: usize, offset: u64, width: u64) {
        let base = offset & !(width - 1);
        let piece = 1 << ((offset - base) / SMALL_BLOCK);
        let prior = self.areas[i];
        if prior.pieces != 0 {
            if prior.base != base {
                self.areas.fill(Coverage::default());
                self.revisits = 0;
            } else if i != self.previous && prior.pieces & piece == 0 {
                self.revisits = self.revisits.saturating_add(1);
            }
        }
        self.previous = i;
        self.areas[i].base = base;
        self.areas[i].pieces |= piece;
    }

    fn should_expand(&self, i: usize, offset: u64, width: u64, limit: u32) -> bool {
        let area = self.areas[i];
        let pieces = area.pieces.count_ones();
        area.base == offset & !(width - 1)
            && (pieces >= limit || (pieces >= 2 && self.revisits >= MIN_LOCAL_READS))
    }
}

#[derive(Default)]
struct Block {
    offset: u64,
    bytes: Box<[u8]>,
}

impl Block {
    fn slice(&self, offset: u64, len: usize) -> Option<&[u8]> {
        let start = usize::try_from(offset.checked_sub(self.offset)?).ok()?;
        self.bytes.get(start..)?.get(..len)
    }
}

enum Region {
    Whole(Block),
    Partial(Box<[Block]>),
}

impl Region {
    fn index(blocks: &[Block], offset: u64) -> usize {
        let key = offset / SMALL_BLOCK;
        let start = key as usize & (blocks.len() - 1);
        for step in 0..blocks.len() {
            let i = (start + step) & (blocks.len() - 1);
            let b = &blocks[i];
            if b.bytes.is_empty() || b.offset / SMALL_BLOCK == key {
                return i;
            }
        }
        start
    }

    fn get(&self, offset: u64) -> &Block {
        match self {
            Self::Whole(block) => block,
            Self::Partial(blocks) => &blocks[Self::index(blocks, offset)],
        }
    }

    fn refill_width(&self, offset: u64, width: u64) -> Option<u64> {
        let Self::Partial(blocks) = self else {
            return Some(width.min(SMALL_BLOCK));
        };
        let mask = !(width - 1);
        let mut occupied = 0;
        for block in blocks.iter().filter(|b| !b.bytes.is_empty()) {
            if block.offset & mask != offset & mask {
                return None;
            }
            occupied += 1;
        }
        Some(if occupied >= MIN_LOCAL_READS {
            width
        } else {
            SMALL_BLOCK
        })
    }

    fn insert(&mut self, block: Block, available: u64) {
        if self
            .get(block.offset)
            .slice(block.offset, block.bytes.len())
            .is_some()
        {
            return;
        }
        if available <= SMALL_BLOCK || block.bytes.len() as u64 > SMALL_BLOCK {
            *self = Self::Whole(block);
            return;
        }
        let count = 1usize << (available / SMALL_BLOCK).ilog2();
        if !matches!(self, Self::Partial(list) if list.len() == count) {
            *self = Self::Partial((0..count).map(|_| Block::default()).collect());
        }
        if let Self::Partial(blocks) = self {
            let pos = Self::index(blocks, block.offset);
            blocks[pos] = block;
        }
    }
}

pub(in crate::store) struct ColdBlocks {
    width: u64,
    span_limit: u64,
    contiguous_page: bool,
    active_reservations: AtomicUsize,
    pending_spans: Mutex<Vec<Expansion>>,
    column_spans: Option<Box<Mutex<columns::ColumnSpans>>>,
    index: Option<packed::IndexLayout>,
    stride: usize,
    slots: Box<[Mutex<Slot>]>,
}

struct Slot {
    packed: Option<Box<packed::IndexSlot>>,
    columns: Option<Box<columns::ColumnSlot>>,
    flushed: Option<flushed::FlushedBlock>,
    region: Region,
    expansions: Vec<Expansion>,
}

struct Expansion {
    offset: u64,
    len: usize,
    waiters: Vec<WaitingRead>,
    consumed: [Range<usize>; 4],
    awaiting_peer: bool,
}

impl Expansion {
    fn copy_chunk(&mut self, start: usize, bytes: &[u8]) {
        let end = start + bytes.len();
        for waiter in &mut self.waiters {
            let from = start.max(waiter.range.start);
            let to = end.min(waiter.range.end);
            if from < to {
                let buf = waiter.buffer.get_or_insert_with(|| {
                    AlignedBuf::new(
                        waiter.range.len().next_multiple_of(waiter.align),
                        waiter.align,
                    )
                });
                buf.as_mut_slice()[from - waiter.range.start..to - waiter.range.start]
                    .copy_from_slice(&bytes[from - start..to - start]);
            }
        }
        // Each stream consumes a contiguous range in order.
        let consumed = self
            .consumed
            .iter_mut()
            .find(|r| r.end == start || r.end == 0)
            .expect("stream range");
        if consumed.end == 0 {
            consumed.start = start;
        }
        consumed.end = end;
    }
}

pub(super) struct WaitingRead {
    pub(super) buffer: Option<AlignedBuf>,
    pub(super) range: Range<usize>,
    pub(super) align: usize,
    pub(super) deliver: Box<dyn FnOnce(Option<AlignedBuf>) + Send>,
}

pub(super) enum Fill {
    Submit(BlockFill),
    Joined,
    Bypass,
}

#[derive(PartialEq)]
enum Reservation {
    Single,
    Block,
    Span,
}

pub(super) struct BlockFill {
    blocks: Arc<ColdBlocks>,
    offset: u64,
    reservation: Reservation,
}

impl BlockFill {
    fn new(blocks: Arc<ColdBlocks>, offset: u64, reservation: Reservation) -> Self {
        if reservation != Reservation::Single {
            blocks.active_reservations.fetch_add(1, Ordering::AcqRel);
        }
        Self {
            blocks,
            offset,
            reservation,
        }
    }

    fn release_reservation(&mut self) -> bool {
        if self.reservation != Reservation::Single {
            self.reservation = Reservation::Single;
            return self
                .blocks
                .active_reservations
                .fetch_sub(1, Ordering::AcqRel)
                == 1;
        }
        false
    }

    pub(super) fn sample_start(&self, size: usize) -> Option<Instant> {
        let small = self.reservation == Reservation::Single || size as u64 <= SECTOR * 2;
        let piece = self.blocks.width == MAX_READ && size as u64 == INDEX_PIECE;
        let index = self.blocks.index.is_some() && (small || piece);
        (index || (small && self.blocks.column_spans.is_some())).then(Instant::now)
    }

    pub(super) fn is_span(&self) -> bool {
        self.reservation == Reservation::Span
    }

    pub(super) fn complete<'a>(mut self, bytes: impl Into<Cow<'a, [u8]>>, start: Option<Instant>) {
        let bytes = bytes.into();
        let elapsed = start.map(|t| t.elapsed());
        if self.reservation == Reservation::Single {
            self.blocks.slot(self.offset).insert(
                self.offset,
                bytes.into_owned(),
                &self.blocks,
                elapsed,
            );
        } else {
            self.resolve(Some(bytes), elapsed);
        }
    }

    fn resolve(&mut self, bytes: Option<Cow<'_, [u8]>>, elapsed: Option<std::time::Duration>) {
        let mut slot = None;
        let expansion = if self.reservation == Reservation::Span {
            if let Some(bytes) = bytes.as_deref() {
                if self.blocks.index.is_some() {
                    self.blocks.store_index_span(self.offset, bytes);
                } else {
                    self.blocks.store_column_span(self.offset, bytes);
                }
            }
            let mut spans = self
                .blocks
                .pending_spans
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let index = spans
                .iter()
                .position(|s| s.offset == self.offset)
                .expect("reserved span");
            spans.swap_remove(index)
        } else {
            let list = &mut slot.insert(self.blocks.slot(self.offset)).expansions;
            let i = list
                .iter()
                .position(|s| s.offset == self.offset)
                .expect("reserved expansion");
            list.swap_remove(i)
        };
        let ready: Vec<_> = expansion
            .waiters
            .into_iter()
            .map(|w| {
                let record = bytes
                    .as_ref()
                    .map(|b| AlignedBuf::from_bytes_padded(&b[w.range], w.align));
                (w.deliver, record)
            })
            .collect();
        if let (Some(mut guard), Some(bytes)) = (slot.take(), bytes) {
            guard.insert(self.offset, bytes.into_owned(), &self.blocks, elapsed);
        }
        drop(slot);
        let drained = self.release_reservation();
        if drained {
            self.blocks.try_apply_deferred_truncate();
        }
        for (deliver, record) in ready {
            let _ = catch_unwind(AssertUnwindSafe(|| deliver(record)));
        }
    }
}

impl Drop for BlockFill {
    fn drop(&mut self) {
        if self.reservation != Reservation::Single {
            self.resolve(None, None);
        }
    }
}

impl Slot {
    fn insert(
        &mut self,
        offset: u64,
        bytes: Vec<u8>,
        blocks: &ColdBlocks,
        elapsed: Option<std::time::Duration>,
    ) {
        self.flushed = None;
        let width = blocks.width;
        let mut used = 0;
        if let Some(layout) = &blocks.index {
            if let (Some(index), Some(duration)) = (&mut self.packed, elapsed) {
                index.observe_read(duration);
                layout.observe_service(duration);
            }
            if width == MAX_READ && bytes.len() as u64 == INDEX_PIECE {
                self.store_piece(layout, offset, &bytes);
                return;
            }
            if bytes.len() as u64 == width {
                let packed = layout.pack_read(offset, &bytes);
                layout.observe_pack(packed.is_some());
                if let Some(block) = packed {
                    self.store_packed(layout, offset, block);
                    let packed_bytes = self.index_slot(layout).payload_len();
                    if blocks.slots.len() > 1
                        && width >= 2 * SMALL_BLOCK
                        && packed_bytes + 2 * SECTOR as usize <= width as usize
                    {
                        // Size the two 512 B edge-sector table against full `width`
                        // (`count = 32` empty headers + 1 KiB payload) so any later
                        // partial read on a different block (`available = width - used`,
                        // `count <= 16`) resets `Region::Partial` and drops stale edges.
                        for start in [0, (width - SECTOR) as usize] {
                            self.region.insert(
                                Block {
                                    offset: offset + start as u64,
                                    bytes: bytes[start..start + SECTOR as usize].into(),
                                },
                                width,
                            );
                        }
                    }
                    return;
                }
                if let Some(index) = self.packed.take() {
                    index.clear(layout, offset);
                }
            } else if let Some(index) = &self.packed {
                used = index.payload_len();
            }
        } else if blocks.stride != 0 {
            if self.retain_columns(blocks, offset, &bytes, elapsed) {
                return;
            }
            if let Some(columns) = &self.columns {
                used = columns.payload_len();
            }
        }
        if used + bytes.len() > width as usize {
            return;
        }
        let block = Block {
            offset,
            bytes: bytes.into_boxed_slice(),
        };
        self.region.insert(block, width - used as u64);
    }
}

pub(super) enum ReadMode {
    Adaptive,
    Sequential,
    Predicted,
}

pub(super) enum BlockRead {
    Hit(AlignedBuf),
    Flushed(UninitAlignedBuf),
    Read { prefix: usize, len: usize },
    Bypass,
}

impl ColdBlocks {
    pub(super) fn new(config: LogConfig, segment_bits: u32) -> Self {
        let window = config.memory_pages.next_power_of_two() << config.page_bits;
        let budget = (window / 32).clamp(SMALL_BLOCK, MAX_BYTES);
        let width = MAX_READ
            .min(1 << config.page_bits.min(segment_bits))
            .min(budget);
        Self {
            width,
            span_limit: (1 << config.page_bits.min(segment_bits)).min(budget / 2),
            contiguous_page: segment_bits >= config.page_bits,
            active_reservations: AtomicUsize::new(0),
            column_spans: None,
            pending_spans: Mutex::new(Vec::new()),
            index: None,
            stride: 0,
            slots: (0..budget / width)
                .map(|_| {
                    Mutex::new(Slot {
                        packed: None,
                        columns: None,
                        flushed: None,
                        region: Region::Whole(Block::default()),
                        expansions: Vec::new(),
                    })
                })
                .collect(),
        }
    }

    #[inline]
    pub(in crate::store) fn has_active_reservations(&self) -> bool {
        self.active_reservations.load(Ordering::Acquire) != 0
    }

    fn slot(&self, offset: u64) -> MutexGuard<'_, Slot> {
        self.slots[(offset >> self.width.trailing_zeros()) as usize & (self.slots.len() - 1)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn fill(
        self: &Arc<Self>,
        offset: u64,
        expanded_len: Option<usize>,
        subscribe: impl FnOnce() -> WaitingRead,
    ) -> Fill {
        let reservation = if let Some(len) = expanded_len {
            if len as u64 > self.width {
                let mut spans = self
                    .pending_spans
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(active) = spans.iter_mut().find(|s| s.offset == offset) {
                    if active.len != len {
                        return Fill::Bypass;
                    }
                    let waiter = subscribe();
                    if active.consumed.iter().any(|range| {
                        range.start < waiter.range.end && range.end > waiter.range.start
                    }) {
                        return Fill::Bypass;
                    }
                    active.waiters.push(waiter);
                    return Fill::Joined;
                }
                if spans.len() == SPAN_READS {
                    return Fill::Bypass;
                }
                spans.push(Expansion {
                    offset,
                    len,
                    waiters: Vec::new(),
                    consumed: std::array::from_fn(|_| 0..0),
                    awaiting_peer: false,
                });
                Reservation::Span
            } else {
                let mut slot = self.slot(offset);
                if let Some(active) = slot
                    .expansions
                    .iter_mut()
                    .find(|a| a.offset == offset && a.len == len)
                {
                    active.waiters.push(subscribe());
                    return Fill::Joined;
                }
                if !slot.expansions.is_empty() {
                    return Fill::Bypass;
                }
                slot.expansions.push(Expansion {
                    offset,
                    len,
                    waiters: Vec::new(),
                    consumed: std::array::from_fn(|_| 0..0),
                    awaiting_peer: false,
                });
                Reservation::Block
            }
        } else {
            Reservation::Single
        };
        Fill::Submit(BlockFill::new(self.clone(), offset, reservation))
    }

    pub(super) fn lookup(
        &self,
        offset: u64,
        len: usize,
        align: usize,
        mode: ReadMode,
    ) -> BlockRead {
        let unit = self.width.min(SMALL_BLOCK);
        if len as u64 > unit {
            return BlockRead::Bypass;
        }
        let mut slot = self.slot(offset);
        if let Some(block) = &slot.flushed
            && let Some(bytes) = block.suffix(offset)
        {
            let count = bytes.len().min(len);
            let padded_len = len.next_multiple_of(align);
            let mut buffer = UninitAlignedBuf::new(padded_len, align);
            let dst = buffer.as_mut_uninit_slice(padded_len);
            dst[..count].copy_from_slice(&bytes[..count]);
            if count < len {
                drop(slot);
                let next = offset + count as u64;
                let other = self.slot(next);
                let Some(tail) = other
                    .flushed
                    .as_ref()
                    .and_then(|b| b.suffix(next))
                    .and_then(|rest| rest.get(..len - count))
                else {
                    return BlockRead::Bypass;
                };
                dst[count..len].copy_from_slice(tail);
            }
            dst[len..padded_len].fill(MaybeUninit::new(0));
            return BlockRead::Flushed(buffer);
        }
        let mut expand = false;
        if let Some(set) = &slot.columns {
            let i = self.column_part(offset);
            if let Some(block) = set.get(i, offset, self.width) {
                let within = offset % self.width;
                let count = len.min((self.width - within) as usize);
                let mut record = AlignedBuf::new(len.next_multiple_of(align), align);
                let dst = &mut record.as_mut_slice()[..len];
                block.copy_to(within as usize, &mut dst[..count]);
                if count < len {
                    drop(slot);
                    let next = offset + count as u64;
                    let other = self.slot(next);
                    let Some(rest) = other
                        .columns
                        .as_ref()
                        .and_then(|blocks| blocks.get(self.column_part(next), next, self.width))
                    else {
                        return BlockRead::Bypass;
                    };
                    rest.copy_to(0, &mut dst[count..]);
                }
                return BlockRead::Hit(record);
            }
            expand = set.should_expand(i, offset, self.width);
        }
        let block = slot.region.get(offset);
        if let Some(bytes) = block.slice(offset, len) {
            return BlockRead::Hit(AlignedBuf::from_bytes_padded(bytes, align));
        }
        let preferred = match mode {
            ReadMode::Predicted => None,
            ReadMode::Sequential => Some(self.width),
            ReadMode::Adaptive => match &self.index {
                Some(layout) => slot
                    .index_slot(layout)
                    .read_width(layout, offset, self.width),
                None => self
                    .column_history()
                    .and_then(|history| history.read_width(offset)),
            },
        };
        let block = slot.region.get(offset);
        let within_unit = offset & (unit - 1);
        let first = (unit - within_unit) as usize;
        let refill = preferred.or_else(|| {
            if expand {
                Some(self.width)
            } else if !block.bytes.is_empty() && block.offset & !(unit - 1) == offset - within_unit
            {
                slot.region.refill_width(offset, self.width)
            } else {
                None
            }
        });
        if len > first
            && let Some(bytes) = block.slice(offset, first)
        {
            let mut buf = AlignedBuf::new(len.next_multiple_of(align), align);
            buf.as_mut_slice()[..first].copy_from_slice(bytes);
            drop(slot);
            let next = offset + first as u64;
            if let Some(rest) = self.slot(next).region.get(next).slice(next, len - first) {
                buf.as_mut_slice()[first..len].copy_from_slice(rest);
                return BlockRead::Hit(buf);
            }
        }
        if let Some(width) = refill {
            let prefix = offset & (width - 1);
            if prefix + len as u64 <= width {
                return BlockRead::Read {
                    prefix: prefix as usize,
                    len: width as usize,
                };
            }
        }
        let prefix = (offset % SECTOR) as usize;
        if len + prefix > unit as usize || offset % self.width + len as u64 > self.width {
            return BlockRead::Bypass;
        }
        BlockRead::Read {
            prefix,
            len: len + prefix,
        }
    }

    #[cfg(test)]
    fn insert(&self, offset: u64, bytes: Vec<u8>) {
        self.slot(offset).insert(offset, bytes, self, None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strided_targets_stop_before_the_first_incomplete_record() {
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let mut pattern = ReadPattern::default();
        let page = 1 << 25;
        let step = 80 * CHUNK_BYTES as u64;
        let partial = page + page / CHUNK_BYTES as u64 * CHUNK_BYTES as u64;
        for i in (2..=6).rev() {
            pattern.observe(partial - i * step, true);
        }
        assert!(pattern.distant_run(&blocks));
        assert_eq!(pattern.targets(page), [Some(partial - step), None]);
        for i in (1..=5).rev() {
            pattern.observe(page + i * step, true);
        }
        assert!(pattern.distant_run(&blocks));
        assert_eq!(pattern.targets(page), [Some(page), None]);
        pattern.observe(123, true);
        assert!(!pattern.distant_run(&blocks));
    }

    #[test]
    fn predicted_sectors_cover_the_whole_row_and_share_the_request() {
        use crate::types::address::{Address, AtomicAddress};
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let blocks = Arc::new(blocks);
        let begin = AtomicAddress::new(Address::new(1, 0));
        let page = 1 << 25;
        let (single, start, len) = blocks.reserve_adjacent(page, &begin, true).unwrap();
        assert_eq!((start, len), (Address::new(1, 0), 512));
        drop(single);
        let at = page + CHUNK_BYTES as u64;
        let (fill, start, len) = blocks.reserve_adjacent(at, &begin, true).unwrap();
        assert_eq!((start, len), (Address::new(1, 0), 1024));
        let (tx, rx) = std::sync::mpsc::channel();
        assert!(matches!(
            blocks.fill(page, Some(len), || WaitingRead {
                buffer: None,
                range: CHUNK_BYTES..2 * CHUNK_BYTES,
                align: 64,
                deliver: Box::new(move |row| tx.send(row.unwrap()).unwrap()),
            }),
            Fill::Joined
        ));
        let mut bytes = vec![1; len];
        bytes[CHUNK_BYTES..2 * CHUNK_BYTES].fill(2);
        fill.complete(bytes, None);
        assert_eq!(rx.try_recv().unwrap().as_slice(), [2; CHUNK_BYTES]);
        assert!(blocks.reserve_adjacent(at, &begin, true).is_none());
        let BlockRead::Hit(record) = blocks.lookup(at, len - CHUNK_BYTES, 64, ReadMode::Adaptive)
        else {
            panic!("missing predicted sector");
        };
        assert_eq!(&record.as_slice()[..CHUNK_BYTES], [2; CHUNK_BYTES]);
    }

    #[test]
    fn adjacent_sectors_resolve_independently_and_pin_the_oldest_read() {
        use crate::types::address::{Address, AtomicAddress};

        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let blocks = Arc::new(blocks);
        let page = 1 << 25;
        let floor = AtomicAddress::new(Address::new(1, 0));
        let reserve = |offset| blocks.reserve_adjacent(page + offset, &floor, true);
        let (second, _, len) = reserve(2 * NEARBY).unwrap();
        let (first, _, _) = reserve(NEARBY).unwrap();
        assert_eq!(blocks.pending_floor(), Address::new(1, NEARBY));
        assert!(reserve(NEARBY).is_none());
        assert!(blocks.reserve_adjacent(page, &floor, false).is_none());

        let (tx, rx) = std::sync::mpsc::channel();
        for i in 1..=2 {
            let tx = tx.clone();
            assert!(matches!(
                blocks.fill(page + i * NEARBY, Some(len), || WaitingRead {
                    buffer: None,
                    range: 0..CHUNK_BYTES,
                    align: 64,
                    deliver: Box::new(move |row| tx
                        .send((i, row.map(|r| r.as_slice()[0])))
                        .unwrap()),
                }),
                Fill::Joined
            ));
        }
        drop(first);
        assert_eq!(rx.try_recv().unwrap(), (1, None));
        assert_eq!(blocks.pending_floor(), Address::new(1, 2 * NEARBY));
        second.complete(vec![7; len], None);
        assert_eq!(rx.try_recv().unwrap(), (2, Some(7)));
        assert_eq!(blocks.pending_floor(), Address::MAX);
        assert!(reserve(2 * NEARBY).is_none());
        assert!(reserve(NEARBY).is_some());
    }

    #[test]
    fn only_returning_to_the_same_interval_promotes_a_strided_scan() {
        let mut pattern = ReadPattern::default();
        for (start, revisited) in [(4096, false), (8192, true), (8 * MAX_READ, false)] {
            for i in 0..20 {
                pattern.observe(start + i * NEARBY, true);
            }
            assert_eq!(pattern.revisiting(), revisited);
        }
    }
    #[test]
    fn page_padding_preserves_the_start_of_a_strided_scan() {
        let mut pattern = ReadPattern::default();
        let page = 1 << 22;
        let first = page - 20 * NEARBY;
        for i in 0..40 {
            pattern.observe(first + i * NEARBY + if i >= 20 { 64 } else { 0 }, true);
        }
        pattern.observe(first + 320, true);
        assert!(pattern.revisiting());
        for i in 1..20 {
            pattern.observe(first + 320 + i * NEARBY, true);
        }
        pattern.observe(first + 10 * MAX_READ, true);
        assert!(!pattern.revisiting());
    }

    #[test]
    fn distant_runs_need_a_stable_step_and_a_direct_index() {
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        let mut pattern = ReadPattern::default();
        for i in 0..48 {
            pattern.observe(64 + i * MAX_READ * 3 / 4, true);
            assert!(!pattern.distant_run(&blocks));
        }
        blocks.enable_index(25);
        assert!(pattern.distant_run(&blocks));
        pattern.observe(0, true);
        assert!(!pattern.distant_run(&blocks));
    }

    #[test]
    fn stable_read_ahead_stays_inside_the_page_and_stops_on_a_jump() {
        let mut pattern = ReadPattern::default();
        let page_size = 4 * MAX_READ;
        for i in 0..=8 {
            pattern.observe(1024 + i * SMALL_BLOCK, true);
            assert_eq!(pattern.adjacent(page_size), None);
        }
        for i in 9..=17 {
            pattern.observe(1024 + i * SMALL_BLOCK, true);
        }
        assert_eq!(
            pattern.adjacent(page_size),
            Some([Some(MAX_READ), None, None, None,])
        );
        assert_eq!(pattern.adjacent(MAX_READ), None);
        for i in 18..=65 {
            pattern.observe(1024 + i * SMALL_BLOCK, true);
        }
        assert_eq!(
            pattern.adjacent(8 * MAX_READ),
            Some([Some(3 * MAX_READ), Some(4 * MAX_READ), None, None,])
        );
        assert_eq!(
            pattern.adjacent(page_size),
            Some([Some(3 * MAX_READ), None, None, None,])
        );
        pattern.observe(17, true);
        assert_eq!(pattern.adjacent(page_size), None);
        for i in 0..=65 {
            pattern.observe(8 * MAX_READ - 1 - i * SMALL_BLOCK, true);
        }
        assert_eq!(
            pattern.adjacent(8 * MAX_READ),
            Some([Some(4 * MAX_READ), Some(3 * MAX_READ), None, None,])
        );
        for i in 0..=65 {
            pattern.observe(i * SMALL_BLOCK, false);
        }
        assert_eq!(pattern.adjacent(8 * MAX_READ), None);
    }

    #[test]
    fn adjacent_reservations_pin_the_earliest_active_index_read() {
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let cache = Arc::new(blocks);
        let page = 1 << 25;
        let floor = crate::types::address::AtomicAddress::new(crate::types::address::Address::new(
            0,
            crate::log::FIRST_VALID_OFFSET,
        ));
        let (first, _, _) = cache
            .reserve_adjacent(page + MAX_READ, &floor, false)
            .unwrap();
        assert!(
            cache
                .reserve_adjacent(page + MAX_READ, &floor, false)
                .is_none()
        );
        assert_eq!(
            cache.pending_floor(),
            crate::types::address::Address::new(1, MAX_READ)
        );
        let Fill::Submit(span) = cache.fill(SPAN, Some(SPAN as usize), || unreachable!()) else {
            unreachable!()
        };
        assert_eq!(
            cache.pending_floor(),
            crate::types::address::Address::new(0, SPAN)
        );
        drop(span);
        assert_eq!(
            cache.pending_floor(),
            crate::types::address::Address::new(1, MAX_READ)
        );
        drop(first);
        assert_eq!(cache.pending_floor(), crate::types::address::Address::MAX);
        assert!(
            cache
                .reserve_adjacent(page + MAX_READ, &floor, false)
                .is_some()
        );
    }

    #[test]
    fn alternating_blocks_expand_sooner_only_while_the_working_set_fits() {
        let width = 128 << 10;
        let mut history = ReadHistory::<8>::default();
        for region in 0..8 {
            let offset = region as u64 * width;
            history.observe(region, offset, width);
        }
        for region in 0..8 {
            let offset = region as u64 * width;
            history.observe(region, offset + 512, width);
        }
        assert_eq!(history.revisits, 0);
        for region in 0..8 {
            let offset = region as u64 * width;
            history.observe(region, offset + SMALL_BLOCK, width);
        }
        assert!(history.should_expand(0, 512, width, 8));
        assert!(!history.should_expand(0, 8 * width, width, 8));
        history.observe(1, width * 9, width);
        assert!(!history.should_expand(0, 512, width, 8));
        history.observe(0, 0, width);
        history.observe(0, SMALL_BLOCK, width);
        assert!(!history.should_expand(0, 512, width, 8));
    }

    #[test]
    fn concurrent_spans_share_exact_ranges_without_displacing_block_reads() {
        let mut cache = ColdBlocks::new(
            LogConfig {
                page_bits: 14,
                memory_pages: 8,
                ..LogConfig::default()
            },
            14,
        );
        cache.enable_columns(64);
        let blocks = Arc::new(cache);
        let bytes = blocks.width as usize * 2;
        let Fill::Submit(small) = blocks.fill(0, Some(4096), || unreachable!()) else {
            panic!("expected a block")
        };
        let reserve = |offset| blocks.fill(offset, Some(bytes), || unreachable!());
        let mut busy: Vec<_> = (0..SPAN_READS)
            .map(|i| {
                let Fill::Submit(req) = reserve(i as u64 * MAX_BYTES) else {
                    panic!("expected a span")
                };
                req
            })
            .collect();
        assert!(matches!(reserve(SPAN), Fill::Bypass));
        assert!(matches!(
            blocks.fill(0, Some(bytes * 2), || unreachable!()),
            Fill::Bypass
        ));
        let (tx, rx) = std::sync::mpsc::channel();
        for i in 0..2 {
            let send = tx.clone();
            assert!(matches!(
                blocks.fill(i * MAX_BYTES, Some(bytes), || WaitingRead {
                    buffer: None,
                    range: 512..520,
                    align: 8,
                    deliver: Box::new(move |r| send.send((i, r.map(|b| b.as_slice()[0]))).unwrap()),
                }),
                Fill::Joined
            ));
        }
        drop(busy.remove(1));
        assert_eq!(rx.recv().unwrap(), (1, None));
        let Fill::Submit(reuse) = reserve(SPAN) else {
            panic!("expected free capacity")
        };
        busy.remove(0).complete(vec![9; bytes], None);
        assert_eq!(rx.recv().unwrap(), (0, Some(9)));
        assert!(matches!(
            blocks.fill(MAX_BYTES, Some(4096), || unreachable!()),
            Fill::Bypass
        ));
        drop((small, reuse, busy));
        assert!(blocks.pending_spans.lock().unwrap().is_empty());
    }

    #[test]
    fn failed_expansion_wakes_all_waiters_and_releases_only_its_own_slot() {
        let blocks = Arc::new(ColdBlocks::new(LogConfig::default(), 30));
        let reserve = |offset| blocks.fill(offset, Some(4096), || unreachable!());
        let Fill::Submit(first) = reserve(0) else {
            panic!("first read")
        };
        let Fill::Submit(other) = reserve(blocks.width) else {
            panic!("other slot")
        };
        let (tx, rx) = std::sync::mpsc::channel();
        for id in 0..2 {
            let tx = tx.clone();
            assert!(matches!(
                blocks.fill(0, Some(4096), || WaitingRead {
                    buffer: None,
                    range: 8..16,
                    align: 8,
                    deliver: Box::new(move |record| {
                        tx.send((id, record.is_some())).unwrap();
                        if id == 0 {
                            panic!("panicking wake");
                        }
                    }),
                }),
                Fill::Joined
            ));
        }
        assert!(matches!(reserve(MAX_BYTES), Fill::Bypass));
        drop(first);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            vec![(0, false), (1, false)]
        );
        assert!(matches!(reserve(0), Fill::Submit(_)));
        assert!(matches!(reserve(blocks.width + MAX_BYTES), Fill::Bypass));
        other.complete(vec![2; 4096], None);
        assert!(matches!(reserve(blocks.width), Fill::Submit(_)));
    }

    #[test]
    fn adjacent_miss_expands_only_within_one_block() {
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        assert!(matches!(
            blocks.lookup(576, 448, 64, ReadMode::Adaptive),
            BlockRead::Read {
                prefix: 64,
                len: 512
            }
        ));
        let mut first = vec![7; 512];
        first[64..].fill(9);
        blocks.insert(512, first);
        let BlockRead::Hit(bytes) = blocks.lookup(576, 448, 64, ReadMode::Adaptive) else {
            panic!("expected the record in the first sector");
        };
        assert_eq!(bytes.as_slice(), &[9; 448]);
        assert!(bytes.as_ptr().addr().is_multiple_of(64));
        assert!(matches!(
            blocks.lookup(1280, 256, 64, ReadMode::Adaptive),
            BlockRead::Read {
                prefix: 1280,
                len: 4096
            }
        ));
        assert!(matches!(
            blocks.lookup(MAX_READ - 256, 768, 64, ReadMode::Adaptive),
            BlockRead::Bypass
        ));
        assert!(matches!(
            blocks.lookup(4096, 512, 64, ReadMode::Adaptive),
            BlockRead::Read {
                prefix: 0,
                len: 512
            }
        ));
    }

    #[test]
    fn regular_direct_reads_probe_once_until_a_longer_run_confirms_locality() {
        let mut pattern = ReadPattern::default();
        let mut series = |offset: u64| pattern.observe(offset, true);
        assert!(!series(0));
        assert!(!series(8192));
        assert!(series(16384));
        for i in 0..7 {
            assert!(!series((1 << 20) + i * 8192));
        }
        assert!(series((1 << 20) + 7 * 8192));
        assert!(!series(16384));
        assert!(!series(8192));
        assert!(series(0));

        let mut mixed = ReadPattern::default();
        for offset in [0, 8192, 0, 8192, 12288, 13312] {
            assert!(!mixed.observe(offset, true));
        }
    }

    #[test]
    fn read_ahead_requires_locality_and_resets_on_a_jump() {
        let mut pattern = ReadPattern::default();
        for i in 0..7 {
            assert!(!pattern.observe(64 + i * 8192, false));
        }
        assert!(pattern.observe(64 + 7 * 8192, false));
        assert!(!pattern.observe(1 << 20, false));
        assert!(!pattern.observe(1 << 21, false));
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        let BlockRead::Read { prefix, len } = blocks.lookup(8192, 512, 8, ReadMode::Sequential)
        else {
            panic!("expected a wider read");
        };
        assert_eq!(prefix, 8192);
        assert_eq!(len, MAX_READ as usize);
        assert_eq!(blocks.slots.len() as u64 * blocks.width, MAX_BYTES);
    }

    #[test]
    fn scattered_reads_expand_only_after_revisiting_a_dense_region() {
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        let probe = || blocks.lookup(512, 512, 8, ReadMode::Adaptive);
        for i in [0, 21, 4, 8, 13, 2, 18] {
            blocks.insert(i * SMALL_BLOCK, vec![1; 512]);
        }
        assert!(matches!(probe(), BlockRead::Read { len: 4096, .. }));
        blocks.insert(6 * SMALL_BLOCK, vec![1; 512]);
        assert!(matches!(
            blocks.lookup(9 * SMALL_BLOCK, 512, 8, ReadMode::Adaptive),
            BlockRead::Read { len: 512, .. }
        ));
        let BlockRead::Read { prefix, len } = probe() else {
            panic!("expected a dense region read");
        };
        assert_eq!((prefix, len), (512, MAX_READ as usize));
        blocks.insert(MAX_BYTES + 22 * SMALL_BLOCK, vec![2; 512]);
        assert!(matches!(
            probe(),
            BlockRead::Read {
                prefix: 0,
                len: 512
            }
        ));
        assert!(matches!(
            blocks.lookup(960, 576, 8, ReadMode::Adaptive),
            BlockRead::Read {
                prefix: 448,
                len: 1024
            }
        ));
    }

    #[test]
    fn disjoint_sectors_survive_until_the_region_is_filled() {
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.insert(512, vec![1; 512]);
        blocks.insert(4096, vec![2; 512]);
        assert!(matches!(
            blocks.lookup(512, 512, 8, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
        assert!(matches!(
            blocks.lookup(4096, 512, 8, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
        blocks.insert(0, vec![3; blocks.width as usize]);
        blocks.insert(512, vec![1; 512]);
        let BlockRead::Hit(bytes) = blocks.lookup(512, 512, 8, ReadMode::Adaptive) else {
            panic!("expected a complete region");
        };
        assert_eq!(bytes.as_slice(), &[3; 512]);
    }

    #[test]
    fn read_ahead_stays_in_the_requested_segment_after_truncation() {
        let blocks = ColdBlocks::new(LogConfig::default(), 11);
        assert!(matches!(
            blocks.lookup(2560, 512, 8, ReadMode::Sequential),
            BlockRead::Read {
                prefix: 512,
                len: 2048
            }
        ));
        assert!(matches!(
            blocks.lookup(3840, 768, 8, ReadMode::Sequential),
            BlockRead::Bypass
        ));
        let sectors = ColdBlocks::new(LogConfig::default(), 9);
        assert!(matches!(
            sectors.lookup(640, 384, 8, ReadMode::Sequential),
            BlockRead::Read {
                prefix: 128,
                len: 512
            }
        ));
        assert!(matches!(
            sectors.lookup(640, 896, 8, ReadMode::Sequential),
            BlockRead::Bypass
        ));
    }

    #[test]
    fn sectors_with_the_same_page_offset_share_the_available_payload() {
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        for i in 0..8 {
            blocks.insert(i * MAX_BYTES + 512, vec![i as u8; 512]);
        }
        for i in 0..8 {
            let BlockRead::Hit(record) =
                blocks.lookup(i * MAX_BYTES + 640, 384, 64, ReadMode::Adaptive)
            else {
                panic!("missing sector")
            };
            assert_eq!(record.as_slice(), &[i as u8; 384]);
        }
        let mut region = Region::Whole(Block::default());
        for i in 0..7 {
            region.insert(
                Block {
                    offset: i * MAX_BYTES,
                    bytes: vec![i as u8; 4096].into(),
                },
                3 * SMALL_BLOCK - 1,
            );
        }
        let Region::Partial(entries) = region else {
            panic!("expected partial blocks")
        };
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries.iter().map(|entry| entry.bytes.len()).sum::<usize>(),
            8192
        );
    }

    #[test]
    fn split_sector_reads_fit_one_piece_only_inside_the_same_region() {
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        let start = SMALL_BLOCK - 192;
        assert!(matches!(
            blocks.lookup(start, 704, 64, ReadMode::Adaptive),
            BlockRead::Read {
                prefix: 320,
                len: 1024
            }
        ));
        let data: Vec<u8> = (0..1024).map(|i| (i / 256) as u8).collect();
        blocks.insert(SMALL_BLOCK - SECTOR, data.clone());
        let BlockRead::Hit(record) = blocks.lookup(start, 704, 64, ReadMode::Adaptive) else {
            panic!("expected the sector pair")
        };
        assert_eq!(record.as_slice(), &data[320..]);
        assert!(matches!(
            blocks.lookup(3 * SMALL_BLOCK - 192, 4096, 64, ReadMode::Adaptive),
            BlockRead::Bypass
        ));
        assert!(matches!(
            blocks.lookup(blocks.width - 192, 704, 64, ReadMode::Adaptive),
            BlockRead::Bypass
        ));
    }

    #[test]
    fn split_record_requires_both_neighbors() {
        let blocks = ColdBlocks::new(LogConfig::default(), 30);
        let offset = blocks.width - 64;
        blocks.insert(0, vec![3; blocks.width as usize]);
        assert!(matches!(
            blocks.lookup(offset, 576, 64, ReadMode::Sequential),
            BlockRead::Bypass
        ));
        blocks.insert(blocks.width, vec![7; 512]);
        let BlockRead::Hit(hit) = blocks.lookup(offset, 576, 64, ReadMode::Sequential) else {
            panic!("expected a record spanning adjacent blocks");
        };
        assert_eq!(&hit.as_slice()[..64], &[3; 64]);
        assert_eq!(&hit.as_slice()[64..], &[7; 512]);
    }

    #[test]
    fn late_shorter_completion_preserves_full_block_and_distinguishes_collisions() {
        let blocks = ColdBlocks::new(
            LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            30,
        );
        blocks.insert(0, vec![5; 4096]);
        blocks.insert(512, vec![5; 512]);
        assert!(matches!(
            blocks.lookup(3584, 512, 8, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
        blocks.insert(4096, vec![7; 512]);
        assert!(matches!(
            blocks.lookup(0, 512, 8, ReadMode::Adaptive),
            BlockRead::Read {
                prefix: 0,
                len: 512
            }
        ));
        let BlockRead::Hit(bytes) = blocks.lookup(4096, 512, 8, ReadMode::Adaptive) else {
            panic!("expected the replacement sector");
        };
        assert_eq!(bytes.as_slice(), &[7; 512]);
    }
}
