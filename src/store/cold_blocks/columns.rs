use super::{Block, ColdBlocks, Coverage, MAX_BYTES, MAX_READ, ReadHistory, Region, SPAN, Slot};
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;

const PARTS: usize = 16;
const ENTRIES: usize = 2 * PARTS;
const MIN_PIECES: u32 = 4;
const SPAN_COUNT: usize = ENTRIES * (MAX_BYTES / SPAN) as usize;

#[derive(Default, Clone, Copy)]
struct ColumnSpan {
    coverage: Coverage,
    skip_expansion: bool,
}

pub(super) struct ColumnSpans {
    ranges: [ColumnSpan; SPAN_COUNT],
    previous: Option<u64>,
    slow_samples: u64,
    repeated: u8,
    conflicts: u64,
    recent_fit: bool,
}

impl Default for ColumnSpans {
    fn default() -> Self {
        Self {
            ranges: [ColumnSpan::default(); SPAN_COUNT],
            previous: None,
            slow_samples: 0,
            repeated: 0,
            conflicts: 0,
            recent_fit: false,
        }
    }
}

impl ColumnSpans {
    fn index(base: u64) -> usize {
        (base / SPAN) as usize % SPAN_COUNT
    }

    fn sample(&mut self, offset: u64, duration: Duration, repeatable: bool) -> bool {
        let slow = duration >= Duration::from_millis(1) && repeatable;
        self.slow_samples = self.slow_samples << 1 | u64::from(slow);
        if !repeatable {
            self.repeated = 0;
            return false;
        }
        self.repeated = self.repeated.saturating_add(1);
        let base = offset & !(SPAN - 1);
        let area = &mut self.ranges[Self::index(base)];
        let conflict = area.coverage.pieces != 0 && area.coverage.base != base;
        if self.previous != Some(base) {
            self.conflicts = self.conflicts << 1 | u64::from(conflict);
            self.previous = Some(base);
        }
        if conflict {
            *area = ColumnSpan::default();
        }
        area.coverage.base = base;
        area.coverage.pieces |= 1 << ((offset - base) / MAX_READ);
        !area.skip_expansion
    }

    fn record_fit(&mut self, offset: u64, fits: bool) {
        let base = offset & !(SPAN - 1);
        let area = &mut self.ranges[Self::index(base)];
        if !fits && area.coverage.base == base {
            area.skip_expansion = true;
        }
        self.recent_fit = fits;
    }

    pub(super) fn read_width(&self, offset: u64) -> Option<u64> {
        if self.conflicts != 0 {
            return None;
        }
        let base = offset & !(SPAN - 1);
        let area = &self.ranges[Self::index(base)];
        if area.skip_expansion || area.coverage.base != base {
            return None;
        }
        let pieces = area.coverage.pieces | (1 << ((offset - base) / MAX_READ));
        let slow = self.slow_samples.count_ones();
        let nearby = slow >= 4 && (pieces & (pieces >> 1)).count_ones() >= 2;
        let dispersed =
            pieces.count_ones() >= 2 && (self.repeated >= 16 || (self.repeated >= 8 && slow >= 2));
        (nearby || dispersed).then_some(if self.recent_fit { SPAN } else { MAX_READ })
    }
}

pub(super) struct Columns {
    offset: u64,
    pattern: Box<[u8]>,
    positions: Box<[u16]>,
    values: Box<[u8]>,
}

impl Columns {
    fn payload_len(&self) -> usize {
        self.pattern.len() + size_of_val(&*self.positions) + self.values.len()
    }

    fn encode(offset: u64, bytes: &[u8], stride: usize) -> Option<Self> {
        let period = &bytes[..stride];
        let rows = bytes.len().div_ceil(stride);
        let limit = (bytes.len() / PARTS - stride) / (rows + size_of::<u16>());
        let mut mask = vec![0; stride];
        for row in bytes[stride..].chunks(stride) {
            for ((changed, x), y) in mask.iter_mut().zip(row).zip(period) {
                *changed |= x ^ y;
            }
        }
        let mut positions = Vec::new();
        for (i, &v) in mask.iter().enumerate() {
            if v != 0 {
                if positions.len() == limit {
                    return None;
                }
                positions.push(i as u16);
            }
        }
        let mut values = Vec::with_capacity(rows * positions.len());
        for row in bytes.chunks(stride) {
            for &pos in &positions {
                values.push(row.get(pos as usize).copied().unwrap_or(0));
            }
        }
        Some(Self {
            offset,
            pattern: period.into(),
            positions: positions.into_boxed_slice(),
            values: values.into_boxed_slice(),
        })
    }

    pub(super) fn copy_to(&self, mut at: usize, mut dst: &mut [u8]) {
        let stride = self.pattern.len();
        while !dst.is_empty() {
            let row = at / stride;
            let pos = at % stride;
            let n = (stride - pos).min(dst.len());
            let (part, rest) = dst.split_at_mut(n);
            part.copy_from_slice(&self.pattern[pos..pos + n]);
            let changed = &self.values[row * self.positions.len()..];
            for (&p, &value) in self.positions.iter().zip(changed) {
                if (pos..pos + n).contains(&(p as usize)) {
                    part[p as usize - pos] = value;
                }
            }
            at += n;
            dst = rest;
        }
    }
}

#[derive(Default)]
pub(super) struct ColumnSlot {
    history: ReadHistory<PARTS>,
    entries: [Option<Box<Columns>>; ENTRIES],
}

impl ColumnSlot {
    pub(super) fn get(&self, i: usize, offset: u64, width: u64) -> Option<&Columns> {
        self.entries[i]
            .as_deref()
            .filter(|b| b.offset == offset & !(width - 1))
    }

    pub(super) fn should_expand(&self, i: usize, offset: u64, width: u64) -> bool {
        self.history
            .should_expand(i % PARTS, offset, width, MIN_PIECES)
    }

    pub(super) fn payload_len(&self) -> usize {
        self.entries.iter().flatten().map(|b| b.payload_len()).sum()
    }

    fn competes(&self, offset: u64) -> bool {
        self.entries.iter().any(Option::is_some)
            || self
                .history
                .areas
                .iter()
                .any(|e| e.pieces != 0 && e.base != offset)
    }
}

impl ColdBlocks {
    pub(in crate::store) fn enable_columns(&mut self, stride: usize) {
        if (64..=self.width as usize / (PARTS * 2)).contains(&stride) {
            self.stride = stride;
            if self.span_limit >= SPAN {
                self.column_spans = Some(Box::default());
            }
        }
    }

    pub(super) fn column_history(&self) -> Option<MutexGuard<'_, ColumnSpans>> {
        self.column_spans
            .as_ref()
            .map(|spans| spans.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub(super) fn store_column_span(&self, base: u64, bytes: &[u8]) {
        if let Some(mut history) = self.column_history() {
            let area = &mut history.ranges[ColumnSpans::index(base)];
            if area.coverage.base == base {
                area.skip_expansion = true;
            }
        }
        let mut packable = 0;
        for (n, chunk) in bytes.chunks_exact(self.width as usize).enumerate() {
            let offset = base + n as u64 * self.width;
            if let Some(block) = Columns::encode(offset, chunk, self.stride) {
                packable += 1;
                let mut slot = self.slot(offset);
                if slot.expansions.is_empty() {
                    slot.store_columns(self.column_part(offset), block, self.width);
                }
            }
        }
        if let Some(mut history) = self.column_history() {
            history.record_fit(base, packable * self.width >= bytes.len() as u64 / 2);
        }
    }

    pub(super) fn column_part(&self, offset: u64) -> usize {
        let shift = self.width.trailing_zeros() + self.slots.len().trailing_zeros();
        (offset >> shift) as usize % ENTRIES
    }
}

fn repeats(bytes: &[u8], stride: usize) -> bool {
    let Some(tail) = bytes.get(stride..) else {
        return false;
    };
    if tail.len() < 64 {
        return false;
    }
    let mut left = tail.len() / PARTS;
    for (&x, &y) in tail.iter().zip(bytes) {
        if x != y {
            if left == 0 {
                return false;
            }
            left -= 1;
        }
    }
    true
}

impl Slot {
    fn store_columns(&mut self, i: usize, block: Columns, width: u64) {
        let set = self.columns.get_or_insert_with(Default::default);
        let sibling = &mut set.entries[i ^ PARTS];
        if let Some(other) = sibling
            && other.payload_len() + block.payload_len() > width as usize / PARTS
        {
            *sibling = None;
        }
        set.entries[i] = Some(Box::new(block));
        self.region = Region::Whole(Block::default());
        self.flushed = None;
    }

    pub(super) fn retain_columns(
        &mut self,
        blocks: &ColdBlocks,
        offset: u64,
        bytes: &[u8],
        elapsed: Option<Duration>,
    ) -> bool {
        let i = blocks.column_part(offset);
        if bytes.len() as u64 == blocks.width {
            if !self
                .columns
                .as_ref()
                .is_some_and(|set| set.competes(offset))
                && !blocks
                    .column_history()
                    .is_some_and(|h| h.read_width(offset) == Some(blocks.width))
            {
                return false;
            }
            let block = Columns::encode(offset, bytes, blocks.stride);
            if let Some(mut history) = blocks.column_history() {
                history.record_fit(offset, block.is_some());
            }
            let Some(block) = block else {
                self.columns = None;
                return false;
            };
            self.store_columns(i, block, blocks.width);
            return true;
        }
        let repeatable = repeats(bytes, blocks.stride);
        let track = if let Some(duration) = elapsed
            && let Some(mut history) = blocks.column_history()
        {
            history.sample(offset, duration, repeatable)
        } else {
            repeatable
        };
        if track {
            let set = self.columns.get_or_insert_with(Default::default);
            set.history.observe(i % PARTS, offset, blocks.width);
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::LogConfig;
    use crate::store::cold_blocks::ReadMode;
    use crate::store::cold_blocks::{BlockRead, Fill, SMALL_BLOCK};
    use std::sync::Arc;

    fn patterned(len: usize, stride: usize) -> Vec<u8> {
        let mut bytes = vec![0; len];
        for (i, byte) in bytes.iter_mut().enumerate() {
            let column = i % stride;
            *byte = if column == 1 || column == stride - 1 {
                (i / stride) as u8
            } else {
                (column as u8).wrapping_add(37)
            };
        }
        bytes
    }

    #[test]
    fn sustained_repetition_probes_dispersed_columns_before_widening() {
        let mut history = ColumnSpans::default();
        let fast = Duration::from_micros(60);
        let repeated = |history: &mut ColumnSpans, n: u64| {
            for i in 0..n {
                history.sample(i * SPAN, fast, true);
            }
        };
        repeated(&mut history, 15);
        assert_eq!(history.read_width(3 * MAX_READ), None);
        history.sample(0, fast, false);
        repeated(&mut history, 15);
        assert_eq!(history.read_width(3 * MAX_READ), None);
        history.sample(15 * SPAN, fast, true);
        assert_eq!(history.read_width(0), None);
        assert_eq!(history.read_width(3 * MAX_READ), Some(MAX_READ));
        history.record_fit(3 * MAX_READ, true);
        assert_eq!(history.read_width(SPAN + 3 * MAX_READ), Some(SPAN));
        history.sample(SPAN_COUNT as u64 * SPAN, fast, true);
        assert_eq!(history.read_width(SPAN + 3 * MAX_READ), None);
    }

    #[test]
    fn large_column_reads_require_slow_repeatable_neighbors_without_conflicts() {
        let mut history = ColumnSpans::default();
        let slow = Duration::from_millis(2);
        for i in 0..8 {
            history.sample(i * MAX_READ, Duration::from_micros(60), true);
            history.sample(SPAN + i * MAX_READ, slow, false);
        }
        assert_eq!(history.read_width(0), None);
        assert_eq!(history.read_width(SPAN), None);
        for i in 0..4 {
            history.sample(SPAN + 4 * i * MAX_READ, slow, true);
        }
        assert_eq!(history.read_width(SPAN + MAX_READ), None);
        history.sample(SPAN + MAX_READ, slow, true);
        assert_eq!(history.read_width(SPAN + 2 * MAX_READ), Some(MAX_READ));
        history.record_fit(SPAN + 2 * MAX_READ, true);
        assert_eq!(history.read_width(SPAN + 2 * MAX_READ), Some(SPAN));
        history.sample(SPAN_COUNT as u64 * SPAN, slow, true);
        assert_eq!(history.read_width(SPAN + 2 * MAX_READ), None);
        for i in 0..64 {
            history.sample((1 + i % 2) * SPAN, slow, true);
        }
        assert_eq!(history.read_width(SPAN + 2 * MAX_READ), Some(SPAN));
    }

    #[test]
    fn failed_large_column_read_retries_before_falling_back_on_dense_content() {
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_columns(64);
        let blocks = Arc::new(blocks);
        for i in 0..4 {
            let offset = i * MAX_READ + SMALL_BLOCK;
            blocks.slot(offset).insert(
                offset,
                patterned(512, 64),
                &blocks,
                Some(Duration::from_millis(1)),
            );
        }
        let probe = 2 * MAX_READ;
        assert!(matches!(blocks.lookup(probe, 512, 64, ReadMode::Adaptive),
            BlockRead::Read {prefix: 0, len} if len==MAX_READ as usize
        ));
        blocks.insert(probe, patterned(MAX_READ as usize, 64));
        let offset = 4 * MAX_READ;
        let read = || blocks.lookup(offset, 512, 64, ReadMode::Adaptive);
        let BlockRead::Read { prefix, len } = read() else {
            panic!("expected a large read");
        };
        assert_eq!((prefix, len), (offset as usize, SPAN as usize));
        let Fill::Submit(fill) = blocks.fill(0, Some(len), || unreachable!()) else {
            panic!("expected a reserved read");
        };
        drop(fill);
        assert!(matches!(read(), BlockRead::Read { len: n, .. } if n == len));
        blocks.store_column_span(0, &patterned(MAX_READ as usize, 65));
        assert!(matches!(read(), BlockRead::Read { len: 512, .. }));
    }

    #[test]
    fn adjacent_columns_share_a_slot_and_restore_a_split_record() {
        let mut blocks = ColdBlocks::new(
            LogConfig {
                page_bits: 14,
                memory_pages: 8,
                ..LogConfig::default()
            },
            14,
        );
        blocks.enable_columns(64);
        assert!(blocks.column_history().is_none());
        assert_eq!(blocks.slots.len(), 1);
        let blocks = Arc::new(blocks);
        let width = blocks.width as usize;
        let bytes = patterned(2 * width, 64);
        let Fill::Submit(fill) = blocks.fill(0, Some(bytes.len()), || unreachable!()) else {
            panic!("expected an expanded read");
        };
        fill.complete(bytes.clone(), None);
        let pos = width - 31;
        let BlockRead::Hit(record) = blocks.lookup(pos as u64, 125, 64, ReadMode::Adaptive) else {
            panic!("expected a split record");
        };
        assert_eq!(&record.as_slice()[..125], &bytes[pos..pos + 125]);
        assert_eq!(&record.as_slice()[125..], &[0; 3]);
        let conflicting = blocks.width * (1 + ENTRIES as u64);
        blocks.store_column_span(conflicting, &patterned(width, 65));
        assert!(matches!(
            blocks.lookup(pos as u64, 125, 64, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
        blocks.store_column_span(conflicting, &bytes[..width]);
        assert!(matches!(
            blocks.lookup(pos as u64, 125, 64, ReadMode::Adaptive),
            BlockRead::Bypass
        ));
    }

    #[test]
    fn column_pairs_share_the_original_budget_and_replace_only_the_conflicting_entry() {
        let mut blocks = ColdBlocks::new(
            LogConfig {
                page_bits: 14,
                memory_pages: 32,
                ..LogConfig::default()
            },
            14,
        );
        blocks.enable_columns(256);
        let width = blocks.width;
        let small = patterned(width as usize, 256);
        let peer = width * PARTS as u64;
        let read = |off| {
            matches!(
                blocks.lookup(off, 128, 8, ReadMode::Adaptive),
                BlockRead::Hit(_)
            )
        };
        for offset in [0, width, peer] {
            blocks.store_column_span(offset, &small);
        }
        assert!(read(0) && read(width) && read(peer));
        let mut large = vec![0; width as usize];
        for (i, row) in large.as_chunks_mut::<256>().0.iter_mut().enumerate() {
            row[..10].fill(i as u8);
        }
        let next = 2 * peer;
        blocks.store_column_span(next, &large);
        assert!(read(next) && read(width));
        assert!(!read(peer) && !read(0));
        let slot = blocks.slot(0);
        let entries = &slot.columns.as_ref().unwrap().entries;
        for pair in 0..PARTS {
            let bytes = [pair, pair + PARTS]
                .iter()
                .filter_map(|&i| entries[i].as_ref())
                .map(|b| b.payload_len())
                .sum::<usize>();
            assert!(bytes <= width as usize / PARTS);
        }
    }

    #[test]
    fn failed_probe_limits_the_region_to_small_reads() {
        let slow = Duration::from_millis(1);
        let mut history = ColumnSpans::default();
        for i in 0..4 {
            assert!(history.sample(i * MAX_READ, slow, true));
        }
        assert_eq!(history.read_width(0), Some(MAX_READ));
        history.record_fit(0, false);
        for i in 0..8 {
            assert!(!history.sample(i * MAX_READ, slow, true));
            assert_eq!(history.read_width(i * MAX_READ), None);
        }
        for i in 0..4 {
            assert!(history.sample(SPAN + i * MAX_READ, slow, true));
        }
        assert_eq!(history.read_width(SPAN), Some(MAX_READ));
    }

    #[test]
    fn columns_restore_unaligned_records_and_trailing_bytes_within_budget() {
        for (width, stride) in [(4096, 64), (32768, 528)] {
            let bytes = patterned(width, stride);
            let block = Columns::encode(0, &bytes, stride).unwrap();
            assert!(
                block.pattern.len() + size_of_val(&*block.positions) + block.values.len()
                    <= width / PARTS
            );
            let mut copy = vec![0; width];
            for (i, part) in copy.chunks_mut(stride - 1).enumerate() {
                block.copy_to(i * (stride - 1), part);
            }
            assert_eq!(copy, bytes);
        }
    }

    #[test]
    fn promotion_requires_repeatable_samples_in_distinct_pieces_of_the_same_block() {
        let width = 32 << 10;
        let mut set = ColumnSlot::default();
        assert!(!repeats(&[0; 127], 64));
        assert!(!repeats(&patterned(1024, 65), 64));
        assert!(repeats(&patterned(1024, 64), 64));
        for _ in 0..MIN_PIECES {
            set.history.observe(0, 512, width);
        }
        assert!(!set.should_expand(0, 0, width));
        for piece in 1..u64::from(MIN_PIECES) {
            set.history.observe(0, piece * SMALL_BLOCK, width);
        }
        assert!(set.should_expand(0, 0, width));
        assert!(!set.should_expand(0, width, width));
        set.history.observe(1, width, width);
        set.history.observe(1, width * 17, width);
        assert!(!set.should_expand(0, 0, width));
    }

    #[test]
    fn competing_data_blocks_share_storage_and_dense_bytes_fall_back_to_raw() {
        let mut blocks = ColdBlocks::new(
            LogConfig {
                page_bits: 15,
                memory_pages: 32,
                ..LogConfig::default()
            },
            30,
        );
        blocks.enable_columns(64);
        let width = blocks.width;
        let data = patterned(width as usize, 64);
        let offset = width * blocks.slots.len() as u64;
        blocks.insert(offset, data[..512].to_vec());
        for base in [0, offset] {
            for i in 0..u64::from(MIN_PIECES) {
                let pos = i * SMALL_BLOCK;
                blocks.insert(base + pos, data[pos as usize..pos as usize + 512].to_vec());
            }
            let BlockRead::Read { prefix, len } =
                blocks.lookup(base + 1024, 512, 64, ReadMode::Adaptive)
            else {
                panic!("expected an expanded read")
            };
            assert_eq!((prefix, len), (1024, width as usize));
            blocks.insert(base, data.clone());
        }
        blocks.insert(2 * offset, data[..512].to_vec());
        assert!(matches!(
            blocks.lookup(2 * offset, 512, 64, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
        for base in [0, offset] {
            let BlockRead::Hit(buf) = blocks.lookup(base + 27, 511, 64, ReadMode::Adaptive) else {
                panic!("missing compacted bytes")
            };
            assert_eq!(&buf.as_slice()[..511], &data[27..538]);
            assert_eq!(buf.as_slice()[511], 0);
        }
        assert!(!matches!(
            blocks.lookup(offset + width - 128, 512, 64, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
        let dense = patterned(width as usize, 65);
        blocks.insert(2 * offset, dense.clone());
        assert!(blocks.slot(0).columns.is_none());
        let BlockRead::Hit(buf) = blocks.lookup(2 * offset + 513, 87, 8, ReadMode::Adaptive) else {
            panic!("missing raw bytes")
        };
        assert_eq!(&buf.as_slice()[..87], &dense[513..600]);
    }
}
