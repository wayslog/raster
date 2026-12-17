use super::{
    Block, BlockFill, BlockRead, ColdBlocks, Coverage, INDEX_PIECE, MAX_READ, MIN_LOCAL_READS,
    ReadHistory, Region, Reservation, SMALL_BLOCK, SPAN, Slot, WaitingRead,
};
use crate::device::aligned_buf::AlignedBuf;
use crate::log::{FIRST_VALID_OFFSET, HybridLog};
use crate::types::address::{Address, AtomicAddress};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

pub(in crate::store) const CHUNK_BYTES: usize = 320;

#[derive(Clone, Copy)]
struct PackedRow(u64);

struct ExtraSlot {
    row: u16,
    slot: u8,
    word: [u8; 8],
}

impl PackedRow {
    const KEY_MASK: u32 = 0x00ff_ffff;

    fn new(key: u32, tag: u8, slot: usize, low: u32) -> Self {
        let tag_slot = tag | (slot as u8) << 3;
        let key_tag = (key & Self::KEY_MASK) | (u32::from(tag_slot) << 24);
        Self((u64::from(key_tag) << 32) | u64::from(low))
    }

    fn advance(self, step: u64, at: usize) -> Self {
        Self(self.0.wrapping_add(step.wrapping_mul(at as u64)))
    }

    fn toggle_slot_tag(slot: usize, high: u32) -> u32 {
        high ^ ((slot as u32 & 7) << 16)
    }

    fn fields(self, upper: u32, key_high: u8) -> (u64, u16, usize, u64) {
        let key = ((self.0 >> 32) & u64::from(Self::KEY_MASK)) | (u64::from(key_high) << 24);
        let tag_slot = (self.0 >> 56) as u8;
        let slot = usize::from(tag_slot >> 3);
        let high = Self::toggle_slot_tag(slot, upper);
        let word = (u64::from(high) << 32) | u64::from(self.0 as u32);
        (key, u16::from(tag_slot & 7), slot, word)
    }

    fn decode(self, header: &[u8; 8], upper: u32, key_high: u8, align: usize) -> AlignedBuf {
        let (key, tag, slot, word) = self.fields(upper, key_high);
        let mut record = AlignedBuf::new(CHUNK_BYTES, align);
        let bytes = record.as_mut_slice();
        bytes[..8].copy_from_slice(header);
        bytes[8..16].copy_from_slice(&key.to_ne_bytes());
        bytes[16..18].copy_from_slice(&tag.to_ne_bytes());
        let at = 64 + slot * 8;
        bytes[at..at + 8].copy_from_slice(&word.to_ne_bytes());
        record
    }
}

pub(super) struct PackedBlock {
    start: Address,
    header: [u8; 8],
    upper: u32,
    rows: PackedRows,
}

enum PackedRows {
    Series {
        first: PackedRow,
        step: u64,
        count: u16,
    },
    Plain(Box<[PackedRow]>),
    Mixed(Box<AdditionalSlots>),
}

impl PackedRows {
    #[inline]
    fn get(&self, at: usize) -> Option<PackedRow> {
        match self {
            Self::Series { first, step, count } => {
                (at < usize::from(*count)).then(|| first.advance(*step, at))
            }
            Self::Plain(rows) => rows.get(at).copied(),
            Self::Mixed(other) => other.rows.get(at).copied(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Series { count, .. } => usize::from(*count),
            Self::Plain(rows) => rows.len(),
            Self::Mixed(other) => other.rows.len(),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Series { .. } => 2 * size_of::<PackedRow>() + size_of::<u16>(),
            _ => self.len() * size_of::<PackedRow>(),
        }
    }
}

struct AdditionalSlots {
    rows: Box<[PackedRow]>,
    key_high: Box<[u8]>,
    extra: Box<[ExtraSlot]>,
}

impl PackedBlock {
    const HEADER: usize = 8 + size_of::<u32>();

    fn encode(start: Address, records: &[[u8; CHUNK_BYTES]], budget: usize) -> Option<Self> {
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        if std::is_x86_feature_detected!("avx512f") {
            // SAFETY: AVX-512F is available for the entire block.
            return unsafe { Self::encode_lines(start, records, budget) };
        }
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        if std::is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check covers the entire block.
            return unsafe { Self::encode_vector(start, records, budget) };
        }
        Self::encode_rows(start, records, budget, Self::slot_mask)
    }

    fn valid_prefix(row: &[u8; CHUNK_BYTES], header: &[u8; 8]) -> bool {
        row[..8] == *header
            && u32::try_from(u64::from_ne_bytes(row[8..16].try_into().unwrap())).is_ok()
            && u16::from_ne_bytes(row[16..18].try_into().unwrap()) < 8
            && row[18..64] == [0; 46]
    }

    fn slot_mask(_: usize, row: &[u8; CHUNK_BYTES], header: &[u8; 8]) -> Option<u32> {
        if !Self::valid_prefix(row, header) {
            return None;
        }
        let mut used = 0u32;
        for (slot, word) in row[64..].as_chunks::<8>().0.iter().enumerate() {
            used |= u32::from(*word != [0; 8]) << slot;
        }
        Some(used)
    }

    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[target_feature(enable = "avx2")]
    fn encode_vector(start: Address, records: &[[u8; CHUNK_BYTES]], budget: usize) -> Option<Self> {
        use std::arch::x86_64::{
            _mm256_castsi256_pd, _mm256_cmpeq_epi64, _mm256_loadu_si256, _mm256_movemask_pd,
            _mm256_setzero_si256,
        };
        Self::encode_rows(start, records, budget, |_, row, header| {
            if !Self::valid_prefix(row, header) {
                return None;
            }
            let mut empty_slots = 0u32;
            for (i, line) in row[64..].as_chunks::<32>().0.iter().enumerate() {
                // SAFETY: Each chunk holds exactly 32 initialized bytes. The load permits unaligned input.
                let v = unsafe { _mm256_loadu_si256(line.as_ptr().cast()) };
                let empty = _mm256_cmpeq_epi64(v, _mm256_setzero_si256());
                empty_slots |= (_mm256_movemask_pd(_mm256_castsi256_pd(empty)) as u32) << (4 * i);
            }
            Some(!empty_slots)
        })
    }

    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[target_feature(enable = "avx512f")]
    fn encode_lines(start: Address, records: &[[u8; CHUNK_BYTES]], budget: usize) -> Option<Self> {
        use std::arch::x86_64::{
            _MM_HINT_T0, _mm_prefetch, _mm512_and_si512, _mm512_cmpneq_epi64_mask,
            _mm512_loadu_si512, _mm512_set_epi64, _mm512_setzero_si512,
        };
        // Keep the record header, the high key bits, all but the three tag
        // bits and the padding. The latter three fields must be zero.
        let mask = _mm512_set_epi64(-1, -1, -1, -1, -1, !7, !0xffff_ffff, -1);
        Self::encode_rows(start, records, budget, |i, row, header| {
            if let Some(next) = records.get(i + 8) {
                for line in next.as_chunks::<64>().0 {
                    _mm_prefetch(line.as_ptr().cast(), _MM_HINT_T0);
                }
            }
            let expected = _mm512_set_epi64(0, 0, 0, 0, 0, 0, 0, i64::from_ne_bytes(*header));
            // SAFETY: The first cache line lies entirely in this initialized row.
            let prefix = unsafe { _mm512_loadu_si512(row.as_ptr().cast()) };
            if _mm512_cmpneq_epi64_mask(_mm512_and_si512(prefix, mask), expected) != 0 {
                return None;
            }
            let mut used = 0;
            for (i, part) in row[64..].as_chunks::<64>().0.iter().enumerate() {
                // SAFETY: Each unaligned load covers exactly one initialized chunk.
                let v = unsafe { _mm512_loadu_si512(part.as_ptr().cast()) };
                let mask = _mm512_cmpneq_epi64_mask(v, _mm512_setzero_si512());
                used |= u32::from(mask) << (i * 8);
            }
            Some(used)
        })
    }

    #[inline(always)]
    fn encode_rows(
        start: Address,
        records: &[[u8; CHUNK_BYTES]],
        budget: usize,
        slots: impl Fn(usize, &[u8; CHUNK_BYTES], &[u8; 8]) -> Option<u32>,
    ) -> Option<Self> {
        if records.len() >= 3
            && let Some(block) = Self::series(start, records, budget, &slots)
        {
            return Some(block);
        }
        Self::extend_rows(None, start, records, budget, slots)
    }

    // Validate every row before replacing the array with its first word and
    // stride. Any change of slot or address prefix uses the general encoder.
    #[inline(always)]
    fn series(
        start: Address,
        records: &[[u8; CHUNK_BYTES]],
        budget: usize,
        slots: impl Fn(usize, &[u8; CHUNK_BYTES], &[u8; 8]) -> Option<u32>,
    ) -> Option<Self> {
        let count = u16::try_from(records.len()).ok()?;
        if budget < Self::HEADER + records.len() * size_of::<PackedRow>() {
            return None;
        }
        let header = records[0][..8].try_into().unwrap();
        let used = slots(0, &records[0], &header)?;
        if !used.is_power_of_two() || slots(1, &records[1], &header)? != used {
            return None;
        }
        let slot = used.trailing_zeros() as usize;
        let at = 64 + slot * 8;
        let key = |r: &[u8; CHUNK_BYTES]| u64::from_ne_bytes(r[8..16].try_into().unwrap()) as u32;
        let word = |r: &[u8; CHUNK_BYTES]| u64::from_ne_bytes(r[at..at + 8].try_into().unwrap());
        let (a, b) = (&records[0], &records[1]);
        let upper = (word(a) >> 32) as u32;
        if a[16..18] != b[16..18] || (word(b) >> 32) as u32 != upper {
            return None;
        }
        // Keys and low address words must stay in their fields. The count
        // fits in 16 bits, so the signed projection fits in 48 bits.
        let last = |x: u32, y: u32| {
            let x = i64::from(x);
            u32::try_from(x + (i64::from(y) - x) * i64::from(count - 1)).ok()
        };
        if key(a) > PackedRow::KEY_MASK || last(key(a), key(b))? > PackedRow::KEY_MASK {
            return None;
        }
        let end = last(word(a) as u32, word(b) as u32)?;
        if (upper == 0 && end == 0) || !Self::matches_series(records, at) {
            return None;
        }
        let tag = u16::from_ne_bytes(a[16..18].try_into().unwrap()) as u8;
        let first = PackedRow::new(key(a), tag, slot, word(a) as u32);
        let second = PackedRow::new(key(b), tag, slot, word(b) as u32);
        let step = second.0.wrapping_sub(first.0);
        Some(Self {
            start,
            header,
            upper: PackedRow::toggle_slot_tag(slot, upper),
            rows: PackedRows::Series { first, step, count },
        })
    }

    fn matches_series(records: &[[u8; CHUNK_BYTES]], at: usize) -> bool {
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        if std::is_x86_feature_detected!("avx512f") {
            // SAFETY: The CPU supports AVX-512F for the entire block.
            return unsafe { Self::matches_lines(records) };
        }
        let mut sample = records[1];
        let read = |row: &[u8; CHUNK_BYTES], pos: usize| {
            u64::from_ne_bytes(row[pos..pos + 8].try_into().unwrap())
        };
        let steps =
            [8, at].map(|pos| (pos, read(&sample, pos).wrapping_sub(read(&records[0], pos))));
        for row in &records[2..] {
            for (pos, step) in steps {
                let next = read(&sample, pos).wrapping_add(step);
                sample[pos..pos + 8].copy_from_slice(&next.to_ne_bytes());
            }
            if sample != *row {
                return false;
            }
        }
        true
    }

    #[cfg(all(target_arch = "x86_64", not(miri)))]
    #[target_feature(enable = "avx512f")]
    fn matches_lines(records: &[[u8; CHUNK_BYTES]]) -> bool {
        use std::arch::x86_64::{
            _MM_HINT_T0, _mm_prefetch, _mm512_add_epi64, _mm512_loadu_si512, _mm512_or_si512,
            _mm512_setzero_si512, _mm512_sub_epi64, _mm512_test_epi64_mask, _mm512_xor_si512,
        };
        const LINES: usize = CHUNK_BYTES / 64;
        let load = |row: &[u8; CHUNK_BYTES]| {
            let lines = row.as_chunks::<64>().0;
            // SAFETY: Each line is exactly 64 initialized bytes.
            std::array::from_fn::<_, LINES, _>(|i| unsafe {
                _mm512_loadu_si512(lines[i].as_ptr().cast())
            })
        };
        // Only the key and one address may change in the first two rows.
        // Comparing every lane also checks the header, tag, padding and
        // the other 31 slots, without extracting five masks per row.
        let base = load(&records[0]);
        let mut expected = load(&records[1]);
        let step = std::array::from_fn::<_, LINES, _>(|i| _mm512_sub_epi64(expected[i], base[i]));
        for (i, row) in records.iter().enumerate().skip(2) {
            if let Some(next) = records.get(i + 8) {
                for line in next.as_chunks::<64>().0 {
                    _mm_prefetch(line.as_ptr().cast(), _MM_HINT_T0);
                }
            }
            let actual = load(row);
            let mut diff = _mm512_setzero_si512();
            for n in 0..LINES {
                expected[n] = _mm512_add_epi64(expected[n], step[n]);
                diff = _mm512_or_si512(diff, _mm512_xor_si512(expected[n], actual[n]));
            }
            if _mm512_test_epi64_mask(diff, diff) != 0 {
                return false;
            }
        }
        true
    }

    // A stream boundary can leave just the last row incomplete. Append it
    // without allocating an array only if every field matches the series.
    fn append_series(&mut self, row: &[u8; CHUNK_BYTES], budget: usize) -> bool {
        let PackedRows::Series { first, step, count } = &mut self.rows else {
            return false;
        };
        if *count == u16::MAX
            || Self::HEADER + (usize::from(*count) + 1) * size_of::<PackedRow>() > budget
        {
            return false;
        }
        let next = first.advance(*step, usize::from(*count));
        let (key, tag, slot, word) = next.fields(self.upper, 0);
        let at = 64 + slot * 8;
        if next.0 >> 56 != first.0 >> 56
            || row[8..16] != key.to_ne_bytes()
            || row[16..18] != tag.to_ne_bytes()
            || row[at..at + 8] != word.to_ne_bytes()
            || Self::slot_mask(0, row, &self.header) != Some(1 << slot)
        {
            return false;
        }
        *count += 1;
        true
    }

    #[inline(always)]
    fn extend_rows(
        mut prefix: Option<Self>,
        start: Address,
        records: &[[u8; CHUNK_BYTES]],
        budget: usize,
        slots: impl Fn(usize, &[u8; CHUNK_BYTES], &[u8; 8]) -> Option<u32>,
    ) -> Option<Self> {
        if let Some(block) = &mut prefix
            && let [last] = records
            && block.append_series(last, budget)
        {
            return prefix;
        }
        let mut key_high = Vec::new();
        let mut extra = Vec::new();
        let (header, mut rows, mut upper) = if let Some(block) = prefix {
            let mut rows = match block.rows {
                PackedRows::Series { first, step, count } => {
                    let mut data = Vec::with_capacity(usize::from(count) + records.len());
                    data.extend((0..count).map(|i| first.advance(step, usize::from(i))));
                    data
                }
                PackedRows::Plain(rows) => rows.into_vec(),
                PackedRows::Mixed(other) => {
                    key_high = other.key_high.into_vec();
                    extra = other.extra.into_vec();
                    other.rows.into_vec()
                }
            };
            rows.reserve_exact(records.len());
            (block.header, rows, block.upper)
        } else {
            (
                records.first()?[..8].try_into().unwrap(),
                Vec::with_capacity(records.len()),
                0,
            )
        };
        let base = rows.len();
        let total = base + records.len();
        let spare = budget.checked_sub(Self::HEADER + total * size_of::<PackedRow>())?;
        let limit = spare / size_of::<ExtraSlot>();
        if extra.len() > limit {
            return None;
        }
        let mut key_bits = 0u32;
        rows.resize(total, PackedRow(0));
        for (i, (row, out)) in records.iter().zip(&mut rows[base..]).enumerate() {
            let mut used = slots(i, row, &header)?;
            let key = u64::from_ne_bytes(row[8..16].try_into().unwrap()) as u32;
            let tag = u16::from_ne_bytes(row[16..18].try_into().unwrap());
            let words = row[64..].as_chunks::<8>().0;
            let slot = used.trailing_zeros() as usize;
            let bytes = *words.get(slot)?;
            let word = u64::from_ne_bytes(bytes);
            let high = PackedRow::toggle_slot_tag(slot, (word >> 32) as u32);
            if base + i == 0 {
                upper = high;
            }
            key_bits |= key;
            *out = PackedRow::new(key, tag as u8, slot, word as u32);
            if high == upper {
                used &= used - 1;
            }
            if used != 0 {
                Self::pack_extra(&mut extra, limit, base + i, words, used)?;
            }
        }
        if !key_high.is_empty() || key_bits > PackedRow::KEY_MASK {
            if extra.len() * size_of::<ExtraSlot>() + total > spare {
                return None;
            }
            key_high.resize(base, 0);
            key_high.extend(
                records
                    .iter()
                    .map(|row| (u64::from_ne_bytes(row[8..16].try_into().unwrap()) >> 24) as u8),
            );
        }
        Some(Self {
            start,
            header,
            upper,
            rows: if key_high.is_empty() && extra.is_empty() {
                PackedRows::Plain(rows.into_boxed_slice())
            } else {
                PackedRows::Mixed(Box::new(AdditionalSlots {
                    rows: rows.into_boxed_slice(),
                    key_high: key_high.into_boxed_slice(),
                    extra: extra.into_boxed_slice(),
                }))
            },
        })
    }

    #[cold]
    fn pack_extra(
        extra: &mut Vec<ExtraSlot>,
        limit: usize,
        row: usize,
        words: &[[u8; 8]],
        mut used: u32,
    ) -> Option<()> {
        if used.count_ones() as usize > limit - extra.len() {
            return None;
        }
        while used != 0 {
            let slot = used.trailing_zeros() as usize;
            used &= used - 1;
            extra.push(ExtraSlot {
                row: row as u16,
                slot: slot as u8,
                word: words[slot],
            });
        }
        Some(())
    }

    fn locate(&self, address: Address) -> Option<(usize, PackedRow)> {
        if self.start.page() != address.page() {
            return None;
        }
        let pos = address.offset().checked_sub(self.start.offset())? as usize;
        if !pos.is_multiple_of(CHUNK_BYTES) {
            return None;
        }
        let row = pos / CHUNK_BYTES;
        Some((row, self.rows.get(row)?))
    }

    fn key_high(&self) -> &[u8] {
        match &self.rows {
            PackedRows::Mixed(other) => &other.key_high,
            _ => &[],
        }
    }

    fn extra(&self) -> &[ExtraSlot] {
        match &self.rows {
            PackedRows::Mixed(other) => &other.extra,
            _ => &[],
        }
    }

    fn extra_slots(&self, row: usize) -> &[ExtraSlot] {
        let slots = self.extra();
        let rest = &slots[slots.partition_point(|e| e.row < row as u16)..];
        &rest[..rest.iter().take_while(|e| e.row == row as u16).count()]
    }
}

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
            self.fill.reservation = Reservation::Single;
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
            super::BlockFill {
                blocks: self.clone(),
                offset,
                reservation: super::Reservation::Block,
            },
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
        });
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
            let fill = super::BlockFill {
                blocks: self.clone(),
                offset: next,
                reservation: super::Reservation::Span,
            };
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
                let at = 64 + usize::from(e.slot) * 8;
                record.as_mut_slice()[at..at + 8].copy_from_slice(&e.word);
            }
            record
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::LogConfig;
    use crate::store::cold_blocks::ReadMode;

    impl ColdBlocks {
        pub(in crate::store) fn set_page_latencies(&self, fast_ns: u64, slow_ns: u64) {
            let layout = self.index.as_ref().unwrap();
            layout.fast_page_ns.store(fast_ns, Ordering::Relaxed);
            layout.slow_page_ns.store(slow_ns, Ordering::Relaxed);
        }
    }

    fn chunk(key: u32, tag: u8, pos: u8) -> [u8; CHUNK_BYTES] {
        let mut row = [0; CHUNK_BYTES];
        row[..8].copy_from_slice(&0x8001000000000001u64.to_ne_bytes());
        row[8..16].copy_from_slice(&u64::from(key).to_ne_bytes());
        row[16..18].copy_from_slice(&u16::from(tag).to_ne_bytes());
        let slot = 64 + usize::from(pos) * 8;
        let word = (u64::from(pos & 7) << 48) | 0x12345678a0;
        row[slot..slot + 8].copy_from_slice(&word.to_ne_bytes());
        row
    }

    #[test]
    fn every_slot_and_tag_round_trips_with_its_original_bytes() {
        assert_eq!(size_of::<PackedRow>(), 8);
        for pos in 0..32 {
            for tag in 0..8 {
                let bytes = chunk(0x3fff_ffff, tag, pos);
                let packed = PackedBlock::encode(Address::new(0, 64), &[bytes], 21).unwrap();
                let buf = packed.rows.get(0).unwrap().decode(
                    &packed.header,
                    packed.upper,
                    packed.key_high()[0],
                    64,
                );
                assert_eq!(buf.as_slice(), bytes);
                assert_eq!(buf.as_ptr() as usize % 64, 0);
            }
        }
    }

    #[test]
    fn packed_series_reconstruct_every_row_and_reject_irregular_values() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let input: Vec<_> = (0..32u32)
            .map(|i| {
                let mut row = chunk(333 - 7 * i, 3, 13);
                let bytes = ((5u64 << 48) + 64 + u64::from(i) * 24).to_ne_bytes();
                row[168..176].copy_from_slice(&bytes);
                row
            })
            .collect();
        let budget = PackedBlock::HEADER + input.len() * size_of::<PackedRow>();
        let block = PackedBlock::encode(start, &input, budget).unwrap();
        assert!(matches!(block.rows, PackedRows::Series { .. }));
        assert!(block.rows.bytes() < input.len() * size_of::<PackedRow>());
        let compare = |block: &PackedBlock, rows: &[[u8; CHUNK_BYTES]]| {
            for (i, source) in rows.iter().enumerate() {
                let address = Address::new(0, FIRST_VALID_OFFSET + (i * CHUNK_BYTES) as u64);
                let (at, row) = block.locate(address).unwrap();
                assert_eq!(at, i);
                let decoded = row.decode(&block.header, block.upper, 0, 64);
                assert_eq!(decoded.as_slice(), source);
            }
            assert!(block.rows.get(rows.len()).is_none());
        };
        compare(&block, &input);
        let complete = |last, limit| {
            let prefix = PackedBlock::encode(start, &input[..31], budget)?;
            PackedBlock::extend_rows(
                Some(prefix),
                start,
                std::slice::from_ref(last),
                limit,
                PackedBlock::slot_mask,
            )
        };
        let joined = complete(&input[31], budget).unwrap();
        assert!(matches!(joined.rows, PackedRows::Series { .. }));
        compare(&joined, &input);
        assert!(complete(&input[31], budget - 1).is_none());
        let mut mismatch = input[31];
        mismatch[168] ^= 1;
        assert!(matches!(
            complete(&mismatch, budget).unwrap().rows,
            PackedRows::Plain(_)
        ));
        let mut two = input[31];
        two[64] = 31;
        assert!(matches!(
            complete(&two, budget + size_of::<ExtraSlot>())
                .unwrap()
                .rows,
            PackedRows::Mixed(_)
        ));
        let mut bad = input[31];
        bad[40] = 1;
        assert!(complete(&bad, budget).is_none());
        let mut changed = input.clone();
        changed[23][168] ^= 1;
        let other = PackedBlock::encode(start, &changed, budget).unwrap();
        assert!(matches!(other.rows, PackedRows::Plain(_)));
        compare(&other, &changed);
        let prefix = PackedBlock::encode(start, &changed[..23], budget).unwrap();
        let extended = PackedBlock::extend_rows(
            Some(prefix),
            start,
            &changed[23..],
            budget,
            PackedBlock::slot_mask,
        )
        .unwrap();
        compare(&extended, &changed);
        changed[23][22] = 1;
        assert!(PackedBlock::encode(start, &changed, budget).is_none());
    }

    #[test]
    fn packed_series_check_every_line_and_keep_key_and_address_bits_separate() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let encode = |rows: &[[u8; CHUNK_BYTES]]| PackedBlock::encode(start, rows, usize::MAX);
        for pos in 0..32 {
            let at = 64 + usize::from(pos) * 8;
            let mut rows: Vec<_> = (0..9u32)
                .map(|i| {
                    let mut row = chunk(8 - i, 7, pos);
                    let word = (3u64 << 32) + u64::from(8 - i) * 64;
                    row[at..at + 8].copy_from_slice(&word.to_ne_bytes());
                    row
                })
                .collect();
            let block = encode(&rows).unwrap();
            assert!(matches!(block.rows, PackedRows::Series { .. }));
            for (i, row) in rows.iter().enumerate() {
                let packed = block.rows.get(i).unwrap();
                assert_eq!(
                    packed.decode(&block.header, block.upper, 0, 64).as_slice(),
                    row
                );
            }
            for offset in [0, 8, 16, 32, 64, 128, 192, 256, 319] {
                rows[8][offset] ^= 1;
                assert!(!matches!(
                    encode(&rows).map(|b| b.rows),
                    Some(PackedRows::Series { .. })
                ));
                rows[8][offset] ^= 1;
            }
        }

        let row = |key, word: u64| {
            let mut row = chunk(key, 0, 0);
            row[64..72].copy_from_slice(&word.to_ne_bytes());
            row
        };
        let high = PackedRow::KEY_MASK;
        let keys = [row(high - 1, 1), row(high, 2), row(high + 1, 3)];
        assert!(matches!(encode(&keys).unwrap().rows, PackedRows::Mixed(_)));
        let addresses = [row(1, 0xffff_fffe), row(2, 0xffff_ffff), row(3, 1 << 32)];
        assert!(matches!(
            encode(&addresses).unwrap().rows,
            PackedRows::Mixed(_)
        ));
        assert!(encode(&[row(1, 2), row(2, 1), row(3, 0)]).is_none());
    }

    #[test]
    fn packed_series_preserve_exceptions_in_the_last_record() {
        let mut rows: Vec<_> = (1..=16).map(|key| chunk(key, 2, 8)).collect();
        rows[15][8..16].copy_from_slice(&0x0200_0010_u64.to_ne_bytes());
        rows[15][64..72].copy_from_slice(&41u64.to_ne_bytes());
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        assert!(cache.store_rows(cache.index.as_ref().unwrap(), 0, 64, rows.as_flattened()));
        let tail = Address::new(0, 64 + 15 * CHUNK_BYTES as u64);
        assert_eq!(
            cache.find_index(tail, CHUNK_BYTES, 64).unwrap().as_slice(),
            rows[15]
        );
        let hash = (2 << Address::ADDRESS_BITS) | 0x0200_0010;
        assert_eq!(cache.index_word(tail, hash, 0), Some(41));
        assert_eq!(cache.index_word(tail, hash, 8), Some(0x12345678a0));
    }

    #[test]
    fn packed_keys_charge_only_the_required_high_bytes() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        assert_eq!(size_of::<IndexTile>(), 64);
        assert_eq!(align_of::<IndexTile>(), 64);
        let mut rows = [chunk(0x00ff_ffff, 7, 0), chunk(1, 0, 31)];
        let budget = PackedBlock::HEADER + rows.len() * size_of::<PackedRow>();
        let block = PackedBlock::encode(start, &rows, budget).unwrap();
        assert!(block.key_high().is_empty());
        rows[1] = chunk(u32::MAX, 0, 31);
        let budget = budget + rows.len();
        assert!(PackedBlock::encode(start, &rows, budget - 1).is_none());
        let block = PackedBlock::encode(start, &rows, budget).unwrap();
        assert_eq!(block.key_high(), &[0, 255]);
        for (i, bytes) in rows.iter().enumerate() {
            let buf = block.rows.get(i).unwrap().decode(
                &block.header,
                block.upper,
                block.key_high()[i],
                64,
            );
            assert_eq!(buf.as_slice(), bytes);
        }
    }

    #[test]
    fn slot_detection_matches_scalar_for_each_nonzero_byte() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let mut rows = [chunk(1, 0, 0); 256];
        for (i, row) in rows.iter_mut().enumerate() {
            row[64..].fill(0);
            row[64 + i] = 0x80;
            row[64 + (i + 73) % 256] = 1;
        }
        let scalar =
            PackedBlock::encode_rows(start, &rows, usize::MAX, PackedBlock::slot_mask).unwrap();
        let block = PackedBlock::encode(start, &rows, usize::MAX).unwrap();
        assert_eq!(block.upper, scalar.upper);
        assert_eq!(block.rows.len(), scalar.rows.len());
        assert_eq!(block.extra().len(), scalar.extra().len());
        for i in 0..block.rows.len() {
            assert_eq!(block.rows.get(i).unwrap().0, scalar.rows.get(i).unwrap().0);
        }
        for (slot, reference) in block.extra().iter().zip(scalar.extra()) {
            assert_eq!(
                (slot.row, slot.slot, slot.word),
                (reference.row, reference.slot, reference.word)
            );
        }
    }

    #[test]
    fn packed_prefix_matches_scalar_for_each_header_bit() {
        let first = Address::new(0, FIRST_VALID_OFFSET);
        let row = chunk(21, 7, 9);
        for bit in 0..64 * 8 {
            let mut other = row;
            other[bit / 8] ^= 1 << (bit % 8);
            let rows = [row, other];
            let scalar = PackedBlock::encode_rows(first, &rows, 128, PackedBlock::slot_mask);
            let actual = PackedBlock::encode(first, &rows, 128);
            assert_eq!(scalar.is_some(), actual.is_some(), "prefix bit {bit}");
            if let Some(block) = actual {
                let decoded = block.rows.get(1).unwrap().decode(
                    &block.header,
                    block.upper,
                    block.key_high().get(1).copied().unwrap_or(0),
                    64,
                );
                assert_eq!(decoded.as_slice(), other, "prefix bit {bit}");
            }
        }
    }

    #[test]
    fn full_block_eviction_clears_every_packed_tile_in_its_slot() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let layout = cache.index.as_ref().unwrap();
        let step = 1_u64 << layout.slot_shift;
        let positions = [0, step, 2 * step].map(|offset| layout.first_row(offset).0);
        let row = chunk(42, 1, 3);
        for address in positions {
            assert!(cache.store_rows(layout, address.page(), address.offset() as usize, &row));
        }
        let read = |address| cache.index_word(address, 42 | (1 << Address::ADDRESS_BITS), 3);
        for address in positions {
            assert!(read(address).is_some());
        }
        assert!(cache.index_tile_ready(0));
        cache.insert(0, vec![0; cache.width as usize]);
        assert!(!cache.index_tile_ready(0));
        for address in positions {
            assert!(read(address).is_none());
            assert!(cache.find_index(address, CHUNK_BYTES, 64).is_none());
        }
    }

    #[test]
    fn unsupported_chunks_and_mixed_headers_use_the_read_path() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let good = chunk(1, 7, 31);
        for at in [0, 21, 50, 64] {
            let mut other = good;
            other[at] ^= 1;
            assert!(PackedBlock::encode(start, &[good, other], 30).is_none());
        }
        let mut empty = good;
        empty[64..].fill(0);
        assert!(PackedBlock::encode(start, &[empty], 21).is_none());
        assert!(PackedBlock::encode(start, &[chunk(4, 8, 2)], 21).is_none());
    }

    #[test]
    fn projected_slots_match_full_rows_including_overridden_words_and_key_high_bits() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let mut rows = [chunk(17, 3, 2), chunk(0xff123456, 7, 9)];
        rows[1][136..144].copy_from_slice(&0x0001_2345_6789_abc0u64.to_ne_bytes());
        rows[1][224..232].copy_from_slice(&0x0004_0000_0000_0100u64.to_ne_bytes());
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let encoded = PackedBlock::encode(start, &rows, 1024).unwrap();
        cache
            .slot(0)
            .store_packed(cache.index.as_ref().unwrap(), 0, encoded);
        for (i, row) in rows.iter().enumerate() {
            let address = start.add((i * CHUNK_BYTES) as u64);
            let key = u64::from_ne_bytes(row[8..16].try_into().unwrap());
            let tag = u16::from_ne_bytes(row[16..18].try_into().unwrap());
            let hash = key | (u64::from(tag) << Address::ADDRESS_BITS);
            for (index, bytes) in row[64..].as_chunks::<8>().0.iter().enumerate() {
                assert_eq!(
                    cache.index_word(address, hash, index),
                    Some(u64::from_ne_bytes(*bytes))
                );
            }
            assert_eq!(cache.index_word(address, hash ^ 1, 0), None);
            assert_eq!(cache.index_word(address, hash ^ (1 << 48), 0), None);
        }
    }

    #[test]
    fn a_split_row_keeps_high_key_bytes_and_slot_overrides() {
        let head = Address::new(0, FIRST_VALID_OFFSET);
        for key in [1, 0xab00_0001] {
            let first = chunk(key, 2, 3);
            let mut tail = chunk(key ^ 0xcd00_0000, 4, 7);
            tail[64..72].copy_from_slice(&0x1234_5678_9012_3456_u64.to_ne_bytes());
            let join = |budget| {
                let prefix = PackedBlock::encode(head, &[first], budget)?;
                PackedBlock::extend_rows(
                    Some(prefix),
                    head,
                    &[tail],
                    budget,
                    PackedBlock::slot_mask,
                )
            };
            let block = join(4096).unwrap();
            for (row, original) in [first, tail].into_iter().enumerate() {
                let decoded = block.rows.get(row).unwrap().decode(
                    &block.header,
                    block.upper,
                    block.key_high()[row],
                    64,
                );
                let mut bytes = decoded.as_slice().to_vec();
                for item in block.extra_slots(row) {
                    let start = 64 + item.slot as usize * 8;
                    bytes[start..start + 8].copy_from_slice(&item.word);
                }
                assert_eq!(bytes, original);
            }
            let bytes = PackedBlock::HEADER
                + block.rows.bytes()
                + block.key_high().len()
                + size_of_val(block.extra());
            assert!(join(bytes).is_some());
            assert!(join(bytes - 1).is_none());
        }
    }

    #[test]
    fn mixed_upper_words_use_the_remaining_budget_and_round_trip_exactly() {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let mut records = [chunk(42, 1, 7), chunk(12, 3, 5)];
        records[1][104..112].copy_from_slice(&0x01fe_4321_1234_5678u64.to_ne_bytes());
        records[1][224..232].copy_from_slice(&0x0055_0000_0cab_2219u64.to_ne_bytes());
        records[1][312..320].copy_from_slice(&0x9340_0000_0001_fe32u64.to_ne_bytes());
        let need = PackedBlock::HEADER + size_of::<PackedRow>() * 2 + size_of::<ExtraSlot>() * 3;
        assert!(PackedBlock::encode(start, &records, need - 1).is_none());
        let encoded = PackedBlock::encode(start, &records, need).unwrap();
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        cache
            .slot(0)
            .store_packed(cache.index.as_ref().unwrap(), 0, encoded);
        for (i, row) in records.iter().enumerate() {
            let address = start.add((i * CHUNK_BYTES) as u64);
            assert_eq!(
                cache
                    .find_index(address, CHUNK_BYTES, 64)
                    .unwrap()
                    .as_slice(),
                *row
            );
        }
    }

    #[test]
    fn compact_pieces_require_nearby_requests_and_a_free_slot() {
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let layout = blocks.index.as_ref().unwrap();
        assert_eq!(layout.read_span(0, false, true, None), None);
        assert_eq!(layout.read_span(MAX_READ, false, false, None), None);
        assert_eq!(
            layout.read_span(MAX_READ, false, true, None),
            Some(INDEX_PIECE)
        );
        layout.observe_pack(false);
        assert_eq!(layout.read_span(MAX_READ, false, true, None), None);
        layout.observe_pack(true);
        assert_eq!(
            layout.read_span(MAX_READ, false, true, None),
            Some(INDEX_PIECE)
        );
        {
            let mut slot = blocks.slot(0);
            let index = slot.index_slot(layout);
            index.observe_read(Duration::from_millis(1));
            assert_eq!(index.read_width(layout, 0, MAX_READ), None);
            for _ in 0..8 {
                index.observe_read(Duration::from_micros(10));
            }
            assert_eq!(index.read_width(layout, 0, MAX_READ), Some(INDEX_PIECE));
        }
        assert_eq!(layout.read_span(24 * SPAN, false, true, None), None);
        assert_eq!(
            layout.read_span(24 * SPAN + MAX_READ, false, true, None),
            None
        );
    }

    #[test]
    fn small_index_caches_refill_across_unused_piece_boundaries() {
        let config = LogConfig {
            page_bits: 20,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let mut cache = ColdBlocks::new(config, 30);
        cache.enable_index(20);
        let layout = cache.index.as_ref().unwrap();
        let mut slot = cache.slot(0);
        let index = slot.index_slot(layout);
        for i in 9..17 {
            assert_eq!(index.read_width(layout, i * SMALL_BLOCK, cache.width), None);
        }
        assert_eq!(
            index.read_width(layout, INDEX_PIECE - 64, cache.width),
            Some(MAX_READ)
        );
    }

    #[test]
    fn crossing_an_index_piece_boundary_retains_the_sector_pair() {
        use super::super::BlockRead;
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let layout = cache.index.as_ref().unwrap();
        let mut data = vec![0; INDEX_PIECE as usize];
        let (start, skip) = layout.first_row(0);
        let rows = data[skip..].as_chunks_mut::<CHUNK_BYTES>().0;
        for row in &mut *rows {
            *row = chunk(23, 1, 2);
        }
        let next = start.add((rows.len() * CHUNK_BYTES) as u64);
        cache.insert(0, data);
        let address = next.offset();
        assert_eq!(address, INDEX_PIECE - 64);
        let check = || cache.lookup(address, 576, 64, ReadMode::Adaptive);
        for i in 1..=9 {
            let _ = cache.lookup(INDEX_PIECE + i * SMALL_BLOCK, 512, 64, ReadMode::Adaptive);
        }
        assert!(matches!(
            check(),
            BlockRead::Read {
                prefix: 448,
                len: 1024
            }
        ));
        cache.insert(INDEX_PIECE - 512, vec![23; 1024]);
        let BlockRead::Hit(record) = check() else {
            panic!("missing sector pair")
        };
        assert_eq!(record.as_slice(), &[23; 576]);
    }

    #[test]
    fn packed_hits_only_need_admission_for_missing_read_ahead() {
        use crate::store::cold_blocks::ReadPattern;
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let page_size = 1 << 25;
        let mut pattern = ReadPattern::default();
        for i in 0..3 {
            let sequential =
                pattern.observe(FIRST_VALID_OFFSET + i * 32 * CHUNK_BYTES as u64, true);
            assert!(!pattern.needs_prefetch(&blocks, page_size, sequential));
        }
        let mut pattern = ReadPattern::default();
        for i in 0..3 {
            pattern.observe(FIRST_VALID_OFFSET + i * 64 * CHUNK_BYTES as u64, true);
        }
        assert!(pattern.needs_prefetch(&blocks, page_size, false));
        let mut data = vec![0; MAX_READ as usize];
        for (i, row) in data[FIRST_VALID_OFFSET as usize..]
            .as_chunks_mut::<CHUNK_BYTES>()
            .0
            .iter_mut()
            .enumerate()
        {
            *row = chunk(i as u32, 0, 1);
        }
        blocks.insert(0, data);
        assert!(!pattern.needs_prefetch(&blocks, page_size, false));
        for i in 3..6 {
            pattern.observe(FIRST_VALID_OFFSET + i * 64 * CHUNK_BYTES as u64, true);
        }
        assert!(pattern.needs_prefetch(&blocks, page_size, false));
    }

    #[test]
    fn packed_pieces_and_whole_blocks_return_only_their_own_rows() {
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let layout = blocks.index.as_ref().unwrap();
        let mut expected = Vec::new();
        for piece in 0..4 {
            let offset = piece * INDEX_PIECE;
            let mut data = vec![0; INDEX_PIECE as usize];
            let (start, skip) = layout.first_row(offset);
            let rows = data[skip..].as_chunks_mut::<CHUNK_BYTES>().0;
            for (i, row) in rows.iter_mut().enumerate() {
                *row = chunk((piece * 512 + i as u64) as u32, 3, 4);
            }
            expected.push((start, rows[0]));
            blocks.insert(offset, data);
        }
        let offset = blocks.width * blocks.slots.len() as u64;
        let (start, skip) = layout.first_row(offset);
        let mut data = vec![0; MAX_READ as usize];
        let rows = data[skip..].as_chunks_mut::<CHUNK_BYTES>().0;
        for (i, row) in rows.iter_mut().enumerate() {
            *row = chunk(4096 + i as u32, 6, 21);
        }
        expected.push((start, rows[0]));
        blocks.insert(offset, data);
        for (address, bytes) in &expected {
            assert_eq!(
                blocks
                    .find_index(*address, CHUNK_BYTES, 64)
                    .unwrap()
                    .as_slice(),
                bytes
            );
        }
        let other = layout.tiles as u64 * (1 << layout.slot_shift);
        let (address, _) = layout.first_row(other);
        assert!(blocks.find_index(address, CHUNK_BYTES, 64).is_none());
        let slot = blocks.slot(0);
        assert!(slot.packed.as_ref().unwrap().payload_len() <= blocks.width as usize);
    }

    #[test]
    fn larger_index_reads_require_revisits_pressure_and_compact_records() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 21);
        cache.enable_index(25);
        assert!(cache.index.as_ref().unwrap().spans.is_none());
        let mut history = SpanHistory::new(4);
        for i in 0..16 {
            assert!(!history.observe(i * MAX_READ, true));
            assert!(!history.observe(2 * SPAN, true));
        }
        history.packed = 0xff;
        for i in 0..16 {
            assert!(!history.observe(SPAN + i * MAX_READ, true));
        }
        for i in 0..3 {
            assert!(!history.observe(2 * SPAN, true));
            assert_eq!(history.observe(SPAN + i * MAX_READ, true), i == 2);
        }
        for i in 0..32 {
            assert!(!history.observe(SPAN + i * MAX_READ, true));
            assert!(!history.observe(5 * SPAN + i * MAX_READ, true));
        }
        let mut fast = SpanHistory::new(4);
        fast.packed = 0xff;
        for i in 0..16 {
            assert!(!fast.observe(i * MAX_READ, false));
            assert!(!fast.observe(SPAN, false));
        }
    }

    #[test]
    fn recovered_pages_require_a_compact_sample_and_a_fitting_window() {
        let mut sample = vec![0; MAX_READ as usize];
        for row in sample.as_chunks_mut::<CHUNK_BYTES>().0 {
            *row = chunk(1, 2, 3);
        }
        let begin = Address::new(0, FIRST_VALID_OFFSET);
        let plan = |sample: &[u8], first_resident, segment_bits| {
            let mut blocks = ColdBlocks::new(LogConfig::default(), segment_bits);
            blocks.enable_index(25);
            blocks.restore_index(begin, first_resident, sample);
            blocks
        };
        let cache = plan(&sample, 8, 30);
        let last = Address::new(7, 0);
        assert!(cache.needs_index_page(begin, begin));
        assert!(cache.needs_index_page(last, begin));
        let request = |page| {
            let BlockRead::Read { prefix, len } =
                cache.index_page_read(Address::new(page, 0), begin, true)
            else {
                panic!("expected a recovered read");
            };
            (prefix, len)
        };
        assert_eq!(request(4), (0, 2 << 25));
        assert_eq!(request(7), (1 << 25, 2 << 25));
        assert!(!cache.needs_index_page(Address::new(8, 0), begin));
        assert!(!cache.needs_index_page(last, Address::new(7, 64)));
        assert!(!plan(&sample, 9, 30).needs_index_page(begin, begin));
        assert!(!plan(&sample, 8, 24).needs_index_page(begin, begin));
        assert!(!plan(&sample[..512], 8, 30).needs_index_page(begin, begin));
        sample.fill(0xff);
        assert!(!plan(&sample, 8, 30).needs_index_page(begin, begin));
    }

    #[test]
    fn recovered_reads_keep_page_boundaries_and_skip_truncated_neighbors() {
        let config = LogConfig {
            page_bits: 23,
            memory_pages: 32,
            ..LogConfig::default()
        };
        let mut cache = ColdBlocks::new(config, 30);
        cache.enable_index(config.page_bits);
        let page_size = 1 << config.page_bits;
        let begin = Address::new(0, FIRST_VALID_OFFSET);
        let mut bytes = vec![0u8; 2 * page_size];
        for (n, page) in bytes.chunks_mut(page_size).enumerate() {
            let start = if n == 0 {
                FIRST_VALID_OFFSET as usize
            } else {
                0
            };
            for row in page[start..(2 * MAX_READ) as usize]
                .as_chunks_mut::<CHUNK_BYTES>()
                .0
            {
                *row = chunk(n as u32 + 1, 4, 5);
            }
        }
        cache.restore_index(begin, 2, &bytes[page_size..]);
        let second = Address::new(1, CHUNK_BYTES as u64);
        let request = |begin, parallel| {
            let BlockRead::Read { prefix, len } = cache.index_page_read(second, begin, parallel)
            else {
                panic!("expected a recovered read");
            };
            (prefix, len)
        };
        assert_eq!(request(begin, true), (page_size + CHUNK_BYTES, bytes.len()));
        assert_eq!(request(begin, false), (CHUNK_BYTES, page_size));
        assert_eq!(request(Address::new(1, 0), true), (CHUNK_BYTES, page_size));
        cache.store_index_span(0, &bytes);
        for (address, key) in [(begin, 1), (second, 2)] {
            assert!(!cache.needs_index_page(address, begin));
            let record = cache.find_index(address, CHUNK_BYTES, 64).unwrap();
            assert_eq!(record.as_slice(), chunk(key, 4, 5));
        }
    }

    #[test]
    fn recovered_scan_pairs_only_missing_neighbors_in_the_current_run() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        cache.index.as_mut().unwrap().recovered = 2..10;
        let size = 1 << 25;
        let first = Address::new(2, 0);
        let read = |seen, page, begin| {
            cache
                .index
                .as_ref()
                .unwrap()
                .fetched
                .store(seen, Ordering::Release);
            let BlockRead::Read { prefix, len } =
                cache.index_page_read(Address::new(page, 320), begin, false)
            else {
                panic!("expected recovered scan")
            };
            (prefix, len)
        };
        assert_eq!(read(0b0011, 4, first), (320, size));
        cache.set_page_latencies(10, 19);
        assert_eq!(read(0b0011, 4, first), (320, size));
        cache.set_page_latencies(10, 20);
        assert_eq!(read(0b0001, 3, first), (320, size));
        assert_eq!(read(0b0011, 4, first), (320, size * 2));
        assert_eq!(read(0b1100, 3, first), (320, size));
        assert_eq!(read(0b110000, 5, first), (size + 320, size * 2));
        assert_eq!(read(0b110000, 5, Address::new(4, 320)), (320, size));
        assert_eq!(read(0b0011, 6, first), (320, size));
        assert_eq!(read(0b1001, 6, first), (320, size));
        assert_eq!(read(0b0110, 5, first), (320, size));
        assert_eq!(read(0b00111111, 8, first), (320, size));
        cache.index.as_mut().unwrap().recovered = 0..64;
        cache
            .index
            .as_ref()
            .unwrap()
            .fetched
            .store(3 << 58, Ordering::Release);
        assert!(cache.index.as_ref().unwrap().extends_run(60));
        assert!(!cache.index.as_ref().unwrap().extends_run(63));
    }

    #[test]
    fn shared_recovered_reads_keep_independent_streams_on_record_boundaries() {
        use crate::store::cold_blocks::Fill;
        let mut cache = ColdBlocks::new(
            LogConfig {
                page_bits: 23,
                memory_pages: 32,
                ..LogConfig::default()
            },
            30,
        );
        for bits in 23..=Address::OFFSET_BITS {
            cache.enable_index(bits);
            let layout = cache.index.as_ref().unwrap();
            let len = 1usize << bits;
            for start in [0, len] {
                let bounds = layout.stream_bounds(start as u64, len);
                assert_eq!(bounds[0], 0);
                assert_eq!(bounds[4], len);
                for pair in bounds.windows(2) {
                    assert!(pair[1] > pair[0]);
                    assert_eq!(pair[1] % MAX_READ as usize, 0);
                    assert_eq!(pair[1] % (len / 16), 0);
                    if pair[0] != 0 {
                        assert_eq!(layout.first_row((start + pair[0]) as u64).1, 0);
                    }
                }
            }
        }
        cache.enable_index(23);
        let cache = Arc::new(cache);
        let Fill::Submit(_fill) = cache.fill(0, Some(8 << 20), || unreachable!()) else {
            panic!("missing reservation")
        };
        let subscribe = |start| {
            cache.fill(0, Some(8 << 20), || WaitingRead {
                range: start..start + 64,
                align: 64,
                buffer: None,
                deliver: Box::new(|_| {}),
            })
        };
        for start in [6 << 20, 2 << 20, 0, 4 << 20] {
            cache.pending_spans.lock().unwrap()[0].copy_chunk(start, &[0; 512]);
            assert!(matches!(subscribe(start), Fill::Bypass));
            assert!(matches!(subscribe(start + 512), Fill::Joined));
        }
    }

    #[test]
    fn streamed_pair_reassembles_crossing_rows_and_releases_waiters_on_failure() {
        use crate::store::cold_blocks::Fill;
        let mut blocks = ColdBlocks::new(
            LogConfig {
                page_bits: 23,
                memory_pages: 32,
                ..LogConfig::default()
            },
            30,
        );
        blocks.enable_index(23);
        blocks.index.as_mut().unwrap().recovered = 0..2;
        let blocks = Arc::new(blocks);
        let size = SPAN as usize;
        let total = size * 4;
        let first = FIRST_VALID_OFFSET as usize;
        let row = 2 * size + size / CHUNK_BYTES * CHUNK_BYTES;
        assert!(row < 3 * size && row + CHUNK_BYTES > 3 * size);
        let mut log = vec![0; total];
        for (i, page) in log.chunks_mut(2 * size).enumerate() {
            let start = if i == 0 { first } else { 0 };
            for (n, bytes) in page[start..]
                .as_chunks_mut::<CHUNK_BYTES>()
                .0
                .iter_mut()
                .enumerate()
            {
                *bytes = chunk((i * 100000 + n) as u32, 2, 7);
            }
        }
        let submit = || {
            let Fill::Submit(fill) = blocks.fill(0, Some(total), || unreachable!()) else {
                panic!("expected pair")
            };
            PageRead::new(fill)
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let join = |start| {
            let tx = tx.clone();
            blocks.fill(0, Some(total), || WaitingRead {
                range: start..start + CHUNK_BYTES,
                align: 64,
                buffer: None,
                deliver: Box::new(move |bytes| tx.send(bytes).unwrap()),
            })
        };
        let begin = Address::new(0, FIRST_VALID_OFFSET);
        let mut abandoned = submit();
        assert!(matches!(join(first), Fill::Joined));
        let mask = PageBuffer::default().pack(&blocks, 0, &log[..size], false);
        abandoned.accept(0, &log[..size], total, mask);
        assert!(matches!(join(first), Fill::Bypass));
        drop(abandoned);
        assert!(rx.try_recv().unwrap().is_none());
        assert!(blocks.needs_index_page(begin, begin));
        let mut stream = submit();
        let mut pages: [PageBuffer; 2] = Default::default();
        let second = first;
        assert!(matches!(join(row), Fill::Joined));
        assert!(matches!(join(second), Fill::Joined));
        for (n, index) in [2, 0, 3, 1].into_iter().enumerate() {
            let start = index * size;
            let bytes = &log[start..start + size];
            let mask = pages[index / 2].pack(&blocks, start as u64, bytes, false);
            stream.accept(start, bytes, total, mask);
            if n < 3 {
                assert!(rx.try_recv().is_err());
                assert!(blocks.needs_index_page(begin, begin));
            }
        }
        for off in [row, second] {
            let got = rx.try_recv().unwrap().unwrap();
            assert_eq!(got.as_slice(), &log[off..off + CHUNK_BYTES]);
            let addr = Address::new((off / (2 * size)) as u64, (off % (2 * size)) as u64);
            assert!(!blocks.needs_index_page(addr, begin));
            let hit = blocks.find_index(addr, CHUNK_BYTES, 64).unwrap();
            assert_eq!(hit.as_slice(), got.as_slice());
        }
        assert!(blocks.pending_spans.lock().unwrap().is_empty());
    }

    #[test]
    fn shared_recovered_reads_cover_internal_and_boundary_gaps_after_jumps() {
        use crate::store::cold_blocks::Fill;
        let mut blocks = ColdBlocks::new(
            LogConfig {
                page_bits: 23,
                memory_pages: 32,
                ..LogConfig::default()
            },
            30,
        );
        blocks.enable_index(23);
        blocks.index.as_mut().unwrap().recovered = 0..8;
        let blocks = Arc::new(blocks);
        let begin = AtomicAddress::new(Address::new(0, FIRST_VALID_OFFSET));
        let size = 1usize << 23;
        let lookup = |seen: u64, page: u64| {
            blocks
                .index
                .as_ref()
                .unwrap()
                .fetched
                .store(seen, Ordering::Release);
            let at = page << 23;
            let Fill::Submit(_fill) = blocks.fill(at, Some(size), || unreachable!()) else {
                panic!("missing demand")
            };
            blocks
                .reserve_recovered_neighbor(at, size, &begin)
                .map(|(_, a)| a.page())
        };
        assert_eq!(lookup(0b0011, 2), None);
        assert_eq!(lookup(0b1010, 6), Some(7));
        assert_eq!(lookup(0b100000, 1), Some(0));
        assert_eq!(lookup(0b000100, 1), None);
        assert_eq!(lookup(0b000001, 4), None);
        assert_eq!(lookup(0b000001, 6), Some(7));
        assert_eq!(lookup(0b100010, 2), Some(3));
        assert_eq!(lookup(0b100010, 7), Some(6));
        assert_eq!(lookup(0b101010, 2), None);
        begin.store(Address::new(1, 0));
        assert_eq!(lookup(0b100000, 1), None);
    }

    #[test]
    fn recovered_prefetch_skips_truncated_and_overlapping_ranges() {
        use crate::store::cold_blocks::Fill;
        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        blocks.index.as_mut().unwrap().recovered = 0..8;
        let blocks = Arc::new(blocks);
        let width = 2 << 25;
        let begin = AtomicAddress::new(Address::new(0, FIRST_VALID_OFFSET));
        let reserve = |at, len| {
            let Fill::Submit(fill) = blocks.fill(at, Some(len), || unreachable!()) else {
                panic!("expected reservation");
            };
            fill
        };
        let try_next = || blocks.reserve_recovered_neighbor(width, width as usize, &begin);
        let _first = reserve(width, width as usize);
        assert!(try_next().is_none());
        let _second = reserve(2 * width, width as usize);
        let overlap = reserve(SPAN, SPAN as usize);
        assert!(try_next().is_none());
        drop(overlap);
        let (first, start) = try_next().unwrap();
        assert_eq!(start, Address::new(0, 0));
        assert!(try_next().is_none());
        drop(first);
        begin.store(Address::new(1, 0));
        assert!(try_next().is_none());
        assert_eq!(blocks.pending_floor(), Address::new(2, 0));
    }

    #[test]
    fn recovered_page_failure_releases_waiters_and_allows_a_retry() {
        use crate::store::cold_blocks::{Fill, WaitingRead};
        let config = LogConfig {
            page_bits: 23,
            memory_pages: 32,
            ..LogConfig::default()
        };
        let mut cache = ColdBlocks::new(config, 30);
        cache.enable_index(23);
        let page_size = 1 << 23;
        let begin = Address::new(2, 0);
        let mut bytes = vec![0u8; page_size];
        for row in bytes[..2 * MAX_READ as usize]
            .as_chunks_mut::<CHUNK_BYTES>()
            .0
        {
            *row = chunk(42, 3, 7);
        }
        cache.restore_index(begin, 5, &bytes);
        let cache = Arc::new(cache);
        let base = 2 * page_size as u64;
        let reserve = || {
            let Fill::Submit(fill) = cache.fill(base, Some(page_size), || unreachable!()) else {
                panic!("expected page read");
            };
            fill
        };
        let first = reserve();
        let (tx, rx) = std::sync::mpsc::channel();
        assert!(matches!(
            cache.fill(base, Some(page_size), || WaitingRead {
                buffer: None,
                range: 0..CHUNK_BYTES,
                align: 64,
                deliver: Box::new(move |v| tx.send(v.is_some()).unwrap()),
            }),
            Fill::Joined
        ));
        assert_eq!(cache.pending_floor(), begin);
        drop(first);
        assert!(!rx.try_recv().unwrap());
        assert_eq!(cache.pending_floor(), Address::MAX);
        assert!(cache.needs_index_page(begin, begin));
        reserve().complete(bytes.as_slice(), None);
        assert!(!cache.needs_index_page(begin, begin));
        bytes.fill(0xff);
        let hit = cache.find_index(begin, CHUNK_BYTES, 64).unwrap();
        assert_eq!(hit.as_slice(), chunk(42, 3, 7));
        let next = Address::new(3, 0);
        assert!(cache.needs_index_page(next, begin));
        cache.store_index_span(3 * page_size as u64, &bytes);
        assert!(!cache.needs_index_page(Address::new(4, 0), begin));
    }

    #[test]
    fn expanded_index_span_keeps_complete_rows_across_internal_boundaries() {
        use super::super::Fill;
        use std::sync::Arc;
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let cache = Arc::new(cache);
        let bytes = (2 * MAX_READ) as usize;
        let mut buffer = vec![0; bytes];
        let base = SPAN;
        let (address, skip) = cache.index.as_ref().unwrap().first_row(base);
        let (rows, _) = buffer[skip..].as_chunks_mut::<CHUNK_BYTES>();
        for (i, row) in rows.iter_mut().enumerate() {
            *row = chunk(i as u32, 5, 9);
        }
        let split = (MAX_READ as usize - skip) / CHUNK_BYTES;
        let n = rows.len();
        let Fill::Submit(fill) = cache.fill(base, Some(bytes), || unreachable!()) else {
            panic!("expected expanded request");
        };
        fill.complete(buffer.as_slice(), None);
        buffer.fill(0);
        for i in [0, split, split + 1, n - 1] {
            let row = address.add((i * CHUNK_BYTES) as u64);
            let entry = cache.find_index(row, CHUNK_BYTES, 64).unwrap();
            assert_eq!(entry.as_slice(), chunk(i as u32, 5, 9));
        }
        assert!(
            cache
                .find_index(address.add((n * CHUNK_BYTES) as u64), CHUNK_BYTES, 64)
                .is_none()
        );
    }

    #[test]
    fn overflow_slots_are_scoped_to_their_row() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let layout = cache.index.as_ref().unwrap();
        assert_eq!(layout.claim(Address::new(0, 64), Address::new(1, 0)), 0..1);
        let mut rows = [
            chunk(42, 6, 19),
            chunk(1, 3, 1),
            chunk(99, 4, 28),
            chunk(100, 0, 14),
        ];
        for (i, pos) in [(0, 6), (0, 31), (2, 0), (2, 5), (2, 7), (3, 31)] {
            let offset = 64 + pos * 8;
            rows[i][offset..offset + 8].copy_from_slice(&((pos as u64 + 1) * 512).to_ne_bytes());
        }
        cache.store_rows(layout, 0, 64, rows.as_flattened());
        for (i, expected) in rows.into_iter().enumerate() {
            let start = Address::new(0, 64 + (i * CHUNK_BYTES) as u64);
            let actual = cache.find_index(start, CHUNK_BYTES, 64).unwrap();
            assert_eq!(actual.as_slice(), expected);
        }
    }

    #[test]
    fn packed_and_raw_blocks_replace_each_other_within_the_same_budget() {
        let mut cache = ColdBlocks::new(
            LogConfig {
                page_bits: 14,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            12,
        );
        cache.enable_index(14);
        let layout = cache.index.as_ref().unwrap();
        assert_eq!(layout.claim(Address::new(0, 64), Address::new(1, 0)), 0..1);
        assert_eq!(layout.claim(Address::new(0, 64), Address::new(2, 0)), 1..2);
        assert!(
            layout
                .claim(Address::new(0, 64), Address::new(1, 0))
                .is_empty()
        );
        assert_eq!(cache.slots.len(), 1);
        let first = Address::new(0, FIRST_VALID_OFFSET);
        let bytes = chunk(42, 6, 19);
        cache.store_rows(layout, 0, 64, &bytes);
        assert!(cache.find_index(first, CHUNK_BYTES, 64).is_some());
        assert!(cache.find_index(first.add(64), CHUNK_BYTES, 64).is_none());
        assert!(cache.find_index(first, CHUNK_BYTES + 8, 64).is_none());
        cache.store_rows(layout, layout.tiles as u64, 0, &chunk(22, 3, 12));
        let other = Address::new(layout.tiles as u64, 0);
        assert!(cache.find_index(first, CHUNK_BYTES, 64).is_none());
        assert!(cache.find_index(other, CHUNK_BYTES, 64).is_some());
        cache.insert(0, vec![0; cache.width as usize]);
        assert!(cache.find_index(other, CHUNK_BYTES, 64).is_none());
        cache.store_rows(layout, 0, 64, &bytes);
        assert!(cache.slot(0).region.get(0).bytes.is_empty());
    }

    #[test]
    fn slow_reads_widen_index_tracking_only_during_slot_contention() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let layout = cache.index.as_ref().unwrap();
        let width = cache.width;
        let other = width * cache.slots.len() as u64 * TRACKERS as u64;
        let mut slot = cache.slot(0);
        let index = slot.index_slot(layout);
        index.observe_read(Duration::from_millis(1));
        assert!(!index.touch(layout, other, width));
        assert!(!index.touch(layout, 0, width));
        assert!(!index.wide);
        index.observe_read(Duration::from_millis(1));
        assert!(!index.touch(layout, SMALL_BLOCK, width));
        assert!(!index.touch(layout, 2 * SMALL_BLOCK, width));
        assert!(!index.touch(layout, other, width));
        assert!(!index.touch(layout, other + 512, width));
        assert!(index.touch(layout, other + SMALL_BLOCK, width));
        assert!(index.touch(layout, other + 2 * SMALL_BLOCK, width));
        assert!(!index.touch(layout, 0, width));
        assert!(index.touch(layout, 512, width));
        for _ in 0..6 {
            index.observe_read(Duration::from_micros(20));
        }
        assert!(index.touch(layout, 2 * SMALL_BLOCK, width));
        index.observe_read(Duration::from_micros(20));
        assert!(!index.touch(layout, 2 * SMALL_BLOCK, width));
        assert!(!index.touch(layout, other, width));
    }

    #[test]
    fn scattered_index_reads_expand_only_after_distinct_pieces() {
        use super::super::BlockRead;
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let read = |offset| match cache.lookup(offset, 512, 64, ReadMode::Adaptive) {
            BlockRead::Read { len, .. } => len,
            _ => panic!("expected uncached block"),
        };
        for _ in 0..16 {
            assert_eq!(read(0), 512);
        }
        for i in 1..u64::from(MIN_LOCAL_READS) {
            assert_eq!(read(i * SMALL_BLOCK), 512);
        }
        assert_eq!(read(512), cache.width as usize);
        let other = cache.width * cache.slots.len() as u64 * TRACKERS as u64;
        assert_eq!(read(other), 512);
        assert_eq!(read(512), 512);
    }

    #[test]
    fn packed_read_keeps_boundary_sectors_until_the_slot_is_reused() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let width = cache.width as usize;
        for page in 0..2 {
            let first = if page == 0 {
                FIRST_VALID_OFFSET as usize
            } else {
                0
            };
            let rows: Vec<_> = (0..(width * 2 - first) / CHUNK_BYTES)
                .map(|i| chunk(i as u32, (i & 7) as u8, (i & 31) as u8))
                .collect();
            let mut bytes = vec![0; width * 2];
            let raw = rows.as_flattened();
            bytes[first..first + raw.len()].copy_from_slice(raw);
            let base = page << 25;
            cache.insert(base, bytes[..width].to_vec());
            cache.insert(base + width as u64, bytes[width..].to_vec());
            let row = (width - first) / CHUNK_BYTES;
            let address = first + row * CHUNK_BYTES;
            let size = width + 512 - address;
            let super::super::BlockRead::Hit(crossing) =
                cache.lookup(base + address as u64, size, 64, ReadMode::Adaptive)
            else {
                panic!("expected the two retained edge sectors");
            };
            assert_eq!(crossing.as_slice(), &bytes[address..address + size]);
            let neighbor = base + (width * cache.slots.len()) as u64;
            cache.insert(neighbor, vec![27; 512]);
            let super::super::BlockRead::Hit(raw) =
                cache.lookup(neighbor + 64, 320, 64, ReadMode::Adaptive)
            else {
                panic!("missing neighbor sector")
            };
            assert_eq!(raw.as_slice(), &[27; 320]);
            assert!(matches!(
                cache.lookup(base + address as u64, size, 64, ReadMode::Adaptive),
                super::super::BlockRead::Bypass
            ));
            let mut split = 0;
            for (n, expected) in rows.iter().enumerate() {
                let offset = first + n * CHUNK_BYTES;
                let result = cache.find_index(Address::new(page, offset as u64), CHUNK_BYTES, 64);
                if offset < width && offset + CHUNK_BYTES > width {
                    assert!(result.is_none());
                    split += 1;
                } else {
                    assert_eq!(result.unwrap().as_slice(), expected);
                }
            }
            assert_eq!(split, 1);
        }
    }

    #[test]
    fn index_retention_stays_within_each_slot_budget() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let layout = cache.index.as_ref().unwrap();
        assert!(layout.capacity * layout.tiles <= cache.width as usize);
        assert!(
            layout.capacity
                >= PackedBlock::HEADER
                    + (cache.width as usize).div_ceil(CHUNK_BYTES) * (size_of::<PackedRow>() + 1)
        );
        let shift = cache.slots.len().trailing_zeros() + cache.width.trailing_zeros();
        for i in 0..layout.tiles {
            let offset = (i as u64) << shift;
            assert_eq!(layout.tile(offset), i);
        }
        let mut small = ColdBlocks::new(LogConfig::default(), 9);
        small.enable_index(25);
        assert!(small.index.is_none());
    }
    #[test]
    fn scattered_misses_only_expand_under_sustained_latency() {
        let mut cache = ColdBlocks::new(LogConfig::default(), 30);
        cache.enable_index(25);
        let layout = cache.index.as_ref().unwrap();
        for _ in 0..4 {
            layout.observe_pack(true);
        }
        let revisit = || {
            let mut width = None;
            for i in 0..4 {
                let _ = layout.read_span(32 * SPAN, true, false, Some(MAX_READ));
                width = layout.read_span(i * MAX_READ, true, false, Some(MAX_READ));
            }
            width
        };
        for _ in 0..2 {
            layout.observe_service(Duration::from_millis(1));
        }
        assert_eq!(revisit(), None);
        layout.observe_service(Duration::from_millis(1));
        assert_eq!(revisit(), Some(SPAN));
        for _ in 0..128 {
            layout.observe_service(Duration::from_micros(25));
        }
        assert_eq!(revisit(), None);
    }

    #[test]
    fn index_read_joins_prefetch_and_reuses_the_completed_rows() {
        use crate::store::cold_blocks::{Fill, WaitingRead};

        let mut blocks = ColdBlocks::new(LogConfig::default(), 30);
        blocks.enable_index(25);
        let blocks = Arc::new(blocks);
        let offset = (1 << 25) + MAX_READ;
        let begin = AtomicAddress::new(Address::new(0, FIRST_VALID_OFFSET));
        let (request, start, len) = blocks.reserve_adjacent(offset, &begin, false).unwrap();
        assert_eq!(start, Address::new(1, MAX_READ));
        let (first, skip) = blocks.index.as_ref().unwrap().first_row(offset);
        let mut bytes = vec![0; len];
        let rows = bytes[skip..].as_chunks_mut::<CHUNK_BYTES>().0;
        for (i, row) in rows.iter_mut().enumerate() {
            row.copy_from_slice(&chunk(i as u32, 2, 12));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let at = skip + CHUNK_BYTES;
        let state = blocks.fill(offset, Some(len), || WaitingRead {
            buffer: None,
            range: at..at + CHUNK_BYTES,
            align: 64,
            deliver: Box::new(move |record| tx.send(record.unwrap()).unwrap()),
        });
        assert!(matches!(state, Fill::Joined));
        request.complete(bytes, None);
        let expected = chunk(1, 2, 12);
        assert_eq!(rx.try_recv().unwrap().as_slice(), expected);
        let target = Address::new(first.page(), first.offset() + CHUNK_BYTES as u64);
        assert_eq!(
            blocks
                .find_index(target, CHUNK_BYTES, 64)
                .unwrap()
                .as_slice(),
            expected
        );
        assert_eq!(blocks.pending_floor(), Address::MAX);
        assert!(blocks.reserve_adjacent(offset, &begin, false).is_none());
    }
}
