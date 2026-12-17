use crate::codec::cold_chunk::{
    CHUNK_RECORD_BYTES, CHUNK_SLOTS_OFFSET, OUTER_TAG_LIMIT, toggle_slot_tag_high,
};
use crate::device::aligned_buf::AlignedBuf;
use crate::types::address::Address;

pub(in crate::store) const CHUNK_BYTES: usize = CHUNK_RECORD_BYTES;

#[derive(Clone, Copy)]
pub(super) struct PackedRow(pub(super) u64);

pub(super) struct ExtraSlot {
    pub(super) row: u16,
    pub(super) slot: u8,
    pub(super) word: [u8; 8],
}

impl PackedRow {
    pub(super) const KEY_MASK: u32 = 0x00ff_ffff;

    pub(super) fn new(key: u32, tag: u8, slot: usize, low: u32) -> Self {
        let tag_slot = tag | (slot as u8) << 3;
        let key_tag = (key & Self::KEY_MASK) | (u32::from(tag_slot) << 24);
        Self((u64::from(key_tag) << 32) | u64::from(low))
    }

    pub(super) fn advance(self, step: u64, at: usize) -> Self {
        Self(self.0.wrapping_add(step.wrapping_mul(at as u64)))
    }

    #[inline]
    pub(super) fn toggle_slot_tag(slot: usize, high: u32) -> u32 {
        toggle_slot_tag_high(slot, high)
    }

    pub(super) fn fields(self, upper: u32, key_high: u8) -> (u64, u16, usize, u64) {
        let key = ((self.0 >> 32) & u64::from(Self::KEY_MASK)) | (u64::from(key_high) << 24);
        let tag_slot = (self.0 >> 56) as u8;
        let slot = usize::from(tag_slot >> 3);
        let high = Self::toggle_slot_tag(slot, upper);
        let word = (u64::from(high) << 32) | u64::from(self.0 as u32);
        (key, u16::from(tag_slot & 7), slot, word)
    }

    pub(super) fn decode(
        self,
        header: &[u8; 8],
        upper: u32,
        key_high: u8,
        align: usize,
    ) -> AlignedBuf {
        let (key, tag, slot, word) = self.fields(upper, key_high);
        let mut record = AlignedBuf::new(CHUNK_BYTES, align);
        let bytes = record.as_mut_slice();
        bytes[..8].copy_from_slice(header);
        bytes[8..16].copy_from_slice(&key.to_ne_bytes());
        bytes[16..18].copy_from_slice(&tag.to_ne_bytes());
        let at = CHUNK_SLOTS_OFFSET + slot * 8;
        bytes[at..at + 8].copy_from_slice(&word.to_ne_bytes());
        record
    }
}

pub(in crate::store::cold_blocks) struct PackedBlock {
    pub(super) start: Address,
    pub(super) header: [u8; 8],
    pub(super) upper: u32,
    pub(super) rows: PackedRows,
}

pub(super) enum PackedRows {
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
    pub(super) fn get(&self, at: usize) -> Option<PackedRow> {
        match self {
            Self::Series { first, step, count } => {
                (at < usize::from(*count)).then(|| first.advance(*step, at))
            }
            Self::Plain(rows) => rows.get(at).copied(),
            Self::Mixed(other) => other.rows.get(at).copied(),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Series { count, .. } => usize::from(*count),
            Self::Plain(rows) => rows.len(),
            Self::Mixed(other) => other.rows.len(),
        }
    }

    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Series { .. } => 2 * size_of::<PackedRow>() + size_of::<u16>(),
            _ => self.len() * size_of::<PackedRow>(),
        }
    }
}

pub(super) struct AdditionalSlots {
    pub(super) rows: Box<[PackedRow]>,
    pub(super) key_high: Box<[u8]>,
    pub(super) extra: Box<[ExtraSlot]>,
}

impl PackedBlock {
    pub(super) const HEADER: usize = 8 + size_of::<u32>();

    pub(super) fn encode(
        start: Address,
        records: &[[u8; CHUNK_BYTES]],
        budget: usize,
    ) -> Option<Self> {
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
            && u16::from_ne_bytes(row[16..18].try_into().unwrap()) < OUTER_TAG_LIMIT
            && row[18..CHUNK_SLOTS_OFFSET] == [0; CHUNK_SLOTS_OFFSET - 18]
    }

    pub(super) fn slot_mask(_: usize, row: &[u8; CHUNK_BYTES], header: &[u8; 8]) -> Option<u32> {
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
    pub(super) fn encode_vector(
        start: Address,
        records: &[[u8; CHUNK_BYTES]],
        budget: usize,
    ) -> Option<Self> {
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
    pub(super) fn encode_lines(
        start: Address,
        records: &[[u8; CHUNK_BYTES]],
        budget: usize,
    ) -> Option<Self> {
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
    pub(super) fn encode_rows(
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
        let at = CHUNK_SLOTS_OFFSET + slot * 8;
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
        let at = CHUNK_SLOTS_OFFSET + slot * 8;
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
    pub(super) fn extend_rows(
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

    pub(super) fn locate(&self, address: Address) -> Option<(usize, PackedRow)> {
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

    pub(super) fn key_high(&self) -> &[u8] {
        match &self.rows {
            PackedRows::Mixed(other) => &other.key_high,
            _ => &[],
        }
    }

    pub(super) fn extra(&self) -> &[ExtraSlot] {
        match &self.rows {
            PackedRows::Mixed(other) => &other.extra,
            _ => &[],
        }
    }

    pub(super) fn extra_slots(&self, row: usize) -> &[ExtraSlot] {
        let slots = self.extra();
        let rest = &slots[slots.partition_point(|e| e.row < row as u16)..];
        &rest[..rest.iter().take_while(|e| e.row == row as u16).count()]
    }
}
