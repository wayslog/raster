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
        let buf =
            block
                .rows
                .get(i)
                .unwrap()
                .decode(&block.header, block.upper, block.key_high()[i], 64);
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
            PackedBlock::extend_rows(Some(prefix), head, &[tail], budget, PackedBlock::slot_mask)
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
        let sequential = pattern.observe(FIRST_VALID_OFFSET + i * 32 * CHUNK_BYTES as u64, true);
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
        let BlockRead::Read { prefix, len } = cache.index_page_read(second, begin, parallel) else {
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
