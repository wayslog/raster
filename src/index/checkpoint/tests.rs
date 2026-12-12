use super::*;
use crate::index::{HashIndex, bucket::TAG_SHIFT};
use crate::types::guid::Guid;
use std::fs;

#[test]
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
fn direct_write_completion_resumes_only_the_missing_suffix() {
    use super::async_uring::finish_write;
    let dir = std::env::temp_dir().join(format!("raster-short-index-{}", Guid::new()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("ht.dat");
    let ht = File::create(&path).unwrap();
    write_all_at(&ht, b"before block after", 0).unwrap();
    finish_write(&ht, 7, b"other", 5).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"before block after");
    finish_write(&ht, 7, b"XXink", 2).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"before blink after");
    assert_eq!(
        finish_write(&ht, 7, b"block", 0).unwrap_err().kind(),
        io::ErrorKind::WriteZero
    );
    assert_eq!(
        finish_write(&ht, 7, b"block", 6).unwrap_err().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(fs::read(&path).unwrap(), b"before blink after");
    let read_only = File::open(&path).unwrap();
    assert!(finish_write(&read_only, 7, b"block", 1).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"before blink after");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
#[cfg(not(miri))]
fn checkpoint_resolves_cached_heads_and_discards_cold_only_entries() {
    let dir = std::env::temp_dir().join(format!("raster-cache-index-{}", Guid::new()));
    let overflow = dir.join("overflow");
    fs::create_dir_all(&overflow).unwrap();
    let ht = dir.join("ht.dat");
    let ofb = overflow.join("ofb.dat");
    let index = HashIndex::new(64);
    for tag in 1..=9u64 {
        let address = Address::new(0, tag * 64).to_read_cache();
        assert!(index.find_or_create(tag << TAG_SHIFT).try_update(address));
    }
    let resolve = |address: Address| {
        assert!(address.in_read_cache());
        let offset = address.offset();
        if offset == 64 || offset == 512 {
            Address::INVALID
        } else {
            Address::new(2, offset)
        }
    };
    let expected = index
        .write_checkpoint_with_direct(&ht, &ofb, Some(&resolve), false)
        .unwrap();
    let buffered = fs::read(&ht).unwrap();
    let file = open_direct_ht(&ht)
        .unwrap()
        .unwrap_or_else(|| File::create(&ht).unwrap());
    let summary = index
        .table()
        .write_checkpoint_direct(&file, &ofb, Some(&resolve))
        .unwrap();
    assert_eq!(summary, expected);
    assert_eq!(fs::read(&ht).unwrap(), buffered);
    let restored = HashIndex::new(1);
    restored.read_checkpoint(&ht, &ofb).unwrap();
    for tag in 1..=9 {
        let address = restored.find(tag << TAG_SHIFT).map(|s| s.entry.address());
        assert_eq!(
            address,
            (!matches!(tag, 1 | 8)).then_some(Address::new(2, tag * 64))
        );
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
#[cfg(not(miri))]
fn aligned_and_buffered_checkpoints_agree_across_chunk_boundaries() {
    const CHUNK: u64 = 1 << 16;
    const OVERFLOW: u64 = 1 << 14;
    let dir = std::env::temp_dir().join(format!("raster-chunks-{}", Guid::new()));
    fs::create_dir_all(&dir).unwrap();
    let index = HashIndex::new(4 * CHUNK);
    let buckets = (0..OVERFLOW).chain([CHUNK - 1, CHUNK, 2 * CHUNK, 4 * CHUNK - 1]);
    for bucket in buckets.clone() {
        for tag in 1..=8 {
            let hash = (tag << TAG_SHIFT) | bucket;
            let addr = Address::new(bucket + 1, 64 * tag);
            assert!(index.find_or_create(hash).try_update(addr));
        }
    }
    let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
    let (ref_ht, ref_ofb) = (dir.join("buffered.dat"), dir.join("overflow.dat"));
    let expected = index
        .table()
        .write_checkpoint_buffered(&ref_ht, &ref_ofb, None)
        .unwrap();
    let file = open_direct_ht(&ht)
        .unwrap()
        .unwrap_or_else(|| File::create(&ht).unwrap());
    let actual = index
        .table()
        .write_checkpoint_direct(&file, &ofb, None)
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual.ofb_count, OVERFLOW + 5);
    for (a, b, len) in [
        (&ht, &ref_ht, actual.num_ht_bytes),
        (&ofb, &ref_ofb, actual.num_ofb_bytes),
    ] {
        let mut buf = vec![0; 65536];
        let mut reference = vec![0; buf.len()];
        let a = File::open(a).unwrap();
        let b = File::open(b).unwrap();
        for offset in (0..len).step_by(buf.len()) {
            let n = buf.len().min((len - offset) as usize);
            read_exact_at(&a, &mut buf[..n], offset).unwrap();
            read_exact_at(&b, &mut reference[..n], offset).unwrap();
            assert!(
                buf[..n] == reference[..n],
                "checkpoint differs at offset {offset}"
            );
        }
    }
    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    if let Some(mut pending) = index
        .start_async_direct_checkpoint(&ht, &ofb, None)
        .unwrap()
    {
        loop {
            if let Some(summary) = pending.poll_step(index.table(), None).unwrap() {
                assert_eq!(summary, expected);
                break;
            }
            std::thread::yield_now();
        }
    }
    let restored = HashIndex::new(1);
    restored.read_checkpoint(&ht, &ofb).unwrap();
    for bucket in buckets {
        for tag in 1..=8 {
            let slot = restored.find((tag << TAG_SHIFT) | bucket).unwrap();
            assert_eq!(slot.entry.address(), Address::new(bucket + 1, 64 * tag));
        }
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn checkpoint_rejects_inconsistent_lengths_and_cold_addresses() {
    let dir = std::env::temp_dir().join(format!("raster-lengths-{}", Guid::new()));
    fs::create_dir_all(&dir).unwrap();
    let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
    let format = IndexBucketFormat::Cold8NoOverflow;
    let index = HashIndex::with_format(1, format);
    let verify = CheckpointVerify {
        expected_table_size: 1,
        expected_num_ht_bytes: 64,
        expected_num_ofb_bytes: 64,
        expected_ofb_count: 1,
        final_address: Address::new(1, 0),
        valid_record_boundary: &|a| a.offset().is_multiple_of(8),
    };
    let load = |v: &CheckpointVerify<'_>| {
        index
            .table()
            .read_checkpoint_with_verify(&ht, &ofb, Some(v), format)
    };
    for (ht_len, ofb_len, kind) in [
        (63, 64, io::ErrorKind::UnexpectedEof),
        (65, 64, io::ErrorKind::InvalidData),
        (64, 0, io::ErrorKind::InvalidData),
        (64, 65, io::ErrorKind::InvalidData),
    ] {
        fs::write(&ht, vec![0; ht_len]).unwrap();
        fs::write(&ofb, vec![0; ofb_len]).unwrap();
        assert_eq!(load(&verify).unwrap_err().kind(), kind);
    }
    fs::write(&ofb, [0; 64]).unwrap();
    for bad in [
        CheckpointVerify {
            expected_num_ht_bytes: 128,
            ..verify
        },
        CheckpointVerify {
            expected_num_ofb_bytes: 128,
            ..verify
        },
        CheckpointVerify {
            expected_ofb_count: 0,
            ..verify
        },
    ] {
        assert_eq!(load(&bad).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
    for addr in [
        Address::new(0, 8),
        Address::new(0, 65),
        verify.final_address,
    ] {
        let mut bytes = [0; 64];
        bytes[..8].copy_from_slice(&Entry::new(addr, 1, false).0.to_le_bytes());
        fs::write(&ht, bytes).unwrap();
        assert_eq!(
            load(&verify).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    assert!(index.find(1 << TAG_SHIFT).is_none());
    fs::remove_dir_all(dir).unwrap();
}
