use super::*;
use crate::index::{HashIndex, bucket::TAG_SHIFT};
use crate::types::guid::Guid;
use std::fs;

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
