use super::super::aligned_buf::AlignedBuf;
use super::sys::close;
use super::*;
use std::sync::mpsc;

fn io_uring_available() -> bool {
    let mut params = IoUringParams::default();
    match io_uring_setup(8, &mut params) {
        Ok(fd) => {
            // SAFETY: `fd` was just returned by `io_uring_setup`.
            unsafe {
                close(fd);
            }
            true
        }
        Err(_) => false,
    }
}

#[test]
fn io_uring_rejects_invalid_segment_bits() {
    let dir = std::env::temp_dir().join(format!("raster-uring-bad-{}", std::process::id()));
    let err = IoUringDevice::open(&dir, 8).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    let err = IoUringDevice::open_with(&dir, 63, false).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn fixed_read_slot_is_exclusive_and_returned_after_open_errors() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-slot-{}", crate::Guid::new()));
    let device = IoUringDevice::open_with(&dir, 12, true).unwrap();
    let ring = device.ring();
    let identity = |op: &OpState| {
        let OpKind::Read {
            buffer,
            fixed,
            done,
            ..
        } = &op.kind
        else {
            unreachable!()
        };
        assert!(*fixed && done.is_none() && op.current_file.is_none());
        (std::ptr::from_ref(op), buffer.as_ptr())
    };
    let state = ring.take_fixed(512);
    let original = state.as_deref().map(identity);
    assert!(ring.take_fixed(512).is_none());
    if let Some(state) = state {
        ring.fixed.put(state);
    }
    assert!(ring.take_fixed(FIXED_READ_SIZE + 512).is_none());
    let (tx, rx) = mpsc::channel();
    device.read_async(0, 512, Box::new(move |result| tx.send(result).unwrap()));
    assert_eq!(
        rx.recv().unwrap().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    let state = ring.take_fixed(512);
    assert_eq!(state.as_deref().map(identity), original);
    if let Some(state) = state {
        ring.fixed.put(state);
    }
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn single_chunk_reads_share_the_active_window() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-window-{}", crate::Guid::new()));
    let device = IoUringDevice::open_with(&dir, 14, true).unwrap();
    let chunk = 8192;
    std::fs::write(dir.join("log.log0"), vec![17; chunk]).unwrap();
    drop(device.inner.pool.acquire(4 * chunk));
    let first = device.inner.pool.acquire_window(chunk);
    let expected = first.as_slice().as_ptr().addr() + chunk;
    let (tx, rx) = mpsc::channel();
    device.read_chunks_async(
        0,
        chunk,
        chunk,
        Box::new(move |result| {
            tx.send(result.map(|bytes| (bytes.as_ptr().addr(), bytes.to_vec())))
                .unwrap();
        }),
    );
    let (address, bytes) = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(address, expected);
    assert_eq!(bytes, vec![17; chunk]);
    drop(first);
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn streamed_direct_reads_reuse_storage_across_segments_and_report_a_missing_suffix() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-chunks-{}", crate::Guid::new()));
    let device = IoUringDevice::open_with(&dir, 14, true).unwrap();
    let chunk = 8192;
    for segment in 0..2 {
        let bytes: Vec<u8> = (0..2 * chunk)
            .map(|i| (segment * 2 + i / chunk) as u8)
            .collect();
        std::fs::write(dir.join(format!("log.log{segment}")), bytes).unwrap();
    }
    let (tx, rx) = mpsc::channel();
    device.read_chunks_async(
        0,
        5 * chunk,
        chunk,
        Box::new(move |r| {
            tx.send(r.map(|b| (b.as_ptr().addr(), b.to_vec()))).unwrap();
        }),
    );
    let timeout = Duration::from_secs(5);
    let mut base = None;
    for i in 0..4 {
        let (ptr, b) = rx.recv_timeout(timeout).unwrap().unwrap();
        assert_eq!(ptr, *base.get_or_insert(ptr));
        assert_eq!(b, vec![i; chunk]);
    }
    assert_eq!(
        rx.recv_timeout(timeout).unwrap().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(rx.recv_timeout(timeout).is_err());
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn borrowed_reads_deliver_exact_ranges_and_release_the_fixed_slot() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-slice-{}", crate::Guid::new()));
    let device = IoUringDevice::open_with(&dir, 12, true).unwrap();
    std::fs::write(dir.join("log.log0"), [1; 4096]).unwrap();
    std::fs::write(dir.join("log.log1"), [2; 4096]).unwrap();
    let read = |offset, len| {
        let (tx, rx) = mpsc::channel();
        device.read_slice_async(
            offset,
            len,
            Box::new(move |result| {
                tx.send(result.map(<[u8]>::to_vec)).unwrap();
            }),
        );
        rx.recv_timeout(Duration::from_secs(5)).unwrap()
    };
    assert_eq!(read(0, 0).unwrap(), []);
    assert_eq!(read(127, 513).unwrap(), [1; 513]);
    let bytes = read(63, 8032).unwrap();
    assert_eq!(bytes.len(), 8032);
    assert_eq!(bytes[..4096 - 63], [1; 4096 - 63]);
    assert_eq!(bytes[4096 - 63..], [2; 8032 - 4096 + 63]);
    assert_eq!(read(8192, 512).unwrap_err().kind(), io::ErrorKind::NotFound);
    assert_eq!(
        read(u64::MAX, 2).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    let ring = device.ring();
    let fixed = !ring.fixed.0.load(Ordering::Acquire).is_null();
    let failure = catch_unwind(AssertUnwindSafe(|| {
        device.read_slice_async(8192, 512, Box::new(|_| panic!("callback failed")));
    }));
    assert!(failure.is_err());
    assert_eq!(!ring.fixed.0.load(Ordering::Acquire).is_null(), fixed);
    assert_eq!(read(64, 1).unwrap(), [1]);
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn direct_reads_complete_after_the_caller_stops_polling() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-reap-{}", crate::Guid::new()));
    let device = IoUringDevice::open_with(&dir, 12, true).unwrap();
    std::fs::write(dir.join("log.log0"), [7; 4096]).unwrap();
    let timeout = Duration::from_secs(5);
    let (tx, rx) = mpsc::channel();
    let submit = || {
        let tx = tx.clone();
        device.read_async(0, 512, Box::new(move |r| tx.send(r).unwrap()));
    };
    for _ in 0..4 {
        let deadline = std::time::Instant::now() + timeout;
        for _ in 0..96 {
            submit();
            loop {
                device.try_complete();
                if let Ok(result) = rx.try_recv() {
                    assert_eq!(result.unwrap(), [7; 512]);
                    break;
                }
                assert!(std::time::Instant::now() < deadline);
            }
        }
        for _ in 0..3 {
            submit();
            assert_eq!(rx.recv_timeout(timeout).unwrap().unwrap(), [7; 512]);
        }
    }
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn submissions_make_progress_while_the_reaper_is_in_a_callback() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-drain-{}", crate::Guid::new()));
    let device = IoUringDevice::open(&dir, 12).unwrap();
    std::fs::write(dir.join("log.log0"), [42; 4096]).unwrap();
    let timeout = std::time::Duration::from_secs(10);
    let (entered, ready) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    device.read_async(
        0,
        1,
        Box::new(move |r| {
            entered.send(r).unwrap();
            blocked.recv_timeout(timeout).unwrap();
        }),
    );
    assert_eq!(ready.recv_timeout(timeout).unwrap().unwrap(), [42]);
    let (sent, received) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            device.read_async(0, 1, Box::new(move |r| sent.send(r).unwrap()));
        });
    });
    let start = std::time::Instant::now();
    while !device.try_complete() {
        assert!(start.elapsed() < timeout);
        std::thread::yield_now();
    }
    assert_eq!(received.try_recv().unwrap().unwrap(), [42]);
    let (tx, rx) = mpsc::channel();
    let count = RING_ENTRIES as usize * 3;
    for i in 0..count {
        let tx = tx.clone();
        device.read_async(0, 1, Box::new(move |r| tx.send((i, r)).unwrap()));
    }
    drop(tx);
    release.send(()).unwrap();
    let mut seen = vec![false; count];
    for _ in 0..count {
        let (i, result) = rx.recv_timeout(timeout).unwrap();
        assert_eq!(result.unwrap(), [42]);
        assert!(!std::mem::replace(&mut seen[i], true));
    }
    assert_eq!(device.ring().in_flight.load(Ordering::Acquire), 0);
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn io_uring_buffered_round_trip_across_segments() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-rt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let device = IoUringDevice::open(&dir, 13).unwrap();
    let debug = format!("{device:?}");
    assert!(debug.contains("direct: false") && debug.contains("segment_bits: 13"));

    let mut data = AlignedBuf::new_direct(12_288);
    for (i, byte) in data.as_mut_slice().iter_mut().enumerate() {
        *byte = (i.wrapping_mul(31) ^ 0x5A) as u8;
    }

    let write = |offset| {
        let (tx, rx) = mpsc::channel();
        // SAFETY: `data` outlives the wait below.
        unsafe {
            device.write_async(
                offset,
                data.as_ptr(),
                data.len(),
                Box::new(move |r| tx.send(r).unwrap()),
            );
        }
        rx.recv().unwrap()
    };
    let (tx, rx) = mpsc::channel();
    device.read_async(0, 512, Box::new(move |r| tx.send(r).unwrap()));
    assert_eq!(
        rx.recv().unwrap().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    let unavailable = dir.join("log.log0");
    std::fs::create_dir(&unavailable).unwrap();
    assert_eq!(write(4096).unwrap_err().kind(), io::ErrorKind::IsADirectory);
    assert_eq!(
        write(u64::MAX).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(device.ring().in_flight.load(Ordering::Acquire), 0);
    std::fs::remove_dir(unavailable).unwrap();
    device
        .inner
        .segments
        .get_or_open(1, |_| OpenOptions::new().write(true).open("/dev/full"))
        .unwrap();
    assert_eq!(write(4096).unwrap_err().kind(), io::ErrorKind::StorageFull);
    assert_eq!(device.ring().in_flight.load(Ordering::Acquire), 0);
    assert_eq!(
        std::fs::read(dir.join("log.log0")).unwrap()[4096..],
        data.as_slice()[..4096]
    );
    device.inner.segments.clear();
    write(4096).unwrap();

    let (tx, rx) = mpsc::channel();
    device.read_async(8000, 300, Box::new(move |r| tx.send(r).unwrap()));
    let read = rx.recv().unwrap().unwrap();
    assert_eq!(read, &data.as_slice()[3904..4204]);
    let (tx, rx) = mpsc::channel();
    device.read_async(16_380, 8, Box::new(move |r| tx.send(r).unwrap()));
    assert_eq!(
        rx.recv().unwrap().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    let (tx, rx) = mpsc::channel();
    device.read_async(u64::MAX, 8, Box::new(move |r| tx.send(r).unwrap()));
    assert_eq!(
        rx.recv().unwrap().unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(device.ring().in_flight.load(Ordering::Acquire), 0);

    // Zero-length read and write short-circuit cleanly.
    let (tx, rx) = mpsc::channel();
    // SAFETY: zero-length write never dereferences `data`.
    unsafe {
        device.write_async(0, data.as_ptr(), 0, Box::new(move |r| tx.send(r).unwrap()));
    }
    rx.recv().unwrap().unwrap();
    let (tx, rx) = mpsc::channel();
    device.read_async(0, 0, Box::new(move |r| tx.send(r).unwrap()));
    assert!(rx.recv().unwrap().unwrap().is_empty());

    #[cfg(feature = "stats")]
    {
        let stats = device.io_stats();
        assert_eq!((stats.write_count, stats.bytes_written), (1, 12_288));
        assert_eq!((stats.read_count, stats.bytes_read), (1, 300));
        device.reset_io_stats();
        assert_eq!(device.io_stats(), crate::stats::IoStats::default());
    }

    drop(device);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn interrupted_and_partial_completions_resume_on_the_original_file() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-retry-{}", crate::Guid::new()));
    let device = IoUringDevice::open(&dir, 12).unwrap();
    let inner = device.ring();
    for result in [-EAGAIN, -EINTR, 3, 0] {
        let path = dir.join("log.log0");
        std::fs::write(&path, b"raster").unwrap();
        let segment = inner.shared.segment(0, false).unwrap();
        inner.shared.segments.clear();
        std::fs::remove_file(&path).unwrap();
        let (tx, rx) = mpsc::channel();
        let mut buffer = inner.shared.pool.acquire(6);
        if result == 3 {
            buffer.as_mut_slice()[..3].copy_from_slice(b"win");
        }
        let op = Box::new(OpState {
            cursor: SegmentPieceCursor::new(0, 6, 12, MAX_RW_COUNT).unwrap(),
            piece_len: 6,
            current_file: Some(segment),
            last_read: Weak::new(),
            kind: OpKind::Read {
                buffer,
                fixed: false,
                skip: 0,
                requested_len: 6,
                #[cfg(feature = "stats")]
                total_len: 6,
                done: Some(ReadOutput::Owned(Box::new(move |r| tx.send(r).unwrap()))),
            },
        });
        inner.in_flight.fetch_add(1, Ordering::AcqRel);
        inner.handle_cqe(Box::into_raw(op) as u64, result);
        let output = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        match result {
            0 => assert_eq!(output.unwrap_err().kind(), io::ErrorKind::UnexpectedEof),
            3 => assert_eq!(output.unwrap(), b"winter"),
            _ => assert_eq!(output.unwrap(), b"raster"),
        }
        assert_eq!(inner.in_flight.load(Ordering::Acquire), 0);
        assert!(!path.exists());
    }
    #[cfg(feature = "stats")]
    assert_eq!(device.io_stats().bytes_read, 18);
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn evicted_segment_sync_failure_stops_single_and_multi_segment_writes() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-evict-{}", crate::Guid::new()));
    let device = IoUringDevice::open_with_options(&dir, 12, false, 1).unwrap();
    let inner = device.ring();
    static DATA: [u8; 8192] = [0; 8192];
    for len in [4096, 8192] {
        let segment = inner
            .shared
            .segments
            .get_or_open(0, |_| OpenOptions::new().write(true).open("/dev/null"))
            .unwrap();
        let (tx, rx) = mpsc::channel();
        let op = Box::new(OpState {
            cursor: SegmentPieceCursor::new(0, len, 12, MAX_RW_COUNT).unwrap(),
            piece_len: 4096,
            current_file: Some(segment),
            last_read: Weak::new(),
            kind: OpKind::Write {
                data: DATA.as_ptr(),
                #[cfg(feature = "stats")]
                total_len: len,
                done: Some(Box::new(move |r| tx.send(r).unwrap())),
            },
        });
        inner.in_flight.fetch_add(1, Ordering::AcqRel);
        inner.shared.segment(2, true).unwrap();
        inner.handle_cqe(Box::into_raw(op) as u64, 4096);
        let error = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(inner.in_flight.load(Ordering::Acquire), 0);
        assert!(!dir.join("log.log1").exists());
    }
    #[cfg(feature = "stats")]
    assert_eq!(device.io_stats().write_count, 0);
    drop(device);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn checkpoint_writer_reaps_failed_completions_before_drop() {
    if !io_uring_available() {
        return;
    }
    let (socket, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let mut writer = DirectWriter::new(socket.as_raw_fd()).unwrap();
    for slot in 0..3 {
        writer.submit_fsync(slot).unwrap();
    }
    assert_eq!(writer.in_flight(), 3);
    assert_eq!(
        writer.wait_one().unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(writer.in_flight(), 2);
    drop(writer);
}

#[test]
fn io_uring_caps_open_segments_and_truncates_incrementally() {
    if !io_uring_available() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("raster-uring-cap-trunc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let seg_bits = 12; // 4 KiB segments
    let seg_size = 1u64 << seg_bits;
    let max_open = 4usize;

    {
        let dev = IoUringDevice::open_with_options(&dir, seg_bits, false, max_open).unwrap();
        let mut buf = AlignedBuf::new_direct(512);
        for seg in 0..16u64 {
            buf.as_mut_slice()[..8].copy_from_slice(&seg.to_le_bytes());
            let (tx, rx) = mpsc::channel();
            // SAFETY: `buf` stays alive and unmodified until `rx.recv()` completes.
            unsafe {
                dev.write_async(
                    seg * seg_size,
                    buf.as_ptr(),
                    512,
                    Box::new(move |r| tx.send(r).unwrap()),
                );
            }
            rx.recv().unwrap().unwrap();
            assert!(dev.cached_segments() <= max_open);
        }
        dev.sync().unwrap();
        assert!(dev.cached_segments() <= max_open);

        // High sparse truncate completes incrementally.
        let start = std::time::Instant::now();
        let (tx, rx) = mpsc::channel();
        dev.truncate(
            1_000_000 * seg_size,
            Box::new(move |off| {
                let _ = tx.send(off);
            }),
        );
        assert_eq!(rx.recv().unwrap(), 1_000_000 * seg_size);
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }

    // Reopen and verify all segments above were unlinked and new high ones truncate.
    std::fs::write(dir.join("log.log1000000"), vec![0u8; 512]).unwrap();
    std::fs::write(dir.join("log.log1000001"), vec![0u8; 512]).unwrap();
    let dev = IoUringDevice::open_with_options(&dir, seg_bits, false, max_open).unwrap();
    let (tx, rx) = mpsc::channel();
    dev.truncate(
        1_000_001 * seg_size,
        Box::new(move |off| {
            let _ = tx.send(off);
        }),
    );
    assert_eq!(rx.recv().unwrap(), 1_000_001 * seg_size);
    assert!(!dir.join("log.log1000000").exists());
    assert!(dir.join("log.log1000001").exists());

    drop(dev);
    let _ = std::fs::remove_dir_all(&dir);
}
