//! Cross-platform pure direct-I/O sector widening, multi-segment piece slicing,
//! and Linux `O_DIRECT` open-flag helpers shared by `FileDevice`, `IoUringDevice`,
//! `WindowsIocpDevice`, and `O_DIRECT` index checkpoint I/O.

use std::fs::OpenOptions;
use std::io;

/// Architecture-correct Linux `O_DIRECT` open flag (single source of truth).
#[cfg(target_os = "linux")]
#[cfg(target_arch = "aarch64")]
pub(crate) const LINUX_O_DIRECT: i32 = 0o200000;
/// Architecture-correct Linux `O_DIRECT` open flag (single source of truth).
#[cfg(target_os = "linux")]
#[cfg(not(target_arch = "aarch64"))]
pub(crate) const LINUX_O_DIRECT: i32 = 0o40000;

/// Applies `O_DIRECT` to `options` on Linux when `direct` is `true`.
#[inline]
pub(crate) fn apply_linux_direct_flag(options: &mut OpenOptions, direct: bool) {
    #[cfg(target_os = "linux")]
    if direct {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(LINUX_O_DIRECT);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (options, direct);
}

/// Sector-widened byte range for an unbuffered direct read of `[offset, offset + len)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DirectReadPlan {
    pub(crate) aligned_start: u64,
    pub(crate) aligned_len: usize,
    pub(crate) head_skip: usize,
    pub(crate) requested_len: usize,
}

impl DirectReadPlan {
    /// Computes the widened `[aligned_start, aligned_start + aligned_len)` range
    /// covering `[offset, offset + len)` at `sector` granularity (power of two).
    pub(crate) fn compute(offset: u64, len: usize, sector: u64) -> io::Result<Self> {
        debug_assert!(sector > 0 && sector.is_power_of_two());
        let aligned_start = offset & !(sector - 1);
        let end = offset
            .checked_add(len as u64)
            .and_then(|v| v.checked_next_multiple_of(sector))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "direct read offset overflow")
            })?;
        let aligned_len = usize::try_from(end - aligned_start).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "direct read length overflow")
        })?;
        let head_skip = (offset - aligned_start) as usize;
        Ok(Self {
            aligned_start,
            aligned_len,
            head_skip,
            requested_len: len,
        })
    }
}

/// One contiguous slice of a multi-segment transfer within a single segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentPiece {
    pub(crate) segment_index: u64,
    pub(crate) in_segment_offset: u64,
    pub(crate) buffer_offset: usize,
    pub(crate) len: usize,
}

/// State transition returned by [`SegmentPieceCursor::advance`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PieceAdvance {
    /// More bytes remain; `same_segment` indicates whether the existing open
    /// segment handle can be reused for the next piece.
    Continue { same_segment: bool },
    /// All `total_len` bytes have been transferred.
    Finished,
}

/// Pure state machine slicing `[base_offset, base_offset + total_len)` across
/// fixed-size (`1 << segment_bits`) segment files and per-syscall length caps,
/// detecting zero transfers, over-reads, and mid-sector direct-I/O short reads.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SegmentPieceCursor {
    base_offset: u64,
    total_len: usize,
    bytes_done: usize,
    segment_bits: u32,
    max_piece_len: usize,
}

impl SegmentPieceCursor {
    pub(crate) fn new(
        base_offset: u64,
        total_len: usize,
        segment_bits: u32,
        max_piece_len: usize,
    ) -> io::Result<Self> {
        if base_offset.checked_add(total_len as u64).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "device offset overflow",
            ));
        }
        Ok(Self {
            base_offset,
            total_len,
            bytes_done: 0,
            segment_bits,
            max_piece_len: max_piece_len.max(1),
        })
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn bytes_done(&self) -> usize {
        self.bytes_done
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn total_len(&self) -> usize {
        self.total_len
    }

    /// Returns the next segment-bounded, `max_piece_len`-clamped piece, or
    /// `None` once `bytes_done == total_len`.
    #[inline]
    pub(crate) fn current_piece(&self) -> Option<SegmentPiece> {
        if self.bytes_done >= self.total_len {
            return None;
        }
        let segment_size = 1u64 << self.segment_bits;
        let at = self.base_offset + self.bytes_done as u64;
        let segment_index = at >> self.segment_bits;
        let in_segment_offset = at & (segment_size - 1);
        let remaining = self.total_len - self.bytes_done;
        let len = (segment_size - in_segment_offset)
            .min(remaining as u64)
            .min(self.max_piece_len as u64) as usize;
        Some(SegmentPiece {
            segment_index,
            in_segment_offset,
            buffer_offset: self.bytes_done,
            len,
        })
    }

    /// Advances the cursor after `transferred` bytes completed for `expected_piece_len`.
    ///
    /// When `direct_sector` is `Some(sector)` on a read, a short transfer ending
    /// mid-sector is mapped immediately to [`io::ErrorKind::UnexpectedEof`] so
    /// callers never re-issue an unaligned direct read (which would return `EINVAL`
    /// or `ERROR_INVALID_PARAMETER`).
    #[cfg_attr(
        not(any(
            test,
            all(windows, not(miri)),
            all(target_os = "linux", feature = "io_uring", not(miri))
        )),
        allow(dead_code)
    )]
    pub(crate) fn advance(
        &mut self,
        expected_piece_len: usize,
        transferred: usize,
        is_read: bool,
        direct_sector: Option<u64>,
    ) -> io::Result<PieceAdvance> {
        if transferred == 0 {
            let kind = if is_read {
                io::ErrorKind::UnexpectedEof
            } else {
                io::ErrorKind::WriteZero
            };
            return Err(io::Error::from(kind));
        }
        if transferred > expected_piece_len {
            return Err(io::Error::other(
                "device returned more bytes than requested",
            ));
        }
        if is_read
            && let Some(sector) = direct_sector
            && transferred < expected_piece_len
            && !(transferred as u64).is_multiple_of(sector)
        {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }

        let prev_seg = (self.base_offset + self.bytes_done as u64) >> self.segment_bits;
        self.bytes_done += transferred;
        if self.bytes_done < self.total_len {
            let next_seg = (self.base_offset + self.bytes_done as u64) >> self.segment_bits;
            Ok(PieceAdvance::Continue {
                same_segment: prev_seg == next_seg,
            })
        } else {
            Ok(PieceAdvance::Finished)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_read_plan_widens_and_detects_overflow() {
        let p = DirectReadPlan::compute(513, 100, 512).unwrap();
        assert_eq!(p.aligned_start, 512);
        assert_eq!(p.aligned_len, 512);
        assert_eq!(p.head_skip, 1);
        assert_eq!(p.requested_len, 100);

        let p2 = DirectReadPlan::compute(500, 30, 512).unwrap();
        assert_eq!(p2.aligned_start, 0);
        assert_eq!(p2.aligned_len, 1024);
        assert_eq!(p2.head_skip, 500);

        let err = DirectReadPlan::compute(u64::MAX - 8, 64, 512).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn segment_piece_cursor_slices_segments_and_rejects_mid_sector_short_reads() {
        let mut cursor = SegmentPieceCursor::new(3900, 500, 12, usize::MAX).unwrap();
        let p0 = cursor.current_piece().unwrap();
        assert_eq!(p0.segment_index, 0);
        assert_eq!(p0.in_segment_offset, 3900);
        assert_eq!(p0.buffer_offset, 0);
        assert_eq!(p0.len, 196);
        assert_eq!(
            cursor.advance(p0.len, p0.len, true, None).unwrap(),
            PieceAdvance::Continue {
                same_segment: false
            }
        );

        let p1 = cursor.current_piece().unwrap();
        assert_eq!((cursor.bytes_done(), cursor.total_len()), (196, 500));
        assert_eq!(p1.segment_index, 1);
        assert_eq!(p1.in_segment_offset, 0);
        assert_eq!(p1.buffer_offset, 196);
        assert_eq!(p1.len, 304);
        assert_eq!(
            cursor.advance(p1.len, p1.len, true, None).unwrap(),
            PieceAdvance::Finished
        );
        assert!(cursor.current_piece().is_none());
        assert_eq!(cursor.bytes_done(), cursor.total_len());

        // Mid-sector short direct read must fail immediately with UnexpectedEof.
        let mut direct = SegmentPieceCursor::new(0, 1024, 12, usize::MAX).unwrap();
        let err = direct.advance(1024, 600, true, Some(512)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        // Sector-aligned partial direct read continues on the same segment.
        let mut direct_ok = SegmentPieceCursor::new(0, 1024, 12, usize::MAX).unwrap();
        assert_eq!(
            direct_ok.advance(1024, 512, true, Some(512)).unwrap(),
            PieceAdvance::Continue { same_segment: true }
        );

        // Zero transfer maps to UnexpectedEof (read) or WriteZero (write).
        assert_eq!(
            direct_ok.advance(512, 0, true, None).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            direct_ok.advance(512, 0, false, None).unwrap_err().kind(),
            io::ErrorKind::WriteZero
        );

        // Over-transfer is rejected.
        assert_eq!(
            direct_ok.advance(512, 600, true, None).unwrap_err().kind(),
            io::ErrorKind::Other
        );

        // Offset overflow rejected.
        assert_eq!(
            SegmentPieceCursor::new(u64::MAX - 4, 16, 12, usize::MAX)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
