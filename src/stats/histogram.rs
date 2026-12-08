//! Power-of-two microsecond latency histogram for completed operations.
use serde::Serialize;

/// Number of power-of-two microsecond latency histogram buckets:
/// - bucket `0`: `< 1 µs`
/// - bucket `i` (`1..=14`): `[2^(i-1), 2^i) µs`
/// - bucket `15`: `>= 16_384 µs`
pub const LATENCY_BUCKETS: usize = 16;

/// Power-of-two microsecond latency histogram for completed operations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct LatencyHistogram {
    pub buckets: [u64; LATENCY_BUCKETS],
}

impl LatencyHistogram {
    /// Upper bound in microseconds represented by `bucket`.
    #[inline]
    pub const fn bucket_upper_us(bucket: usize) -> u64 {
        if bucket == 0 {
            1
        } else if bucket < LATENCY_BUCKETS - 1 {
            1u64 << bucket
        } else {
            1u64 << (LATENCY_BUCKETS - 1)
        }
    }

    /// Maps a duration in microseconds to its bucket index (`0..LATENCY_BUCKETS`).
    #[inline]
    pub const fn bucket_for_us(us: u64) -> usize {
        if us == 0 {
            0
        } else {
            let bits = (u64::BITS - us.leading_zeros()) as usize;
            if bits >= LATENCY_BUCKETS {
                LATENCY_BUCKETS - 1
            } else {
                bits
            }
        }
    }

    /// Total number of recorded latency samples.
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }

    /// Approximate upper-bound latency in microseconds for percentile `pct` in
    /// `[0.0, 100.0]`. Returns `0` when no samples have been recorded.
    pub fn percentile_us(&self, pct: f64) -> u64 {
        let total = self.count();
        if total == 0 {
            return 0;
        }
        let clamped = if pct.is_nan() {
            0.0
        } else {
            pct.clamp(0.0, 100.0)
        };
        let rank = ((total as f64) * (clamped / 100.0)).ceil().max(1.0) as u64;
        let mut cumulative = 0u64;
        for (idx, &count) in self.buckets.iter().enumerate() {
            cumulative = cumulative.saturating_add(count);
            if cumulative >= rank {
                return Self::bucket_upper_us(idx);
            }
        }
        Self::bucket_upper_us(LATENCY_BUCKETS - 1)
    }

    /// Approximate 50th percentile latency in microseconds (`0` if empty).
    pub fn p50_us(&self) -> u64 {
        self.percentile_us(50.0)
    }

    /// Approximate 95th percentile latency in microseconds (`0` if empty).
    pub fn p95_us(&self) -> u64 {
        self.percentile_us(95.0)
    }

    /// Approximate 99th percentile latency in microseconds (`0` if empty).
    pub fn p99_us(&self) -> u64 {
        self.percentile_us(99.0)
    }
}
