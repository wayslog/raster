//! Human-readable `Display` formatters for statistics snapshots.
use super::snapshots::{
    ColdIndexOpStats, ColdStoreStats, F2Stats, HashIndexOpStats, IoStats, OpStats, PER_REQ_BUCKETS,
    ReadCacheStats, StoreStats,
};
use std::fmt;

impl fmt::Display for IoStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Write Count\t: {}", self.write_count)?;
        writeln!(f, "Bytes Written\t: {}", self.bytes_written)?;
        writeln!(f, "Read Count\t: {}", self.read_count)?;
        writeln!(f, "Bytes Read\t: {}", self.bytes_read)
    }
}

fn fmt_index_ops(
    f: &mut fmt::Formatter<'_>,
    ops: &HashIndexOpStats,
    trailing_blank: bool,
) -> fmt::Result {
    writeln!(f, "FindEntry Calls\t: {}", ops.find_entry_calls)?;
    if ops.find_entry_calls > 0 {
        writeln!(
            f,
            "Status::Ok (%)\t: {:.2}",
            pct(ops.find_entry_success_count, ops.find_entry_calls)
        )?;
    }
    writeln!(
        f,
        "FindOrCreateEntry Calls\t: {}",
        ops.find_or_create_entry_calls
    )?;
    writeln!(f, "TryUpdateEntry Calls\t: {}", ops.try_update_entry_calls)?;
    if ops.try_update_entry_calls > 0 {
        writeln!(
            f,
            "Status::Ok (%)\t: {:.2}",
            pct(
                ops.try_update_entry_success_count,
                ops.try_update_entry_calls
            )
        )?;
    }
    if trailing_blank {
        writeln!(f, "UpdateEntry Calls\t: {}\n", ops.update_entry_calls)
    } else {
        writeln!(f, "UpdateEntry Calls\t: {}", ops.update_entry_calls)
    }
}

impl fmt::Display for HashIndexOpStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_index_ops(f, self, false)
    }
}

impl fmt::Display for ReadCacheStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Read Calls\t: {}", self.read_calls)?;
        writeln!(
            f,
            "Status::Ok (%)\t: {:.2}",
            pct(self.read_success_count, self.read_calls)
        )?;
        writeln!(
            f,
            "\nRead [CopyToTail] Calls: {}",
            self.read_copy_to_tail_calls
        )?;
        writeln!(
            f,
            "Status::Ok (%)\t: {:.2}",
            pct(
                self.read_copy_to_tail_success_count,
                self.read_copy_to_tail_calls
            )
        )?;
        writeln!(f, "\nTryInsert Calls\t: {}", self.try_insert_calls)?;
        writeln!(
            f,
            "Status::Ok (%)\t: {:.2}",
            pct(self.try_insert_success_count, self.try_insert_calls)
        )?;
        writeln!(f, "\nEvicted Records\t: {}", self.evicted_records_count)?;
        writeln!(
            f,
            "Invalid (%)\t: {:.2}",
            pct(self.evicted_records_invalid, self.evicted_records_count)
        )
    }
}

impl StoreStats {
    pub(super) fn fmt_with_options(
        &self,
        f: &mut fmt::Formatter<'_>,
        include_hash_index: bool,
    ) -> fmt::Result {
        fmt_op_section(f, "==== READS ====", &self.reads, false, None)?;
        writeln!(f)?;
        fmt_op_section(f, "==== UPSERTS ====", &self.upserts, true, None)?;
        writeln!(f)?;
        fmt_op_section(f, "==== RMWs ====", &self.rmws, true, None)?;
        writeln!(f)?;
        fmt_op_section(f, "==== DELETES ====", &self.deletes, true, None)?;
        writeln!(f)?;
        fmt_op_section(
            f,
            "=== Conditional Inserts ===",
            &self.conditional_inserts.op,
            true,
            Some(self.conditional_inserts.copied),
        )?;
        writeln!(f, "\n=== Misc ===")?;
        writeln!(
            f,
            "Refresh()\t\tTime Spent\t: {} ms",
            self.refresh_time_ns / 1_000_000
        )?;
        writeln!(
            f,
            "HandleSpecialPhases() Time Spent\t: {} ms",
            self.special_phases_time_ns / 1_000_000
        )?;
        writeln!(
            f,
            "Throttling\t\tTime Spent\t: {} ms",
            self.throttling_time_ns / 1_000_000
        )?;

        if include_hash_index {
            writeln!(f, "\n ########## HASH INDEX #########")?;
            write!(f, "{}", self.hash_index)?;
            writeln!(f, " ########## ---------- #########")?;
        }

        if let Some(rc) = &self.read_cache {
            writeln!(f, "\n ########## READ CACHE #########")?;
            write!(f, "{rc}")?;
            writeln!(f, " ########## ---------- #########")?;
        }

        if let Some(io) = &self.io {
            writeln!(f, "\n ########## IO STATISTICS #########")?;
            write!(f, "{io}")?;
            writeln!(f, " ########## ------------- #########")?;
        }
        Ok(())
    }
}

impl fmt::Display for StoreStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_options(f, true)
    }
}

impl fmt::Display for ColdIndexOpStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ops = HashIndexOpStats {
            find_entry_calls: self.find_entry_calls,
            find_entry_success_count: self.find_entry_success_count,
            find_or_create_entry_calls: self.find_or_create_entry_calls,
            try_update_entry_calls: self.try_update_entry_calls,
            try_update_entry_success_count: self.try_update_entry_success_count,
            update_entry_calls: self.update_entry_calls,
        };
        fmt_index_ops(f, &ops, true)?;
        writeln!(f, "==== COLD-INDEX ====")?;
        write!(f, "{}", self.store)
    }
}

impl fmt::Display for ColdStoreStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.data.fmt_with_options(f, false)?;
        writeln!(f, "\n ########## COLD INDEX #########")?;
        write!(f, "{}", self.cold_index)?;
        writeln!(f, " ########## ---------- #########")
    }
}

impl fmt::Display for F2Stats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "\n**************** HOT  LOG ****************")?;
        write!(f, "{}", self.hot)?;
        writeln!(f, "**************** -------- ****************")?;
        writeln!(f, "\n**************** COLD LOG ****************")?;
        write!(f, "{}", self.cold)?;
        writeln!(f, "**************** -------- ****************")?;
        writeln!(
            f,
            "Session History Evictions\t: {}",
            self.session_history_evictions
        )
    }
}

fn pct(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        0.0
    } else {
        (numerator as f64 / denominator as f64) * 100.0
    }
}

fn fmt_op_section(
    f: &mut fmt::Formatter<'_>,
    header: &str,
    op: &OpStats,
    include_invalidations: bool,
    copied: Option<u64>,
) -> fmt::Result {
    writeln!(f, "{header}")?;
    writeln!(f, "Total Requests Served\t: {}", op.total)?;
    if op.total > 0 {
        writeln!(f, "Sync Requests (%)\t: {:.2}", pct(op.sync, op.total))?;
        writeln!(f, "\nTotal I/O operations\t: {}", op.iops)?;
        writeln!(
            f,
            "I/O Op Per Request\t: {:.2}",
            op.iops as f64 / op.total as f64
        )?;
        if let Some(copied) = copied {
            writeln!(f, "Records Copied (%)\t: {:.2}", pct(copied, op.total))?;
        }
        fmt_histogram(f, &op.per_req_iops, "I/O ops")?;
        if include_invalidations {
            fmt_histogram(f, &op.per_req_record_invalidations, "Record Invalidations")?;
        }
    }
    Ok(())
}

fn fmt_histogram(
    f: &mut fmt::Formatter<'_>,
    buckets: &[u64; PER_REQ_BUCKETS],
    prefix: &str,
) -> fmt::Result {
    const ALL_DOTS: u64 = 60;
    let sum: u64 = buckets.iter().sum();
    if sum == 0 {
        return Ok(());
    }
    for (i, &count) in buckets.iter().enumerate() {
        let suffix = if i + 1 == PER_REQ_BUCKETS { '+' } else { ' ' };
        let dots = ((count.saturating_mul(ALL_DOTS)) / sum) as usize;
        writeln!(
            f,
            "{i}{suffix} {prefix} [{count:10}] {{{:6.2}%}}: {}",
            pct(count, sum),
            "*".repeat(dots)
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_denominator_display_formatting_emits_no_nan_or_inf() {
        let empty_f2 = F2Stats::default();
        let rendered = format!("{empty_f2}");
        assert!(!rendered.contains("NaN"));
        assert!(!rendered.contains("inf"));
        assert!(rendered.contains("HOT  LOG"));
        assert!(rendered.contains("COLD LOG"));
        assert!(rendered.contains("COLD INDEX"));
        assert!(rendered.contains("Session History Evictions"));

        let empty_rc = ReadCacheStats::default();
        let rc_text = format!("{empty_rc}");
        assert!(rc_text.contains("0.00"));
        assert!(!rc_text.contains("NaN"));

        let empty_idx = HashIndexOpStats::default();
        let idx_text = format!("{empty_idx}");
        assert!(idx_text.contains("FindEntry Calls"));
        assert!(!idx_text.contains("Status::Ok"));

        let populated_idx = HashIndexOpStats {
            find_entry_calls: 4,
            find_entry_success_count: 3,
            find_or_create_entry_calls: 2,
            try_update_entry_calls: 2,
            try_update_entry_success_count: 1,
            update_entry_calls: 1,
        };
        let pop_text = format!("{populated_idx}");
        assert!(pop_text.contains("75.00"));
        assert!(pop_text.contains("50.00"));
    }
}
