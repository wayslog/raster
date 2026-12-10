//! Cross-platform file I/O and directory durability helpers.

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};

/// Default maximum number of open segment file descriptors retained per file device.
pub const DEFAULT_MAX_OPEN_SEGMENTS: usize = 256;

/// One cached segment file descriptor with LRU metadata and eviction-sync state.
pub(crate) struct CachedSegment {
    pub(crate) index: u64,
    pub(crate) file: File,
    last_used: AtomicU64,
    written: AtomicBool,
    evicted: AtomicBool,
}

impl CachedSegment {
    /// Records that a write completed on this segment and flushes it immediately
    /// if the segment was concurrently evicted from the LRU cache before the
    /// write finished, ensuring subsequent `Device::sync()` never misses it.
    pub(crate) fn finish_write(&self) -> io::Result<()> {
        self.written.store(true, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.evicted.load(Ordering::Acquire) {
            self.file.sync_all()?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct EvictSyncState {
    in_flight: usize,
    failed_segments: BTreeSet<u64>,
}

/// Bounded LRU segment file-descriptor cache with `O(Δ segments)` lock-free
/// incremental truncation shared by all file-backed storage devices.
pub(crate) struct SegmentCache {
    directory: PathBuf,
    max_open: usize,
    segments: RwLock<HashMap<u64, Arc<CachedSegment>>>,
    access_seq: AtomicU64,
    /// Lowest segment index that may still exist on disk (`u64::MAX` if none).
    lowest_segment: AtomicU64,
    truncate_lock: Mutex<()>,
    evict_sync: Mutex<EvictSyncState>,
    evict_sync_cv: Condvar,
}

/// Segment filename prefix matching C++ FASTER `FileSystemDisk`
/// (`root_path + "log.log" + std::to_string(idx)` -> `log.log0`, `log.log1`, ...).
pub(crate) const SEGMENT_FILE_PREFIX: &str = "log.log";

fn segment_file_name(index: u64) -> String {
    format!("{SEGMENT_FILE_PREFIX}{index}")
}

fn parse_segment_name(name: &std::ffi::OsStr) -> Option<u64> {
    let rest = name.to_str()?.strip_prefix(SEGMENT_FILE_PREFIX)?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse::<u64>().ok()
}

fn scan_lowest_segment(directory: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return u64::MAX;
    };
    let mut lowest = u64::MAX;
    for entry in entries.flatten() {
        if let Some(index) = parse_segment_name(&entry.file_name()) {
            lowest = lowest.min(index);
        }
    }
    lowest
}

impl SegmentCache {
    pub(crate) fn new(directory: PathBuf, max_open_segments: usize) -> Self {
        let lowest = scan_lowest_segment(&directory);
        Self::with_lowest(directory, max_open_segments, lowest)
    }

    #[cfg_attr(not(all(windows, not(miri))), allow(dead_code))]
    pub(crate) fn empty_stub(directory: PathBuf, max_open_segments: usize) -> Self {
        Self::with_lowest(directory, max_open_segments, u64::MAX)
    }

    fn with_lowest(directory: PathBuf, max_open_segments: usize, lowest: u64) -> Self {
        let max_open = if max_open_segments == 0 {
            DEFAULT_MAX_OPEN_SEGMENTS
        } else {
            max_open_segments
        };
        Self {
            directory,
            max_open,
            segments: RwLock::new(HashMap::new()),
            access_seq: AtomicU64::new(1),
            lowest_segment: AtomicU64::new(lowest),
            truncate_lock: Mutex::new(()),
            evict_sync: Mutex::new(EvictSyncState::default()),
            evict_sync_cv: Condvar::new(),
        }
    }

    #[cfg_attr(
        not(all(target_os = "linux", feature = "io_uring", not(miri))),
        allow(dead_code)
    )]
    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    pub(crate) fn cached_len(&self) -> usize {
        self.segments
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    #[cfg_attr(not(all(windows, not(miri))), allow(dead_code))]
    pub(crate) fn clear(&self) {
        let removed: Vec<Arc<CachedSegment>> = {
            let mut map = self.segments.write().unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, seg)| seg).collect()
        };
        drop(removed);
    }

    #[inline]
    fn touch(&self, seg: &CachedSegment) {
        let cur = self.access_seq.load(Ordering::Relaxed);
        if seg.last_used.load(Ordering::Relaxed) != cur {
            let next = self.access_seq.fetch_add(1, Ordering::Relaxed) + 1;
            seg.last_used.store(next, Ordering::Relaxed);
        }
    }

    /// Pops the least-recently-used segment from `map` and registers an
    /// in-flight eviction sync (while `segments` write lock is still held) if
    /// the victim was written, preventing a race window with `Self::sync()`.
    fn pop_lru_locked(
        &self,
        map: &mut HashMap<u64, Arc<CachedSegment>>,
    ) -> Option<(Arc<CachedSegment>, bool)> {
        let (&victim_idx, _) = map
            .iter()
            .min_by_key(|(_, seg)| seg.last_used.load(Ordering::Relaxed))?;
        let victim = map.remove(&victim_idx)?;
        victim.evicted.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        let needs_sync = victim.written.load(Ordering::Acquire);
        if needs_sync {
            self.evict_sync
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .in_flight += 1;
        }
        Some((victim, needs_sync))
    }

    fn finish_evicted(&self, victim: Arc<CachedSegment>, needs_sync: bool) {
        if needs_sync {
            struct EvictGuard<'a>(&'a SegmentCache);
            impl Drop for EvictGuard<'_> {
                fn drop(&mut self) {
                    let mut st = self.0.evict_sync.lock().unwrap_or_else(|e| e.into_inner());
                    st.in_flight -= 1;
                    if st.in_flight == 0 {
                        self.0.evict_sync_cv.notify_all();
                    }
                }
            }
            let _guard = EvictGuard(self);
            let idx = victim.index;
            let failed = victim.file.sync_all().is_err();
            // Drop the evicted handle before releasing `in_flight` so Windows
            // does not leave a delete-pending handle open when `sync()` wakes.
            drop(victim);
            if failed {
                let lowest = self.lowest_segment.load(Ordering::Acquire);
                if lowest == u64::MAX || idx >= lowest {
                    self.evict_sync
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .failed_segments
                        .insert(idx);
                }
            }
            return;
        }
        drop(victim);
    }

    /// Returns the cached segment for `index` or opens it via `open_fn`,
    /// evicting and closing the LRU segment first when at `max_open` capacity.
    pub(crate) fn get_or_open(
        &self,
        index: u64,
        open_fn: impl Fn(&Path) -> io::Result<File>,
    ) -> io::Result<Arc<CachedSegment>> {
        {
            let map = self.segments.read().unwrap_or_else(|e| e.into_inner());
            if let Some(seg) = map.get(&index) {
                self.touch(seg);
                return Ok(seg.clone());
            }
        }

        // Evict and close one LRU descriptor before opening a new file so
        // non-concurrent workloads stay strictly within `max_open` FDs.
        let pre_evicted = {
            let mut map = self.segments.write().unwrap_or_else(|e| e.into_inner());
            if let Some(seg) = map.get(&index) {
                self.touch(seg);
                return Ok(seg.clone());
            }
            if map.len() >= self.max_open {
                self.pop_lru_locked(&mut map)
            } else {
                None
            }
        };
        if let Some((victim, needs_sync)) = pre_evicted {
            self.finish_evicted(victim, needs_sync);
        }

        let path = self.directory.join(segment_file_name(index));
        let file = open_fn(&path)?;
        let mut low = self.lowest_segment.load(Ordering::Acquire);
        while index < low {
            match self.lowest_segment.compare_exchange_weak(
                low,
                index,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => low = observed,
            }
        }
        let seq = self.access_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let fresh = Arc::new(CachedSegment {
            index,
            file,
            last_used: AtomicU64::new(seq),
            written: AtomicBool::new(false),
            evicted: AtomicBool::new(false),
        });

        let mut extra_evicted = Vec::new();
        let chosen = {
            let mut map = self.segments.write().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&index) {
                self.touch(existing);
                existing.clone()
            } else {
                while map.len() >= self.max_open {
                    let Some(evicted) = self.pop_lru_locked(&mut map) else {
                        break;
                    };
                    extra_evicted.push(evicted);
                }
                map.insert(index, fresh.clone());
                fresh
            }
        };
        for (victim, needs_sync) in extra_evicted {
            self.finish_evicted(victim, needs_sync);
        }
        Ok(chosen)
    }

    /// Flushes all open segments, waits for any in-flight eviction syncs,
    /// retries any previously failed eviction syncs for live segments, and
    /// syncs the directory metadata.
    pub(crate) fn sync(
        &self,
        open_for_retry: impl Fn(&Path) -> io::Result<File>,
    ) -> io::Result<()> {
        // Snapshot open segments FIRST; any segment evicted prior to this lock
        // acquisition already incremented `evict_sync.in_flight` under the write lock.
        let files: Vec<Arc<CachedSegment>> = self
            .segments
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();

        let pending_retries: Vec<u64> = {
            let mut st = self.evict_sync.lock().unwrap_or_else(|e| e.into_inner());
            while st.in_flight != 0 {
                st = self
                    .evict_sync_cv
                    .wait(st)
                    .unwrap_or_else(|e| e.into_inner());
            }
            st.failed_segments.iter().copied().collect()
        };

        for idx in pending_retries {
            let lowest = self.lowest_segment.load(Ordering::Acquire);
            if lowest != u64::MAX && idx < lowest {
                self.evict_sync
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .failed_segments
                    .remove(&idx);
                continue;
            }
            let path = self.directory.join(segment_file_name(idx));
            match open_for_retry(&path) {
                Ok(file) => {
                    file.sync_all()?;
                    self.evict_sync
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .failed_segments
                        .remove(&idx);
                }
                Err(err)
                    if err.kind() == io::ErrorKind::NotFound || {
                        let latest_lowest = self.lowest_segment.load(Ordering::Acquire);
                        latest_lowest != u64::MAX && idx < latest_lowest
                    } =>
                {
                    self.evict_sync
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .failed_segments
                        .remove(&idx);
                }
                Err(err) => return Err(err),
            }
        }

        for seg in files {
            seg.file.sync_all()?;
        }
        sync_dir(&self.directory)
    }

    /// Incrementally removes cached handles and unlinks disk segments in
    /// `[lowest_segment, first_kept)` without holding the segment lookup lock
    /// across `unlink()` syscalls.
    pub(crate) fn truncate(&self, first_kept: u64) {
        let _truncate_guard = self.truncate_lock.lock().unwrap_or_else(|e| e.into_inner());
        let removed: Vec<Arc<CachedSegment>> = {
            let mut map = self.segments.write().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::new();
            if !map.is_empty() {
                map.retain(|&idx, seg| {
                    if idx < first_kept {
                        out.push(seg.clone());
                        false
                    } else {
                        true
                    }
                });
            }
            out
        };
        drop(removed);

        {
            let mut st = self.evict_sync.lock().unwrap_or_else(|e| e.into_inner());
            st.failed_segments.retain(|&idx| idx >= first_kept);
        }

        let prev = self.lowest_segment.load(Ordering::Acquire);
        if prev == u64::MAX || first_kept <= prev {
            return;
        }

        let mut earliest_unremoved: Option<u64> = None;
        const DIRECT_UNLINK_SPAN: u64 = 4096;
        if first_kept - prev <= DIRECT_UNLINK_SPAN {
            for index in prev..first_kept {
                match std::fs::remove_file(self.directory.join(segment_file_name(index))) {
                    Ok(()) => {}
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => {
                        earliest_unremoved = Some(match earliest_unremoved {
                            Some(cur) => cur.min(index),
                            None => index,
                        });
                    }
                }
            }
        } else if let Ok(entries) = std::fs::read_dir(&self.directory) {
            for entry in entries.flatten() {
                if let Some(index) = parse_segment_name(&entry.file_name())
                    && index >= prev
                    && index < first_kept
                {
                    match std::fs::remove_file(entry.path()) {
                        Ok(()) => {}
                        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                        Err(_) => {
                            earliest_unremoved = Some(match earliest_unremoved {
                                Some(cur) => cur.min(index),
                                None => index,
                            });
                        }
                    }
                }
            }
        } else {
            earliest_unremoved = Some(prev);
        }

        let next_lowest = earliest_unremoved.unwrap_or(first_kept);
        self.lowest_segment.store(next_lowest, Ordering::Release);
    }
}

/// Reads exactly `buf.len()` bytes starting at `offset` without modifying the
/// file cursor.
pub(crate) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while done < buf.len() {
            let at = offset.checked_add(done as u64).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "read offset overflow")
            })?;
            match file.seek_read(&mut buf[done..], at) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
                Ok(n) => done += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, buf, offset);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "positioned file read is unsupported on this platform",
        ))
    }
}

/// Writes all bytes in `buf` starting at `offset` without modifying the file
/// cursor.
pub(crate) fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::write_all_at(file, buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while done < buf.len() {
            let at = offset.checked_add(done as u64).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "write offset overflow")
            })?;
            match file.seek_write(&buf[done..], at) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
                Ok(n) => done += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, buf, offset);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "positioned file write is unsupported on this platform",
        ))
    }
}

/// Returns the parent directory of `path`, falling back to `"."` when `path`
/// has no explicit parent component.
pub(crate) fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

/// Flushes directory metadata to disk on platforms that support opening and
/// fsyncing directory handles.
pub(crate) fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_SHARE_READ: u32 = 1;
        const FILE_SHARE_WRITE: u32 = 2;
        const FILE_SHARE_DELETE: u32 = 4;
        const ERROR_INVALID_FUNCTION: i32 = 1;
        const ERROR_NOT_SUPPORTED: i32 = 50;

        let is_unsupported = |err: &io::Error| {
            matches!(
                err.kind(),
                io::ErrorKind::PermissionDenied | io::ErrorKind::Unsupported
            ) || matches!(
                err.raw_os_error(),
                Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED)
            )
        };
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(path)
        {
            Ok(dir) => match dir.sync_all() {
                Ok(()) => Ok(()),
                Err(err) if is_unsupported(&err) => Ok(()),
                Err(err) => Err(err),
            },
            Err(err) if is_unsupported(&err) && path.is_dir() => Ok(()),
            Err(err) => Err(err),
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(name: &str) -> PathBuf {
        let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("raster_file_io_{name}_{}_{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn segment_cache_caps_open_handles_and_syncs_evicted() {
        let dir = temp_dir("lru_cap");
        let cache = SegmentCache::new(dir.clone(), 4);
        for seg_idx in 0..16u64 {
            let seg = cache
                .get_or_open(seg_idx, |p| {
                    std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create(true)
                        .truncate(false)
                        .open(p)
                })
                .unwrap();
            let payload = seg_idx.to_le_bytes();
            write_all_at(&seg.file, &payload, 0).unwrap();
            seg.finish_write().unwrap();
            assert!(cache.cached_len() <= 4);
        }
        cache
            .sync(|p| std::fs::OpenOptions::new().read(true).write(true).open(p))
            .unwrap();
        assert!(cache.cached_len() <= 4);

        for seg_idx in 0..16u64 {
            let mut buf = [0u8; 8];
            let f = std::fs::File::open(dir.join(format!("log.log{seg_idx}"))).unwrap();
            read_exact_at(&f, &mut buf, 0).unwrap();
            assert_eq!(u64::from_le_bytes(buf), seg_idx);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn segment_cache_truncates_high_sparse_indices_fast_and_on_reopen() {
        let dir = temp_dir("high_truncate");
        // Empty directory with high segment index jump must not iterate 1_000_000 times.
        let cache = SegmentCache::new(dir.clone(), 8);
        let start = std::time::Instant::now();
        cache.truncate(1_000_000);
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "empty-dir high truncate should be O(1)"
        );

        // Create two high-numbered segments on disk, reopen a fresh cache, and truncate past them.
        std::fs::write(dir.join("log.log1000000"), b"a").unwrap();
        std::fs::write(dir.join("log.log1005000"), b"b").unwrap();
        std::fs::write(dir.join("log.log1005001"), b"c").unwrap();
        let reopened = SegmentCache::new(dir.clone(), 8);
        reopened.truncate(1_005_001);
        assert!(!dir.join("log.log1000000").exists());
        assert!(!dir.join("log.log1005000").exists());
        assert!(dir.join("log.log1005001").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_segment_name_accepts_only_unsigned_decimal_indices() {
        use std::ffi::OsStr;
        assert_eq!(parse_segment_name(OsStr::new("log.log0")), Some(0));
        assert_eq!(parse_segment_name(OsStr::new("log.log42")), Some(42));
        assert_eq!(parse_segment_name(OsStr::new("log.log+1")), None);
        assert_eq!(parse_segment_name(OsStr::new("log.log-1")), None);
        assert_eq!(parse_segment_name(OsStr::new("log.log")), None);
        assert_eq!(parse_segment_name(OsStr::new("log.log1a")), None);
        assert_eq!(parse_segment_name(OsStr::new("log.0")), None);
        assert_eq!(parse_segment_name(OsStr::new("other.1")), None);
    }
}
