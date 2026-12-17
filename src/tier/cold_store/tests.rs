use super::super::cold_index::{
    ColdIndex, ColdIndexConfig, ColdIndexEntry, ColdIndexOutcome, ColdIndexUpdate,
};
use super::*;
use crate::codec::{IndexMetadata, LogMetadata, write_cold_index_token};
use crate::device::{Device, ReadCallback, WriteCallback};
use crate::log::LogConfig;
use crate::types::address::Address;
use crate::types::kv::{
    DeleteContext, KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot,
};
use crate::types::options::DeleteOptions;
use std::cell::Cell;
use std::rc::Rc;

#[derive(Clone)]
struct Request {
    key: u64,
    value: u64,
    completion: Rc<Cell<Option<(Status, u64)>>>,
}

// SAFETY: The request owns a complete fixed-size key.
unsafe impl KeyContext<u64> for Request {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, u64> for Request {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }

    fn on_complete(&mut self, status: Status) {
        assert!(
            self.completion
                .replace(Some((status, self.value)))
                .is_none()
        );
    }
}

// SAFETY: Each put fully initializes a fixed-size value and declines
// in-place mutation of shared data.
unsafe impl UpsertContext<u64, u64> for Request {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        ReadContext::on_complete(self, status);
    }
}

// SAFETY: The request keeps its complete key through deferred deletion.
unsafe impl DeleteContext<u64> for Request {
    fn on_complete(&mut self, status: Status) {
        ReadContext::on_complete(self, status);
    }
}

// SAFETY: Each RMW fully initializes a fixed-size value and declines
// in-place mutation of shared data.
unsafe impl RmwContext<u64, u64> for Request {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
        slot.write(old.wrapping_add(self.value));
    }

    fn rmw_atomic(&mut self, _: &u64) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        ReadContext::on_complete(self, status);
    }
}

const SMALL_LOG: LogConfig = LogConfig {
    page_bits: 12,
    memory_pages: 4,
    mutable_fraction: 0.5,
};

fn test_config(index_buckets: u64) -> ColdStoreConfig {
    ColdStoreConfig {
        index_buckets,
        index_log: SMALL_LOG,
        data_log: SMALL_LOG,
        ..ColdStoreConfig::default()
    }
}

fn request(key: u64, value: u64) -> Request {
    Request {
        key,
        value,
        completion: Rc::new(Cell::new(None)),
    }
}

fn finish<V: Value>(
    session: &mut ColdStoreSession<'_, u64, V>,
    op: &Request,
    status: Status,
) -> Status {
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        op.completion.take().expect("deferred result").0
    } else {
        status
    }
}

#[test]
fn evicted_index_and_data_complete_one_read() {
    let root = std::env::temp_dir().join(format!("raster-cold-data-{}", Guid::new()));
    let store = ColdStore::<u64, u64>::open(&root, test_config(256)).unwrap();
    let observed = Rc::new(Cell::new(None));
    let mut request = Request {
        key: 0,
        value: 97,
        completion: observed.clone(),
    };
    let address = {
        let mut data = store.data.start_session();
        assert_eq!(data.upsert(&mut request, 1), Status::Ok);
        let address = store.data.find_index_address(0u64.hash()).unwrap();
        for key in 1..=1024 {
            request.key = key;
            assert_eq!(data.upsert(&mut request, key + 1), Status::Ok);
        }
        assert!(address < store.data.head_address());
        address
    };

    let hash = 0u64.hash();
    {
        let mut index = store.index.try_start_session().unwrap();
        assert_eq!(
            index.update(hash, ColdIndexUpdate::Set(address), 1, |_| {}),
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address)))
        );
        let filler_tag = (hash ^ (1 << 48)) & (7 << 48);
        for bucket in 0..128 {
            let filler = Address::new(0, 64);
            assert_eq!(
                index.update(
                    filler_tag | bucket,
                    ColdIndexUpdate::Set(filler),
                    bucket + 2,
                    |_| {}
                ),
                Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(filler)))
            );
        }
        assert_eq!(index.lookup(hash, 130, |_| {}), Err(Status::Pending));
    }

    request.key = 0;
    request.value = 0;
    {
        let mut session = store.try_start_session().unwrap();
        assert_eq!(session.read(&mut request, 1), Status::Pending);
        assert!(observed.get().is_none());
        assert!(session.complete_pending(true));
        assert_eq!(observed.get(), Some((Status::Ok, 97)));
        observed.set(None);
        request.value = 101;
        assert_eq!(session.upsert(&mut request, 2), Status::Pending);
        assert!(session.complete_pending(true));
        assert_eq!(observed.get(), Some((Status::Ok, 101)));
        observed.set(None);
        assert_eq!(session.read(&mut request, 3), Status::Ok);
        assert_eq!(request.value, 101);
        assert!(observed.get().is_none());
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cold_delete_checks_an_evicted_key_and_preserves_collisions() {
    let root = std::env::temp_dir().join(format!("raster-cold-delete-{}", Guid::new()));
    let store = ColdStore::<u64, u64>::open(&root, test_config(1)).unwrap();
    let mut session = store.try_start_session().unwrap();
    let mut target = request(0, 97);
    let hash_slot = (0u64.hash() >> 48) & 255;
    let collision = (1..)
        .find(|key: &u64| (key.hash() >> 48) & 255 == hash_slot)
        .unwrap();
    let mut other = request(collision, 88);
    assert_eq!(session.upsert(&mut target, 1), Status::Ok);
    for serial in 2..=1024 {
        let status = session.upsert(&mut other, serial);
        assert_eq!(finish(&mut session, &other, status), Status::Ok);
    }
    assert!(store.data.head_address() > Address::new(0, 64));
    let status = session.delete(&target, 1025, DeleteOptions::default());
    assert_eq!(status, Status::Pending);
    assert_eq!(finish(&mut session, &target, status), Status::Ok);
    assert_eq!(session.read(&mut target, 1026), Status::NotFound);
    assert_eq!(session.read(&mut other, 1027), Status::Ok);
    assert_eq!(other.value, 88);
    assert_eq!(
        session.delete(&target, 1028, DeleteOptions::default()),
        Status::NotFound
    );
    drop(session);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn conditional_inserts_publish_only_one_winner() {
    let root = std::env::temp_dir().join(format!("raster-cold-insert-{}", Guid::new()));
    let store = ColdStore::<u64, u64>::open(&root, test_config(1)).unwrap();
    let ready = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let handles = [10, 20].map(|value| {
            let (store, ready) = (&store, &ready);
            scope.spawn(move || {
                let mut session = store.try_start_session().unwrap();
                let mut op = request(0, value);
                ready.wait();
                let status = session.conditional_insert(&mut op, ColdIndexEntry::Empty, 1);
                (finish(&mut session, &op, status), value)
            })
        });
        handles.map(|handle| handle.join().unwrap())
    });
    let [(status_a, value_a), (status_b, value_b)] = results;
    let expected = match (status_a, status_b) {
        (Status::Ok, Status::Aborted) => value_a,
        (Status::Aborted, Status::Ok) => value_b,
        _ => panic!("expected one winner, got {results:?}"),
    };
    let mut session = store.try_start_session().unwrap();
    let mut op = request(0, 0);
    assert_eq!(session.read(&mut op, 1), Status::Ok);
    assert_eq!(op.value, expected);
    drop(session);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cold_checkpoint_reopens_and_restores_tombstones() {
    let root = std::env::temp_dir().join(format!("raster-cold-recover-{}", Guid::new()));
    let token = {
        let mut store = ColdStore::<u64, u64>::open(&root, test_config(64)).unwrap();
        let mut session = store.try_start_session().unwrap();
        let mut deleted = request(1, 55);
        let mut kept = request(2, 66);
        assert_eq!(session.upsert(&mut deleted, 1), Status::Ok);
        assert_eq!(session.upsert(&mut kept, 2), Status::Ok);
        assert_eq!(
            session.delete(&deleted, 3, DeleteOptions::default()),
            Status::Ok
        );
        drop(session);
        store.checkpoint().unwrap()
    };
    let mut store = ColdStore::<u64, u64>::open(&root, test_config(64)).unwrap();
    store.recover(token).unwrap();
    let mut session = store.try_start_session().unwrap();
    let mut deleted = request(1, 0);
    let mut kept = request(2, 0);
    assert_eq!(session.read(&mut deleted, 1), Status::NotFound);
    assert_eq!(session.read(&mut kept, 2), Status::Ok);
    assert_eq!(kept.value, 66);
    deleted.value = 77;
    assert_eq!(session.upsert(&mut deleted, 3), Status::Ok);
    assert_eq!(session.read(&mut deleted, 4), Status::Ok);
    assert_eq!(deleted.value, 77);
    drop(session);
    assert!(store.checkpoint().is_ok());
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn replay_orders_disk_backed_and_resident_updates_to_the_same_key() {
    let root = std::env::temp_dir().join(format!("raster-cold-replay-{}", Guid::new()));
    let (token, index_token) = {
        let mut store = ColdStore::<u64, u64>::open(&root, test_config(256)).unwrap();
        let mut session = store.try_start_session().unwrap();
        for key in 0..128 {
            let mut op = request(key, key + 1);
            let status = session.upsert(&mut op, key + 1);
            assert_eq!(finish(&mut session, &op, status), Status::Ok);
        }
        drop(session);
        let baseline = store.checkpoint().unwrap();
        let dirs = store.data.checkpoint_dirs().unwrap();
        let index_token = store.paired_index_token(baseline).unwrap();
        let cutoff = LogMetadata::read(&dirs.log(baseline))
            .unwrap()
            .final_address;

        let mut session = store.try_start_session().unwrap();
        for serial in 1..=2 {
            let mut op = request(0, 500 + serial);
            let status = session.upsert(&mut op, serial);
            assert_eq!(finish(&mut session, &op, status), Status::Ok);
        }
        drop(session);
        let token = store.checkpoint().unwrap();

        // Pair an earlier index cut with a later data-log checkpoint.
        let index_dir = store.data.checkpoint_dirs().unwrap().index(token);
        let mut metadata = IndexMetadata::read(&index_dir).unwrap();
        metadata.checkpoint_start_address = cutoff;
        metadata.write(&index_dir).unwrap();
        write_cold_index_token(&index_dir.join("cold-index-token"), index_token).unwrap();
        (token, index_token)
    };

    {
        let mut index = ColdIndex::open(
            root.join("cold-index"),
            ColdIndexConfig {
                index_buckets: 256,
                log: SMALL_LOG,
                ..ColdIndexConfig::default()
            },
        )
        .unwrap();
        index.recover(index_token).unwrap();
        let mut session = index.try_start_session().unwrap();
        assert_eq!(session.lookup(0u64.hash(), 1, |_| {}), Err(Status::Pending));
    }
    {
        let mut store = ColdStore::<u64, u64>::open(&root, test_config(256)).unwrap();
        let result =
            store
                .data
                .recover_with_index(token, token, Some(&mut |_, _| Err(Status::IoError)));
        assert!(matches!(result, Err(Status::IoError)));
        assert!(store.try_start_session().is_none());
    }
    let mut store = ColdStore::<u64, u64>::open(&root, test_config(256)).unwrap();
    store.recover(token).unwrap();
    let mut session = store.try_start_session().unwrap();
    let mut op = request(0, 0);
    assert_eq!(session.read(&mut op, 1), Status::Ok);
    assert_eq!(op.value, 502);
    drop(session);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn short_data_reads_and_io_errors_complete_once() {
    struct FaultyRead(bool);
    impl Device for FaultyRead {
        unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
            done(Ok(()));
        }

        fn read_async(&self, _: u64, len: usize, done: ReadCallback) {
            if self.0 {
                done(Ok(vec![0; len - 1]));
            } else {
                done(Err(io::Error::other("data device read failed")));
            }
        }
    }

    for short_read in [false, true] {
        let root = std::env::temp_dir().join(format!("raster-cold-read-error-{}", Guid::new()));
        let store = ColdStore::<u64, u64> {
            index: ColdIndex::open(
                &root,
                ColdIndexConfig {
                    index_buckets: 256,
                    log: SMALL_LOG,
                    ..ColdIndexConfig::default()
                },
            )
            .unwrap(),
            data: FasterKv::with_device(
                StoreConfig {
                    index_buckets: 1,
                    log: SMALL_LOG,
                    ..StoreConfig::default()
                },
                Arc::new(FaultyRead(short_read)),
            ),
            ready: true,
            in_flight_ckpt: Mutex::default(),
        };
        let mut session = store.try_start_session().unwrap();
        let mut op = request(0, 97);
        assert_eq!(session.upsert(&mut op, 1), Status::Ok);
        let mut filler = request(1, 99);
        for serial in 2..=1024 {
            let status = session.upsert(&mut filler, serial);
            assert_eq!(finish(&mut session, &filler, status), Status::Ok);
        }
        let status = session.read(&mut op, 1025);
        assert_eq!(status, Status::Pending);
        assert_eq!(finish(&mut session, &op, status), Status::IoError);
        assert!(session.complete_pending(true));
        assert!(op.completion.get().is_none());
        drop(session);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn concurrent_sessions_page_both_logs_without_pinning_the_other_epoch() {
    let root = std::env::temp_dir().join(format!("raster-cold-concurrent-{}", Guid::new()));
    let store = ColdStore::<u64, u64>::open(&root, test_config(256)).unwrap();
    let ready = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for thread in 0..2 {
            let (store, ready) = (&store, &ready);
            scope.spawn(move || {
                let mut session = store.try_start_session().unwrap();
                ready.wait();
                for serial in 1..=4096 {
                    let key = serial * 2 + thread;
                    let mut op = request(key, key);
                    let status = session.upsert(&mut op, serial);
                    assert_eq!(finish(&mut session, &op, status), Status::Ok);
                }
            });
        }
    });
    let mut session = store.try_start_session().unwrap();
    for (serial, key) in [2, 3, 8192, 8193].into_iter().enumerate() {
        let mut op = request(key, 0);
        match session.read(&mut op, serial as u64 + 1) {
            Status::Ok => assert_eq!(op.value, key),
            Status::Pending => {
                assert!(session.complete_pending(true));
                assert_eq!(op.completion.get(), Some((Status::Ok, key)));
            }
            status => panic!("read failed: {status:?}"),
        }
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn data_flush_failure_propagates_io_error_across_cold_ops() {
    struct FailingDataWrite;
    impl Device for FailingDataWrite {
        unsafe fn write_async(
            &self,
            _offset: u64,
            _data: *const u8,
            _len: usize,
            done: WriteCallback,
        ) {
            done(Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "injected cold ENOSPC",
            )));
        }

        fn read_async(&self, _offset: u64, len: usize, done: ReadCallback) {
            done(Ok(vec![0u8; len]));
        }
    }

    let root = std::env::temp_dir().join(format!("raster-cold-flush-err-{}", Guid::new()));
    let store = ColdStore::<u64, u64> {
        index: ColdIndex::open(
            root.join("cold-index"),
            ColdIndexConfig {
                index_buckets: 256,
                log: SMALL_LOG,
                ..ColdIndexConfig::default()
            },
        )
        .unwrap(),
        data: FasterKv::with_device_cold_data_store(
            StoreConfig {
                index_buckets: 1,
                log: SMALL_LOG,
                ..StoreConfig::default()
            },
            Arc::new(FailingDataWrite),
            256,
        ),
        ready: true,
        in_flight_ckpt: Mutex::default(),
    };

    let mut session = store.try_start_session().unwrap();
    let mut saw_upsert_io_error = false;
    let mut last_ok_key = 0u64;
    for k in 1..=2000u64 {
        let mut op = request(k, k * 10);
        let status = session.upsert(&mut op, k);
        let final_status = finish(&mut session, &op, status);
        if final_status == Status::IoError {
            saw_upsert_io_error = true;
            break;
        }
        assert_eq!(final_status, Status::Ok);
        last_ok_key = k;
    }
    assert!(
        saw_upsert_io_error,
        "cold upsert must propagate Status::IoError once data flush fails"
    );
    assert!(last_ok_key > 0);

    // Resident key written before flush failure remains readable.
    let mut read_op = request(last_ok_key, 0);
    let rs = session.read(&mut read_op, 10_000);
    assert_eq!(finish(&mut session, &read_op, rs), Status::Ok);
    assert_eq!(
        read_op
            .completion
            .get()
            .map(|(_, v)| v)
            .unwrap_or(read_op.value),
        last_ok_key * 10
    );

    // Cold conditional_insert, rmw, and delete must all propagate Status::IoError.
    let mut ci_err = false;
    for k in 50_000..50_500u64 {
        let mut op = request(k, k);
        let st = session.conditional_insert(&mut op, ColdIndexEntry::Empty, k);
        if finish(&mut session, &op, st) == Status::IoError {
            ci_err = true;
            break;
        }
    }
    assert!(
        ci_err,
        "cold conditional_insert must return Status::IoError"
    );

    let mut rmw_err = false;
    for k in 60_000..60_500u64 {
        let mut op = request(k, 1);
        let st = session.rmw(&mut op, k);
        if finish(&mut session, &op, st) == Status::IoError {
            rmw_err = true;
            break;
        }
    }
    assert!(rmw_err, "cold rmw must return Status::IoError");

    let mut del_err = false;
    for k in 1..=last_ok_key {
        let op = request(k, 0);
        let st = session.delete(&op, 70_000 + k, DeleteOptions::default());
        if finish(&mut session, &op, st) == Status::IoError {
            del_err = true;
            break;
        }
    }
    assert!(del_err, "cold delete must return Status::IoError");

    drop(session);
    drop(store);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn standalone_checkpoint_failure_cleans_up_orphan_index_checkpoint_dir() {
    struct FailSyncDevice;
    impl Device for FailSyncDevice {
        unsafe fn write_async(
            &self,
            _offset: u64,
            _data: *const u8,
            _len: usize,
            done: WriteCallback,
        ) {
            done(Ok(()));
        }
        fn read_async(&self, _offset: u64, len: usize, done: ReadCallback) {
            done(Ok(vec![0u8; len]));
        }
        fn sync(&self) -> io::Result<()> {
            Err(io::Error::other("injected cold data sync failure"))
        }
    }

    let root = std::env::temp_dir().join(format!("raster-cold-ckpt-cleanup-{}", Guid::new()));
    let mut store = ColdStore::<u64, u64> {
        index: ColdIndex::open(
            root.join("cold-index"),
            ColdIndexConfig {
                index_buckets: 256,
                log: SMALL_LOG,
                ..ColdIndexConfig::default()
            },
        )
        .unwrap(),
        data: FasterKv::with_device_cold_data_store(
            StoreConfig {
                index_buckets: 1,
                checkpoint_dir: Some(root.clone()),
                log: SMALL_LOG,
                ..StoreConfig::default()
            },
            Arc::new(FailSyncDevice),
            256,
        ),
        ready: true,
        in_flight_ckpt: Mutex::default(),
    };

    {
        let mut session = store.try_start_session().unwrap();
        let mut op = request(1, 42);
        let st = session.upsert(&mut op, 1);
        assert_eq!(finish(&mut session, &op, st), Status::Ok);
    }

    // Phase 1 (ColdIndex) succeeds, Phase 2 (data sync) fails -> BOTH index and data
    // checkpoint directories must be cleaned up with zero orphan token dirs remaining.
    assert_eq!(store.checkpoint(), Err(Status::IoError));
    for dir in [
        root.join("cold-index/index-checkpoints"),
        root.join("cold-index/cpr-checkpoints"),
        root.join("index-checkpoints"),
        root.join("cpr-checkpoints"),
    ] {
        let count = std::fs::read_dir(&dir)
            .map(|it| it.flatten().count())
            .unwrap_or(0);
        assert_eq!(count, 0, "expected zero orphan checkpoint dirs in {dir:?}");
    }

    drop(store);
    let _ = std::fs::remove_dir_all(root);
}

struct InMemFaultDevice {
    direct: bool,
    short_read: std::sync::atomic::AtomicBool,
    data: Mutex<Vec<u8>>,
    defer: std::sync::atomic::AtomicBool,
    queued: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    fail_reads: Arc<std::sync::atomic::AtomicBool>,
    fail_writes: std::sync::atomic::AtomicBool,
    fail_sync: std::sync::atomic::AtomicBool,
    read_count: std::sync::atomic::AtomicUsize,
    failed_reads: std::sync::atomic::AtomicUsize,
    before_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl InMemFaultDevice {
    fn new() -> Self {
        Self {
            direct: false,
            short_read: false.into(),
            data: Mutex::new(Vec::new()),
            defer: false.into(),
            queued: Mutex::new(None),
            fail_reads: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fail_writes: std::sync::atomic::AtomicBool::new(false),
            fail_sync: std::sync::atomic::AtomicBool::new(false),
            read_count: std::sync::atomic::AtomicUsize::new(0),
            failed_reads: std::sync::atomic::AtomicUsize::new(0),
            before_read: Mutex::new(None),
        }
    }

    fn defer_read(&self) {
        self.defer.store(true, std::sync::atomic::Ordering::Release);
    }

    fn resume_read(&self) {
        let complete = self.queued.lock().unwrap().take().expect("queued read");
        complete();
    }
}

impl Device for InMemFaultDevice {
    fn is_direct(&self) -> bool {
        self.direct
    }

    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        if self.fail_writes.load(std::sync::atomic::Ordering::Acquire) {
            done(Err(io::Error::other("injected in-mem write failure")));
            return;
        }
        // SAFETY: caller keeps `data..data + len` valid through synchronous callback.
        let src = unsafe { std::slice::from_raw_parts(data, len) };
        let mut buf = self.data.lock().unwrap();
        let end = offset as usize + len;
        if buf.len() < end {
            buf.resize(end, 0);
        }
        buf[offset as usize..end].copy_from_slice(src);
        drop(buf);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        self.read_count
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let hook = self.before_read.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        if self.fail_reads.load(std::sync::atomic::Ordering::Acquire) {
            self.failed_reads
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            done(Err(io::Error::other("injected in-mem read failure")));
            return;
        }
        let buf = self.data.lock().unwrap();
        let start = offset as usize;
        let end = start + len;
        let mut out = vec![0u8; len];
        if start < buf.len() {
            let copy_end = end.min(buf.len());
            out[..copy_end - start].copy_from_slice(&buf[start..copy_end]);
        }
        drop(buf);
        if self
            .short_read
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            out.pop();
        }
        if self.defer.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let job = Box::new(move || done(Ok(out)));
            assert!(self.queued.lock().unwrap().replace(job).is_none());
        } else {
            done(Ok(out));
        }
    }

    fn sync(&self) -> io::Result<()> {
        if self.fail_sync.load(std::sync::atomic::Ordering::Acquire) {
            Err(io::Error::other("injected in-mem sync failure"))
        } else {
            Ok(())
        }
    }
}

#[test]
fn cold_read_releases_prepare_lock_on_stale_head_and_shifts_for_new_version() {
    use crate::common::reclaim::ReclaimTracker;
    use crate::store::{FasterKv, StoreConfig, state::Phase};
    use std::ops::ControlFlow;
    let root = std::env::temp_dir().join(format!("raster-cold-pin-{}", Guid::new()));
    let device = Arc::new(InMemFaultDevice::new());
    let data = FasterKv::with_device(
        StoreConfig {
            checkpoint_dir: Some(root.clone()),
            index_buckets: 128,
            log: SMALL_LOG,
            ..Default::default()
        },
        device.clone(),
    );
    let tracker = ReclaimTracker::new(1);
    let slot = tracker.reserve().unwrap();
    let mut old = data.start_session();
    old.set_disk_pin(tracker.slot(slot).cold_data_pin());
    let begin = data.begin_address();
    let original = data.tail_address();
    assert_eq!(old.upsert(&mut request(1, 7), 1), Status::Ok);
    let until = data.tail_address();
    for k in 2..=1200 {
        assert_eq!(old.upsert(&mut request(k, k), k), Status::Ok);
    }
    assert_eq!(old.upsert(&mut request(1, 9), 1201), Status::Ok);
    assert!(original < data.head_address());
    let mut new = data.start_session();
    data.checkpoint_hybrid_log(None).unwrap();
    old.refresh();
    assert_eq!(old.phase(), Phase::Prepare);
    assert!(data.advance_begin_monotonic(until));
    let mut read = request(1, 0);
    assert_eq!(
        old.read_cold(
            &mut read,
            original,
            begin,
            #[cfg(feature = "stats")]
            None
        ),
        ControlFlow::Continue(())
    );
    assert!(tracker.is_pinned(slot));
    assert_eq!(old.pending_count(), 0);
    assert_eq!(data.pending_ios(), 0);
    assert!(!old.store().locks().unwrap().old_locked(1u64.hash()));
    assert_eq!(
        old.read_cold(
            &mut read,
            data.tail_address(),
            until,
            #[cfg(feature = "stats")]
            None
        ),
        ControlFlow::Break(Status::Corruption)
    );
    new.refresh();
    new.refresh();
    assert_eq!(new.phase(), Phase::InProgress);
    assert_eq!(new.upsert(&mut request(1, 42), 1), Status::Ok);
    let latest = data.find_index_address(1u64.hash()).unwrap();
    assert_eq!(
        old.read_cold(
            &mut read,
            latest,
            until,
            #[cfg(feature = "stats")]
            None
        ),
        ControlFlow::Break(Status::Ok)
    );
    assert_eq!(read.value, 42);
    assert_eq!(old.serial(), 1201);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let a = old.complete_pending(false);
        let b = new.complete_pending(false);
        if a && b {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
    }
    drop((old, new));
    tracker.release(slot);
    std::fs::remove_dir_all(root).unwrap();
}

fn evict_first_key(session: &mut ColdStoreSession<'_, u64, u64>) {
    for key in 1..=2048 {
        let mut op = request(key, key);
        let status = session.upsert(&mut op, key);
        assert_eq!(finish(session, &op, status), Status::Ok);
    }
}

#[test]
fn delayed_index_read_keeps_its_own_continuation() {
    let index = Arc::new(InMemFaultDevice::new());
    let store = ColdStore::with_devices(
        test_config(2048),
        None,
        index.clone(),
        Arc::new(InMemFaultDevice::new()),
    )
    .unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let mut first = request(1, 0);
    let mut second = request(1, 0);
    index.defer_read();
    assert_eq!(session.read(&mut first, 2049), Status::Pending);
    assert_eq!(session.read(&mut second, 2050), Status::Pending);
    assert!(!session.complete_pending(false));
    #[cfg(feature = "stats")]
    assert!(!session.complete_pending(false));
    assert!(first.completion.get().is_none());
    assert_eq!(second.completion.take(), Some((Status::Ok, 1)));
    index.resume_read();
    assert!(session.complete_pending(true));
    assert_eq!(first.completion.take(), Some((Status::Ok, 1)));
    assert!(second.completion.get().is_none());
    assert_eq!(store.pending_ios(), 0);
}

#[test]
fn timeouts_and_dropped_futures_preserve_cold_index_and_data_continuations() {
    use std::task::{Context, Waker};
    use std::time::Duration;
    let index = Arc::new(InMemFaultDevice::new());
    let data = Arc::new(InMemFaultDevice::new());
    let store =
        ColdStore::with_devices(test_config(2048), None, index.clone(), data.clone()).unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let wait = Some(Duration::from_millis(5));
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut lookup = store.index.try_start_session().unwrap();
        let result = Rc::new(Cell::new(None));
        let observed = result.clone();
        index.defer_read();
        assert_eq!(
            lookup.lookup(1u64.hash(), 1, move |r| observed.set(Some(r))),
            Err(Status::Pending)
        );
        assert!(!lookup.complete_pending_wait(wait));
        assert!(
            std::pin::pin!(lookup.complete_pending_future())
                .poll(&mut cx)
                .is_pending()
        );
        assert!(result.get().is_none());
        index.resume_read();
        assert!(lookup.complete_pending(true));
        assert!(matches!(
            result.take(),
            Some(Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(_))))
        ));
    }
    let mut op = request(1, 0);
    index.defer_read();
    data.defer_read();
    assert_eq!(session.read(&mut op, 2049), Status::Pending);
    assert!(!session.complete_pending_wait(wait));
    assert!(
        std::pin::pin!(session.complete_pending_future())
            .poll(&mut cx)
            .is_pending()
    );
    index.resume_read();
    assert!(!session.complete_pending_wait(wait));
    assert!(op.completion.get().is_none());
    assert!(session.has_in_flight_disk_io());
    data.resume_read();
    assert!(session.complete_pending(true));
    assert_eq!(op.completion.take(), Some((Status::Ok, 1)));
    assert_eq!(store.pending_ios(), 0);

    let delayed = data.clone();
    let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let polls = refreshes.clone();
    data.defer_read();
    assert_eq!(session.read(&mut op, 2050), Status::Pending);
    store.data.set_refresh_callback(Some(Arc::new(move || {
        if polls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 63 {
            delayed.resume_read();
        }
    })));
    assert!(session.complete_pending(true));
    store.data.set_refresh_callback(None);
    assert!(refreshes.load(std::sync::atomic::Ordering::Relaxed) >= 64);
    assert_eq!(op.completion.take(), Some((Status::Ok, 1)));
    assert_eq!(store.pending_ios(), 0);

    let mut writer = store.start_session();
    for (key, delete) in [(2, false), (3, true)] {
        let mut op = request(key, 9);
        data.defer_read();
        let status = if delete {
            session.delete(&op, 2050 + key, DeleteOptions::default())
        } else {
            session.rmw(&mut op, 2050 + key)
        };
        assert_eq!(status, Status::Pending);
        assert!(!session.complete_pending_wait(wait));
        let mut update = request(key, 1000);
        let status = writer.upsert(&mut update, key);
        assert_eq!(finish(&mut writer, &update, status), Status::Ok);
        data.resume_read();
        assert!(session.complete_pending(true));
        assert_eq!(op.completion.take().unwrap().0, Status::Ok);
        let mut verify = request(key, 0);
        let status = writer.read(&mut verify, key + 1);
        if delete {
            assert_eq!(finish(&mut writer, &verify, status), Status::NotFound);
        } else {
            assert_eq!(status, Status::Ok);
            assert_eq!(verify.value, 1009);
        }
        assert_eq!(store.pending_ios(), 0);
    }
}

#[test]
fn a_cold_lookup_restarts_when_compaction_wins_before_the_data_pin() {
    use crate::common::reclaim::ReclaimTracker;
    use std::sync::atomic::Ordering;
    for update in [false, true] {
        let index = Arc::new(InMemFaultDevice::new());
        let data = Arc::new(InMemFaultDevice::new());
        let store = Arc::new(
            ColdStore::with_devices(test_config(2048), None, index.clone(), data.clone()).unwrap(),
        );
        let pins = ReclaimTracker::new(1);
        let slot = pins.reserve().unwrap();
        let mut session = store.start_session();
        evict_first_key(&mut session);
        let original = store.data.begin_address();
        let until = store
            .data
            .scan(original, store.data.head_address())
            .next_page()
            .unwrap()
            .unwrap()
            .records()
            .nth(1)
            .unwrap()
            .address;
        session.set_disk_pins(
            pins.slot(slot).cold_data_pin(),
            pins.slot(slot).cold_index_pin(),
        );
        let reads = data.read_count.load(Ordering::Acquire);
        let writer = store.clone();
        *index.before_read.lock().unwrap() = Some(Box::new(move || {
            let mut other = writer.start_session();
            let mut replacement = request(1, 40);
            let status = other.upsert(&mut replacement, 1);
            assert_eq!(finish(&mut other, &replacement, status), Status::Ok);
            assert!(writer.data.advance_begin_monotonic(until));
        }));
        let mut op = request(1, 2);
        let status = if update {
            session.rmw(&mut op, 2049)
        } else {
            session.read(&mut op, 2049)
        };
        assert_eq!(status, Status::Pending);
        assert!(session.complete_pending(true));
        let (status, value) = op.completion.take().unwrap();
        assert_eq!(status, Status::Ok);
        if !update {
            assert_eq!(value, 40);
        }
        assert_eq!(store.data.begin_address(), until);
        assert_eq!(data.read_count.load(Ordering::Acquire), reads);
        let mut verify = request(1, 0);
        assert_eq!(session.read(&mut verify, 2050), Status::Ok);
        assert_eq!(verify.value, if update { 42 } else { 40 });
        assert_eq!(store.pending_ios(), 0);
        drop(session);
        pins.release(slot);
    }
}

#[test]
fn failed_or_conflicting_index_publication_invalidates_the_unpublished_record() {
    use crate::store::scan::LogBuffering;
    use std::sync::atomic::Ordering;
    let index = Arc::new(InMemFaultDevice::new());
    let store = ColdStore::with_devices(
        test_config(2048),
        None,
        index.clone(),
        Arc::new(InMemFaultDevice::new()),
    )
    .unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    #[cfg(feature = "stats")]
    {
        store.reset_stats();
        store.enable_stats_collection();
    }
    let mut other = store.start_session();
    let start = store.data.tail_address();
    let mut failed = request(1, 101);
    assert_eq!(session.upsert(&mut failed, 2049), Status::Pending);
    index.fail_reads.store(true, Ordering::Release);
    assert!(session.complete_pending(true));
    assert_eq!(failed.completion.take().unwrap().0, Status::IoError);
    assert!(store.data.tail_address() > start);
    assert_eq!(store.pending_ios(), 0);
    index.fail_reads.store(false, Ordering::Release);
    let mut before = request(1, 0);
    assert_eq!(other.read(&mut before, 1), Status::Pending);
    assert!(other.complete_pending(true));
    assert_eq!(before.completion.take(), Some((Status::Ok, 1)));

    let mut retry = request(1, 102);
    assert_eq!(session.upsert(&mut retry, 2050), Status::Pending);
    index.defer_read();
    assert!(!session.complete_pending(false));
    let mut update = request(1, 103);
    let status = other.upsert(&mut update, 2);
    assert_eq!(finish(&mut other, &update, status), Status::Ok);
    index.resume_read();
    assert!(session.complete_pending(true));
    assert_eq!(retry.completion.take().unwrap().0, Status::Ok);
    assert_eq!(other.read(&mut before, 3), Status::Ok);
    assert_eq!(before.value, 102);
    assert_eq!(store.pending_ios(), 0);
    #[cfg(feature = "stats")]
    {
        let upserts = store.stats().data.upserts;
        assert_eq!(upserts.total, 3);
        assert_eq!(upserts.per_req_record_invalidations[1], 2);
    }
    drop(session);
    drop(other);
    let end = store.data.tail_address();
    store.data.shift_read_only_to(end);
    let mut records = store
        .data
        .scan_records(start, end, LogBuffering::SinglePage);
    let mut writes = Vec::new();
    while let Some(record) = records.next_record().unwrap() {
        writes.push((*record.value.unwrap(), record.info.invalid()));
    }
    assert_eq!(
        writes,
        [(101, true), (102, true), (103, false), (102, false)]
    );
}

#[test]
fn failed_index_and_data_reads_leave_cold_mutations_unpublished() {
    use std::sync::atomic::Ordering;

    let index = Arc::new(InMemFaultDevice::new());
    let data = Arc::new(InMemFaultDevice::new());
    let store =
        ColdStore::with_devices(test_config(2048), None, index.clone(), data.clone()).unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let tail = store.log_size();
    let mut serial = 2048;
    for (device, upsert_reads_device) in [(&index, true), (&data, false)] {
        device.fail_reads.store(true, Ordering::Release);
        let mut update = request(1, 9);
        let delete = request(1, 0);
        assert_eq!(session.rmw(&mut update, serial + 1), Status::Pending);
        assert_eq!(
            session.delete(&delete, serial + 2, DeleteOptions::default()),
            Status::Pending
        );
        serial += 2;
        assert!(session.complete_pending(true));
        for op in [&update, &delete] {
            assert_eq!(op.completion.take().unwrap().0, Status::IoError);
        }
        if upsert_reads_device {
            serial += 1;
            assert_eq!(session.upsert(&mut update, serial), Status::Pending);
            assert!(session.complete_pending(true));
            assert_eq!(update.completion.take().unwrap().0, Status::IoError);
        }
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(store.log_size(), tail);
        assert!(device.failed_reads.load(Ordering::Acquire) >= 2);
        device.fail_reads.store(false, Ordering::Release);
    }
    let mut update = request(1, 9);
    let status = session.rmw(&mut update, serial + 1);
    assert_eq!(finish(&mut session, &update, status), Status::Ok);
    let mut read = request(1, 0);
    assert_eq!(session.read(&mut read, serial + 2), Status::Ok);
    assert_eq!(read.value, 10);
}

#[test]
fn pure_in_memory_cold_store_evicted_ops_without_tempdir() {
    use std::sync::atomic::Ordering;

    let idx_dev = Arc::new(InMemFaultDevice::new());
    let data_dev = Arc::new(InMemFaultDevice::new());
    let store = ColdStore::<u64, u64>::with_devices(
        test_config(64),
        None,
        idx_dev.clone(),
        data_dev.clone(),
    )
    .unwrap();
    let mut session = store.start_session();
    // Insert until the cold data log head has genuinely evicted page 0 (where key 0 lives).
    let mut next_key = 0u64;
    while store.data.head_address().page() == 0 {
        let mut op = request(next_key, next_key * 3 + 1);
        let st = session.upsert(&mut op, next_key + 1);
        assert_eq!(finish(&mut session, &op, st), Status::Ok);
        next_key += 1;
        assert!(next_key < 10_000, "cold data log must evict page 0");
    }
    let count = next_key;
    assert!(store.data.head_address().page() > 0);
    let data_reads_before = data_dev.read_count.load(Ordering::Acquire);

    // Read evicted key 0 and verify the cold data device actually served a disk read.
    let mut r = request(0, 0);
    let st = session.read(&mut r, count + 1);
    let (status, val) = if st == Status::Pending {
        assert!(session.complete_pending(true));
        r.completion.take().expect("pending read")
    } else {
        (st, r.value)
    };
    assert_eq!(status, Status::Ok);
    assert_eq!(val, 1);
    assert!(
        data_dev.read_count.load(Ordering::Acquire) > data_reads_before,
        "reading evicted key 0 must issue a cold data device read"
    );
    assert!(
        idx_dev.read_count.load(Ordering::Acquire) > 0,
        "evicted cold lookup should also exercise cold index device reads"
    );

    let mut rmw = request(0, 9);
    let st = session.rmw(&mut rmw, count + 2);
    assert_eq!(finish(&mut session, &rmw, st), Status::Ok);

    let mut r2 = request(0, 0);
    let st = session.read(&mut r2, count + 3);
    let (status2, val2) = if st == Status::Pending {
        assert!(session.complete_pending(true));
        r2.completion.take().expect("pending read 2")
    } else {
        (st, r2.value)
    };
    assert_eq!(status2, Status::Ok);
    assert_eq!(val2, 10);

    // Delete evicted key 1.
    let del = request(1, 0);
    let st = session.delete(&del, count + 4, DeleteOptions::default());
    assert_eq!(finish(&mut session, &del, st), Status::Ok);
    let mut r_del = request(1, 0);
    let st = session.read(&mut r_del, count + 5);
    assert_eq!(finish(&mut session, &r_del, st), Status::NotFound);
}

#[test]
fn prune_protects_both_in_flight_tokens_until_extra_sessions_are_durable() {
    use crate::codec::SessionRecord;
    use crate::store::state::Phase;
    let root = std::env::temp_dir().join(format!("raster-cold-prune-{}", Guid::new()));
    let store = ColdStore::<u64, u64>::with_devices(
        test_config(64),
        Some(root.clone()),
        Arc::new(InMemFaultDevice::new()),
        Arc::new(InMemFaultDevice::new()),
    )
    .unwrap();
    let data = store.data.checkpoint_dirs().unwrap();
    let index = store.index.checkpoint_dirs();
    let user = Guid::new();
    for fail in [true, false] {
        let token = Guid::new();
        let (result, active) = std::thread::scope(|scope| {
            let mut holder = store.data.start_session();
            let active = holder.guid();
            let shared = &store;
            let worker = scope.spawn(move || {
                shared.checkpoint_concurrent_with_token(
                    Some(token),
                    vec![(active, 123), (user, 77), (user, 76)],
                )
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while store.data.system_state().phase != Phase::PrepIndexCheckpoint {
                assert!(std::time::Instant::now() < deadline);
                std::thread::yield_now();
            }
            assert_eq!(store.prune_checkpoints_except(&[]).unwrap(), 0);
            assert_eq!(store.prune_checkpoints_except(&[token]).unwrap(), 0);
            assert!(index.index(token).join("info.dat").is_file());
            assert!(index.log(token).join("info.dat").is_file());
            if fail {
                std::fs::create_dir(data.log(token).join(format!("{user}.dat"))).unwrap();
            }
            assert!(holder.complete_pending(true));
            (worker.join().unwrap(), active)
        });
        if fail {
            assert_eq!(result, Err(Status::IoError));
            for dirs in [data, index] {
                assert!(!dirs.index(token).exists());
                assert!(!dirs.log(token).exists());
            }
        } else {
            assert_eq!(result, Ok((token, token)));
            assert_eq!(
                SessionRecord::read(&data.log(token), user).unwrap().serial,
                77
            );
            assert_eq!(
                SessionRecord::read(&data.log(token), active)
                    .unwrap()
                    .serial,
                0
            );
            assert_eq!(
                LogMetadata::read(&data.log(token)).unwrap().sessions.len(),
                2
            );
        }
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn checkpoint_concurrent_cleans_up_orphans_on_phase1_and_phase2_sync_failures() {
    use std::sync::atomic::Ordering;

    let root = std::env::temp_dir().join(format!("raster-cold-conc-fault-{}", Guid::new()));
    let idx_dev = Arc::new(InMemFaultDevice::new());
    let data_dev = Arc::new(InMemFaultDevice::new());
    let store = ColdStore::<u64, u64>::with_devices(
        test_config(64),
        Some(root.clone()),
        idx_dev.clone(),
        data_dev.clone(),
    )
    .unwrap();
    {
        let mut s = store.start_session();
        for k in 0..32u64 {
            let mut op = request(k, k + 10);
            let st = s.upsert(&mut op, k + 1);
            assert_eq!(finish(&mut s, &op, st), Status::Ok);
        }
    }

    // Phase 1 failure: ColdIndex sync fails.
    idx_dev.fail_sync.store(true, Ordering::Release);
    assert_eq!(store.checkpoint_concurrent(), Err(Status::IoError));
    idx_dev.fail_sync.store(false, Ordering::Release);

    // Phase 2 failure: ColdData sync fails after ColdIndex succeeded.
    data_dev.fail_sync.store(true, Ordering::Release);
    assert_eq!(store.checkpoint_concurrent(), Err(Status::IoError));
    data_dev.fail_sync.store(false, Ordering::Release);

    for dir in [
        root.join("cold-index/index-checkpoints"),
        root.join("cold-index/cpr-checkpoints"),
        root.join("index-checkpoints"),
        root.join("cpr-checkpoints"),
    ] {
        let count = std::fs::read_dir(&dir)
            .map(|it| it.flatten().count())
            .unwrap_or(0);
        assert_eq!(count, 0, "expected zero orphan dirs in {dir:?}");
    }

    // Once faults clear, checkpoint_concurrent succeeds.
    let (data_tok, idx_tok) = store.checkpoint_concurrent().unwrap();
    assert_eq!(store.paired_index_token(data_tok), Ok(idx_tok));
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn recover_cold_index_read_failure_during_replay_leaves_store_unready() {
    use std::sync::atomic::Ordering;

    let root = std::env::temp_dir().join(format!("raster-cold-replay-fault-{}", Guid::new()));
    let idx_dev = Arc::new(InMemFaultDevice::new());
    let data_dev = Arc::new(InMemFaultDevice::new());

    let (token, _index_token) = {
        let mut store = ColdStore::<u64, u64>::with_devices(
            test_config(256),
            Some(root.clone()),
            idx_dev.clone(),
            data_dev.clone(),
        )
        .unwrap();
        let mut s = store.start_session();
        for key in 0..128u64 {
            let mut op = request(key, key + 1);
            let st = s.upsert(&mut op, key + 1);
            assert_eq!(finish(&mut s, &op, st), Status::Ok);
        }
        drop(s);
        let base = store.checkpoint().unwrap();
        let base_idx = store.paired_index_token(base).unwrap();
        let dirs = store.data.checkpoint_dirs().unwrap();
        let cutoff = LogMetadata::read(&dirs.log(base)).unwrap().final_address;

        let mut s = store.start_session();
        let mut op = request(0, 999);
        let st = s.upsert(&mut op, 1);
        assert_eq!(finish(&mut s, &op, st), Status::Ok);
        drop(s);
        let tok = store.checkpoint().unwrap();
        // Force replay of key 0 against the earlier cold-index cut where chunk 0 is evicted.
        let index_dir = store.data.checkpoint_dirs().unwrap().index(tok);
        let mut meta = IndexMetadata::read(&index_dir).unwrap();
        meta.checkpoint_start_address = cutoff;
        meta.write(&index_dir).unwrap();
        write_cold_index_token(&index_dir.join("cold-index-token"), base_idx).unwrap();
        (tok, base_idx)
    };

    // Arm `idx_dev.fail_reads` ONLY once `data_dev` begins reading data log pages for
    // replay (so `ColdIndex::recover` finishes cleanly and the fault hits inside replay).
    data_dev.read_count.store(0, Ordering::Release);
    idx_dev.failed_reads.store(0, Ordering::Release);
    idx_dev.fail_reads.store(false, Ordering::Release);
    let fail = idx_dev.fail_reads.clone();
    *data_dev.before_read.lock().unwrap() =
        Some(Box::new(move || fail.store(true, Ordering::Release)));

    let mut recovering = ColdStore::<u64, u64>::with_devices(
        test_config(256),
        Some(root.clone()),
        idx_dev.clone(),
        data_dev.clone(),
    )
    .unwrap();
    assert!(matches!(recovering.recover(token), Err(Status::IoError)));
    assert!(
        data_dev.read_count.load(Ordering::Acquire) > 0,
        "fault must trigger after ColdIndex::recover once data-log replay begins"
    );
    assert!(
        idx_dev.failed_reads.load(Ordering::Acquire) > 0,
        "replay must hit the injected ColdIndex read failure"
    );
    assert!(
        recovering.try_start_session().is_none(),
        "failed replay must leave ColdStore unready"
    );
    drop(recovering);

    // Clearing the fault allows a fresh ColdStore instance to recover completely.
    idx_dev.fail_reads.store(false, Ordering::Release);
    let mut fresh = ColdStore::<u64, u64>::with_devices(
        test_config(256),
        Some(root.clone()),
        idx_dev,
        data_dev,
    )
    .unwrap();
    fresh.recover(token).unwrap();
    let mut s = fresh.start_session();
    let mut op = request(0, 0);
    let st = s.read(&mut op, 1);
    let (status, val) = if st == Status::Pending {
        assert!(s.complete_pending(true));
        op.completion.take().expect("recovered read")
    } else {
        (st, op.value)
    };
    assert_eq!(status, Status::Ok);
    assert_eq!(val, 999);
    drop(s);
    drop(fresh);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn buffered_stream_reuses_a_flushed_page_and_notifies_parked_readers() {
    use std::sync::atomic::Ordering;
    let data = Arc::new(InMemFaultDevice::new());
    let mut config = test_config(2048);
    config.data_device.io_backend = crate::device::IoBackend::IoUring;
    let store = ColdStore::with_devices(
        config,
        None,
        Arc::new(InMemFaultDevice::new()),
        data.clone(),
    )
    .unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let before = data.read_count.load(Ordering::Acquire);
    for key in 1..=32 {
        let mut op = request(key, 0);
        assert_eq!(session.read(&mut op, 2048 + key), Status::Pending);
        assert!(op.completion.get().is_none());
        assert!(session.complete_pending_wait(Some(std::time::Duration::from_secs(1))));
        assert_eq!(op.completion.take(), Some((Status::Ok, key)));
        assert_eq!(store.pending_ios(), 0);
    }
    assert_eq!(data.read_count.load(Ordering::Acquire) - before, 8);
}

#[test]
fn overlapping_cold_reads_expand_a_region_only_once() {
    use std::sync::atomic::Ordering;
    let data = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let store = ColdStore::with_devices(
        test_config(2048),
        None,
        Arc::new(InMemFaultDevice::new()),
        data.clone(),
    )
    .unwrap();
    let mut session = store.start_session();
    evict_first_key(&mut session);
    let mut seed = request(1, 0);
    let status = session.read(&mut seed, 2049);
    assert_eq!(finish(&mut session, &seed, status), Status::Ok);

    let mut other = store.start_session();
    for (serial, short) in [(1, true), (2, false)] {
        let before = data.read_count.load(Ordering::Acquire);
        data.short_read.store(short, Ordering::Release);
        data.defer_read();
        let mut first = request(32, 0);
        assert_eq!(session.read(&mut first, 2049 + serial), Status::Pending);
        assert!(!session.complete_pending(false));
        let mut second = request(64, 0);
        assert_eq!(other.read(&mut second, serial), Status::Pending);
        assert!(!other.complete_pending(false));
        assert!(second.completion.get().is_none());
        assert_eq!(store.pending_ios(), 1);
        data.resume_read();
        assert!(other.complete_pending_wait(Some(std::time::Duration::from_secs(1))));
        assert!(session.complete_pending(true));
        if short {
            assert_eq!(first.completion.take().unwrap().0, Status::IoError);
            assert_eq!(second.completion.take().unwrap().0, Status::IoError);
        } else {
            assert_eq!(first.completion.take(), Some((Status::Ok, 32)));
            assert_eq!(second.completion.take(), Some((Status::Ok, 64)));
        }
        assert_eq!(store.pending_ios(), 0);
        assert_eq!(data.read_count.load(Ordering::Acquire), before + 1);
    }
}

#[test]
fn direct_cold_reads_share_immutable_sectors_and_follow_new_versions() {
    use std::sync::atomic::Ordering;
    let data = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let index = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let store =
        ColdStore::<u64, u64>::with_devices(test_config(1024), None, index.clone(), data.clone())
            .unwrap();
    let mut session = store.start_session();
    let mut count = 0;
    while store.data.head_address().page() == 0 {
        let k = count;
        count += 1;
        assert!(count < 10_000);
        let mut op = request(k, k + 1);
        let st = session.upsert(&mut op, k + 1);
        assert_eq!(finish(&mut session, &op, st), Status::Ok);
    }

    let read = |session: &mut ColdStoreSession<'_, u64, u64>, key, serial| {
        let mut op = request(key, 0);
        assert_eq!(session.read(&mut op, serial), Status::Pending);
        assert!(op.completion.get().is_none());
        assert!(session.complete_pending(true));
        assert_eq!(store.pending_ios(), 0);
        op.completion.take().unwrap()
    };
    let before = data.read_count.load(Ordering::Acquire);
    data.short_read.store(true, Ordering::Release);
    assert_eq!(read(&mut session, 0, count + 1).0, Status::IoError);
    assert_eq!(read(&mut session, 0, count + 2), (Status::Ok, 1));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 2);
    let index_reads = index.read_count.load(Ordering::Acquire);
    assert_eq!(read(&mut session, 0, count + 3), (Status::Ok, 1));
    assert_eq!(index.read_count.load(Ordering::Acquire), index_reads);
    assert_eq!(read(&mut session, 1, count + 4), (Status::Ok, 2));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 2);
    assert_eq!(read(&mut session, 32, count + 5), (Status::Ok, 33));
    assert_eq!(read(&mut session, 128, count + 6), (Status::Ok, 129));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 3);
    drop(session);
    let mut session = store.start_session();
    assert_eq!(read(&mut session, 1, 1), (Status::Ok, 2));
    assert_eq!(data.read_count.load(Ordering::Acquire), before + 3);
    let mut change = request(1, 9);
    let status = session.rmw(&mut change, 2);
    assert_eq!(finish(&mut session, &change, status), Status::Ok);
    let mut latest = request(1, 0);
    assert_eq!(session.read(&mut latest, 3), Status::Ok);
    assert_eq!(latest.value, 11);
    let remove = request(0, 0);
    let status = session.delete(&remove, 4, DeleteOptions::default());
    assert_eq!(finish(&mut session, &remove, status), Status::Ok);
    let mut deleted = request(0, 0);
    let status = session.read(&mut deleted, 5);
    assert_eq!(finish(&mut session, &deleted, status), Status::NotFound);
}

#[test]
fn packed_index_reads_survive_eviction_and_follow_compare_exchange() {
    use std::sync::atomic::Ordering;
    let disk = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let index = ColdIndex::with_device(
        ColdIndexConfig {
            index_buckets: 256,
            log: SMALL_LOG,
            ..Default::default()
        },
        None,
        disk.clone(),
    )
    .unwrap();
    let mut session = index.try_start_session().unwrap();
    let mut n = 0;
    let hash = |k: u64| k | ((k & 7) << 48) | (((k + 19) & 31) << 51);
    while index.log().head.load().page() == 0 {
        let address = Address::new(0, 64 + n * 8);
        assert_eq!(
            session.update(
                hash(n),
                ColdIndexUpdate::Set(address),
                2 * n + 1,
                |_| panic!("unexpected pending update")
            ),
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address)))
        );
        if n == 7 {
            let sibling = Address::new(1, 192);
            assert_eq!(
                session.update(
                    hash(n) ^ (1 << 51),
                    ColdIndexUpdate::Set(sibling),
                    2 * n + 2,
                    |_| panic!("expected in-place update")
                ),
                Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(sibling)))
            );
        }
        n += 1;
        assert!(n < 100);
    }
    n *= 2;
    disk.fail_reads.store(true, Ordering::Release);
    let reads = disk.read_count.load(Ordering::Acquire);
    for k in [0, 7, 11] {
        let observed = Rc::new(Cell::new(None));
        let done = observed.clone();
        assert_eq!(
            session.lookup(hash(k), n + 1, move |r| assert!(
                done.replace(Some(r)).is_none()
            )),
            Err(Status::Pending)
        );
        assert!(observed.get().is_none());
        assert_eq!(index.pending_ios(), 0);
        assert!(session.complete_pending_wait(Some(std::time::Duration::from_secs(1))));
        assert_eq!(
            observed.take(),
            Some(Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
                Address::new(0, 64 + k * 8)
            ))))
        );
        n += 1;
    }
    let updated = Address::new(2, 256);
    let observed = Rc::new(Cell::new(None));
    let done = observed.clone();
    assert_eq!(
        session.update(
            hash(7),
            ColdIndexUpdate::CompareExchange {
                expected: ColdIndexEntry::Published(Address::new(0, 120)),
                address: updated
            },
            n + 1,
            move |r| assert!(done.replace(Some(r)).is_none())
        ),
        Err(Status::Pending)
    );
    assert!(session.complete_pending(true));
    assert_eq!(
        observed.take(),
        Some(Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
            updated
        ))))
    );
    assert_eq!(
        session.lookup(hash(7), n + 2, |_| panic!("expected fresh value")),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(updated)))
    );
    assert_eq!(
        session.lookup(hash(7) ^ (1 << 51), n + 3, |_| panic!(
            "expected copied slot"
        )),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
            Address::new(1, 192)
        )))
    );
    assert_eq!(disk.read_count.load(Ordering::Acquire), reads);
}

#[test]
fn packed_index_preserves_records_across_concurrent_page_shifts() {
    let disk = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let index = ColdIndex::with_device(
        ColdIndexConfig {
            index_buckets: 256,
            log: SMALL_LOG,
            ..Default::default()
        },
        None,
        disk,
    )
    .unwrap();
    let hash = |k: u64| k | ((k & 7) << 48) | (((k * 19) & 31) << 51);
    let address = |k| Address::new(1, 64 + k * 8);
    std::thread::scope(|scope| {
        for first in 0..4 {
            let idx = &index;
            scope.spawn(move || {
                let mut writer = idx.try_start_session().unwrap();
                for k in (first..128).step_by(4) {
                    assert_eq!(
                        writer.update(
                            hash(k),
                            ColdIndexUpdate::Set(address(k)),
                            k + 1,
                            |_| panic!("unexpected pending update")
                        ),
                        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address(
                            k
                        ))))
                    );
                }
            });
        }
    });
    assert!(index.log().head.load().page() > 1);
    let mut reader = index.try_start_session().unwrap();
    for k in (0..128).rev() {
        let observed = Rc::new(Cell::new(None));
        let done = observed.clone();
        let result = reader.lookup(hash(k), 128 - k, move |r| {
            assert!(done.replace(Some(r)).is_none())
        });
        let result = if result == Err(Status::Pending) {
            assert!(reader.complete_pending(true));
            observed.take().unwrap()
        } else {
            result
        };
        assert_eq!(
            result,
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address(
                k
            ))))
        );
    }
}

#[test]
fn packed_index_repopulates_after_recovery_and_retries_short_reads() {
    use std::sync::atomic::Ordering;

    let root = std::env::temp_dir().join(format!("raster-cold-refill-{}", Guid::new()));
    let disk = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let open = || {
        ColdIndex::with_device(
            ColdIndexConfig {
                index_buckets: 4096,
                log: LogConfig {
                    page_bits: 18,
                    memory_pages: 8,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Some(root.clone()),
            disk.clone(),
        )
        .unwrap()
    };
    let address = |i| Address::new(1, 64 + 8 * i);
    let expected = |i| {
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address(
            i,
        ))))
    };
    let token = {
        let index = open();
        let mut writer = index.try_start_session().unwrap();
        for i in 0..3400 {
            assert_eq!(
                writer.update(i, ColdIndexUpdate::Set(address(i)), i + 1, |_| panic!(
                    "unexpected pending update"
                )),
                expected(i)
            );
        }
        let token = index.checkpoint(None, None).unwrap();
        assert!(writer.complete_pending(true));
        token
    };
    let mut index = open();
    index.recover(token).unwrap();
    assert!(index.log().head.load().page() > 0);
    let mut session = index.try_start_session().unwrap();
    let mut serial = 0;
    let mut read = |key| {
        serial += 1;
        let result = Rc::new(Cell::new(None));
        let observed = result.clone();
        assert_eq!(
            session.lookup(key, serial, move |r| assert!(
                observed.replace(Some(r)).is_none()
            )),
            Err(Status::Pending)
        );
        assert!(session.complete_pending(true));
        result.take().unwrap()
    };
    let initial = disk.read_count.load(Ordering::Acquire);
    for i in [0, 120, 16, 136, 32, 152, 48, 168] {
        assert_eq!(read(i), expected(i));
    }
    assert_eq!(disk.read_count.load(Ordering::Acquire), initial + 8);
    disk.short_read.store(true, Ordering::Release);
    assert_eq!(read(64), Err(Status::IoError));
    assert_eq!(read(64), expected(64));
    for i in [205, 325, 221, 341, 237, 357, 253, 373, 269] {
        assert_eq!(read(i), expected(i));
    }
    let after = disk.read_count.load(Ordering::Acquire);
    disk.fail_reads.store(true, Ordering::Release);
    for i in [1, 203, 206, 333] {
        assert_eq!(read(i), expected(i));
    }
    assert_eq!(disk.read_count.load(Ordering::Acquire), after);
    assert_eq!(read(204), Err(Status::IoError));
    disk.fail_reads.store(false, Ordering::Release);
    assert_eq!(read(204), expected(204));
    assert_eq!(read(1), expected(1));
    assert_eq!(disk.read_count.load(Ordering::Acquire), after + 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn compact_data_blocks_preserve_each_nonzero_value_across_sessions() {
    use std::sync::atomic::Ordering;

    #[derive(Clone)]
    struct Row(Request);

    fn value(key: u64) -> [u8; 512] {
        let mut bytes = [0x5a; 512];
        bytes[..8].copy_from_slice(&key.to_le_bytes());
        bytes[504..].copy_from_slice(&(!key).to_le_bytes());
        bytes
    }

    // SAFETY: The row owns its fixed-size key.
    unsafe impl KeyContext<u64> for Row {
        fn key(&self) -> &u64 {
            &self.0.key
        }
    }

    // SAFETY: Every put initializes all 512 bytes and appends a new record.
    unsafe impl UpsertContext<u64, [u8; 512]> for Row {
        fn put(&mut self, slot: ValueSlot<'_, [u8; 512]>) {
            slot.write(value(self.0.key + self.0.value));
        }
        fn put_atomic(&mut self, _: &[u8; 512]) -> bool {
            false
        }
        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(&mut self.0, status);
        }
    }

    impl ReadContext<u64, [u8; 512]> for Row {
        fn get(&mut self, bytes: &[u8; 512]) {
            assert_eq!(*bytes, value(self.0.key + self.0.value));
            self.0.value = self.0.key;
        }
        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(&mut self.0, status);
        }
    }

    let data = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let mut config = test_config(2048);
    config.data_log = LogConfig {
        page_bits: 17,
        memory_pages: 8,
        ..SMALL_LOG
    };
    config.index_log = config.data_log;
    let store = ColdStore::with_devices(
        config,
        None,
        Arc::new(InMemFaultDevice::new()),
        data.clone(),
    )
    .unwrap();
    let mut writer = store.start_session();
    for key in 0..1800 {
        assert_eq!(
            writer.upsert(&mut Row(request(key, 0)), key + 1),
            Status::Ok
        );
    }
    drop(writer);
    assert!(store.data.head_address().page() > 0);
    let read = |keys: &[u64]| {
        let mut session = store.start_session();
        for (i, &key) in keys.iter().enumerate() {
            let mut row = Row(request(key, 0));
            assert_eq!(session.read(&mut row, 1 + i as u64), Status::Pending);
            assert!(session.complete_pending(true));
            assert_eq!(row.0.completion.take(), Some((Status::Ok, key)));
        }
    };
    let initial = data.read_count.load(Ordering::Acquire);
    read(&[0, 1, 60]);
    let mut session = store.start_session();
    let mut update = Row(request(1, 100));
    let status = session.upsert(&mut update, 1);
    assert_eq!(finish(&mut session, &update.0, status), Status::Ok);
    let mut changed = Row(request(1, 100));
    assert_eq!(session.read(&mut changed, 2), Status::Ok);
    assert_eq!(changed.0.value, 1);
    let delete = request(60, 0);
    let status = session.delete(&delete, 3, DeleteOptions::default());
    assert_eq!(finish(&mut session, &delete, status), Status::Ok);
    let mut removed = Row(request(60, 0));
    let status = session.read(&mut removed, 4);
    assert_eq!(finish(&mut session, &removed.0, status), Status::NotFound);
    drop(session);
    assert_eq!(data.read_count.load(Ordering::Acquire), initial);
    read(&[64, 128, 72, 136, 80, 144, 88, 152, 96, 160]);
    let count = data.read_count.load(Ordering::Acquire);
    assert!(count > initial);
    read(&[112, 176, 113, 177]);
    assert_eq!(data.read_count.load(Ordering::Acquire), count);
    read(&[0]);
    assert_eq!(data.read_count.load(Ordering::Acquire), count + 1);
}

#[test]
fn packed_reads_keep_independent_deferred_results_while_the_data_stays_resident() {
    use std::sync::atomic::Ordering;
    let index = Arc::new(InMemFaultDevice {
        direct: true,
        ..InMemFaultDevice::new()
    });
    let store = ColdStore::<u64, u64>::with_devices(
        test_config(1024),
        None,
        index.clone(),
        Arc::new(InMemFaultDevice::new()),
    )
    .unwrap();
    let pins = crate::common::reclaim::ReclaimTracker::new(1);
    let slot = pins.reserve().unwrap();
    let mut session = store.start_session();
    let mut serial = 0;
    while store.index.log().head.load().page() == 0 {
        serial += 1;
        assert!(serial < 100);
        let mut put = request(serial, serial + 7);
        let status = session.upsert(&mut put, serial);
        assert_eq!(finish(&mut session, &put, status), Status::Ok);
    }
    assert_eq!(store.data.head_address().page(), 0);
    let reads = index.read_count.load(Ordering::Acquire);
    index.fail_reads.store(true, Ordering::Release);
    let mut ops = [request(1, 0), request(2, 0), request(3, 0)];
    for op in &mut ops {
        serial += 1;
        assert_eq!(session.read(op, serial), Status::Pending);
        assert!(op.completion.get().is_none());
    }
    assert_eq!(store.pending_ios(), 0);
    assert!(session.complete_pending(true));
    for op in &ops {
        assert_eq!(op.completion.take(), Some((Status::Ok, op.key + 7)));
    }
    assert_eq!(index.read_count.load(Ordering::Acquire), reads);

    #[cfg(feature = "stats")]
    store.disable_stats_collection();
    session.set_disk_pins(
        pins.slot(slot).cold_data_pin(),
        pins.slot(slot).cold_index_pin(),
    );
    let mut read = request(1, 0);
    serial += 1;
    assert_eq!(session.read(&mut read, serial), Status::Pending);
    assert!(!pins.is_pinned(slot));
    index.fail_reads.store(false, Ordering::Release);
    let mut other = store.start_session();
    while store.data.head_address().page() == 0 {
        serial += 1;
        assert!(serial < 4096);
        let mut write = request(serial, serial + 7);
        let status = other.upsert(&mut write, serial);
        assert_eq!(finish(&mut other, &write, status), Status::Ok);
    }
    assert!(session.complete_pending(true));
    assert_eq!(read.completion.take(), Some((Status::Ok, 8)));
    assert!(pins.is_pinned(slot));
    drop(session);
    pins.release(slot);
}
