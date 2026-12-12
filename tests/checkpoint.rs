//! CPR checkpoints and recovery, after FASTER `cc/test/recovery_test.h`.
use rasterkv::*;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

type Store = FasterKv<u64, AtomicU64>;

#[derive(Clone)]
struct Incr {
    key: u64,
}
// SAFETY: The context owns a fixed-size integer key with stable bytes;
// default hashing, equality and copying use that complete field.
unsafe impl KeyContext<u64> for Incr {
    fn key(&self) -> &u64 {
        &self.key
    }
}
// SAFETY: New values are fully initialized in their fixed-size slots;
// in-place updates use atomics or decline mutation of shared values.
unsafe impl RmwContext<u64, AtomicU64> for Incr {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(1));
    }
    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + 1));
    }
    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(1, Ordering::Relaxed);
        true
    }
}

fn store(dir: &std::path::Path) -> Store {
    let device = Arc::new(device::FileDevice::open(dir.join("log"), 30, 2).unwrap());
    Store::with_device(
        StoreConfig {
            index_buckets: 1 << 12,
            filepath: None,
            device: rasterkv::DeviceOptions {
                pre_allocate: true,
                ..Default::default()
            },
            read_cache: None,
            auto_compaction: None,
            log_size_budget: 0,
            log: LogConfig {
                page_bits: 16,
                memory_pages: 16,
                mutable_fraction: 0.5,
            },
            checkpoint_dir: Some(dir.join("checkpoints")),
            ..StoreConfig::default()
        },
        device,
    )
}

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("raster-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
#[cfg(not(miri))]
fn checkpoint_trace_records_each_transition_in_order() {
    if std::env::var_os("RASTER_TRACE_CHILD").is_some() {
        let dir = temp_dir("checkpoint-trace");
        {
            let store = store(&dir);
            let mut session = store.start_session();
            assert_eq!(session.rmw(&mut Incr { key: 7 }, 1), Status::Ok);
            store.checkpoint(None, None).unwrap();
            assert_eq!(store.system_state().phase, Phase::PrepIndexCheckpoint);
            assert!(session.complete_pending(true));
            assert_eq!(store.system_state().phase, Phase::Rest);
        }
        std::fs::remove_dir_all(dir).unwrap();
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "checkpoint_trace_records_each_transition_in_order",
            "--nocapture",
        ])
        .env("RASTER_TRACE_CHILD", "1")
        .env("RASTER_CPR_TRACE", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    let phases: Vec<_> = stderr
        .lines()
        .filter_map(|line| line.strip_prefix("cpr "))
        .map(|line| line.split_once(" at ").unwrap().0)
        .collect();
    assert_eq!(
        phases,
        [
            "PrepIndexCheckpoint -> IndexCheckpoint",
            "IndexCheckpoint -> Prepare",
            "Prepare -> InProgress",
            "InProgress -> WaitPending",
            "WaitPending -> WaitFlush",
            "WaitFlush -> PersistenceCallback",
            "PersistenceCallback -> Rest",
        ]
    );
}

#[test]
fn initial_empty_checkpoint_recovers_and_accepts_new_writes() {
    let dir = temp_dir("ckpt-empty-recover");
    let (token, guid) = {
        let store = store(&dir);
        let mut session = store.start_session();
        let completed = Arc::new(AtomicBool::new(false));
        let observed = completed.clone();
        let token = store
            .checkpoint(
                None,
                Some(Arc::new(move |status, serial| {
                    assert_eq!(status, Status::Ok);
                    assert_eq!(serial, 0);
                    observed.store(true, Ordering::Release);
                })),
            )
            .unwrap();
        assert!(session.complete_pending(true));
        assert!(completed.load(Ordering::Acquire));
        (token, session.guid())
    };
    assert_eq!(std::fs::read_dir(dir.join("log")).unwrap().count(), 0);
    let mut store = store(&dir);
    let recovered = store
        .recover(token, token)
        .expect("empty checkpoint recovers");
    assert_eq!(recovered.version, 1);
    assert_eq!(recovered.sessions, vec![guid]);
    assert_eq!(std::fs::read_dir(dir.join("log")).unwrap().count(), 0);
    let (mut session, serial) = store.continue_session(guid).unwrap();
    assert_eq!(serial, 0);
    assert_eq!(session.rmw(&mut Incr { key: 0 }, 1), Status::Ok);
    let value = std::rc::Rc::new(std::cell::Cell::new(None));
    assert_eq!(
        session.read(
            &mut Get {
                key: 0,
                out: value.clone()
            },
            2
        ),
        Status::Ok
    );
    assert_eq!(value.get(), Some(1));
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn full_checkpoint_completes_under_concurrent_rmw() {
    let dir = temp_dir("ckpt-smoke");
    let store = store(&dir);
    const THREADS: usize = 4;
    let index_calls = Arc::new(AtomicUsize::new(0));
    let log_serials = Arc::new(Mutex::new(Vec::new()));
    let stop = AtomicBool::new(false);
    let started = AtomicUsize::new(0);
    let token = std::thread::scope(|scope| {
        for t in 0..THREADS {
            let (store, stop, started) = (&store, &stop, &started);
            scope.spawn(move || {
                let mut session = store.start_session();
                started.fetch_add(1, Ordering::SeqCst);
                let mut serial = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    serial += 1;
                    let key = (serial * 7 + t as u64) % 2000;
                    let status = session.rmw(&mut Incr { key }, serial);
                    assert!(matches!(status, Status::Ok | Status::Pending), "{status:?}");
                    if serial.is_multiple_of(64) {
                        session.complete_pending(false);
                    }
                }
                assert!(session.complete_pending(true));
            });
        }
        while started.load(Ordering::SeqCst) != THREADS {
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        let calls = index_calls.clone();
        let serials = log_serials.clone();
        let token = store
            .checkpoint(
                Some(Box::new(move |status| {
                    assert_eq!(status, Status::Ok);
                    calls.fetch_add(1, Ordering::SeqCst);
                })),
                Some(Arc::new(move |status, serial| {
                    assert_eq!(status, Status::Ok);
                    serials.lock().unwrap().push(serial);
                })),
            )
            .expect("checkpoint starts");
        assert!(store.checkpoint(None, None).is_none(), "one at a time");
        while store.system_state().phase != Phase::Rest {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        stop.store(true, Ordering::SeqCst);
        token
    });
    assert_eq!(store.system_state().version, 2);
    assert_eq!(index_calls.load(Ordering::SeqCst), 1);
    let serials = log_serials.lock().unwrap();
    assert_eq!(serials.len(), THREADS);
    assert!(serials.iter().all(|&s| s > 0));
    let root = dir.join("checkpoints");
    for file in ["ht.dat", "ofb.dat", "info.dat"] {
        assert!(
            root.join("index-checkpoints")
                .join(token.to_string())
                .join(file)
                .exists()
        );
    }
    let log_dir = root.join("cpr-checkpoints").join(token.to_string());
    assert_eq!(std::fs::read_dir(&log_dir).unwrap().count(), 1 + THREADS);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[derive(Clone)]
struct Get {
    key: u64,
    out: std::rc::Rc<std::cell::Cell<Option<u64>>>,
}
// SAFETY: The context owns a fixed-size integer key with stable bytes;
// default hashing, equality and copying use that complete field.
unsafe impl KeyContext<u64> for Get {
    fn key(&self) -> &u64 {
        &self.key
    }
}
impl ReadContext<u64, AtomicU64> for Get {
    fn get(&mut self, value: &AtomicU64) {
        self.out.set(Some(value.load(Ordering::Relaxed)));
    }
    fn on_complete(&mut self, status: Status) {
        match status {
            Status::Ok => {}
            Status::NotFound => self.out.set(Some(0)),
            other => {
                eprintln!("pending read of key {} finished with {other:?}", self.key);
                FAILED_KEY.with(|k| k.set(Some(self.key)));
                self.out.set(Some(u64::MAX));
            }
        }
    }
}

fn read_all(store: &Store, keys: u64) -> Vec<u64> {
    let mut session = store.start_session();
    let cells: Vec<_> = (0..keys)
        .map(|_| std::rc::Rc::new(std::cell::Cell::new(None)))
        .collect();
    for key in 0..keys {
        let mut get = Get {
            key,
            out: cells[key as usize].clone(),
        };
        match session.read(&mut get, key) {
            Status::Ok | Status::Pending => {}
            Status::NotFound => cells[key as usize].set(Some(0)),
            other => panic!("read {other:?}"),
        }
        if key % 256 == 0 {
            session.complete_pending(false);
        }
    }
    assert!(session.complete_pending(true));
    cells
        .iter()
        .map(|c| c.get().expect("every read completes"))
        .collect()
}

fn key_of(t: u64, i: u64, keys: u64) -> u64 {
    (i * 7 + t) % keys
}

#[test]
fn recovery_restores_exactly_each_session_prefix() {
    recover_prefix(4, "ckpt-recover-4");
}

#[test]
fn recovery_restores_exactly_one_session_prefix() {
    recover_prefix(1, "ckpt-recover-1");
}

fn recover_prefix(threads: u64, name: &str) {
    let dir = temp_dir(name);
    const KEYS: u64 = 60_000;
    let (token, guids) = {
        let store = store(&dir);
        let stop = AtomicBool::new(false);
        let started = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let (store, stop, started) = (&store, &stop, &started);
                    scope.spawn(move || {
                        let mut session = store.start_session();
                        started.fetch_add(1, Ordering::SeqCst);
                        let mut i = 0u64;
                        while !stop.load(Ordering::SeqCst) || i < 200_000 {
                            i += 1;
                            let status = session.rmw(
                                &mut Incr {
                                    key: key_of(t, i, KEYS),
                                },
                                i,
                            );
                            assert!(matches!(status, Status::Ok | Status::Pending));
                            if i.is_multiple_of(128) {
                                session.complete_pending(false);
                            }
                        }
                        assert!(session.complete_pending(true));
                        session.guid()
                    })
                })
                .collect();
            while started.load(Ordering::SeqCst) != threads as usize {
                std::thread::yield_now();
            }
            std::thread::sleep(std::time::Duration::from_millis(30));
            let token = store.checkpoint(None, None).expect("checkpoint starts");
            while store.system_state().phase != Phase::Rest {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            // Keep running past the checkpoint; recovery must drop this work.
            std::thread::sleep(std::time::Duration::from_millis(30));
            stop.store(true, Ordering::SeqCst);
            let guids: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            (token, guids)
        })
    };

    let mut store = store(&dir);
    let info = store.recover(token, token).expect("recovery succeeds");
    assert_eq!(info.version, 1);
    assert_eq!(store.system_state().version, 2);
    let mut expected = vec![0u64; KEYS as usize];
    let mut serials = Vec::new();
    for (t, guid) in guids.iter().enumerate() {
        assert!(info.sessions.contains(guid));
        let (_session, serial) = store.continue_session(*guid).expect("session recovered");
        serials.push(serial);
        assert!(
            serial > 0,
            "session {t} made progress before the checkpoint"
        );
        for i in 1..=serial {
            expected[key_of(t as u64, i, KEYS) as usize] += 1;
        }
    }
    assert!(store.continue_session(guids[0]).is_none(), "resumed once");
    let actual = read_all(&store, KEYS);
    if let Some(key) = FAILED_KEY.with(|k| k.get()) {
        dump_key(&dir, token, key, &guids, &serials, KEYS);
        panic!("pending read of key {key} failed");
    }
    let wrong = (0..KEYS as usize)
        .filter(|&k| actual[k] != expected[k])
        .count();
    if wrong > 0 {
        let more = (0..KEYS as usize)
            .filter(|&k| actual[k] > expected[k])
            .count();
        let samples: Vec<_> = (0..KEYS as usize)
            .filter(|&k| actual[k] != expected[k])
            .take(8)
            .map(|k| (k, expected[k], actual[k]))
            .collect();
        eprintln!(
            "wrong={wrong} more={more} less={} samples(key,exp,act)={samples:?}",
            wrong - more
        );
        dump_key(&dir, token, samples[0].0 as u64, &guids, &serials, KEYS);
    }
    assert_eq!(wrong, 0, "keys whose value is not the recovered prefix");

    // The recovered store keeps working.
    {
        let mut session = store.start_session();
        for key in 0..1000 {
            let _ = session.rmw(&mut Incr { key }, key + 1);
        }
        assert!(session.complete_pending(true));
    }
    let after = read_all(&store, 1000);
    assert!((0..1000).all(|k| after[k] == expected[k] + 1));
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Diagnostic: prints every log record of `key` from the segment file.
fn dump_key(
    dir: &std::path::Path,
    token: rasterkv::Guid,
    key: u64,
    guids: &[rasterkv::Guid],
    serials: &[u64],
    keys: u64,
) {
    use rasterkv::{CheckpointDirs, IndexMetadata, LogMetadata};
    let dirs = CheckpointDirs {
        root: dir.join("checkpoints"),
    };
    let index = IndexMetadata::read(&dirs.index(token)).unwrap();
    let log = LogMetadata::read(&dirs.log(token)).unwrap();
    let addr = |a: rasterkv::Address| (a.page(), a.offset());
    eprintln!(
        "start={:?} final={:?} serials={serials:?}",
        addr(index.checkpoint_start_address),
        addr(log.final_address)
    );
    for (t, &serial) in serials.iter().enumerate().take(guids.len()) {
        let ops: Vec<u64> = (1..=serial + 20_000)
            .filter(|&i| key_of(t as u64, i, keys) == key)
            .collect();
        eprintln!("  thread {t} ops on key {key}: {ops:?}");
    }
    let bytes = std::fs::read(dir.join("log").join("log.log0")).unwrap();
    let page_size = 1usize << 16;
    for page in 0..bytes.len() / page_size + 1 {
        let mut offset = if page == 0 { 64 } else { 0 };
        while offset + 24 <= page_size && page * page_size + offset + 24 <= bytes.len() {
            let at = page * page_size + offset;
            let header = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
            if header == 0 {
                // Report zero runs that are followed by more records (holes).
                let run_start = offset;
                while offset + 8 <= page_size
                    && page * page_size + offset + 8 <= bytes.len()
                    && bytes[page * page_size + offset..page * page_size + offset + 8] == [0; 8]
                {
                    offset += 8;
                }
                if offset + 8 <= page_size && page * page_size + offset + 8 <= bytes.len() {
                    eprintln!(
                        "  hole ({page},{run_start})..({page},{offset}) = {} bytes",
                        offset - run_start
                    );
                }
                continue;
            }
            let k = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap());
            if k == key {
                let value = u64::from_le_bytes(bytes[at + 16..at + 24].try_into().unwrap());
                let prev = header & ((1 << 48) - 1);
                eprintln!(
                    "  record ({page},{offset}) v={} invalid={} prev=({},{}) value={value}",
                    (header >> 48) & 0x1fff,
                    (header >> 61) & 1,
                    prev >> 25,
                    prev & ((1 << 25) - 1)
                );
            }
            offset += 24;
        }
    }
}

thread_local! {
    static FAILED_KEY: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

mod common;
use common::varlen::{self as variable, TestDirectory};

#[test]
fn prepare_operations_on_newer_records_keep_the_previous_checkpoint_serial() {
    let dir = TestDirectory::new("prepare-version-shift");
    let store = variable::store(&dir, false, false);
    let mut writer = store.start_session();
    for key in 1..=4 {
        assert_eq!(
            writer.upsert(&mut variable::request(key, 1), key),
            Status::Ok
        );
    }
    let index = store.checkpoint_index(None).unwrap();
    assert!(writer.complete_pending(true));
    let mut clients = [1, 2, 3, 4].map(|key| {
        let mut client = store.start_session();
        let mut request = variable::request(key, 0);
        assert_eq!(client.read(&mut request, 10 + key), Status::Ok);
        assert_eq!(request.data, [88]);
        client
    });
    let guids = clients.each_ref().map(Session::guid);
    let log = store.checkpoint_hybrid_log(None).unwrap();
    for client in &mut clients {
        client.refresh();
    }
    assert_eq!(store.system_state().phase, Phase::Prepare);
    writer.refresh();
    assert_eq!(store.system_state().phase, Phase::InProgress);
    writer.refresh();
    for key in 1..=4 {
        let mut put = variable::request(key, 1);
        put.data.fill(key as u8);
        assert_eq!(writer.upsert(&mut put, 4 + key), Status::Ok);
    }

    let mut read = variable::request(1, 0);
    assert_eq!(clients[0].read(&mut read, 21), Status::Ok);
    assert_eq!(read.data, [1]);
    assert_eq!(
        clients[1].upsert(&mut variable::request(2, 2), 22),
        Status::Ok
    );
    let mut update = variable::request(3, 0);
    update.suffix.push(9);
    assert_eq!(clients[2].rmw(&mut update, 23), Status::Ok);
    assert_eq!(clients[3].delete(&variable::request(4, 0), 24), Status::Ok);
    assert_eq!(clients.each_ref().map(Session::serial), [21, 22, 23, 24]);
    while store.system_state().phase != Phase::Rest {
        writer.complete_pending(false);
        for client in &mut clients {
            client.complete_pending(false);
        }
    }
    assert_eq!(variable::request(2, 0).read(&mut writer, 9).1, [88, 88]);
    assert_eq!(variable::request(3, 0).read(&mut writer, 10).1, [3, 9]);
    assert_eq!(
        writer.read(&mut variable::request(4, 0), 11),
        Status::NotFound
    );
    drop(clients);
    drop(writer);
    drop(store);

    let mut reopened = variable::store(&dir, false, false);
    reopened.recover(index, log).unwrap();
    for (key, guid) in (1..).zip(guids) {
        let (mut session, serial) = reopened.continue_session(guid).unwrap();
        assert_eq!(serial, 10 + key);
        let (status, value, _) = variable::request(key, 0).read(&mut session, serial + 1);
        assert_eq!((status, value), (Status::Ok, vec![88]));
    }
}

fn variable_recovery(mode: &str, large: bool, threads: u64, name: &str) {
    let dir = TestDirectory::new(name);
    let keys = 64;
    let length = if large { 1001 } else { 31 };
    let store = variable::store(&dir, false, false);
    if mode != "insert" {
        let mut session = store.start_session();
        for id in 0..keys * threads {
            let mut op = variable::request(id, length);
            op.data.fill(0);
            assert_eq!(session.upsert(&mut op, id), Status::Ok);
        }
    }
    let started = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    let (token, guids) = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for worker in 0..threads {
            let (store, started, stop) = (&store, &started, &stop);
            handles.push(scope.spawn(move || {
                let mut session = store.start_session();
                for serial in 1..=512 {
                    let key = if mode == "insert" {
                        (serial - 1) * threads + worker
                    } else {
                        worker * keys + (serial - 1) % keys
                    };
                    let mut op = variable::request(key, length + serial as usize % 17);
                    let status = if mode == "rmw" {
                        op.increment = 1;
                        op.suffix = vec![88; 8];
                        session.rmw(&mut op, serial)
                    } else {
                        op.data[..8].copy_from_slice(&serial.to_le_bytes());
                        session.upsert(&mut op, serial)
                    };
                    assert!(matches!(status, Status::Ok | Status::Pending));
                    if serial % 8 == 0 {
                        session.complete_pending(false);
                    }
                    if serial == 16 {
                        started.fetch_add(1, Ordering::SeqCst);
                    }
                }
                while !stop.load(Ordering::SeqCst) {
                    session.complete_pending(false);
                    std::thread::yield_now();
                }
                session.complete_pending(true);
                session.guid()
            }));
        }
        while started.load(Ordering::SeqCst) < threads as usize {
            std::thread::yield_now();
        }
        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != Phase::Rest {
            std::thread::yield_now();
        }
        stop.store(true, Ordering::SeqCst);
        (
            token,
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>(),
        )
    });
    drop(store);
    let mut store = variable::store(&dir, false, false);
    let info = store.recover(token, token).unwrap();
    let mut expected = std::collections::BTreeMap::new();
    for (worker, guid) in guids.into_iter().enumerate() {
        assert!(info.sessions.contains(&guid));
        let (session, serial) = store.continue_session(guid).unwrap();
        drop(session);
        assert!((16..=512).contains(&serial));
        if mode != "insert" {
            for id in 0..keys {
                expected.insert(worker as u64 * keys + id, (0u64, length));
            }
        }
        for i in 1..=serial {
            let key = if mode == "insert" {
                (i - 1) * threads + worker as u64
            } else {
                worker as u64 * keys + (i - 1) % keys
            };
            if mode == "rmw" {
                let value = expected.get_mut(&key).unwrap();
                value.0 += 1;
                value.1 += 8;
            } else {
                expected.insert(key, (i, length + i as usize % 17));
            }
        }
    }
    let mut session = store.start_session();
    for (serial, (key, (count, len))) in expected.into_iter().enumerate() {
        let (status, bytes, _) = variable::request(key, 0).read(&mut session, serial as u64);
        assert_eq!(status, Status::Ok, "key {key}");
        assert_eq!(
            u64::from_le_bytes(bytes[..8].try_into().unwrap()),
            count,
            "key {key}"
        );
        assert_eq!(bytes.len(), len, "key {key}");
    }
}
#[test]
fn recovery_serial_variable_length_keys() {
    variable_recovery("insert", false, 1, "recover-serial-var-key");
}
#[test]
fn recovery_concurrent_insert_small() {
    variable_recovery("insert", false, 4, "recover-insert-small");
}
#[test]
fn recovery_concurrent_insert_large() {
    variable_recovery("insert", true, 4, "recover-insert-large");
}
#[test]
fn recovery_concurrent_update_small() {
    variable_recovery("update", false, 4, "recover-update-small");
}
#[test]
fn recovery_concurrent_update_large() {
    variable_recovery("update", true, 4, "recover-update-large");
}
#[test]
fn recovery_concurrent_rmw_small() {
    variable_recovery("rmw", false, 4, "recover-rmw-small");
}
#[test]
fn recovery_concurrent_rmw_large() {
    variable_recovery("rmw", true, 4, "recover-rmw-large");
}

struct DirectTestDevice(device::FileDevice);

impl Device for DirectTestDevice {
    unsafe fn write_async(
        &self,
        offset: u64,
        data: *const u8,
        len: usize,
        done: device::WriteCallback,
    ) {
        // SAFETY: forwarded directly to the underlying `FileDevice` with identical invariants.
        unsafe { self.0.write_async(offset, data, len, done) }
    }

    fn read_async(&self, offset: u64, len: usize, done: device::ReadCallback) {
        self.0.read_async(offset, len, done)
    }

    fn sync(&self) -> std::io::Result<()> {
        self.0.sync()
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        self.0.truncate(offset, done)
    }

    fn try_complete(&self) -> bool {
        self.0.try_complete()
    }

    fn is_direct(&self) -> bool {
        true
    }
}

fn direct_rc_store(dir: &std::path::Path) -> Store {
    let inner = device::FileDevice::open(dir.join("log"), 30, 2).unwrap();
    let device = Arc::new(DirectTestDevice(inner));
    Store::with_device(
        StoreConfig {
            index_buckets: 64,
            filepath: None,
            device: rasterkv::DeviceOptions {
                pre_allocate: true,
                ..Default::default()
            },
            read_cache: Some(ReadCacheConfig {
                pre_allocate: true,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
            }),
            auto_compaction: None,
            log_size_budget: 0,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            checkpoint_dir: Some(dir.join("checkpoints")),
            ..StoreConfig::default()
        },
        device,
    )
}

#[test]
#[cfg(not(miri))]
fn direct_checkpoint_reports_index_creation_and_publication_failures() {
    use std::fs;
    use std::sync::mpsc;
    let dir = temp_dir("direct-checkpoint-errors");
    let dirs = CheckpointDirs {
        root: dir.join("checkpoints"),
    };
    let store = direct_rc_store(&dir);
    let mut session = store.start_session();
    assert_eq!(session.rmw(&mut Incr { key: 7 }, 17), Status::Ok);
    let prior = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending(true));
    for blocked in [Some("ht.dat"), Some("ofb.dat"), None] {
        let (tx, rx) = mpsc::channel();
        let index = tx.clone();
        let token = store
            .checkpoint(
                Some(Box::new(move |status| index.send((status, None)).unwrap())),
                Some(Arc::new(move |status, serial| {
                    tx.send((status, Some(serial))).unwrap()
                })),
            )
            .unwrap();
        let path = dirs.index(token);
        if let Some(file) = blocked {
            fs::create_dir(path.join(file)).unwrap();
        } else {
            session.refresh();
            assert_eq!(store.system_state().phase, Phase::IndexCheckpoint);
            assert!(path.join("ht.dat").is_file());
            fs::rename(path, dir.join("unpublished")).unwrap();
        }
        assert!(session.complete_pending(true));
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [(Status::IoError, None), (Status::IoError, Some(17))]
        );
        assert!(!dirs.index(token).exists() && !dirs.log(token).exists());
        assert!(dirs.index(prior).join("info.dat").is_file());
        assert!(dirs.log(prior).join("info.dat").is_file());
    }
    let retry = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending(true));
    let guid = session.guid();
    drop(session);
    drop(store);
    let mut restored = direct_rc_store(&dir);
    restored.recover(retry, retry).unwrap();
    let (session, serial) = restored.continue_session(guid).unwrap();
    assert_eq!(serial, 17);
    drop(session);
    drop(restored);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn direct_checkpoint_round_trip_with_overflow_and_read_cache() {
    let dir = temp_dir("ckpt-direct-rc");
    const KEYS: u64 = 600;
    let token = {
        let store = direct_rc_store(&dir);
        let mut session = store.start_session();
        for key in 0..KEYS {
            let status = session.rmw(&mut Incr { key }, key + 1);
            assert!(matches!(status, Status::Ok | Status::Pending), "{status:?}");
            if key % 32 == 0 {
                session.complete_pending(false);
            }
        }
        assert!(session.complete_pending(true));

        // Read cold keys into the read cache so index entries carry read-cache addresses.
        let cells: Vec<_> = (0..200)
            .map(|_| std::rc::Rc::new(std::cell::Cell::new(None)))
            .collect();
        for (i, cell) in cells.iter().enumerate() {
            let key = i as u64;
            let status = session.read(
                &mut Get {
                    key,
                    out: cell.clone(),
                },
                KEYS + key + 1,
            );
            assert!(matches!(status, Status::Ok | Status::Pending), "{status:?}");
            if i % 32 == 0 {
                session.complete_pending(false);
            }
        }
        assert!(session.complete_pending(true));
        assert!(cells.iter().all(|c| c.get() == Some(1)));

        let token = store.checkpoint(None, None).expect("checkpoint starts");
        while store.system_state().phase != Phase::Rest {
            session.complete_pending(false);
            std::thread::yield_now();
        }
        assert!(session.complete_pending(true));
        token
    };

    let mut recovered = direct_rc_store(&dir);
    recovered.recover(token, token).expect("recovery succeeds");
    let values = read_all(&recovered, KEYS);
    assert_eq!(values, vec![1u64; KEYS as usize]);
    drop(recovered);
    std::fs::remove_dir_all(dir).unwrap();
}

#[derive(Clone)]
struct SyncOp {
    key: u64,
    value: u64,
}
impl SyncOp {
    fn new(key: u64, value: u64) -> Self {
        Self { key, value }
    }
}
// SAFETY: fixed-size u64 key.
unsafe impl KeyContext<u64> for SyncOp {
    fn key(&self) -> &u64 {
        &self.key
    }
}
impl ReadContext<u64, AtomicU64> for SyncOp {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Relaxed);
    }
}
// SAFETY: fixed-size AtomicU64 value with atomic in-place store.
unsafe impl UpsertContext<u64, AtomicU64> for SyncOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

struct SyncTrackingDevice {
    inner: device::FileDevice,
    max_written_end: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    fail_write: Arc<AtomicBool>,
    fail_sync: Arc<AtomicBool>,
    log_info_path: Arc<Mutex<Option<std::path::PathBuf>>>,
    session_file_path: Arc<Mutex<Option<std::path::PathBuf>>>,
    saw_info_before_sync: Arc<AtomicBool>,
    saw_session_during_sync: Arc<AtomicBool>,
    max_written_at_sync: Arc<AtomicU64>,
}

impl SyncTrackingDevice {
    fn new(log_dir: std::path::PathBuf) -> Self {
        Self {
            inner: device::FileDevice::open(log_dir, 30, 2).unwrap(),
            max_written_end: Arc::new(AtomicU64::new(0)),
            syncs: Arc::new(AtomicU64::new(0)),
            fail_write: Arc::new(AtomicBool::new(false)),
            fail_sync: Arc::new(AtomicBool::new(false)),
            log_info_path: Arc::new(Mutex::new(None)),
            session_file_path: Arc::new(Mutex::new(None)),
            saw_info_before_sync: Arc::new(AtomicBool::new(false)),
            saw_session_during_sync: Arc::new(AtomicBool::new(false)),
            max_written_at_sync: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl Device for SyncTrackingDevice {
    unsafe fn write_async(
        &self,
        offset: u64,
        data: *const u8,
        len: usize,
        done: device::WriteCallback,
    ) {
        if self.fail_write.load(Ordering::SeqCst) {
            done(Err(std::io::Error::other("injected write failure")));
            return;
        }
        let max_written = self.max_written_end.clone();
        let end = offset + len as u64;
        // SAFETY: forwarded directly to `FileDevice` with identical buffer invariants.
        unsafe {
            self.inner.write_async(
                offset,
                data,
                len,
                Box::new(move |res| {
                    if res.is_ok() {
                        max_written.fetch_max(end, Ordering::SeqCst);
                    }
                    done(res);
                }),
            );
        }
    }

    fn read_async(&self, offset: u64, len: usize, done: device::ReadCallback) {
        self.inner.read_async(offset, len, done);
    }

    fn sync(&self) -> std::io::Result<()> {
        self.max_written_at_sync.store(
            self.max_written_end.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        if let Some(info) = self.log_info_path.lock().unwrap().as_ref()
            && info.exists()
        {
            self.saw_info_before_sync.store(true, Ordering::SeqCst);
        }
        if let Some(sess) = self.session_file_path.lock().unwrap().as_ref()
            && sess.exists()
        {
            self.saw_session_during_sync.store(true, Ordering::SeqCst);
        }
        self.syncs.fetch_add(1, Ordering::SeqCst);
        if self.fail_sync.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("injected sync failure"));
        }
        self.inner.sync()
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        self.inner.truncate(offset, done);
    }

    fn try_complete(&self) -> bool {
        self.inner.try_complete()
    }
}

#[test]
fn checkpoint_syncs_log_before_publishing_info_dat_and_rejects_sync_failure() {
    let dir = temp_dir("sync-order");
    let ckpt_dir = dir.join("checkpoints");
    let dev = Arc::new(SyncTrackingDevice::new(dir.join("log")));
    let store = Store::with_device(
        StoreConfig {
            index_buckets: 64,
            checkpoint_dir: Some(ckpt_dir.clone()),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        dev.clone(),
    );
    let mut session = store.start_session();
    for k in 0..50u64 {
        let mut op = SyncOp::new(k, k + 1);
        assert_eq!(session.upsert(&mut op, k + 1), Status::Ok);
    }

    // 1) Successful checkpoint must flush log, persist session, call sync(), and ONLY THEN
    //    publish `cpr-checkpoints/<token>/info.dat` before invoking `LogCallback(Status::Ok)`.
    let cb_status = Arc::new(Mutex::new(None));
    let cb_info_existed = Arc::new(AtomicBool::new(false));
    let cb_syncs = Arc::new(AtomicU64::new(0));
    let token_slot = Arc::new(Mutex::new(None::<Guid>));
    let cb_status_c = cb_status.clone();
    let cb_info_c = cb_info_existed.clone();
    let cb_syncs_c = cb_syncs.clone();
    let token_slot_c = token_slot.clone();
    let ckpt_dir_c = ckpt_dir.clone();
    let syncs_c = dev.syncs.clone();

    let token = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *cb_status_c.lock().unwrap() = Some(status);
                cb_syncs_c.store(syncs_c.load(Ordering::SeqCst), Ordering::SeqCst);
                if let Some(tok) = *token_slot_c.lock().unwrap() {
                    let info = ckpt_dir_c
                        .join("cpr-checkpoints")
                        .join(tok.to_string())
                        .join("info.dat");
                    cb_info_c.store(info.exists(), Ordering::SeqCst);
                }
            })),
        )
        .unwrap();
    *token_slot.lock().unwrap() = Some(token);
    let log_dir = ckpt_dir.join("cpr-checkpoints").join(token.to_string());
    *dev.log_info_path.lock().unwrap() = Some(log_dir.join("info.dat"));
    *dev.session_file_path.lock().unwrap() = Some(log_dir.join(format!("{}.dat", session.guid())));

    let expected_end_offset = store.log_device_offset(store.tail_address());
    while store.system_state().phase != Phase::Rest {
        session.complete_pending(false);
    }
    assert_eq!(*cb_status.lock().unwrap(), Some(Status::Ok));
    assert!(
        dev.max_written_at_sync.load(Ordering::SeqCst) >= expected_end_offset,
        "all hybrid log bytes up to final_address must be written before device.sync()"
    );
    assert!(
        !dev.saw_info_before_sync.load(Ordering::SeqCst),
        "info.dat must not exist before device.sync() completes"
    );
    assert!(
        dev.saw_session_during_sync.load(Ordering::SeqCst),
        "session record must be persisted before commit"
    );
    assert!(cb_syncs.load(Ordering::SeqCst) >= 1);
    assert!(
        cb_info_existed.load(Ordering::SeqCst),
        "info.dat must exist before LogCallback fires"
    );

    // 2) Injecting a sync() failure must report Status::IoError and NEVER publish info.dat.
    dev.fail_sync.store(true, Ordering::SeqCst);
    let fail_status = Arc::new(Mutex::new(None));
    let fail_status_c = fail_status.clone();
    let fail_token = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *fail_status_c.lock().unwrap() = Some(status);
            })),
        )
        .unwrap();
    let fail_info = ckpt_dir
        .join("cpr-checkpoints")
        .join(fail_token.to_string())
        .join("info.dat");
    *dev.log_info_path.lock().unwrap() = Some(fail_info.clone());
    while store.system_state().phase != Phase::Rest {
        session.complete_pending(false);
    }
    assert_eq!(*fail_status.lock().unwrap(), Some(Status::IoError));
    assert!(
        !fail_info.exists(),
        "info.dat must never be committed when device.sync() fails"
    );

    // 3) Injecting a log-flush write failure must report Status::IoError and NEVER publish info.dat.
    dev.fail_sync.store(false, Ordering::SeqCst);
    dev.fail_write.store(true, Ordering::SeqCst);
    let mut extra = SyncOp::new(999, 1000);
    assert_eq!(session.upsert(&mut extra, 51), Status::Ok);
    let flush_fail_status = Arc::new(Mutex::new(None));
    let flush_fail_c = flush_fail_status.clone();
    let flush_fail_token = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *flush_fail_c.lock().unwrap() = Some(status);
            })),
        )
        .unwrap();
    let flush_fail_info = ckpt_dir
        .join("cpr-checkpoints")
        .join(flush_fail_token.to_string())
        .join("info.dat");
    while store.system_state().phase != Phase::Rest {
        session.complete_pending(false);
    }
    assert_eq!(*flush_fail_status.lock().unwrap(), Some(Status::IoError));
    assert!(
        !flush_fail_info.exists(),
        "info.dat must never be committed when hybrid log flush fails"
    );

    drop(session);
    drop(store);

    // 4) Reopen & recover the first checkpoint.
    let dev2 = Arc::new(SyncTrackingDevice::new(dir.join("log")));
    let mut reopened = Store::with_device(
        StoreConfig {
            index_buckets: 64,
            checkpoint_dir: Some(ckpt_dir.clone()),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        dev2.clone(),
    );
    reopened.recover(token, token).unwrap();
    let mut rs = reopened.start_session();
    let mut r = SyncOp::new(42, 0);
    assert_eq!(rs.read(&mut r, 1), Status::Ok);
    assert_eq!(r.value, 43);
    drop(rs);
    drop(reopened);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn recovery_page_invalidation_syncs_device() {
    let dir = temp_dir("recover-inval-sync");
    let ckpt_dir = dir.join("checkpoints");
    let log_dir = dir.join("log");
    let token = {
        let store = Store::open(StoreConfig {
            index_buckets: 64,
            filepath: Some(log_dir.clone()),
            checkpoint_dir: Some(ckpt_dir.clone()),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        })
        .unwrap();
        let mut s1 = store.start_session();
        let mut s2 = store.start_session();
        let mut op = SyncOp::new(1, 10);
        assert_eq!(s1.upsert(&mut op, 1), Status::Ok);
        let token = store.checkpoint(None, None).unwrap();
        while store.system_state().phase != Phase::InProgress {
            s1.refresh();
            s2.refresh();
        }
        s1.refresh();
        // Write a v+1 record inside [start, end) so recovery must invalidate it on disk.
        let mut op_next = SyncOp::new(1, 99);
        assert_eq!(s1.upsert(&mut op_next, 2), Status::Ok);
        while store.system_state().phase != Phase::Rest {
            s1.complete_pending(false);
            s2.complete_pending(false);
        }
        token
    };

    let dev = Arc::new(SyncTrackingDevice::new(log_dir));
    let mut reopened = Store::with_device(
        StoreConfig {
            index_buckets: 64,
            checkpoint_dir: Some(ckpt_dir),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        dev.clone(),
    );
    reopened.recover(token, token).unwrap();
    assert!(
        dev.syncs.load(Ordering::SeqCst) >= 1,
        "recover_page must sync invalidated pages to the device"
    );
    let mut s = reopened.start_session();
    let mut r = SyncOp::new(1, 0);
    assert_eq!(s.read(&mut r, 1), Status::Ok);
    assert_eq!(r.value, 10);
    drop(s);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}
