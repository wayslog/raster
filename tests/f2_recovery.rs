mod common;

use common::varlen::{TestDirectory, VarKey, VarRequest, VarValue};
use rasterkv::{F2Config, F2Kv, F2Session, LogConfig, ReadContext, Status};

type Store = F2Kv<VarKey, VarValue>;

fn config(dir: &TestDirectory) -> F2Config {
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    F2Config {
        hot_index_buckets: 256,
        cold_index_buckets: 256,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        ..F2Config::new(&dir.0)
    }
}

fn read(session: &mut F2Session<'_, VarKey, VarValue>, key: u64, serial: u64) -> (Status, Vec<u8>) {
    let mut request = VarRequest::<false>::new(key, 73, 0);
    let status = session.read(&mut request, serial);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
    } else {
        ReadContext::on_complete(&mut request, status);
    }
    request.out.borrow_mut().take().unwrap()
}

#[test]
fn joint_checkpoint_reopens_migrated_data_and_user_session_prefix() {
    let dir = TestDirectory::new("f2-recovery");
    let config = config(&dir);
    let mut store = Store::open(config.clone()).unwrap();
    let guid = {
        let mut session = store.try_start_session().unwrap();
        for key in 0..96 {
            let mut request = VarRequest::<false>::new(key, 73, 400);
            request.data.fill(key as u8);
            assert_eq!(session.upsert(&mut request, key + 1), Status::Ok);
        }
        session.guid()
    };
    let until = store.hot_compaction_limit();
    assert_eq!(store.compact_hot(until, 2).unwrap().begin_address, until);
    let deleter = {
        let mut session = store.try_start_session().unwrap();
        assert_eq!(
            session.delete(&VarRequest::<false>::new(1, 73, 0), 8),
            Status::Ok
        );
        session.guid()
    };
    let token = store.checkpoint().unwrap();
    drop(store);

    let mut reopened = Store::open(config.clone()).unwrap();
    assert!(reopened.try_start_session().is_none());
    assert_eq!(reopened.latest_checkpoint(), Ok(token));
    let sessions = reopened.recover(token).unwrap();
    assert_eq!(sessions.len(), 2);
    assert!(sessions.contains(&guid));
    assert!(sessions.contains(&deleter));
    {
        let (mut session, serial) = reopened.continue_session(guid).unwrap();
        assert_eq!(serial, 96);
        assert!(reopened.continue_session(guid).is_none());
        assert_eq!(read(&mut session, 0, 97), (Status::Ok, vec![0; 400]));
        assert_eq!(read(&mut session, 1, 98), (Status::NotFound, vec![]));
        let mut replacement = VarRequest::<false>::new(0, 73, 20);
        replacement.data.fill(42);
        assert_eq!(session.upsert(&mut replacement, 99), Status::Ok);
    }
    let newest = reopened.checkpoint().unwrap();
    drop(reopened);

    let mut previous = Store::open(config).unwrap();
    assert_eq!(previous.latest_checkpoint(), Ok(newest));
    previous.recover(token).unwrap();
    assert_eq!(previous.latest_checkpoint(), Ok(token));
    let (mut session, serial) = previous.continue_session(guid).unwrap();
    assert_eq!(serial, 96);
    assert_eq!(read(&mut session, 0, 97), (Status::Ok, vec![0; 400]));
}

#[test]
fn migration_and_failed_checkpoint_report_separate_results() {
    let dir = TestDirectory::new("f2-catalog-write-failure");
    let config = config(&dir);
    let mut store = Store::open(config.clone()).unwrap();
    let key = 0;
    let mut request = VarRequest::<false>::new(key, 73, 24);
    request.data.fill(17);
    {
        let mut session = store.try_start_session().unwrap();
        assert_eq!(session.upsert(&mut request, 1), Status::Ok);
    }
    let published = store.checkpoint().unwrap();
    {
        let mut session = store.try_start_session().unwrap();
        request.data.fill(18);
        assert_eq!(session.upsert(&mut request, 2), Status::Ok);
        for key in 1..96 {
            let mut filler = VarRequest::<false>::new(key, 73, 400);
            assert_eq!(session.upsert(&mut filler, key + 2), Status::Ok);
        }
    }
    std::fs::create_dir(dir.0.join("f2-checkpoints.tmp")).unwrap();
    let cutoff = store.hot_compaction_limit();
    assert!(cutoff.page() > 0);
    let result = store.compact_hot_with_checkpoint(cutoff, 2).unwrap();
    assert_eq!(result.begin_address, cutoff);
    assert_eq!(result.checkpoint, Some(Err(Status::IoError)));
    assert_eq!(store.latest_checkpoint(), Ok(published));
    {
        let mut session = store.try_start_session().unwrap();
        assert_eq!(read(&mut session, key, 1), (Status::Ok, vec![18; 24]));
    }
    drop(store);

    let mut reopened = Store::open(config).unwrap();
    reopened.recover(published).unwrap();
    let mut session = reopened.try_start_session().unwrap();
    assert_eq!(read(&mut session, key, 1), (Status::Ok, vec![17; 24]));
}

#[test]
fn prepare_cold_rmw_is_recovered_before_a_conflicting_new_version_write() {
    use rasterkv::{F2CheckpointPhase, Phase};
    use std::time::{Duration, Instant};

    let dir = TestDirectory::new("f2-prepare-cold-rmw");
    let mut config = config(&dir);
    config.cold_index_log.memory_pages = 64;
    let store = Store::open(config.clone()).unwrap();
    {
        let mut seed = store.start_session();
        for key in 0..96 {
            let mut request = VarRequest::new(key, 73, 400);
            request.data.fill(key as u8);
            assert_eq!(seed.upsert(&mut request, key + 1), Status::Ok);
        }
    }
    let cutoff = store.hot_compaction_limit();
    assert_eq!(store.compact_hot(cutoff, 1).unwrap().begin_address, cutoff);
    assert!(store.cold_compaction_limit().page() > 0);
    let mut old = store.start_session();
    let mut new = store.start_session();
    let old_guid = old.guid();
    let new_guid = new.guid();
    let deadline = Instant::now() + Duration::from_secs(10);
    let token = store.checkpoint_async(false, None).unwrap();
    let phase = || store.hot_store().system_state().phase;
    while phase() != Phase::PrepIndexCheckpoint {
        assert!(Instant::now() < deadline, "{:?}", phase());
        std::thread::yield_now();
    }
    new.refresh();
    while phase() != Phase::Prepare {
        old.refresh();
        assert!(Instant::now() < deadline, "{:?}", phase());
        std::thread::yield_now();
    }
    old.refresh();
    assert!(store.checkpoint_pending_sessions().contains(&new_guid));
    let mut missing = VarRequest::new(1234, 73, 0);
    missing.suffix.push(15);
    assert_eq!(old.rmw(&mut missing, 1), Status::Ok);
    let mut promote = VarRequest::new(1, 73, 0);
    promote.suffix.push(17);
    assert_eq!(old.rmw(&mut promote, 2), Status::Pending);
    while phase() == Phase::Prepare {
        new.refresh();
        assert!(Instant::now() < deadline);
    }
    new.refresh();
    let mut replacement = VarRequest::new(1, 73, 12);
    replacement.data.fill(27);
    assert_eq!(new.upsert(&mut replacement, 1), Status::Pending);
    assert!(!new.complete_pending(false));
    let mut newer = VarRequest::new(1234, 73, 1);
    newer.data.fill(21);
    assert_eq!(new.upsert(&mut newer, 2), Status::Ok);
    assert_eq!(old.rmw(&mut missing, 3), Status::Ok);
    while store.checkpoint_phase() != F2CheckpointPhase::ColdStoreCheckpoint {
        old.complete_pending(false);
        new.complete_pending(false);
        assert!(Instant::now() < deadline, "{:?}", phase());
        std::thread::yield_now();
    }
    let pending = store.checkpoint_pending_sessions();
    assert!(pending.contains(&old_guid) && pending.contains(&new_guid));
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        old.complete_pending(false);
        new.complete_pending(false);
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert_eq!(promote.out.borrow_mut().take(), Some((Status::Ok, vec![])));
    assert_eq!(read(&mut new, 1, 3), (Status::Ok, vec![27; 12]));
    assert_eq!(read(&mut old, 1234, 4), (Status::Ok, vec![21, 15]));
    drop((old, new));
    drop(store);

    let mut reopened = Store::open(config).unwrap();
    reopened.recover(token).unwrap();
    let (mut old, serial) = reopened.continue_session(old_guid).unwrap();
    assert_eq!(serial, 2);
    assert_eq!(reopened.continue_session(new_guid).unwrap().1, 0);
    let mut expected = vec![1; 400];
    expected.push(17);
    assert_eq!(read(&mut old, 1, 3), (Status::Ok, expected));
    assert_eq!(read(&mut old, 1234, 4), (Status::Ok, vec![15]));
}

#[test]
fn failed_async_catalog_publication_removes_every_component_and_allows_retry() {
    use rasterkv::F2CheckpointPhase;
    use std::fs;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let dir = TestDirectory::new("f2-async-catalog-failure");
    let config = config(&dir);
    let mut store = Store::open(config.clone()).unwrap();
    let previous = store.checkpoint().unwrap();
    let catalog = dir.0.join("f2-checkpoints");
    let temporary = catalog.with_extension("tmp");
    let original = fs::read(&catalog).unwrap();
    let mut session = store.start_session();
    let guid = session.guid();
    let mut request = VarRequest::<false>::new(9, 73, 32);
    request.data.fill(91);
    assert_eq!(session.upsert(&mut request, 17), Status::Ok);
    let wait = Some(Duration::from_secs(10));
    for expected in [Status::IoError, Status::Corruption] {
        if expected == Status::IoError {
            fs::create_dir(&temporary).unwrap();
        } else {
            fs::write(&catalog, b"truncated").unwrap();
        }
        let events = Arc::new(Mutex::new(Vec::new()));
        let callback = events.clone();
        let token = store
            .checkpoint_async(
                false,
                Some(Arc::new(move |status, serial| {
                    callback.lock().unwrap().push((status, serial));
                })),
            )
            .unwrap();
        assert!(session.complete_pending_wait(wait));
        assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
        assert_eq!(*events.lock().unwrap(), [(expected, 17)]);
        assert!(store.checkpoint_pending_sessions().is_empty());
        for component in ["hot", "cold", "cold/cold-index"] {
            for parent in ["index-checkpoints", "cpr-checkpoints"] {
                let path = dir.0.join(component).join(parent);
                assert!(!path.join(token.to_string()).exists(), "{path:?}");
                assert_eq!(fs::read_dir(&path).unwrap().count(), 1, "{path:?}");
            }
        }
        if expected == Status::IoError {
            assert_eq!(fs::read(&catalog).unwrap(), original);
            fs::remove_dir(&temporary).unwrap();
        } else {
            assert_eq!(store.latest_checkpoint(), Err(Status::Corruption));
            fs::write(&catalog, &original).unwrap();
        }
        assert_eq!(store.latest_checkpoint(), Ok(previous));
    }
    let retry = store.checkpoint_async(false, None).unwrap();
    assert!(session.complete_pending_wait(wait));
    assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
    drop(session);
    store.wait_for_checkpoint().unwrap();
    drop(store);

    let mut reopened = Store::open(config).unwrap();
    assert_eq!(reopened.latest_checkpoint(), Ok(retry));
    assert_eq!(reopened.checkpoint(), Err(Status::Aborted));
    assert!(matches!(
        reopened.try_start_session_with_guid_timeout(guid, Duration::ZERO),
        Err(Status::Aborted)
    ));
    assert!(matches!(
        reopened.compact_hot(reopened.hot_compaction_limit(), 1),
        Err(Status::Aborted)
    ));
    assert!(matches!(
        reopened.compact_cold(reopened.cold_compaction_limit(), 1),
        Err(Status::Aborted)
    ));
    reopened.recover(retry).unwrap();
    let (mut session, serial) = reopened.continue_session(guid).unwrap();
    assert_eq!(serial, 17);
    assert!(matches!(
        reopened.try_start_session_with_guid_timeout(guid, Duration::ZERO),
        Err(Status::Aborted)
    ));
    assert_eq!(read(&mut session, 9, 18), (Status::Ok, vec![91; 32]));
}

#[test]
fn multi_generation_checkpoints_remove_retired_dirs_and_bound_catalog_size() {
    let dir = TestDirectory::new("f2-reclaim-catalog");
    let config = config(&dir);
    let mut store = Store::open(config.clone()).unwrap();

    let count_dirs = |relative: &str| -> usize {
        std::fs::read_dir(dir.0.join(relative))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|t| t.is_dir()))
            .count()
    };

    // Publish 5 generations with distinct sessions per generation; catalog size
    // and checkpoint directory count must remain bounded to at most 2 generations.
    let mut catalog_sizes = Vec::new();
    for generation in 0..5u64 {
        for s in 0..4u64 {
            let mut session = store.try_start_session().unwrap();
            let mut req = VarRequest::<false>::new(generation * 10 + s, 73, 32);
            req.data.fill((generation + s) as u8);
            assert_eq!(session.upsert(&mut req, s + 1), Status::Ok);
        }
        let _ = store.checkpoint().unwrap();
        catalog_sizes.push(
            std::fs::metadata(dir.0.join("f2-checkpoints"))
                .unwrap()
                .len(),
        );
    }
    assert_eq!(
        catalog_sizes[4], catalog_sizes[1],
        "catalog must not accumulate sessions across generations"
    );
    for relative in [
        "hot/index-checkpoints",
        "hot/cpr-checkpoints",
        "cold/index-checkpoints",
        "cold/cpr-checkpoints",
        "cold/cold-index/index-checkpoints",
        "cold/cold-index/cpr-checkpoints",
    ] {
        assert_eq!(
            count_dirs(relative),
            2,
            "{relative} must retain only current and previous generations"
        );
    }

    // Intra-generation burst of 1200 ephemeral sessions must be capped at 1024.
    let mut recent = Vec::new();
    for i in 0..1200u64 {
        let mut session = store.try_start_session().unwrap();
        let mut req = VarRequest::<false>::new(1000 + (i % 16), 73, 16);
        req.data.fill(i as u8);
        assert_eq!(session.upsert(&mut req, i + 1), Status::Ok);
        if i >= 1190 {
            recent.push((session.guid(), i + 1));
        }
    }
    let burst_token = store.checkpoint().unwrap();
    drop(store);

    let mut reopened = Store::open(config).unwrap();
    let recovered = reopened.recover(burst_token).unwrap();
    assert_eq!(recovered.len(), 1024);
    for (guid, expected_serial) in recent {
        let (_session, serial) = reopened.continue_session(guid).unwrap();
        assert_eq!(serial, expected_serial);
    }
}

fn run_multi_worker_recovery(workers: usize, hot_read_cache: bool, auto_compaction: bool) {
    use rasterkv::{AutoCompactionConfig, Guid, ReadCacheConfig};
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    let label = format!("f2-mw-rec-{workers}-rc{hot_read_cache}-ac{auto_compaction}");
    let dir = TestDirectory::new(&label);
    let mut cfg = config(&dir);
    if hot_read_cache {
        cfg.hot_read_cache = Some(ReadCacheConfig {
            pre_allocate: false,
            log: cfg.hot_log,
        });
    }
    if auto_compaction {
        let policy = AutoCompactionConfig {
            check_interval: Duration::from_millis(5),
            threads: 2,
            ..AutoCompactionConfig::with_budget(16 << 10)
        };
        cfg.hot_compaction = Some(policy);
        cfg.cold_compaction = Some(policy);
    }

    let mut store = Arc::new(Store::open(cfg.clone()).unwrap());
    let compactor = auto_compaction.then(|| store.spawn_configured_compaction().unwrap());
    let barrier = Barrier::new(workers);
    let worker_sessions: Vec<(Guid, u64)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut session = store.try_start_session().unwrap();
                    let guid = session.guid();
                    let base = (worker as u64) * 32;
                    let mut serial = 0u64;
                    barrier.wait();
                    for offset in 0..24u64 {
                        let key = base + offset;
                        serial += 1;
                        let mut req = VarRequest::<false>::new(key, 73, 400);
                        req.data.fill((key as u8).wrapping_add(1));
                        req.data[..8].copy_from_slice(&0u64.to_le_bytes());
                        assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                    }
                    for offset in 16..20u64 {
                        let key = base + offset;
                        serial += 1;
                        let mut req = VarRequest::<false>::new(key, 73, 0);
                        req.increment = (worker as u64) + 3;
                        let status = session.rmw(&mut req, serial);
                        if status == Status::Pending {
                            assert!(session.complete_pending(true));
                            assert_eq!(req.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                        } else {
                            assert_eq!(status, Status::Ok);
                        }
                    }
                    for offset in 20..24u64 {
                        let key = base + offset;
                        serial += 1;
                        let req = VarRequest::<false>::new(key, 73, 0);
                        assert_eq!(session.delete(&req, serial), Status::Ok);
                    }
                    assert!(session.complete_pending(true));
                    (guid, serial)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    drop(compactor);

    let store_mut = Arc::get_mut(&mut store).expect("exclusive access after workers and compactor");
    let cutoff = store_mut.hot_compaction_limit();
    if cutoff.page() > 0 {
        assert_eq!(
            store_mut.compact_hot(cutoff, 2).unwrap().begin_address,
            cutoff
        );
    }
    let token1 = store_mut.checkpoint().unwrap();
    drop(store);

    let mut reopened = Arc::new(Store::open(cfg.clone()).unwrap());
    assert!(reopened.try_start_session().is_none());
    assert_eq!(reopened.latest_checkpoint(), Ok(token1));
    let recovered = Arc::get_mut(&mut reopened)
        .unwrap()
        .recover(token1)
        .unwrap();
    assert_eq!(recovered.len(), workers);
    for (guid, _) in &worker_sessions {
        assert!(recovered.contains(guid));
    }

    std::thread::scope(|scope| {
        for (worker, &(guid, expected_serial)) in worker_sessions.iter().enumerate() {
            let reopened = &reopened;
            scope.spawn(move || {
                let (mut session, serial) = reopened.continue_session(guid).unwrap();
                assert_eq!(serial, expected_serial);
                let base = (worker as u64) * 32;
                let mut cur = serial;
                for offset in 0..16u64 {
                    let key = base + offset;
                    cur += 1;
                    let mut expected = vec![(key as u8).wrapping_add(1); 400];
                    expected[..8].copy_from_slice(&0u64.to_le_bytes());
                    assert_eq!(read(&mut session, key, cur), (Status::Ok, expected));
                }
                for offset in 16..20u64 {
                    let key = base + offset;
                    cur += 1;
                    let (status, data) = read(&mut session, key, cur);
                    assert_eq!(status, Status::Ok);
                    assert_eq!(
                        u64::from_le_bytes(data[..8].try_into().unwrap()),
                        (worker as u64) + 3
                    );
                }
                for offset in 20..24u64 {
                    cur += 1;
                    assert_eq!(
                        read(&mut session, base + offset, cur),
                        (Status::NotFound, vec![])
                    );
                }
                for offset in 0..4u64 {
                    cur += 1;
                    let mut req = VarRequest::<false>::new(base + offset, 73, 32);
                    req.data.fill(99);
                    assert_eq!(session.upsert(&mut req, cur), Status::Ok);
                }
            });
        }
    });
    let token2 = Arc::get_mut(&mut reopened).unwrap().checkpoint().unwrap();
    drop(reopened);

    let mut rollback = Store::open(cfg).unwrap();
    assert_eq!(rollback.latest_checkpoint(), Ok(token2));
    rollback.recover(token1).unwrap();
    assert_eq!(rollback.latest_checkpoint(), Ok(token1));
    for (worker, &(guid, expected_serial)) in worker_sessions.iter().enumerate() {
        let (mut session, serial) = rollback.continue_session(guid).unwrap();
        assert_eq!(serial, expected_serial);
        let base = (worker as u64) * 32;
        let mut expected = vec![(base as u8).wrapping_add(1); 400];
        expected[..8].copy_from_slice(&0u64.to_le_bytes());
        assert_eq!(read(&mut session, base, serial + 1), (Status::Ok, expected));
    }
}

#[test]
fn multi_worker_recovery_matrix() {
    for workers in [2, 4] {
        for hot_read_cache in [false, true] {
            for auto_compaction in [false, true] {
                run_multi_worker_recovery(workers, hot_read_cache, auto_compaction);
            }
        }
    }
}

fn run_concurrent_f2_recovery(
    workers: usize,
    hot_read_cache: bool,
    auto_compaction: bool,
    lazy: bool,
) {
    use rasterkv::{AutoCompactionConfig, F2CheckpointPhase, Guid, LogCallback, ReadCacheConfig};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::time::Duration;

    let label = format!("f2-conc-{workers}-rc{hot_read_cache}-ac{auto_compaction}-lazy{lazy}");
    let dir = TestDirectory::new(&label);
    let mut cfg = config(&dir);
    if hot_read_cache {
        cfg.hot_read_cache = Some(ReadCacheConfig {
            pre_allocate: false,
            log: cfg.hot_log,
        });
    }
    if auto_compaction {
        let policy = AutoCompactionConfig {
            check_interval: Duration::from_millis(5),
            threads: 2,
            ..AutoCompactionConfig::with_budget(16 << 10)
        };
        cfg.hot_compaction = Some(policy);
        cfg.cold_compaction = Some(policy);
    }

    let store = Arc::new(Store::open(cfg.clone()).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let ckpt_started = Arc::new(AtomicBool::new(false));
    let ready_for_ckpt = Arc::new(Barrier::new(workers + 1));

    type CallbackMap = Arc<Mutex<HashMap<std::thread::ThreadId, Vec<(Status, u64)>>>>;
    // Record per-session persistence callback results keyed by thread ID.
    let cb_records: CallbackMap = Arc::default();
    let cb_map = cb_records.clone();
    let log_cb: LogCallback = Arc::new(move |status, psn| {
        cb_map
            .lock()
            .unwrap()
            .entry(std::thread::current().id())
            .or_default()
            .push((status, psn));
    });

    // Each worker owns a disjoint key partition `[base, base + 40)`:
    // - Each serial writes deterministic state (upsert / RMW / delete) so we can
    //   reconstruct the EXACT expected value at any persisted serial number `psn`.
    #[derive(Clone)]
    struct ExpectedState {
        // key -> Option<(val_byte, rmw_sum)>
        entries: HashMap<u64, Option<(u8, u64)>>,
    }
    type WorkerSnapshot = (Guid, std::thread::ThreadId, Vec<(u64, ExpectedState)>);

    let worker_results: Vec<WorkerSnapshot> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for worker in 0..workers {
            let store = &store;
            let stop = &stop;
            let ckpt_started = &ckpt_started;
            let ready_for_ckpt = &ready_for_ckpt;
            handles.push(scope.spawn(move || {
                let tid = std::thread::current().id();
                let mut session = store.try_start_session().unwrap();
                let guid = session.guid();
                let base = (worker as u64) * 64;
                let mut model: HashMap<u64, Option<(u8, u64)>> = HashMap::new();
                let mut snapshots: Vec<(u64, ExpectedState)> = Vec::new();
                let mut serial = 0u64;

                // Phase A: seed keys before checkpoint so some migrate to cold.
                for offset in 0..32u64 {
                    let key = base + offset;
                    serial += 1;
                    let fill = ((worker as u8).wrapping_mul(17)).wrapping_add(offset as u8 + 1);
                    let mut req = VarRequest::<false>::new(key, 73, 400);
                    req.data.fill(fill);
                    req.data[..8].copy_from_slice(&0u64.to_le_bytes());
                    assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                    model.insert(key, Some((fill, 0)));
                    snapshots.push((
                        serial,
                        ExpectedState {
                            entries: model.clone(),
                        },
                    ));
                }
                assert!(session.complete_pending(true));
                ready_for_ckpt.wait();

                // Phase B: keep mutating (upsert, RMW on cold & hot keys, delete, read)
                // concurrently while the joint checkpoint runs.
                let mut iter = 0u64;
                while !stop.load(Ordering::Acquire) || iter < 20 {
                    let offset = iter % 32;
                    let key = base + offset;
                    serial += 1;
                    match iter % 4 {
                        0 => {
                            // Upsert
                            let fill = ((iter + worker as u64 + 5) & 0x7f) as u8;
                            let mut req = VarRequest::<false>::new(key, 73, 400);
                            req.data.fill(fill);
                            req.data[..8].copy_from_slice(&0u64.to_le_bytes());
                            assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                            model.insert(key, Some((fill, 0)));
                        }
                        1 => {
                            // RMW (may promote cold record or hit hot disk/memory)
                            let delta = (worker as u64) + 1;
                            let mut req = VarRequest::<false>::new(key, 73, 0);
                            req.increment = delta;
                            let status = session.rmw(&mut req, serial);
                            if status == Status::Pending {
                                assert!(session.complete_pending(true));
                                assert_eq!(req.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                            } else {
                                assert_eq!(status, Status::Ok);
                            }
                            let entry = model.entry(key).or_insert(None);
                            match entry {
                                Some((_, sum)) => *sum += delta,
                                None => *entry = Some((0, delta)),
                            }
                        }
                        2 => {
                            // Delete (forced tombstone in hot)
                            let req = VarRequest::<false>::new(key, 73, 0);
                            assert_eq!(session.delete(&req, serial), Status::Ok);
                            model.insert(key, None);
                        }
                        _ => {
                            // Read (keep serial monotonic; does not change model)
                            let mut req = VarRequest::<false>::new(key, 73, 0);
                            let status = session.read(&mut req, serial);
                            if status == Status::Pending {
                                assert!(session.complete_pending(true));
                                let _ = req.out.borrow_mut().take();
                            }
                        }
                    }
                    snapshots.push((
                        serial,
                        ExpectedState {
                            entries: model.clone(),
                        },
                    ));
                    session.complete_pending(false);
                    session.refresh();
                    iter += 1;
                    if ckpt_started.load(Ordering::Acquire) && iter >= 400 {
                        // Bound work if the checkpoint already completed.
                        if store.checkpoint_phase() == F2CheckpointPhase::Rest {
                            break;
                        }
                    }
                }
                assert!(session.complete_pending(true));
                (guid, tid, snapshots)
            }));
        }

        // Coordinator thread: wait for seed phase, then trigger concurrent checkpoint.
        ready_for_ckpt.wait();
        let wait = if lazy {
            Duration::from_millis(80)
        } else {
            Duration::ZERO
        };
        let token = store
            .checkpoint_async_with_wait(wait, Some(log_cb))
            .expect("concurrent checkpoint must start");
        ckpt_started.store(true, Ordering::Release);
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
        assert_eq!(store.latest_checkpoint(), Ok(token));
        stop.store(true, Ordering::Release);

        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        (token, results)
    })
    .1;

    let token = store.latest_checkpoint().unwrap();
    drop(store);

    // Reopen and verify exact per-session CPR prefix consistency!
    let mut reopened = Store::open(cfg).unwrap();
    assert!(reopened.try_start_session().is_none());
    assert_eq!(reopened.latest_checkpoint(), Ok(token));
    let recovered = reopened.recover(token).unwrap();
    let cb_guard = cb_records.lock().unwrap();
    for (guid, tid, snapshots) in &worker_results {
        assert!(recovered.contains(guid));
        let cb_list = cb_guard
            .get(tid)
            .expect("each participating worker must receive LogCallback");
        assert_eq!(cb_list.len(), 1);
        let (cb_status, cb_psn) = cb_list[0];
        assert_eq!(cb_status, Status::Ok);

        let (mut session, recovered_serial) = reopened.continue_session(*guid).unwrap();
        assert_eq!(recovered_serial, cb_psn);
        let expected = snapshots
            .iter()
            .find(|(s, _)| *s == recovered_serial)
            .map(|(_, state)| state)
            .expect("recovered serial must match an issued operation");
        let mut cur = recovered_serial;
        for (&key, expected_val) in &expected.entries {
            cur += 1;
            let (status, data) = read(&mut session, key, cur);
            match expected_val {
                None => assert_eq!(
                    status,
                    Status::NotFound,
                    "key {key} deleted at psn={recovered_serial}"
                ),
                Some((fill, sum)) => {
                    assert_eq!(
                        status,
                        Status::Ok,
                        "key {key} expected present at psn={recovered_serial}"
                    );
                    assert_eq!(
                        u64::from_le_bytes(data[..8].try_into().unwrap()),
                        *sum,
                        "key {key} RMW sum mismatch at psn={recovered_serial}"
                    );
                    if data.len() == 400 && *fill != 0 {
                        assert!(data[8..].iter().all(|&b| b == *fill));
                    }
                }
            }
        }
    }
}

#[test]
fn concurrent_f2_recovery_matrix() {
    for hot_read_cache in [false, true] {
        for auto_compaction in [false, true] {
            for lazy in [false, true] {
                run_concurrent_f2_recovery(2, hot_read_cache, auto_compaction, lazy);
            }
        }
    }
}

#[test]
fn concurrent_f2_zero_sessions_and_reopen() {
    use rasterkv::F2CheckpointPhase;

    let dir = TestDirectory::new("f2-conc-zero-sessions");
    let cfg = config(&dir);
    let store = Store::open(cfg.clone()).unwrap();
    let guid = {
        let mut session = store.try_start_session().unwrap();
        for key in 0..64u64 {
            let mut req = VarRequest::<false>::new(key, 73, 128);
            req.data.fill(key as u8);
            assert_eq!(session.upsert(&mut req, key + 1), Status::Ok);
        }
        session.guid()
    };

    let token = store.checkpoint_async(false, None).unwrap();
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
    assert_eq!(store.latest_checkpoint(), Ok(token));
    drop(store);

    let mut reopened = Store::open(cfg).unwrap();
    assert_eq!(reopened.latest_checkpoint(), Ok(token));
    let sessions = reopened.recover(token).unwrap();
    assert_eq!(sessions, vec![guid]);
    let (mut session, serial) = reopened.continue_session(guid).unwrap();
    assert_eq!(serial, 64);
    assert_eq!(read(&mut session, 17, 65), (Status::Ok, vec![17; 128]));
}

#[test]
fn concurrent_f2_full_128_slots_without_driver_session() {
    use rasterkv::MAX_SESSIONS;
    use rasterkv::{F2CheckpointPhase, LogCallback};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = TestDirectory::new("f2-conc-128-slots");
    let cfg = config(&dir);
    let store = Store::open(cfg.clone()).unwrap();

    // Occupy ALL MAX_SESSIONS (128) epoch slots on hot and cold simultaneously.
    let mut sessions: Vec<_> = (0..MAX_SESSIONS)
        .map(|i| {
            let mut s = store.try_start_session().expect("slot within MAX_SESSIONS");
            let mut req = VarRequest::<false>::new(i as u64, 73, 32);
            req.data.fill(i as u8);
            assert_eq!(s.upsert(&mut req, (i as u64) + 10), Status::Ok);
            s
        })
        .collect();
    assert!(store.try_start_session().is_none());

    let callbacks = Arc::new(AtomicUsize::new(0));
    let cb_count = callbacks.clone();
    let cb: LogCallback = Arc::new(move |status, _| {
        assert_eq!(status, Status::Ok);
        cb_count.fetch_add(1, Ordering::AcqRel);
    });

    let token = store.checkpoint_async(false, Some(cb)).unwrap();
    // Drive all 128 sessions round-robin until the concurrent checkpoint finishes.
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        for s in &mut sessions {
            s.complete_pending(false);
            s.refresh();
        }
        std::thread::yield_now();
    }
    assert_eq!(callbacks.load(Ordering::Acquire), MAX_SESSIONS);
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    assert_eq!(store.latest_checkpoint(), Ok(token));
    let guids: Vec<_> = sessions.iter().map(|s| (s.guid(), s.serial())).collect();
    drop(sessions);
    drop(store);

    let mut reopened = Store::open(cfg).unwrap();
    let recovered = reopened.recover(token).unwrap();
    assert_eq!(recovered.len(), MAX_SESSIONS);
    for (i, (guid, expected_serial)) in guids.into_iter().enumerate() {
        let (mut s, serial) = reopened.continue_session(guid).unwrap();
        assert_eq!(serial, expected_serial);
        assert_eq!(
            read(&mut s, i as u64, serial + 1),
            (Status::Ok, vec![i as u8; 32])
        );
    }
}

#[test]
fn concurrent_f2_lazy_window_clamps_mid_page_hot_compaction_and_wakes_early() {
    use rasterkv::F2CheckpointPhase;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let dir = TestDirectory::new("f2-conc-lazy-clamp");
    let cfg = config(&dir);
    let store = Arc::new(Store::open(cfg.clone()).unwrap());

    // Write enough records to spill at least 2 full pages AND leave tail mid-page!
    let mut v1_keys = Vec::new();
    {
        let mut session = store.try_start_session().unwrap();
        for key in 0..30u64 {
            let mut req = VarRequest::<false>::new(key, 73, 400);
            req.data.fill(11);
            assert_eq!(session.upsert(&mut req, key + 1), Status::Ok);
            v1_keys.push(key);
        }
        // Ensure hot tail is strictly mid-page (non-zero offset).
        let mut extra = 30u64;
        while store.hot_store().tail_address().offset() == 0 {
            let mut req = VarRequest::<false>::new(extra, 73, 400);
            req.data.fill(11);
            assert_eq!(session.upsert(&mut req, extra + 1), Status::Ok);
            v1_keys.push(extra);
            extra += 1;
        }
        assert!(store.hot_store().tail_address().page() >= 2);
        assert!(store.hot_store().tail_address().offset() > 0);
    }
    let tail_at_ckpt_start = store.hot_store().tail_address();

    // Keep an active session open across the checkpoint so it can write v+1
    // records during the lazy window (when new user sessions are gated out).
    let mut active_session = store.try_start_session().unwrap();
    let v2_start_key = 1000u64;
    let v2_count = 32u64;

    // Long 30-second lazy window: compaction must wake it early!
    let token = store
        .checkpoint_async_with_wait(Duration::from_secs(30), None)
        .unwrap();

    // Drive hot checkpoint with active_session until coordinator enters the lazy window.
    while store.checkpoint_phase() != F2CheckpointPhase::ColdStoreCheckpoint {
        active_session.complete_pending(false);
        active_session.refresh();
        std::thread::yield_now();
    }
    let lazy_started = Instant::now();

    // Write v+1 records AFTER hot checkpoint finished, pushing safe_read_only past tail_at_ckpt_start.
    for i in 0..v2_count {
        let key = v2_start_key + i;
        let mut req = VarRequest::<false>::new(key, 73, 400);
        req.data.fill(99);
        assert_eq!(active_session.upsert(&mut req, i + 1), Status::Ok);
    }
    let ro_limit = store.hot_read_only_compaction_limit();
    assert!(
        ro_limit > tail_at_ckpt_start,
        "v+1 writes must push safe_read_only past hot checkpoint start"
    );

    // Manually run compact_hot during the lazy window with `until = ro_limit > tail_at_ckpt_start`.
    // Compaction must clamp `until` to `<= tail_at_ckpt_start` and wake `lazy_cv` early!
    let compact_res = store.compact_hot(ro_limit, 2).unwrap();
    assert!(
        compact_res.until <= tail_at_ckpt_start,
        "compact_hot during lazy window must clamp until ({:?}) <= hot checkpoint start ({:?})",
        compact_res.until,
        tail_at_ckpt_start
    );
    assert!(compact_res.until > rasterkv::Address::new(0, 64));

    // Drive the cold checkpoint to completion on active_session.
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        active_session.complete_pending(false);
        active_session.refresh();
        std::thread::yield_now();
    }
    drop(active_session);
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    assert!(
        lazy_started.elapsed() < Duration::from_secs(15),
        "compact_hot during lazy window must wake lazy_cv early, elapsed={:?}",
        lazy_started.elapsed()
    );
    drop(store);

    // Recover and assert ZERO v+1 keys leaked into hot or cold!
    let mut reopened = Store::open(cfg).unwrap();
    reopened.recover(token).unwrap();
    let mut session = reopened.try_start_session().unwrap();
    let mut serial = 0u64;
    for &key in &v1_keys {
        serial += 1;
        assert_eq!(read(&mut session, key, serial), (Status::Ok, vec![11; 400]));
    }
    for i in 0..v2_count {
        serial += 1;
        assert_eq!(
            read(&mut session, v2_start_key + i, serial),
            (Status::NotFound, vec![]),
            "v+1 key {} must NOT leak into cold during lazy window",
            v2_start_key + i
        );
    }
}

#[test]
fn concurrent_f2_cold_compaction_runs_during_hot_checkpoint_and_lazy_window() {
    use rasterkv::F2CheckpointPhase;
    use std::time::Duration;

    let dir = TestDirectory::new("f2-conc-cold-compact");
    let cfg = config(&dir);
    let store = Store::open(cfg.clone()).unwrap();

    // Seed enough records and migrate to cold so cold has compactable pages.
    for round in 0..3u64 {
        {
            let mut session = store.try_start_session().unwrap();
            for offset in 0..48u64 {
                let key = round * 48 + offset;
                let mut req = VarRequest::<false>::new(key, 73, 400);
                req.data.fill((round + 1) as u8);
                assert_eq!(session.upsert(&mut req, offset + 1), Status::Ok);
            }
        }
        let cut = store.hot_compaction_limit();
        if cut.page() > 0 {
            let _ = store.compact_hot(cut, 2).unwrap();
        }
    }
    let cold_cut = store.cold_compaction_limit();
    assert!(cold_cut.page() > 0);

    // Hold an active user session open without refreshing yet so the checkpoint
    // pauses inside `HotStoreCheckpoint`. Verify:
    // 1. `compact_hot` is rejected with `Status::Aborted` during `HotStoreCheckpoint`.
    // 2. `compact_cold` runs cleanly during `HotStoreCheckpoint` without blocking on hot!
    let mut paused_session = store.try_start_session().unwrap();
    let token = store
        .checkpoint_async_with_wait(Duration::from_secs(30), None)
        .unwrap();
    assert_eq!(
        store.checkpoint_phase(),
        F2CheckpointPhase::HotStoreCheckpoint
    );

    assert_eq!(
        store.compact_hot(store.hot_read_only_compaction_limit(), 1),
        Err(Status::Aborted)
    );

    // compact_cold uses only ColdStoreSession (no hot slot), so it completes
    // even while HotStoreCheckpoint is paused on `paused_session`!
    let cold_during_hot = loop {
        match store.compact_cold(cold_cut, 2) {
            Ok(res) => break res,
            Err(Status::Aborted) => std::thread::yield_now(), // wait for coordinator's brief pin
            Err(other) => panic!("compact_cold failed during HotStoreCheckpoint: {other:?}"),
        }
    };
    assert_eq!(cold_during_hot.begin_address, cold_cut);

    // Now drive hot checkpoint to completion so coordinator enters the lazy window.
    while store.checkpoint_phase() != F2CheckpointPhase::ColdStoreCheckpoint {
        paused_session.complete_pending(false);
        paused_session.refresh();
        std::thread::yield_now();
    }

    // Compact hot during the 30s lazy window to wake lazy_cv early!
    let started = std::time::Instant::now();
    let hot_ro = store.hot_read_only_compaction_limit();
    assert!(
        hot_ro > store.hot_store().begin_address(),
        "expected read-only hot pages to trigger compact_hot during lazy window"
    );
    let _ = store.compact_hot(hot_ro, 2).unwrap();
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        paused_session.complete_pending(false);
        paused_session.refresh();
        std::thread::yield_now();
    }
    drop(paused_session);
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "compaction during lazy window must wake lazy_cv early, elapsed={:?}",
        started.elapsed()
    );
    drop(store);

    let mut reopened = Store::open(cfg).unwrap();
    reopened.recover(token).unwrap();
    let mut session = reopened.try_start_session().unwrap();
    assert_eq!(read(&mut session, 0, 1), (Status::Ok, vec![1; 400]));
    assert_eq!(read(&mut session, 48, 2), (Status::Ok, vec![2; 400]));
    assert_eq!(read(&mut session, 96, 3), (Status::Ok, vec![3; 400]));
}

#[test]
fn concurrent_f2_rejection_and_failure_isolation() {
    use rasterkv::{F2CheckpointPhase, LogCallback};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    // 1. Memory-only hot tier (`hot_dir == ""`) rejects checkpoint_async with InvalidArgument.
    let mem_dir = TestDirectory::new("f2-conc-mem-only");
    let mut mem_cfg = config(&mem_dir);
    mem_cfg.hot_dir = std::path::PathBuf::new();
    let mem_store = Store::open(mem_cfg).unwrap();
    assert_eq!(
        mem_store.checkpoint_async(false, None),
        Err(Status::InvalidArgument)
    );
    drop(mem_store);

    // 2. Persistent store: baseline checkpoint, then concurrent rejection, hot failure, cold failure, catalog failure.
    let dir = TestDirectory::new("f2-conc-failures");
    let cfg = config(&dir);
    let mut store = Store::open(cfg.clone()).unwrap();
    {
        let mut s = store.try_start_session().unwrap();
        let mut req = VarRequest::<false>::new(7, 73, 32);
        req.data.fill(77);
        assert_eq!(s.upsert(&mut req, 1), Status::Ok);
    }
    let baseline = store.checkpoint().unwrap();

    // 2a. Second concurrent checkpoint_async returns Err(Status::Aborted) & try_start_session returns None.
    let active_t = store.checkpoint_async(true, None).unwrap();
    assert_eq!(store.checkpoint_async(false, None), Err(Status::Aborted));
    assert!(store.try_start_session().is_none());
    // Calling quiescent checkpoint() via core_mut wakes lazy_cv cleanly (finishing active_t first!).
    let after_quiescent = store.checkpoint().unwrap();
    assert_ne!(after_quiescent, active_t);
    assert_eq!(store.latest_checkpoint(), Ok(after_quiescent));

    // 2b. Hot failure (dirs.create fails -> start_checkpoint returns None) with active session (Guardrail 2!).
    let hot_idx_dir = dir.0.join("hot/index-checkpoints");
    let hot_idx_saved = hot_idx_dir.with_extension("saved");
    std::fs::rename(&hot_idx_dir, &hot_idx_saved).unwrap();
    std::fs::write(&hot_idx_dir, []).unwrap();

    let err_status = Arc::new(Mutex::new(None::<(Status, u64)>));
    let err_cb_slot = err_status.clone();
    let err_cb: LogCallback = Arc::new(move |status, psn| {
        *err_cb_slot.lock().unwrap() = Some((status, psn));
    });
    let mut session = store.try_start_session().unwrap();
    let _failed_token = store.checkpoint_async(false, Some(err_cb)).unwrap();
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        session.complete_pending(false);
        session.refresh();
        std::thread::yield_now();
    }
    assert_eq!(*err_status.lock().unwrap(), Some((Status::IoError, 0)));
    assert_eq!(store.wait_for_checkpoint(), Err(Status::IoError));
    assert_eq!(store.latest_checkpoint(), Ok(after_quiescent));
    drop(session);

    // Restore hot dir.
    std::fs::remove_file(&hot_idx_dir).unwrap();
    std::fs::rename(&hot_idx_saved, &hot_idx_dir).unwrap();

    // 2c. Cold failure with active session: session receives IoError callback, orphan hot dir is cleaned up.
    let cold_idx_dir = dir.0.join("cold/index-checkpoints");
    let cold_idx_saved = cold_idx_dir.with_extension("saved");
    std::fs::rename(&cold_idx_dir, &cold_idx_saved).unwrap();
    std::fs::write(&cold_idx_dir, []).unwrap();

    let count_hot_dirs = || {
        std::fs::read_dir(&hot_idx_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .count()
    };
    let hot_dirs_before = count_hot_dirs();

    let cold_err = Arc::new(Mutex::new(None::<(Status, u64)>));
    let cold_err_slot = cold_err.clone();
    let cold_cb: LogCallback = Arc::new(move |status, psn| {
        *cold_err_slot.lock().unwrap() = Some((status, psn));
    });
    let mut session = store.try_start_session().unwrap();
    let mut req = VarRequest::<false>::new(8, 73, 32);
    req.data.fill(88);
    assert_eq!(session.upsert(&mut req, 5), Status::Ok);
    let _failed_cold = store.checkpoint_async(false, Some(cold_cb)).unwrap();
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        session.complete_pending(false);
        session.refresh();
        std::thread::yield_now();
    }
    assert_eq!(*cold_err.lock().unwrap(), Some((Status::IoError, 5)));
    assert_eq!(store.wait_for_checkpoint(), Err(Status::IoError));
    assert_eq!(store.latest_checkpoint(), Ok(after_quiescent));
    assert_eq!(
        count_hot_dirs(),
        hot_dirs_before,
        "uncommitted hot checkpoint dir must be eagerly cleaned up after cold failure"
    );
    drop(session);

    // Restore cold dir and verify a subsequent concurrent checkpoint succeeds!
    std::fs::remove_file(&cold_idx_dir).unwrap();
    std::fs::rename(&cold_idx_saved, &cold_idx_dir).unwrap();

    let ok_hits = Arc::new(AtomicUsize::new(0));
    let ok_hits_cb = ok_hits.clone();
    let ok_cb: LogCallback = Arc::new(move |status, _| {
        assert_eq!(status, Status::Ok);
        ok_hits_cb.fetch_add(1, Ordering::AcqRel);
    });
    let mut session = store.try_start_session().unwrap();
    let final_token = store.checkpoint_async(false, Some(ok_cb)).unwrap();
    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
        session.complete_pending(false);
        session.refresh();
        std::thread::yield_now();
    }
    assert_eq!(ok_hits.load(Ordering::Acquire), 1);
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    assert_eq!(store.latest_checkpoint(), Ok(final_token));
    drop(session);
    drop(store);

    // Reopen unrecovered store: checkpoint_async must return Aborted until recover().
    let mut reopened = Store::open(cfg).unwrap();
    assert_eq!(reopened.checkpoint_async(false, None), Err(Status::Aborted));
    reopened.recover(final_token).unwrap();
    let mut session = reopened.try_start_session().unwrap();
    assert_eq!(read(&mut session, 7, 1), (Status::Ok, vec![77; 32]));
    assert_eq!(read(&mut session, 8, 2), (Status::Ok, vec![88; 32]));
    let _ = baseline;
}

#[test]
fn concurrent_f2_mid_checkpoint_session_drop_and_store_drop_during_lazy_wait() {
    use rasterkv::{F2CheckpointPhase, LogCallback};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    // Part A: Dropping an active F2Session mid-checkpoint delivers its callback,
    // completes cleanly without wedging, and preserves its post-checkpoint serial
    // for the NEXT checkpoint.
    let dir = TestDirectory::new("f2-conc-mid-drop");
    let cfg = config(&dir);
    let store = Arc::new(Store::open(cfg.clone()).unwrap());
    let cb_count = Arc::new(AtomicUsize::new(0));
    let cb_clone = cb_count.clone();
    let cb: LogCallback = Arc::new(move |status, _| {
        assert_eq!(status, Status::Ok);
        cb_clone.fetch_add(1, Ordering::AcqRel);
    });

    let ready = Arc::new(Barrier::new(2));
    let ckpt_active = Arc::new(Barrier::new(2));
    let (dropped_guid, token1) = std::thread::scope(|scope| {
        let store_ref = &store;
        let ready_ref = &ready;
        let active_ref = &ckpt_active;
        let worker = scope.spawn(move || {
            let mut session = store_ref.try_start_session().unwrap();
            let guid = session.guid();
            let mut req = VarRequest::<false>::new(1, 73, 32);
            req.data.fill(10);
            assert_eq!(session.upsert(&mut req, 1), Status::Ok);
            ready_ref.wait();
            // Wait until checkpoint_async has definitely transitioned out of Rest,
            // then drop immediately mid-checkpoint!
            active_ref.wait();
            drop(session);
            guid
        });

        ready.wait();
        let token1 = store
            .checkpoint_async_with_wait(Duration::from_millis(40), Some(cb))
            .unwrap();
        ckpt_active.wait();
        let guid = worker.join().unwrap();
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
        (guid, token1)
    });
    assert_eq!(cb_count.load(Ordering::Acquire), 1);
    assert_eq!(store.latest_checkpoint(), Ok(token1));

    // Take a second checkpoint with 0 active sessions and verify dropped_guid is preserved.
    let token2 = store.checkpoint_async(false, None).unwrap();
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    drop(store);

    let mut reopened = Store::open(cfg.clone()).unwrap();
    let sessions = reopened.recover(token2).unwrap();
    assert!(sessions.contains(&dropped_guid));
    let (_s, serial) = reopened.continue_session(dropped_guid).unwrap();
    assert_eq!(serial, 1);
    drop(_s);
    drop(reopened);

    // Part B: Dropping F2Kv during a long 30-second lazy wait must abort promptly.
    let drop_dir = TestDirectory::new("f2-conc-drop-lazy");
    let drop_cfg = config(&drop_dir);
    let mut store = Store::open(drop_cfg.clone()).unwrap();
    let prev = store.checkpoint().unwrap();
    let _aborted = store
        .checkpoint_async_with_wait(Duration::from_secs(30), None)
        .unwrap();
    while store.checkpoint_phase() != F2CheckpointPhase::ColdStoreCheckpoint {
        std::thread::yield_now();
    }
    let started = Instant::now();
    drop(store);
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "F2Kv::drop must abort lazy wait promptly, elapsed={:?}",
        started.elapsed()
    );
    let mut reopened = Store::open(drop_cfg).unwrap();
    assert_eq!(reopened.latest_checkpoint(), Ok(prev));
    reopened.recover(prev).unwrap();
}

#[test]
fn concurrent_f2_callback_panic_resilience() {
    use rasterkv::{F2CheckpointPhase, LogCallback};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};

    let dir = TestDirectory::new("f2-conc-cb-panic");
    let cfg = config(&dir);
    let store = Arc::new(Store::open(cfg.clone()).unwrap());

    let panicked_once = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicUsize::new(0));
    let panicked_flag = panicked_once.clone();
    let completed_cb = completed.clone();
    let cb: LogCallback = Arc::new(move |status, _| {
        assert_eq!(status, Status::Ok);
        if !panicked_flag.swap(true, Ordering::AcqRel) {
            panic!("simulated user LogCallback panic");
        }
        completed_cb.fetch_add(1, Ordering::AcqRel);
    });

    let ready = Arc::new(Barrier::new(3));
    let ckpt_active = Arc::new(Barrier::new(3));
    std::thread::scope(|scope| {
        let mut workers = Vec::new();
        for w in 0..2u64 {
            let store = &store;
            let ready = &ready;
            let ckpt_active = &ckpt_active;
            workers.push(scope.spawn(move || {
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut session = store.try_start_session().unwrap();
                    let mut req = VarRequest::<false>::new(w, 73, 32);
                    req.data.fill(w as u8 + 1);
                    assert_eq!(session.upsert(&mut req, w + 1), Status::Ok);
                    ready.wait();
                    ckpt_active.wait();
                    while store.checkpoint_phase() != F2CheckpointPhase::Rest {
                        session.complete_pending(false);
                        session.refresh();
                        std::thread::yield_now();
                    }
                }));
                res.is_err()
            }));
        }

        ready.wait();
        let _token = store.checkpoint_async(false, Some(cb)).unwrap();
        ckpt_active.wait();
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);

        let panics: usize = workers
            .into_iter()
            .map(|h| usize::from(h.join().unwrap()))
            .sum();
        assert_eq!(
            panics, 1,
            "exactly one worker callback should have panicked"
        );
    });

    assert_eq!(completed.load(Ordering::Acquire), 1);
    // Store must remain completely healthy for subsequent concurrent checkpoints.
    let next_token = store.checkpoint_async(false, None).unwrap();
    assert_eq!(store.wait_for_checkpoint(), Ok(()));
    assert_eq!(store.latest_checkpoint(), Ok(next_token));
}

#[test]
fn concurrent_f2_routed_rmw_disk_collision_and_shared_key_cpr() {
    use rasterkv::{F2CheckpointPhase, LogCallback};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex};

    let dir = TestDirectory::new("f2-conc-routed-rmw-cpr");
    let cfg = config(&dir);
    let store = Arc::new(Store::open(cfg.clone()).unwrap());

    // Seed keys and migrate them to cold so RMWs must fall back to cold (both
    // sync and async cold reads) and promote back into hot across checkpoints.
    {
        let mut session = store.try_start_session().unwrap();
        for key in 0..96u64 {
            let mut req = VarRequest::<false>::new(key, 73, 400);
            req.data.fill(5);
            req.data[..8].copy_from_slice(&10u64.to_le_bytes());
            assert_eq!(session.upsert(&mut req, key + 1), Status::Ok);
        }
    }
    let cut = store.hot_compaction_limit();
    assert!(cut.page() > 0);
    assert_eq!(store.compact_hot(cut, 2).unwrap().begin_address, cut);

    // Also spill hot with unrelated keys to force hot disk reads on collisions.
    {
        let mut session = store.try_start_session().unwrap();
        for key in 1000..1096u64 {
            let mut req = VarRequest::<false>::new(key, 73, 400);
            req.data.fill(7);
            assert_eq!(session.upsert(&mut req, key), Status::Ok);
        }
    }

    let workers = 3usize;
    let barrier = Arc::new(Barrier::new(workers + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let cb_psns: Arc<Mutex<Vec<(std::thread::ThreadId, u64)>>> = Arc::default();
    let cb_psns_clone = cb_psns.clone();
    let cb: LogCallback = Arc::new(move |status, psn| {
        assert_eq!(status, Status::Ok);
        cb_psns_clone
            .lock()
            .unwrap()
            .push((std::thread::current().id(), psn));
    });

    // Every worker increments the SAME shared cold-resident key `0` on every serial!
    // After recovery, key `0`'s value MUST equal `10 + sum(psn_of_each_worker)`.
    let (token, worker_guids) = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let store = &store;
            let barrier = &barrier;
            let stop = &stop;
            handles.push(scope.spawn(move || {
                let tid = std::thread::current().id();
                let mut session = store.try_start_session().unwrap();
                let guid = session.guid();
                let mut serial = 0u64;
                barrier.wait();
                while !stop.load(Ordering::Acquire) || serial < 20 {
                    serial += 1;
                    // Alternate between shared key 0 (cross-thread CPR contention) and
                    // cold-migrated keys 1..32 (exercising cold-fallback RMWs).
                    let target_key = if serial % 2 == 1 {
                        0
                    } else {
                        1 + ((serial + w as u64) % 31)
                    };
                    let mut req = VarRequest::<false>::new(target_key, 73, 0);
                    req.increment = 1;
                    let status = session.rmw(&mut req, serial);
                    if status == Status::Pending {
                        assert!(session.complete_pending(true));
                        assert_eq!(req.out.borrow_mut().take(), Some((Status::Ok, vec![])));
                    } else {
                        assert_eq!(status, Status::Ok);
                    }
                    session.complete_pending(false);
                    session.refresh();
                }
                assert!(session.complete_pending(true));
                (tid, guid)
            }));
        }

        barrier.wait();
        let token = store.checkpoint_async(false, Some(cb)).unwrap();
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
        stop.store(true, Ordering::Release);

        let guids: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        (token, guids)
    });

    drop(store);

    let mut reopened = Store::open(cfg).unwrap();
    reopened.recover(token).unwrap();
    let mut expected_key0 = 10u64;
    let psn_map: std::collections::HashMap<_, _> =
        cb_psns.lock().unwrap().iter().copied().collect();
    for (tid, guid) in worker_guids {
        let (_s, recovered_serial) = reopened.continue_session(guid).unwrap();
        assert_eq!(recovered_serial, psn_map[&tid]);
        // Odd serials (1, 3, 5, ...) incremented key 0 by 1.
        expected_key0 += recovered_serial.div_ceil(2);
    }
    let mut reader = reopened.try_start_session().unwrap();
    let (status, data) = read(&mut reader, 0, 1);
    assert_eq!(status, Status::Ok);
    assert_eq!(
        u64::from_le_bytes(data[..8].try_into().unwrap()),
        expected_key0,
        "shared cold-promoted key 0 must match exact sum of persisted CPR prefixes"
    );
}

#[test]
fn concurrent_f2_simultaneous_checkpoint_starts_and_drop_op_panic() {
    use rasterkv::{F2CheckpointPhase, KeyContext, LogCallback};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    // Part A: Multiple threads racing `checkpoint_async_with_wait` simultaneously
    // must admit exactly one winner per round and never detach a live JoinHandle.
    let dir = TestDirectory::new("f2-conc-race-start");
    let cfg = config(&dir);
    let mut store = Arc::new(Store::open(cfg.clone()).unwrap());
    for _round in 0..5 {
        // Keep the winning checkpoint in its hot phase until every contender
        // has tried to start one, even if a thread is descheduled at the barrier.
        let blocking_session = store.try_start_session().unwrap();
        let racers = 4usize;
        let barrier = Arc::new(Barrier::new(racers));
        let winners: usize = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..racers)
                .map(|_| {
                    let store = &store;
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        match store.checkpoint_async_with_wait(Duration::ZERO, None) {
                            Ok(_) => 1,
                            Err(Status::Aborted) => 0,
                            Err(other) => panic!("unexpected checkpoint_async error: {other:?}"),
                        }
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(winners, 1, "exactly one racing checkpoint_async must win");
        assert_eq!(
            store.checkpoint_phase(),
            F2CheckpointPhase::HotStoreCheckpoint
        );
        drop(blocking_session);
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
    }
    // `core_mut()` (via quiescent checkpoint) must observe the live worker cleanly joined.
    let _ = Arc::get_mut(&mut store).unwrap().checkpoint().unwrap();
    drop(store);

    // Part B: A user operation callback panicking inside `F2Session::drop` while
    // a concurrent checkpoint is running must not wedge `callbacks_remaining`.
    #[derive(Clone)]
    struct PanickingRead(VarRequest<false>);
    // SAFETY: Delegates all key operations to the owned `VarRequest`.
    unsafe impl KeyContext<VarKey> for PanickingRead {
        fn key(&self) -> &VarKey {
            self.0.key()
        }
        fn key_hash(&self) -> u64 {
            self.0.key_hash()
        }
        fn key_size(&self) -> u32 {
            self.0.key_size()
        }
        fn key_equals(&self, other: &VarKey) -> bool {
            self.0.key_equals(other)
        }
        unsafe fn write_key(&self, dst: *mut VarKey) {
            // SAFETY: Caller supplies exclusive unpublished key storage.
            unsafe { self.0.write_key(dst) };
        }
    }
    impl ReadContext<VarKey, VarValue> for PanickingRead {
        fn get(&mut self, value: &VarValue) {
            self.0.get(value);
        }
        fn on_complete(&mut self, _status: Status) {
            panic!("simulated user read callback panic during F2Session::drop");
        }
    }

    let panic_dir = TestDirectory::new("f2-conc-drop-op-panic");
    let panic_cfg = config(&panic_dir);
    let store = Arc::new(Store::open(panic_cfg).unwrap());
    // Spill records to disk so a read goes pending asynchronously.
    {
        let mut s = store.try_start_session().unwrap();
        for key in 0..96u64 {
            let mut req = VarRequest::<false>::new(key, 73, 400);
            req.data.fill(key as u8);
            assert_eq!(s.upsert(&mut req, key + 1), Status::Ok);
        }
    }
    let cut = store.hot_compaction_limit();
    assert!(cut.page() > 0);
    // Use 1 compaction worker so key 0 is migrated first deterministically and
    // evicted below `cold.head_address()` (2 threads can race and place key 0 in RAM).
    assert_eq!(store.compact_hot(cut, 1).unwrap().begin_address, cut);

    let ok_callbacks = Arc::new(AtomicUsize::new(0));
    let ok_cb_count = ok_callbacks.clone();
    let cb: LogCallback = Arc::new(move |status, _| {
        assert_eq!(status, Status::Ok);
        ok_cb_count.fetch_add(1, Ordering::AcqRel);
    });

    let ready = Arc::new(Barrier::new(3));
    let ckpt_active = Arc::new(Barrier::new(3));
    std::thread::scope(|scope| {
        let store1 = &store;
        let ready1 = &ready;
        let active1 = &ckpt_active;
        let panicker = scope.spawn(move || {
            let mut session = store1.try_start_session().unwrap();
            let mut req = PanickingRead(VarRequest::<false>::new(0, 73, 0));
            assert_eq!(session.read(&mut req, 1), Status::Pending);
            ready1.wait();
            active1.wait();
            // Dropping `session` drives the pending cold read, whose
            // `on_complete` panics mid-checkpoint! Only wrap `drop(session)`
            // so a setup assertion failure can never silently skip the barriers.
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                drop(session);
            }));
            let payload = res.expect_err("panicking read callback must unwind drop");
            let msg = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("");
            assert!(
                msg.contains("simulated user read callback panic"),
                "unexpected panic payload: {msg}"
            );
        });

        let store2 = &store;
        let ready2 = &ready;
        let active2 = &ckpt_active;
        let healthy = scope.spawn(move || {
            let mut session = store2.try_start_session().unwrap();
            let mut req = VarRequest::<false>::new(500, 73, 32);
            req.data.fill(5);
            assert_eq!(session.upsert(&mut req, 1), Status::Ok);
            ready2.wait();
            active2.wait();
            while store2.checkpoint_phase() != F2CheckpointPhase::Rest {
                session.complete_pending(false);
                session.refresh();
                std::thread::yield_now();
            }
        });

        ready.wait();
        let _token = store.checkpoint_async(false, Some(cb)).unwrap();
        ckpt_active.wait();
        panicker.join().unwrap();
        healthy.join().unwrap();
        assert_eq!(store.wait_for_checkpoint(), Ok(()));
        assert_eq!(store.checkpoint_phase(), F2CheckpointPhase::Rest);
    });
    assert_eq!(ok_callbacks.load(Ordering::Acquire), 1);
}
