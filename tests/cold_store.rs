mod common;

use common::varlen::{TestDirectory, VarKey, VarRequest, VarValue};
use rasterkv::{
    ColdIndexEntry, ColdStore, ColdStoreConfig, DeleteContext, DeleteOptions, KeyContext,
    LogConfig, ReadContext, RmwContext, RmwOptions, Status, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Barrier};

#[derive(Clone)]
struct U64Op {
    key: u64,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl U64Op {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: Rc::new(Cell::new(None)),
        }
    }
}

// SAFETY: fixed-size u64 key.
unsafe impl KeyContext<u64> for U64Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, u64> for U64Op {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size u64 value.
unsafe impl UpsertContext<u64, u64> for U64Op {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size u64 value.
unsafe impl RmwContext<u64, u64> for U64Op {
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
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size u64 key.
unsafe impl DeleteContext<u64> for U64Op {
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, 0)));
    }
}

fn finish(
    session: &mut rasterkv::ColdStoreSession<'_, u64, u64>,
    op: &U64Op,
    status: Status,
) -> (Status, u64) {
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        op.out.take().expect("pending completion")
    } else {
        (status, op.value)
    }
}

const SMALL_LOG: LogConfig = LogConfig {
    page_bits: 12,
    memory_pages: 4,
    mutable_fraction: 0.5,
};

fn small_config(buckets: u64) -> ColdStoreConfig {
    ColdStoreConfig {
        index_buckets: buckets,
        index_log: SMALL_LOG,
        data_log: SMALL_LOG,
        ..ColdStoreConfig::default()
    }
}

#[test]
fn cold_index_path_conflict_preserves_the_file_and_allows_reopening() {
    let dir = TestDirectory::new("cold-index-file");
    let path = dir.0.join("cold-index");
    std::fs::write(&path, b"existing file").unwrap();
    let open = || ColdStore::<u64, u64>::open(&dir.0, small_config(64));
    let error = open().err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&path).unwrap(), b"existing file");

    std::fs::remove_file(path).unwrap();
    let store = open().unwrap();
    let mut session = store.start_session();
    let mut op = U64Op::new(1, 10);
    assert_eq!(session.upsert(&mut op, 1), Status::Ok);
    let mut read = U64Op::new(1, 0);
    assert_eq!(session.read(&mut read, 2), Status::Ok);
    assert_eq!(read.value, 10);
}

#[test]
fn byte_operations_agree_with_resident_and_evicted_index_and_data() {
    use rasterkv::{AtomicSpanByte, BytesDelete, BytesRead, BytesRmw, BytesUpsert, SpanByteKey};

    for (index_disk, data_disk) in [(false, false), (true, false), (false, true), (true, true)] {
        let dir = TestDirectory::new("cold-byte-operations");
        let mut config = small_config(1024);
        config.index_log.memory_pages = if index_disk { 4 } else { 16 };
        config.data_log.memory_pages = if data_disk { 4 } else { 32 };
        let store = ColdStore::<SpanByteKey, AtomicSpanByte>::open(&dir.0, config).unwrap();
        let mut session = store.start_session();
        for serial in 1..=96u64 {
            let mut put =
                BytesUpsert::<AtomicSpanByte>::new(serial.to_le_bytes(), vec![serial as u8; 600]);
            let status = session.upsert(&mut put, serial);
            if status == Status::Pending {
                assert!(session.complete_pending(true));
                assert_eq!(put.status(), Some(Status::Ok));
            } else {
                assert_eq!(status, Status::Ok);
                assert_eq!(put.status(), None);
            }
            session.refresh();
        }
        #[cfg(feature = "stats")]
        let before = store.stats();
        let pending = index_disk || data_disk;
        let mut first = BytesRead::new(1u64.to_le_bytes());
        assert_eq!(first.key_bytes(), &1u64.to_le_bytes());
        let status = session.read(&mut first, 97);
        assert_eq!(first.result(), None);
        if pending {
            assert_eq!(status, Status::Pending);
            assert!(session.complete_pending_wait(None));
            assert_eq!(first.take_result(), Some((Status::Ok, Some(vec![1; 600]))));
            assert_eq!(first.take_result(), None);
            assert_eq!(first.bytes(), None);
        } else {
            assert_eq!(status, Status::Ok);
            assert_eq!(first.bytes(), Some([1; 600].as_slice()));
        }
        #[cfg(feature = "stats")]
        {
            let after = store.stats();
            assert_eq!(
                after.cold_index.store.io.unwrap().read_count
                    > before.cold_index.store.io.unwrap().read_count,
                index_disk
            );
            assert_eq!(
                after.data.io.unwrap().read_count > before.data.io.unwrap().read_count,
                data_disk
            );
        }

        let mut put = BytesUpsert::<AtomicSpanByte>::new(1u64.to_le_bytes(), b"replacement");
        let mut rmw = BytesRmw::<AtomicSpanByte>::new(2u64.to_le_bytes(), b"missing", |old| {
            if old == [2; 600] {
                b"changed".to_vec()
            } else {
                assert_eq!(old, b"changed");
                b"changed twice".to_vec()
            }
        });
        let delete = BytesDelete::new(3u64.to_le_bytes());
        let read_status = if pending { Status::Pending } else { Status::Ok };
        assert_eq!(
            session.upsert(&mut put, 98),
            if index_disk {
                Status::Pending
            } else {
                Status::Ok
            }
        );
        assert_eq!(session.rmw(&mut rmw, 99), read_status);
        assert_eq!(
            session.delete(&delete, 100, DeleteOptions::default()),
            read_status
        );
        assert_eq!(
            (put.status(), rmw.status(), delete.status()),
            (None, None, None)
        );
        assert!(session.complete_pending(true));
        assert_eq!(put.status(), index_disk.then_some(Status::Ok));
        assert_eq!(rmw.status(), pending.then_some(Status::Ok));
        assert_eq!(delete.status(), pending.then_some(Status::Ok));

        for (key, expected) in [
            (1u64, Some(b"replacement".as_slice())),
            (2, Some(b"changed".as_slice())),
            (3, None),
        ] {
            let mut read = BytesRead::new(key.to_le_bytes());
            let status = session.read(&mut read, 100 + key);
            assert_eq!(
                status,
                if expected.is_some() {
                    Status::Ok
                } else {
                    Status::NotFound
                }
            );
            assert_eq!(read.bytes(), expected);
        }
        let missing = BytesDelete::new(b"missing");
        assert_eq!(
            session.delete(&missing, 104, DeleteOptions::default()),
            Status::NotFound
        );
        assert_eq!(session.upsert(&mut put, 105), Status::Ok);
        assert_eq!(session.rmw(&mut rmw, 106), Status::Ok);
        assert_eq!(
            session.delete(&delete, 107, DeleteOptions::default()),
            Status::NotFound
        );
        assert_eq!(
            (put.status(), rmw.status(), delete.status()),
            (None, None, None)
        );
        assert_eq!(session.read(&mut first, 108), Status::Ok);
        assert_eq!(first.bytes(), Some(b"replacement".as_slice()));
        assert_eq!(
            session.delete(
                &BytesDelete::new(1u64.to_le_bytes()),
                109,
                DeleteOptions::default()
            ),
            Status::Ok
        );
        assert_eq!(session.read(&mut first, 110), Status::NotFound);
        assert_eq!(first.bytes(), None);
        assert_eq!(first.result(), None);
        assert_eq!(store.pending_ios(), 0);
    }
}

#[test]
fn evicted_variable_length_keys_with_one_slot_follow_the_data_chain() {
    let directory = TestDirectory::new("cold-store-variable-collisions");
    let store = ColdStore::<VarKey<true>, VarValue>::open(&directory.0, small_config(1)).unwrap();
    let mut session = store.try_start_session().unwrap();
    for key in 0..64 {
        let mut op = VarRequest::<true>::new(key, 173, 391);
        op.data.fill(key as u8);
        let status = session.upsert(&mut op, key + 1);
        assert!(matches!(status, Status::Ok | Status::Pending));
        assert!(session.complete_pending(true));
    }

    let mut op = VarRequest::<true>::new(0, 173, 0);
    assert_eq!(session.read(&mut op, 65), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(op.out.borrow_mut().take(), Some((Status::Ok, vec![0; 391])));

    let mut op = VarRequest::<true>::new(63, 173, 0);
    assert_eq!(session.read(&mut op, 66), Status::Ok);
    ReadContext::on_complete(&mut op, Status::Ok);
    assert_eq!(
        op.out.borrow_mut().take(),
        Some((Status::Ok, vec![63; 391]))
    );
}

#[test]
fn rejected_conditional_inserts_leave_a_recoverable_cold_log() {
    use rasterkv::{Address, ColdIndexOutcome};

    let dir = TestDirectory::new("cold-rejected-insert");
    let open = || ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    let mut store = open();
    let base = store.checkpoint().unwrap();
    let mut put = U64Op::new(1, 42);
    let future_head = {
        let mut session = store.start_session();
        assert_eq!(session.upsert(&mut put, 1), Status::Ok);
        let head = session
            .lookup_head(put.key_hash(), 2, |_| unreachable!())
            .unwrap();
        let ColdIndexOutcome::Entry(entry @ ColdIndexEntry::Published(_)) = head else {
            panic!("expected a published head, got {head:?}");
        };
        entry
    };
    drop(store);

    let mut restored = open();
    restored.recover(base).unwrap();
    {
        let mut session = restored.start_session();
        let before = restored.log_size();
        let invalid = ColdIndexEntry::Published(Address::new(0, 65));
        assert_eq!(
            session.conditional_insert(&mut put, invalid, 1),
            Status::InvalidArgument
        );
        assert_eq!(
            session.conditional_insert(&mut put, future_head, 2),
            Status::Aborted
        );
        assert_eq!(restored.log_size(), before);
        assert_eq!(session.read(&mut U64Op::new(1, 0), 3), Status::NotFound);
        assert_eq!(
            session.conditional_insert(&mut put, ColdIndexEntry::Empty, 4),
            Status::Ok
        );
    }
    let token = restored.checkpoint().unwrap();
    drop(restored);
    let mut reopened = open();
    reopened.recover(token).unwrap();
    let mut read = U64Op::new(1, 0);
    assert_eq!(reopened.start_session().read(&mut read, 1), Status::Ok);
    assert_eq!(read.value, 42);
}

#[test]
fn cold_store_rmw_options_delete_conditional_insert_and_multi_gen_recovery() {
    let dir = TestDirectory::new("cold-store-matrix");
    let (tok1, tok2) = {
        let mut store = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
        {
            let mut s = store.start_session();
            // RMW with create_if_not_exists = false returns NotFound on missing key.
            let mut missing = U64Op::new(10, 5);
            let st = s.rmw_with_options(
                &mut missing,
                1,
                RmwOptions {
                    create_if_not_exists: false,
                },
            );
            assert_eq!(finish(&mut s, &missing, st).0, Status::NotFound);

            // RMW create + accumulate across evicted keys.
            let mut created = U64Op::new(10, 5);
            let st = s.rmw(&mut created, 2);
            assert_eq!(finish(&mut s, &created, st).0, Status::Ok);

            for k in 100..500u64 {
                let mut up = U64Op::new(k, k);
                let st = s.upsert(&mut up, k);
                assert_eq!(finish(&mut s, &up, st).0, Status::Ok);
            }

            // RMW on evicted key 10 adds 7 -> 12.
            let mut add = U64Op::new(10, 7);
            let st = s.rmw(&mut add, 501);
            assert_eq!(finish(&mut s, &add, st).0, Status::Ok);

            // Force tombstone on missing key 999 succeeds, then read sees NotFound.
            let force_del = U64Op::new(999, 0);
            let st = s.delete(
                &force_del,
                502,
                DeleteOptions {
                    force_tombstone: true,
                },
            );
            assert_eq!(finish(&mut s, &force_del, st).0, Status::Ok);

            // Conditional insert with stale Empty snapshot aborts on existing key 10.
            let mut ci = U64Op::new(10, 888);
            let st = s.conditional_insert(&mut ci, ColdIndexEntry::Empty, 503);
            assert_eq!(finish(&mut s, &ci, st).0, Status::Aborted);
        }
        let tok1 = store.checkpoint().unwrap();

        {
            let mut s = store.start_session();
            let mut up = U64Op::new(10, 99);
            let st = s.upsert(&mut up, 600);
            assert_eq!(finish(&mut s, &up, st).0, Status::Ok);
        }
        let tok2 = store.checkpoint().unwrap();
        (tok1, tok2)
    };

    // Recovering latest generation sees key 10 == 99 and key 100 == 100.
    let mut recovered = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    recovered.recover(tok2).unwrap();
    let mut s = recovered.start_session();
    let mut r10 = U64Op::new(10, 0);
    let st = s.read(&mut r10, 1);
    assert_eq!(finish(&mut s, &r10, st), (Status::Ok, 99));
    let mut r100 = U64Op::new(100, 0);
    let st = s.read(&mut r100, 2);
    assert_eq!(finish(&mut s, &r100, st), (Status::Ok, 100));
    drop(s);
    drop(recovered);

    // Recovering older generation tok1 sees key 10 == 12.
    let mut older = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    older.recover(tok1).unwrap();
    let mut s = older.start_session();
    let mut r10 = U64Op::new(10, 0);
    let st = s.read(&mut r10, 1);
    assert_eq!(finish(&mut s, &r10, st), (Status::Ok, 12));
}

#[test]
fn cold_recovery_can_retry_missing_directories_but_not_partial_index_loads() {
    use rasterkv::{CheckpointDirs, inspect_path};
    use std::fs;

    let dir = TestDirectory::new("cold-store-index-repair");
    let open = || ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    let token = {
        let mut store = open();
        {
            let mut session = store.start_session();
            assert_eq!(session.upsert(&mut U64Op::new(1, 42), 1), Status::Ok);
        }
        store.checkpoint().unwrap()
    };
    let dirs = CheckpointDirs {
        root: dir.0.join("cold-index"),
    };
    let mut store = open();
    for path in [dirs.index(token), dirs.log(token)] {
        let saved = dir.0.join("saved");
        fs::rename(&path, &saved).unwrap();
        assert!(!inspect_path(&dir.0).unwrap().valid);
        assert_eq!(store.recover(token).unwrap_err(), Status::Corruption);
        assert_eq!(
            store.prune_checkpoints_except(&[token]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        fs::write(&path, []).unwrap();
        assert_eq!(store.recover(token).unwrap_err(), Status::Corruption);
        fs::remove_file(&path).unwrap();
        fs::rename(saved, path).unwrap();
    }
    store.recover(token).unwrap();
    drop(store);

    let ht = dirs.index(token).join("ht.dat");
    let original = fs::read(&ht).unwrap();
    for (entry, message) in [(1u64 << 47, "read cache"), (1 << 51, "reserved bits")] {
        let mut bytes = original.clone();
        bytes[..8].copy_from_slice(&entry.to_le_bytes());
        fs::write(&ht, bytes).unwrap();
        let report = inspect_path(&ht).unwrap();
        assert!(!report.valid);
        assert!(
            report.artifacts[0]
                .error
                .as_ref()
                .unwrap()
                .contains(message)
        );
        let mut damaged = open();
        assert_eq!(damaged.recover(token).unwrap_err(), Status::Corruption);
        fs::write(&ht, &original).unwrap();
        assert!(damaged.try_start_session().is_none());
        assert_eq!(damaged.recover(token).unwrap_err(), Status::Aborted);
    }
    assert!(inspect_path(&dir.0).unwrap().valid);
    let mut reopened = open();
    reopened.recover(token).unwrap();
    let mut session = reopened.start_session();
    let mut read = U64Op::new(1, 0);
    let status = session.read(&mut read, 1);
    assert_eq!(finish(&mut session, &read, status), (Status::Ok, 42));
}

#[test]
fn cold_store_prune_checkpoints_keeps_paired_tokens_and_rejects_corrupt_token() {
    let dir = TestDirectory::new("cold-store-prune");
    let mut store = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    let t1 = store.checkpoint().unwrap();
    {
        let mut s = store.start_session();
        let mut op = U64Op::new(1, 11);
        let st = s.upsert(&mut op, 1);
        assert_eq!(finish(&mut s, &op, st).0, Status::Ok);
    }
    let t2 = store.checkpoint().unwrap();
    {
        let mut s = store.start_session();
        let mut op = U64Op::new(2, 22);
        let st = s.upsert(&mut op, 2);
        assert_eq!(finish(&mut s, &op, st).0, Status::Ok);
    }
    let t3 = store.checkpoint().unwrap();

    // Prune everything except t3: removes both data and paired index checkpoints for t1 and t2.
    let pruned = store.prune_checkpoints_except(&[t3]).unwrap();
    assert_eq!(pruned, 4);
    assert_eq!(store.prune_checkpoints_except(&[t1, t3]).unwrap(), 0);
    assert!(
        !dir.0
            .join("index-checkpoints")
            .join(t1.to_string())
            .exists()
    );
    assert!(
        !dir.0
            .join("index-checkpoints")
            .join(t2.to_string())
            .exists()
    );
    assert!(
        dir.0
            .join("index-checkpoints")
            .join(t3.to_string())
            .is_dir()
    );

    // Corrupting t3's `cold-index-token` override causes prune to fail with InvalidData without deleting anything.
    let tok_file = dir
        .0
        .join("index-checkpoints")
        .join(t3.to_string())
        .join("cold-index-token");
    std::fs::write(&tok_file, b"corrupt").unwrap();

    let err = store.prune_checkpoints_except(&[t3]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(
        dir.0
            .join("index-checkpoints")
            .join(t3.to_string())
            .is_dir()
    );
}

#[test]
fn cold_store_concurrent_rmw_workers_checkpoint_and_reopen() {
    let dir = TestDirectory::new("cold-store-conc-rmw");
    let mut store = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    let threads = 4u64;
    let ops_per_thread = 120u64;
    let barrier = Barrier::new(threads as usize);
    let store_ref = Arc::new(store);
    std::thread::scope(|scope| {
        for tid in 0..threads {
            let store = &store_ref;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut s = store.start_session();
                barrier.wait();
                for i in 0..ops_per_thread {
                    let key = i % 16;
                    let mut op = U64Op::new(key, 1);
                    let st = s.rmw(&mut op, tid * 10_000 + i + 1);
                    assert_eq!(finish(&mut s, &op, st).0, Status::Ok);
                }
            });
        }
    });
    store = Arc::try_unwrap(store_ref).ok().expect("unique cold store");
    let token = store.checkpoint().unwrap();
    drop(store);

    let mut reopened = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    reopened.recover(token).unwrap();
    let mut s = reopened.start_session();
    let mut total = 0u64;
    for key in 0..16u64 {
        let mut r = U64Op::new(key, 0);
        let st = s.read(&mut r, key + 1);
        let (status, val) = finish(&mut s, &r, st);
        assert_eq!(status, Status::Ok);
        total += val;
    }
    assert_eq!(total, threads * ops_per_thread);
}
