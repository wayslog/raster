use super::*;
use crate::index::HashIndex;

#[test]
fn replacement_during_cache_resolution_survives_collection() {
    let index = HashIndex::new(1);
    let hash = 7 << 48;
    let cached = Address::new(0, 64).to_read_cache();
    let replacement = Address::new(4, 64);
    assert!(index.find_or_create(hash).try_update(cached));
    let old = index.find(hash).unwrap();
    let mut retired = RetiredBuckets::default();
    index.garbage_collect_chunk(
        0,
        Address::new(3, 0),
        &|address| {
            assert_eq!(address, cached);
            assert!(old.try_update(replacement));
            Address::new(1, 64)
        },
        &mut retired,
    );
    assert_eq!(old.reload().entry.address(), replacement);
    assert_eq!(index.find(hash).unwrap().entry.address(), replacement);
    assert_eq!(retired.len(), 0);
}

#[test]
fn removal_restarts_from_primary_when_predecessor_is_already_retired() {
    let index = HashIndex::new(1);
    let table = index.table();
    let primary = &table.buckets[0];
    let first = table.append_bucket(primary).unwrap();
    let second = table.append_bucket(first).unwrap();
    let last = table.append_bucket(second).unwrap();
    let first_ptr = primary.overflow.load(Ordering::Acquire);
    let second_ptr = first.overflow.load(Ordering::Acquire);
    let last_ptr = second.overflow.load(Ordering::Acquire);
    let mut retired = RetiredBuckets::default();
    let value = Address::new(1, 64);
    last.entries[3].store(Entry::new(value, 7, false).0, Ordering::Release);
    assert!(
        matches!(table.try_retire_overflow_bucket(primary,second,last_ptr,&mut retired),
        RetireOutcome::Kept(next) if next.is_null())
    );
    assert!(
        last.entries[..3]
            .iter()
            .all(|entry| entry.load(Ordering::Acquire) == 0)
    );
    assert!(
        matches!(table.try_retire_overflow_bucket(primary,primary,first_ptr,&mut retired),
        RetireOutcome::UnlinkedFast(next) if next==second_ptr)
    );
    assert!(table.append_bucket(first).is_none());
    assert!(matches!(
        table.try_retire_overflow_bucket(primary, first, second_ptr, &mut retired),
        RetireOutcome::UnlinkedAfterRestart
    ));
    assert_eq!(retired.len(), 2);
    assert_eq!(index.overflow_bucket_count(), 1);
    assert_eq!(primary.overflow.load(Ordering::Acquire), last_ptr);
    assert_eq!(index.find(7 << 48).unwrap().entry.address(), value);
}
