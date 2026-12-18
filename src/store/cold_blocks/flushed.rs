use super::{ColdBlocks, Region};
use crate::log::HybridLog;
use crate::types::address::Address;
use std::mem::MaybeUninit;

pub(super) struct FlushedBlock {
    offset: u64,
    bytes: Box<[MaybeUninit<u8>]>,
}

impl FlushedBlock {
    pub(super) fn suffix(&self, offset: u64) -> Option<&[MaybeUninit<u8>]> {
        let start = usize::try_from(offset.checked_sub(self.offset)?).ok()?;
        (start < self.bytes.len()).then(|| &self.bytes[start..])
    }
}

impl ColdBlocks {
    pub(in crate::store) fn retain_flushed(&self, log: &HybridLog, from: Address, to: Address) {
        if self.index.is_some() {
            self.retain_index(log, from, to);
            return;
        }
        if self.stride == 0 {
            return;
        }
        let width = self.width as usize;
        let count = (log.page_size() as usize / width).min(self.slots.len());
        for page in from.page()..to.page() {
            for i in 0..count {
                let address = Address::new(page, (i * width) as u64);
                let offset = log.device_offset(address);
                let mut slot = self.slot(offset);
                if slot.flushed.is_some()
                    || !slot.expansions.is_empty()
                    || slot.columns.is_some()
                    || !matches!(&slot.region, Region::Whole(b) if b.bytes.is_empty())
                {
                    continue;
                }
                let mut bytes = Box::<[u8]>::new_uninit_slice(width);
                // SAFETY: The session pins this fully flushed page until refresh.
                // Each block fits the frame and may contain uninitialized padding.
                unsafe {
                    log.get(address)
                        .cast::<MaybeUninit<u8>>()
                        .copy_to_nonoverlapping(bytes.as_mut_ptr(), width)
                };
                slot.flushed = Some(FlushedBlock { offset, bytes });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::BlockRead;
    use super::*;
    use crate::common::epoch::LightEpoch;
    use crate::device::NullDevice;
    use crate::log::LogConfig;
    use crate::store::cold_blocks::ReadMode;
    use std::sync::Arc;

    #[test]
    fn flushed_record_can_span_slots_without_exposing_padding_or_displacing_reads() {
        let config = LogConfig {
            page_bits: 16,
            memory_pages: 8,
            ..LogConfig::default()
        };
        let mut cache = ColdBlocks::new(config, 13);
        cache.enable_columns(128);
        let log = HybridLog::new(config, Arc::new(LightEpoch::new()), Arc::new(NullDevice));
        let offset = cache.width - 64;
        let frame = log.get(Address::new(0, offset));
        // SAFETY: Page zero belongs exclusively to this test, with space for 128 bytes.
        unsafe {
            frame.write(23);
            frame
                .add(3)
                .cast::<MaybeUninit<u8>>()
                .write(MaybeUninit::uninit());
            frame.add(127).write(87);
        }
        let retain = || cache.retain_flushed(&log, log.head.load(), Address::new(1, 0));
        retain();
        let read = || cache.lookup(offset, 128, 64, ReadMode::Adaptive);
        let BlockRead::Flushed(buffer) = read() else {
            panic!("expected both slots");
        };
        assert_eq!(buffer.as_raw_ptr() as usize % 64, 0);
        // SAFETY: Only the two bytes initialized in the frame are inspected.
        unsafe {
            assert_eq!(*buffer.as_raw_ptr(), 23);
            assert_eq!(*buffer.as_raw_ptr().add(127), 87);
        }
        let demand = cache.width * 3;
        cache.insert(demand, vec![5; 512]);
        retain();
        assert!(matches!(read(), BlockRead::Bypass));
        assert!(matches!(
            cache.lookup(demand, 128, 64, ReadMode::Adaptive),
            BlockRead::Hit(_)
        ));
    }
}
