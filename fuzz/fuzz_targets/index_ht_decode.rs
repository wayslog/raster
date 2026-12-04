#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let split = usize::from(data[0]) % data.len();
    let (ht, ofb) = data[1..].split_at(split.min(data.len() - 1));
    raster::core::fuzz_support::fuzz_index_ht(ht, ofb);
});
