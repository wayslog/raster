#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let payload = &data[1..];
    let split = payload.len() * usize::from(data[0]) / 255;
    let (ht, ofb) = payload.split_at(split);
    raster::core::fuzz_support::fuzz_index_ht(ht, ofb);
});
