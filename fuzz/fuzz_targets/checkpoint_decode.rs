#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    raster::core::fuzz_support::fuzz_checkpoint_metadata(data);
});
