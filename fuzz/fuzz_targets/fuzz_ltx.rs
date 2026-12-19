#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = bucklite_core::decode_ltx_header(data);
    let _ = bucklite_core::decode_ltx_trailer(data);
    let _ = bucklite_core::decode_dir_and_trailer(data, None);
    let _ = bucklite_core::decode_ltx_full(data);
});
