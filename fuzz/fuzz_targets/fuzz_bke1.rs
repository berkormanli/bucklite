#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let key = bucklite_core::EncryptionKey::from_bytes([0x42; 32]);
    let _ = bucklite_core::parse_bke1_header(data);
    let _ = bucklite_core::decrypt_object(&key, "chunks/fs/aa/fuzz.chk", data);
});
