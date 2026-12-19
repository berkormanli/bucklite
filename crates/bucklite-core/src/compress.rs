use crate::error::{BuckliteError, Result};
use std::io::Read;

/// Default Zstandard compression level specified by `docs/wire-format-v1.md`.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;
/// Upper bound on decompressed bytes to guard against zip-bomb / fuzzing OOMs (64 MiB).
pub const MAX_DECOMPRESS_BYTES: usize = 64 * 1024 * 1024;

/// Compresses `data` into a Zstandard frame.
///
/// On native targets, uses `zstd` (with content checksum enabled).
/// On `wasm32`, uses pure-Rust `ruzstd` (`CompressionLevel::Fastest`, the only
/// implemented level in `ruzstd 0.9.1`).
#[cfg(not(target_arch = "wasm32"))]
pub fn compress_zstd(data: &[u8], level: i32) -> Result<Vec<u8>> {
    use std::io::Write;
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), level)
        .map_err(|e| BuckliteError::internal(format!("zstd encoder init failed: {e}")))?;
    encoder
        .include_checksum(true)
        .map_err(|e| BuckliteError::internal(format!("zstd include_checksum failed: {e}")))?;
    encoder
        .write_all(data)
        .map_err(|e| BuckliteError::internal(format!("zstd compress write failed: {e}")))?;
    encoder
        .finish()
        .map_err(|e| BuckliteError::internal(format!("zstd compress finish failed: {e}")))
}

#[cfg(target_arch = "wasm32")]
pub fn compress_zstd(data: &[u8], _level: i32) -> Result<Vec<u8>> {
    Ok(ruzstd::encoding::compress_to_vec(
        data,
        ruzstd::encoding::CompressionLevel::Fastest,
    ))
}

/// Decompresses a Zstandard frame with optional bounded output length check to prevent OOM.
#[cfg(not(target_arch = "wasm32"))]
pub fn decompress_zstd(data: &[u8], expected_raw_len: Option<usize>) -> Result<Vec<u8>> {
    let decoder = zstd::stream::Decoder::new(data)
        .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid zstd frame: {e}")))?;
    read_bounded(decoder, expected_raw_len)
}

#[cfg(target_arch = "wasm32")]
pub fn decompress_zstd(data: &[u8], expected_raw_len: Option<usize>) -> Result<Vec<u8>> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(data)
        .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid zstd frame: {e}")))?;
    read_bounded(decoder, expected_raw_len)
}

fn read_bounded<R: Read>(mut reader: R, expected_raw_len: Option<usize>) -> Result<Vec<u8>> {
    match expected_raw_len {
        Some(expected) => {
            if expected > MAX_DECOMPRESS_BYTES {
                return Err(BuckliteError::corrupt_chunk(format!(
                    "expected raw length {expected} exceeds MAX_DECOMPRESS_BYTES ({MAX_DECOMPRESS_BYTES})"
                )));
            }
            let cap = expected
                .checked_add(1)
                .ok_or_else(|| BuckliteError::corrupt_chunk("expected raw length overflow"))?;
            let mut out = Vec::with_capacity(expected.min(16 * 1024 * 1024));
            reader
                .by_ref()
                .take(cap as u64)
                .read_to_end(&mut out)
                .map_err(|e| BuckliteError::corrupt_chunk(format!("zstd decode failed: {e}")))?;
            if out.len() != expected {
                return Err(BuckliteError::corrupt_chunk(format!(
                    "decompressed length mismatch: expected {expected}, got {}",
                    out.len()
                )));
            }
            Ok(out)
        }
        None => {
            let cap = (MAX_DECOMPRESS_BYTES as u64) + 1;
            let mut out = Vec::new();
            reader
                .by_ref()
                .take(cap)
                .read_to_end(&mut out)
                .map_err(|e| BuckliteError::corrupt_chunk(format!("zstd decode failed: {e}")))?;
            if out.len() > MAX_DECOMPRESS_BYTES {
                return Err(BuckliteError::corrupt_chunk(format!(
                    "decompressed size exceeds MAX_DECOMPRESS_BYTES ({MAX_DECOMPRESS_BYTES})"
                )));
            }
            Ok(out)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_zstd_and_ruzstd_interop() {
        let payload = b"bucklite zstd frame interop test ".repeat(200);
        let compressed = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).unwrap();
        assert!(compressed.len() < payload.len());

        // Native decode.
        let decoded = decompress_zstd(&compressed, Some(payload.len())).unwrap();
        assert_eq!(decoded, payload);

        // Pure-Rust ruzstd decode of native zstd output.
        let mut ruz_decoder = ruzstd::decoding::StreamingDecoder::new(compressed.as_slice())
            .expect("ruzstd must decode native zstd frame");
        let mut ruz_out = Vec::new();
        ruz_decoder.read_to_end(&mut ruz_out).unwrap();
        assert_eq!(ruz_out, payload);

        // Native zstd decode of pure-Rust ruzstd output.
        let ruz_compressed = ruzstd::encoding::compress_to_vec(
            payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        let native_from_ruz = decompress_zstd(&ruz_compressed, Some(payload.len())).unwrap();
        assert_eq!(native_from_ruz, payload);
    }

    #[test]
    fn rejects_wrong_expected_length() {
        let payload = b"hello world".repeat(10);
        let compressed = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).unwrap();
        let err = decompress_zstd(&compressed, Some(payload.len() - 1)).unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::CorruptChunk);
    }

    #[test]
    fn rejects_garbage_bytes() {
        let err = decompress_zstd(b"not a zstd frame", Some(16)).unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::CorruptChunk);
    }
}
