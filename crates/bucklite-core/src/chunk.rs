use crate::compress::{DEFAULT_ZSTD_LEVEL, compress_zstd, decompress_zstd};
use crate::error::{BuckliteError, Result};
use crate::format::Compression;

/// File chunk binary magic (`"BKC1"`).
pub const CHK_MAGIC: &[u8; 4] = b"BKC1";
/// Flag bit 0: payload is zstd-compressed.
pub const CHK_FLAG_ZSTD: u8 = 0x01;
/// Fixed header size of a `.chk` envelope: 4 (magic) + 1 (flags) + 4 (raw_len) + 4 (crc32).
pub const CHK_HEADER_LEN: usize = 13;

/// Computes the canonical 64-character lowercase BLAKE3 hex digest of `raw`.
pub fn hash_bytes(raw: &[u8]) -> String {
    blake3::hash(raw).to_hex().to_string()
}

/// Encodes raw bytes into the `BKC1` `.chk` binary envelope, returning `(blake3_hex, encoded)`.
///
/// Applies the wire-spec compression heuristic: if compressed size is >= raw size,
/// stores the raw payload with `flags = 0`.
pub fn encode_chunk(raw: &[u8], compression: Compression) -> Result<(String, Vec<u8>)> {
    let raw_len: u32 = raw.len().try_into().map_err(|_| {
        BuckliteError::invalid_input(format!("chunk length {} exceeds u32::MAX", raw.len()))
    })?;
    let hash = hash_bytes(raw);

    let (flags, payload_owned);
    let payload: &[u8] = match compression {
        Compression::Zstd if !raw.is_empty() => {
            let compressed = compress_zstd(raw, DEFAULT_ZSTD_LEVEL)?;
            if compressed.len() < raw.len() {
                flags = CHK_FLAG_ZSTD;
                payload_owned = compressed;
                &payload_owned
            } else {
                flags = 0;
                raw
            }
        }
        _ => {
            flags = 0;
            raw
        }
    };

    let crc = crc32c::crc32c(payload);
    let mut out = Vec::with_capacity(CHK_HEADER_LEN + payload.len());
    out.extend_from_slice(CHK_MAGIC);
    out.push(flags);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
    Ok((hash, out))
}

/// Decodes and verifies a `BKC1` `.chk` binary envelope.
///
/// Checks magic bytes, reserved flag bits, CRC-32C of the payload, exact `raw_len`,
/// and (when provided) the BLAKE3 hash of the uncompressed bytes.
pub fn decode_chunk(encoded: &[u8], expected_hash: Option<&str>) -> Result<Vec<u8>> {
    if encoded.len() < CHK_HEADER_LEN {
        return Err(BuckliteError::corrupt_chunk(format!(
            "chunk too short: {} bytes (minimum {CHK_HEADER_LEN})",
            encoded.len()
        )));
    }
    if &encoded[0..4] != CHK_MAGIC {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid chunk magic: expected BKC1, got {:?}",
            &encoded[0..4]
        )));
    }
    let flags = encoded[4];
    if (flags & !CHK_FLAG_ZSTD) != 0 {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid chunk flags: reserved bits set (0x{flags:02x})"
        )));
    }
    let raw_len = u32::from_le_bytes(encoded[5..9].try_into().unwrap()) as usize;
    let stored_crc = u32::from_le_bytes(encoded[9..13].try_into().unwrap());
    let payload = &encoded[CHK_HEADER_LEN..];

    let actual_crc = crc32c::crc32c(payload);
    if actual_crc != stored_crc {
        return Err(BuckliteError::corrupt_chunk(format!(
            "chunk CRC-32C mismatch: expected 0x{stored_crc:08x}, got 0x{actual_crc:08x}"
        )));
    }

    let raw = if (flags & CHK_FLAG_ZSTD) != 0 {
        decompress_zstd(payload, Some(raw_len))?
    } else {
        if payload.len() != raw_len {
            return Err(BuckliteError::corrupt_chunk(format!(
                "raw chunk length mismatch: expected {raw_len}, got {}",
                payload.len()
            )));
        }
        payload.to_vec()
    };

    if let Some(expected) = expected_hash {
        let actual_hash = hash_bytes(&raw);
        if actual_hash != expected {
            return Err(BuckliteError::corrupt_chunk(format!(
                "chunk BLAKE3 mismatch: expected {expected}, got {actual_hash}"
            )));
        }
    }

    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;

    #[test]
    fn round_trip_compressible_chunk() {
        let data = b"Bucklite chunk payload! ".repeat(500);
        let (hash, encoded) = encode_chunk(&data, Compression::Zstd).unwrap();
        assert_eq!(&encoded[0..4], b"BKC1");
        assert_eq!(encoded[4], CHK_FLAG_ZSTD);
        assert!(encoded.len() < data.len());
        let decoded = decode_chunk(&encoded, Some(&hash)).unwrap();
        assert_eq!(decoded, data);
    }

    #[test]
    fn round_trip_incompressible_chunk_stores_raw() {
        // Pseudo-random incompressible bytes using splitmix64.
        let mut state: u64 = 0xdead_beef_cafe_babe;
        let mut data = vec![0u8; 4096];
        for b in &mut data {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            *b = (z ^ (z >> 31)) as u8;
        }
        let (hash, encoded) = encode_chunk(&data, Compression::Zstd).unwrap();
        assert_eq!(encoded[4], 0, "incompressible chunk must be stored raw");
        assert_eq!(encoded.len(), CHK_HEADER_LEN + data.len());
        let decoded = decode_chunk(&encoded, Some(&hash)).unwrap();
        assert_eq!(decoded, data);
    }

    #[test]
    fn round_trip_empty_chunk() {
        let (hash, encoded) = encode_chunk(&[], Compression::Zstd).unwrap();
        assert_eq!(encoded[4], 0);
        assert_eq!(
            decode_chunk(&encoded, Some(&hash)).unwrap(),
            Vec::<u8>::new()
        );
    }

    #[test]
    fn detects_corrupt_magic_flags_crc_and_hash() {
        let data = b"integrity check data".repeat(20);
        let (hash, encoded) = encode_chunk(&data, Compression::Zstd).unwrap();

        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert_eq!(
            decode_chunk(&bad_magic, Some(&hash)).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );

        let mut bad_flags = encoded.clone();
        bad_flags[4] |= 0x02;
        assert_eq!(
            decode_chunk(&bad_flags, Some(&hash)).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );

        let mut bad_crc = encoded.clone();
        let last = bad_crc.len() - 1;
        bad_crc[last] ^= 0xff;
        assert_eq!(
            decode_chunk(&bad_crc, Some(&hash)).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );

        let wrong_hash = "0".repeat(64);
        assert_eq!(
            decode_chunk(&encoded, Some(&wrong_hash))
                .unwrap_err()
                .code(),
            ErrorCode::CorruptChunk
        );

        assert_eq!(
            decode_chunk(&encoded[..5], None).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );
    }
}
