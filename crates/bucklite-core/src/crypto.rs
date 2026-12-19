//! Seekable framed AEAD (`BKE1`) client-side encryption for Bucklite objects and disk cache.
//!
//! Each object is split into independent authenticated `AES-256-GCM` frames (default 64 KiB
//! plaintext + 16-byte tag), allowing O(1) HTTP `Range` decryption without downloading the
//! full object. Every object derives a unique 32-byte subkey from the master key, a random
//! 16-byte per-object salt, and the object's canonical key path using `BLAKE3` keyed hashing.

use crate::error::{BuckliteError, Result};
use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use std::ops::Range;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Binary envelope magic (`"BKE1"`).
pub const BKE1_MAGIC: &[u8; 4] = b"BKE1";
/// Envelope format version.
pub const BKE1_VERSION: u8 = 1;
/// Cipher identifier: AES-256-GCM.
pub const BKE1_CIPHER_AES256_GCM: u8 = 1;
/// Default plaintext frame size (64 KiB).
pub const BKE1_DEFAULT_FRAME_SIZE: u32 = 65_536;
/// Minimum allowed frame size (4 KiB).
pub const BKE1_MIN_FRAME_SIZE: u32 = 4_096;
/// Maximum allowed frame size (4 MiB).
pub const BKE1_MAX_FRAME_SIZE: u32 = 4 * 1024 * 1024;
/// Fixed GCM authentication tag size in bytes.
pub const BKE1_TAG_LEN: usize = 16;
/// Fixed `BKE1` header size: 4 + 1 + 1 + 4 + 8 + 16 + 8 + 2 = 44 bytes.
pub const BKE1_HEADER_LEN: usize = 44;
/// Domain separation key prefix for local disk cache entries.
const CACHE_AAD_PREFIX: &str = "bucklite-disk-cache-v1:";

/// 32-byte master encryption key for client-side `AES-256-GCM` (`BKE1`) encryption.
///
/// Zeroized on drop and redacted in `Debug` output.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct EncryptionKey([u8; 32]);

impl std::fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EncryptionKey([REDACTED])")
    }
}

impl EncryptionKey {
    /// Creates a key directly from 32 raw bytes.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the raw 32-byte key material.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Generates a cryptographically random 32-byte key.
    pub fn generate() -> Result<Self> {
        let mut bytes = [0u8; 32];
        fill_random(&mut bytes)?;
        Ok(Self(bytes))
    }

    /// Parses a 64-character hexadecimal string into an `EncryptionKey`.
    pub fn from_hex(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        if trimmed.len() != 64 {
            return Err(BuckliteError::invalid_input(format!(
                "encryption key hex must be 64 characters (32 bytes), got {}",
                trimmed.len()
            )));
        }
        let decoded = hex::decode(trimmed).map_err(|e| {
            BuckliteError::invalid_input(format!("invalid encryption key hex: {e}"))
        })?;
        let arr: [u8; 32] = decoded
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("encryption key must be 32 bytes"))?;
        Ok(Self(arr))
    }

    /// Parses a standard Base64 string representing 32 bytes into an `EncryptionKey`.
    pub fn from_base64(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        let decoded = b64_decode(trimmed).map_err(|e| {
            BuckliteError::invalid_input(format!("invalid encryption key base64: {e}"))
        })?;
        let arr: [u8; 32] = decoded.try_into().map_err(|_| {
            BuckliteError::invalid_input("encryption key base64 must decode to 32 bytes")
        })?;
        Ok(Self(arr))
    }

    /// Parses either a 64-char hex string or a 44-char standard Base64 string.
    pub fn parse(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            Self::from_hex(trimmed)
        } else {
            Self::from_base64(trimmed)
        }
    }

    /// Encodes the key as lowercase 64-character hex.
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }
}

/// Parsed 44-byte `BKE1` header stored at the start of every encrypted object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bke1Header {
    pub version: u8,
    pub cipher: u8,
    pub frame_size: u32,
    pub plaintext_len: u64,
    pub salt: [u8; 16],
    pub nonce_prefix: [u8; 8],
    pub flags: u16,
}

impl Bke1Header {
    pub fn encode(&self) -> [u8; BKE1_HEADER_LEN] {
        let mut buf = [0u8; BKE1_HEADER_LEN];
        buf[0..4].copy_from_slice(BKE1_MAGIC);
        buf[4] = self.version;
        buf[5] = self.cipher;
        buf[6..10].copy_from_slice(&self.frame_size.to_le_bytes());
        buf[10..18].copy_from_slice(&self.plaintext_len.to_le_bytes());
        buf[18..34].copy_from_slice(&self.salt);
        buf[34..42].copy_from_slice(&self.nonce_prefix);
        buf[42..44].copy_from_slice(&self.flags.to_le_bytes());
        buf
    }

    /// Returns the total number of frames (always >= 1; empty plaintext uses frame 0).
    pub fn frame_count(&self) -> u64 {
        if self.plaintext_len == 0 {
            1
        } else {
            self.plaintext_len.div_ceil(self.frame_size as u64)
        }
    }

    /// Returns the exact encoded ciphertext length (header + all frames + tags).
    pub fn ciphertext_len(&self) -> Result<u64> {
        let frames = self.frame_count();
        let tags_total = frames
            .checked_mul(BKE1_TAG_LEN as u64)
            .ok_or_else(|| BuckliteError::corrupt_chunk("BKE1 tag length overflow"))?;
        (BKE1_HEADER_LEN as u64)
            .checked_add(self.plaintext_len)
            .and_then(|v| v.checked_add(tags_total))
            .ok_or_else(|| BuckliteError::corrupt_chunk("BKE1 ciphertext length overflow"))
    }
}

/// Byte span of encrypted frames required to decrypt a plaintext range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bke1FrameSpan {
    pub first_frame: u32,
    pub last_frame: u32,
    pub ciphertext_range: Range<u64>,
    pub plaintext_offset_in_first_frame: usize,
    pub plaintext_range_len: usize,
}

fn fill_random(out: &mut [u8]) -> Result<()> {
    getrandom::getrandom(out).map_err(|e| BuckliteError::internal(format!("CSPRNG failure: {e}")))
}

fn derive_object_key(master: &EncryptionKey, salt: &[u8; 16], object_key: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(master.as_bytes());
    hasher.update(salt);
    hasher.update(&[0u8]);
    hasher.update(object_key.as_bytes());
    *hasher.finalize().as_bytes()
}

fn frame_nonce(prefix: &[u8; 8], frame_idx: u32) -> [u8; 12] {
    let mut n = [0u8; 12];
    n[0..8].copy_from_slice(prefix);
    n[8..12].copy_from_slice(&frame_idx.to_le_bytes());
    n
}

fn frame_aad(object_key: &str, frame_idx: u32, plaintext_len: u64, is_final: bool) -> Vec<u8> {
    let mut aad = Vec::with_capacity(4 + object_key.len() + 4 + 8 + 1);
    aad.extend_from_slice(BKE1_MAGIC);
    aad.extend_from_slice(object_key.as_bytes());
    aad.extend_from_slice(&frame_idx.to_le_bytes());
    aad.extend_from_slice(&plaintext_len.to_le_bytes());
    aad.push(u8::from(is_final));
    aad
}

/// Parses and validates a 44-byte `BKE1` header.
pub fn parse_bke1_header(bytes: &[u8]) -> Result<Bke1Header> {
    if bytes.len() < BKE1_HEADER_LEN {
        return Err(BuckliteError::corrupt_chunk(format!(
            "BKE1 header too short: {} bytes (minimum {BKE1_HEADER_LEN})",
            bytes.len()
        )));
    }
    if &bytes[0..4] != BKE1_MAGIC {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid BKE1 magic: expected BKE1, got {:?}",
            &bytes[0..4]
        )));
    }
    let version = bytes[4];
    if version != BKE1_VERSION {
        return Err(BuckliteError::unsupported_version(format!(
            "unsupported BKE1 version {version}; expected {BKE1_VERSION}"
        )));
    }
    let cipher = bytes[5];
    if cipher != BKE1_CIPHER_AES256_GCM {
        return Err(BuckliteError::unsupported_version(format!(
            "unsupported BKE1 cipher {cipher}"
        )));
    }
    let frame_size = u32::from_le_bytes(bytes[6..10].try_into().unwrap());
    if !(BKE1_MIN_FRAME_SIZE..=BKE1_MAX_FRAME_SIZE).contains(&frame_size) {
        return Err(BuckliteError::corrupt_chunk(format!(
            "BKE1 frame_size {frame_size} out of bounds [{BKE1_MIN_FRAME_SIZE}, {BKE1_MAX_FRAME_SIZE}]"
        )));
    }
    let plaintext_len = u64::from_le_bytes(bytes[10..18].try_into().unwrap());
    let mut salt = [0u8; 16];
    salt.copy_from_slice(&bytes[18..34]);
    let mut nonce_prefix = [0u8; 8];
    nonce_prefix.copy_from_slice(&bytes[34..42]);
    let flags = u16::from_le_bytes(bytes[42..44].try_into().unwrap());
    if flags != 0 {
        return Err(BuckliteError::corrupt_chunk(format!(
            "BKE1 reserved flags set: 0x{flags:04x}"
        )));
    }
    let header = Bke1Header {
        version,
        cipher,
        frame_size,
        plaintext_len,
        salt,
        nonce_prefix,
        flags,
    };
    if header.frame_count() > u32::MAX as u64 {
        return Err(BuckliteError::corrupt_chunk(
            "BKE1 frame count exceeds u32::MAX",
        ));
    }
    Ok(header)
}

/// Encrypts `plaintext` into a `BKE1` seekable framed AES-256-GCM envelope bound to `object_key`.
pub fn encrypt_object(key: &EncryptionKey, object_key: &str, plaintext: &[u8]) -> Result<Vec<u8>> {
    encrypt_object_with_frame_size(key, object_key, plaintext, BKE1_DEFAULT_FRAME_SIZE)
}

/// Encrypts `plaintext` using a custom valid frame size (primarily for tests).
pub fn encrypt_object_with_frame_size(
    key: &EncryptionKey,
    object_key: &str,
    plaintext: &[u8],
    frame_size: u32,
) -> Result<Vec<u8>> {
    if !(BKE1_MIN_FRAME_SIZE..=BKE1_MAX_FRAME_SIZE).contains(&frame_size) {
        return Err(BuckliteError::invalid_input(format!(
            "invalid BKE1 frame_size {frame_size}"
        )));
    }
    let mut salt = [0u8; 16];
    let mut nonce_prefix = [0u8; 8];
    fill_random(&mut salt)?;
    fill_random(&mut nonce_prefix)?;

    let header = Bke1Header {
        version: BKE1_VERSION,
        cipher: BKE1_CIPHER_AES256_GCM,
        frame_size,
        plaintext_len: plaintext.len() as u64,
        salt,
        nonce_prefix,
        flags: 0,
    };
    let expected_len = header.ciphertext_len()? as usize;
    let mut subkey = derive_object_key(key, &salt, object_key);
    let cipher = Aes256Gcm::new_from_slice(&subkey)
        .map_err(|e| BuckliteError::internal(format!("AES-256-GCM init failed: {e}")))?;
    subkey.zeroize();

    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(&header.encode());

    let fsize = frame_size as usize;
    let total_frames = header.frame_count() as usize;
    for frame_idx in 0..total_frames {
        let start = frame_idx * fsize;
        let end = (start + fsize).min(plaintext.len());
        let chunk = if plaintext.is_empty() {
            &[][..]
        } else {
            &plaintext[start..end]
        };
        let is_final = frame_idx + 1 == total_frames;
        let nonce_bytes = frame_nonce(&nonce_prefix, frame_idx as u32);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let aad = frame_aad(object_key, frame_idx as u32, header.plaintext_len, is_final);
        let ct = cipher
            .encrypt(
                nonce,
                Payload {
                    msg: chunk,
                    aad: &aad,
                },
            )
            .map_err(|_| BuckliteError::internal("AES-256-GCM encrypt failed"))?;
        out.extend_from_slice(&ct);
    }

    Ok(out)
}

/// Decrypts and authenticates a complete `BKE1` object bound to `object_key`.
pub fn decrypt_object(key: &EncryptionKey, object_key: &str, ciphertext: &[u8]) -> Result<Vec<u8>> {
    let header = parse_bke1_header(ciphertext)?;
    let expected_len = header.ciphertext_len()?;
    if ciphertext.len() as u64 != expected_len {
        return Err(BuckliteError::corrupt_chunk(format!(
            "BKE1 object length mismatch: expected {expected_len}, got {}",
            ciphertext.len()
        )));
    }
    let body = &ciphertext[BKE1_HEADER_LEN..];
    decrypt_bke1_frames_range(
        key,
        object_key,
        &header,
        &Bke1FrameSpan {
            first_frame: 0,
            last_frame: (header.frame_count() - 1) as u32,
            ciphertext_range: BKE1_HEADER_LEN as u64..expected_len,
            plaintext_offset_in_first_frame: 0,
            plaintext_range_len: header.plaintext_len as usize,
        },
        body,
    )
}

/// Maps a plaintext byte range `[range.start, range.end)` to the minimal covering
/// ciphertext frame span inside the `BKE1` object.
pub fn bke1_ciphertext_range_for_plaintext_range(
    header: &Bke1Header,
    range: Range<u64>,
) -> Result<Option<Bke1FrameSpan>> {
    if range.start >= range.end || range.start >= header.plaintext_len {
        return Ok(None);
    }
    let clamped_end = range.end.min(header.plaintext_len);
    let fsize = header.frame_size as u64;
    let first_frame = range.start / fsize;
    let last_frame = (clamped_end - 1) / fsize;
    let total_frames = header.frame_count();
    if last_frame >= total_frames {
        return Err(BuckliteError::corrupt_chunk(
            "BKE1 range maps beyond frame count",
        ));
    }

    let ct_frame_size = fsize + BKE1_TAG_LEN as u64;
    let ct_start = (BKE1_HEADER_LEN as u64)
        .checked_add(first_frame * ct_frame_size)
        .ok_or_else(|| BuckliteError::corrupt_chunk("BKE1 range start overflow"))?;

    let last_pt_len = if last_frame + 1 == total_frames {
        let rem = header.plaintext_len % fsize;
        if rem == 0 && header.plaintext_len > 0 {
            fsize
        } else {
            rem
        }
    } else {
        fsize
    };
    let ct_end = (BKE1_HEADER_LEN as u64)
        .checked_add(last_frame * ct_frame_size)
        .and_then(|v| v.checked_add(last_pt_len + BKE1_TAG_LEN as u64))
        .ok_or_else(|| BuckliteError::corrupt_chunk("BKE1 range end overflow"))?;

    Ok(Some(Bke1FrameSpan {
        first_frame: first_frame as u32,
        last_frame: last_frame as u32,
        ciphertext_range: ct_start..ct_end,
        plaintext_offset_in_first_frame: (range.start % fsize) as usize,
        plaintext_range_len: (clamped_end - range.start) as usize,
    }))
}

/// Decrypts only the fetched ciphertext frames described by `span` and slices the exact
/// requested plaintext range.
pub fn decrypt_bke1_frames_range(
    key: &EncryptionKey,
    object_key: &str,
    header: &Bke1Header,
    span: &Bke1FrameSpan,
    frames_ciphertext: &[u8],
) -> Result<Vec<u8>> {
    let expected_ct_len = span
        .ciphertext_range
        .end
        .saturating_sub(span.ciphertext_range.start);
    if frames_ciphertext.len() as u64 != expected_ct_len {
        return Err(BuckliteError::corrupt_chunk(format!(
            "BKE1 frame span length mismatch: expected {expected_ct_len}, got {}",
            frames_ciphertext.len()
        )));
    }

    let mut subkey = derive_object_key(key, &header.salt, object_key);
    let cipher = Aes256Gcm::new_from_slice(&subkey)
        .map_err(|e| BuckliteError::internal(format!("AES-256-GCM init failed: {e}")))?;
    subkey.zeroize();

    let fsize = header.frame_size as usize;
    let total_frames = header.frame_count();
    let mut cursor = 0usize;
    let mut assembled = Vec::with_capacity(span.plaintext_range_len);
    let mut remaining_skip = span.plaintext_offset_in_first_frame;
    let mut remaining_take = span.plaintext_range_len;

    for frame_idx in span.first_frame..=span.last_frame {
        let is_final = (frame_idx as u64) + 1 == total_frames;
        let pt_len = if header.plaintext_len == 0 {
            0
        } else if is_final {
            let rem = (header.plaintext_len % header.frame_size as u64) as usize;
            if rem == 0 { fsize } else { rem }
        } else {
            fsize
        };
        let ct_len = pt_len + BKE1_TAG_LEN;
        if cursor + ct_len > frames_ciphertext.len() {
            return Err(BuckliteError::corrupt_chunk(format!(
                "BKE1 truncated frame {frame_idx}"
            )));
        }
        let ct_slice = &frames_ciphertext[cursor..cursor + ct_len];
        cursor += ct_len;

        let nonce_bytes = frame_nonce(&header.nonce_prefix, frame_idx);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let aad = frame_aad(object_key, frame_idx, header.plaintext_len, is_final);
        let pt = cipher
            .decrypt(nonce, Payload { msg: ct_slice, aad: &aad })
            .map_err(|_| {
                BuckliteError::corrupt_chunk(format!(
                    "BKE1 authentication failed for {object_key} frame {frame_idx} (wrong key or tampered data)"
                ))
            })?;

        if remaining_skip >= pt.len() {
            remaining_skip -= pt.len();
        } else {
            let start = remaining_skip;
            remaining_skip = 0;
            let take = (pt.len() - start).min(remaining_take);
            assembled.extend_from_slice(&pt[start..start + take]);
            remaining_take -= take;
        }
    }

    if cursor != frames_ciphertext.len() {
        return Err(BuckliteError::corrupt_chunk(
            "BKE1 trailing bytes in frame span",
        ));
    }
    Ok(assembled)
}

/// Convenience helper for encrypting local disk cache entries bound to `cache_key`.
pub fn encrypt_cache_blob(key: &EncryptionKey, cache_key: &str, data: &[u8]) -> Result<Vec<u8>> {
    let bound = format!("{CACHE_AAD_PREFIX}{cache_key}");
    encrypt_object(key, &bound, data)
}

/// Convenience helper for decrypting local disk cache entries bound to `cache_key`.
pub fn decrypt_cache_blob(key: &EncryptionKey, cache_key: &str, data: &[u8]) -> Result<Vec<u8>> {
    let bound = format!("{CACHE_AAD_PREFIX}{cache_key}");
    decrypt_object(key, &bound, data)
}

fn b64_val(b: u8) -> Option<u32> {
    match b {
        b'A'..=b'Z' => Some((b - b'A') as u32),
        b'a'..=b'z' => Some((b - b'a' + 26) as u32),
        b'0'..=b'9' => Some((b - b'0' + 52) as u32),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn b64_decode(input: &str) -> std::result::Result<Vec<u8>, &'static str> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length");
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let v0 = b64_val(chunk[0]).ok_or("invalid base64 char")?;
        let v1 = b64_val(chunk[1]).ok_or("invalid base64 char")?;
        let v2 = if chunk[2] == b'=' {
            None
        } else {
            Some(b64_val(chunk[2]).ok_or("invalid base64 char")?)
        };
        let v3 = if chunk[3] == b'=' {
            None
        } else {
            Some(b64_val(chunk[3]).ok_or("invalid base64 char")?)
        };
        let n = (v0 << 18) | (v1 << 12) | (v2.unwrap_or(0) << 6) | v3.unwrap_or(0);
        out.push(((n >> 16) & 0xff) as u8);
        if v2.is_some() {
            out.push(((n >> 8) & 0xff) as u8);
        }
        if v3.is_some() {
            out.push((n & 0xff) as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;

    #[test]
    fn round_trip_multi_frame_and_range_decryption() {
        let key = EncryptionKey::from_bytes([0x42; 32]);
        let pt: Vec<u8> = (0..(BKE1_MIN_FRAME_SIZE as usize * 3 + 123))
            .map(|i| (i * 17 + 3) as u8)
            .collect();
        let ct =
            encrypt_object_with_frame_size(&key, "chunks/fs/aa/test.chk", &pt, BKE1_MIN_FRAME_SIZE)
                .unwrap();
        assert_eq!(
            decrypt_object(&key, "chunks/fs/aa/test.chk", &ct).unwrap(),
            pt
        );

        // Cross-frame range decryption
        let hdr = parse_bke1_header(&ct).unwrap();
        let range = (BKE1_MIN_FRAME_SIZE as u64 - 50)..(BKE1_MIN_FRAME_SIZE as u64 * 2 + 77);
        let span = bke1_ciphertext_range_for_plaintext_range(&hdr, range.clone())
            .unwrap()
            .unwrap();
        let slice_ct =
            &ct[span.ciphertext_range.start as usize..span.ciphertext_range.end as usize];
        let dec = decrypt_bke1_frames_range(&key, "chunks/fs/aa/test.chk", &hdr, &span, slice_ct)
            .unwrap();
        assert_eq!(dec, pt[range.start as usize..range.end as usize]);
    }

    #[test]
    fn rejects_wrong_key_wrong_object_key_and_tampering() {
        let key_a = EncryptionKey::from_bytes([0x11; 32]);
        let key_b = EncryptionKey::from_bytes([0x22; 32]);
        let ct = encrypt_object(&key_a, "manifests/head.json", b"secret-head").unwrap();

        assert_eq!(
            decrypt_object(&key_b, "manifests/head.json", &ct)
                .unwrap_err()
                .code(),
            ErrorCode::CorruptChunk
        );
        assert_eq!(
            decrypt_object(&key_a, "manifests/other.json", &ct)
                .unwrap_err()
                .code(),
            ErrorCode::CorruptChunk
        );
        let mut tampered = ct.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert_eq!(
            decrypt_object(&key_a, "manifests/head.json", &tampered)
                .unwrap_err()
                .code(),
            ErrorCode::CorruptChunk
        );
    }

    #[test]
    fn empty_plaintext_is_authenticated() {
        let key = EncryptionKey::from_bytes([0x99; 32]);
        let ct = encrypt_object(&key, "empty.bin", &[]).unwrap();
        assert_eq!(ct.len(), BKE1_HEADER_LEN + BKE1_TAG_LEN);
        assert_eq!(
            decrypt_object(&key, "empty.bin", &ct).unwrap(),
            Vec::<u8>::new()
        );
        let mut bad = ct.clone();
        bad[BKE1_HEADER_LEN] ^= 0xff;
        assert_eq!(
            decrypt_object(&key, "empty.bin", &bad).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );
    }
}
