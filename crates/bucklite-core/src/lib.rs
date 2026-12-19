#![forbid(unsafe_code)]
//! Pure, WASM-compatible Bucklite core crate.
//!
//! Contains wire format codecs (`.chk`, `.ltx`/`.snap`, `.chg`), bucket key builders,
//! manifest schemas, Hybrid Logical Clock (`Hlc`), structured errors, and a byte-bounded LRU cache.

pub mod chg;
pub mod chunk;
pub mod compress;
pub mod crypto;
pub mod error;
pub mod format;
pub mod hlc;
pub mod keys;
pub mod lru;
pub mod ltx;
pub mod manifest;

pub use chg::{
    CHG_FLAG_ZSTD, CHG_HEADER_LEN, CHG_MAGIC, CellValue, ChangeBatch, ChangeOp, decode_chg,
    encode_chg,
};
pub use chunk::{CHK_FLAG_ZSTD, CHK_HEADER_LEN, CHK_MAGIC, decode_chunk, encode_chunk, hash_bytes};
pub use compress::{DEFAULT_ZSTD_LEVEL, MAX_DECOMPRESS_BYTES, compress_zstd, decompress_zstd};
pub use crypto::{
    BKE1_CIPHER_AES256_GCM, BKE1_DEFAULT_FRAME_SIZE, BKE1_HEADER_LEN, BKE1_MAGIC,
    BKE1_MAX_FRAME_SIZE, BKE1_MIN_FRAME_SIZE, BKE1_TAG_LEN, BKE1_VERSION, Bke1FrameSpan,
    Bke1Header, EncryptionKey, bke1_ciphertext_range_for_plaintext_range,
    decrypt_bke1_frames_range, decrypt_cache_blob, decrypt_object, encrypt_cache_blob,
    encrypt_object, encrypt_object_with_frame_size, parse_bke1_header,
};
pub use error::{BuckliteError, ErrorCode, Result};
pub use format::{
    BucketFormat, Compression, DEFAULT_DB_BLOCK_PAGES, DEFAULT_DB_PAGE_SIZE, DEFAULT_FS_CHUNK_SIZE,
    DurabilityMode, EncryptionAlgorithm, EncryptionConfig, HASH_ALGO_BLAKE3, HydrationMode,
    MAX_FS_CHUNK_SIZE, MIN_FS_CHUNK_SIZE, ROOT_NODE_ID, SPEC_VERSION, SyncMode, VfsConflictPolicy,
};
pub use hlc::Hlc;
pub use lru::ByteLruCache;
pub use ltx::{
    BlockEntry, DecodedLtx, EncodedLtx, LTX_FLAG_SNAPSHOT, LTX_FLAG_ZSTD_BLOCKS, LTX_HEADER_LEN,
    LTX_MAGIC, LTX_MAGIC_END, LTX_TRAILER_LEN, LTX_VERSION, LtxEncodeOptions, LtxHeader,
    LtxTrailer, PageDirectory, PageEntry, decode_dir_and_trailer, decode_ltx_block,
    decode_ltx_full, decode_ltx_header, decode_ltx_trailer, encode_ltx,
};
pub use manifest::{ChangeRef, HeadManifest, NodeManifest, SegmentRef, SnapshotRef};

/// Generates a new UUIDv7 string on native targets.
#[cfg(not(target_arch = "wasm32"))]
pub fn new_uuid_v7() -> String {
    uuid::Uuid::now_v7().to_string()
}
