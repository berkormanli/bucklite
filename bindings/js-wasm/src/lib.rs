//! Thin `wasm-bindgen` bridge exposing the canonical `bucklite-core` wire codecs
//! to Cloudflare Workers, browsers, Node, Bun, and Deno with zero OS dependencies.

use bucklite_core::{
    BKE1_HEADER_LEN, Bke1FrameSpan, Bke1Header, BucketFormat, BuckliteError, CellValue,
    ChangeBatch, ChangeOp, Compression, EncryptionKey, HeadManifest, Hlc, LtxEncodeOptions,
    NodeManifest, keys,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use wasm_bindgen::prelude::*;

fn to_js_err(err: BuckliteError) -> JsValue {
    JsValue::from_str(&format!("[{}] {}", err.code().as_str(), err))
}

fn parse_compression(s: &str) -> Result<Compression, JsValue> {
    match s {
        "zstd" => Ok(Compression::Zstd),
        "none" => Ok(Compression::None),
        other => Err(to_js_err(BuckliteError::invalid_input(format!(
            "invalid compression: {other:?}"
        )))),
    }
}

#[derive(Serialize)]
struct BlockEntryDto {
    file_offset: u64,
    comp_len: u32,
    raw_len: u32,
    first_page: u32,
    page_cnt: u16,
}

#[derive(Serialize)]
struct PageEntryDto {
    page_num: u32,
    block_idx: u32,
    offset_in_block: u32,
}

#[derive(Serialize)]
struct PageDirectoryDto {
    blocks: Vec<BlockEntryDto>,
    pages: Vec<PageEntryDto>,
}

fn dir_to_json(dir: &bucklite_core::PageDirectory) -> Result<String, JsValue> {
    let dto = PageDirectoryDto {
        blocks: dir
            .blocks
            .iter()
            .map(|b| BlockEntryDto {
                file_offset: b.file_offset,
                comp_len: b.comp_len,
                raw_len: b.raw_len,
                first_page: b.first_page,
                page_cnt: b.page_cnt,
            })
            .collect(),
        pages: dir
            .pages
            .iter()
            .map(|p| PageEntryDto {
                page_num: p.page_num,
                block_idx: p.block_idx,
                offset_in_block: p.offset_in_block,
            })
            .collect(),
    };
    serde_json::to_string(&dto).map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
}

#[derive(Deserialize)]
struct EncodeLtxMeta {
    is_snapshot: bool,
    page_size: u32,
    page_count: u32,
    block_pages: u32,
    min_tx: u64,
    max_tx: u64,
    timestamp_ms: u64,
    compression: String,
}

#[wasm_bindgen]
pub struct EncodedChunk {
    hash: String,
    bytes: Vec<u8>,
}

#[wasm_bindgen]
impl EncodedChunk {
    #[wasm_bindgen(getter)]
    pub fn hash(&self) -> String {
        self.hash.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn bytes(&self) -> Vec<u8> {
        self.bytes.clone()
    }
}

#[wasm_bindgen]
pub struct EncodedLtxResult {
    bytes: Vec<u8>,
    dir_offset: f64,
    dir_len: u32,
    dir_crc32: u32,
    directory_json: String,
}

#[wasm_bindgen]
impl EncodedLtxResult {
    #[wasm_bindgen(getter)]
    pub fn bytes(&self) -> Vec<u8> {
        self.bytes.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn dir_offset(&self) -> f64 {
        self.dir_offset
    }

    #[wasm_bindgen(getter)]
    pub fn dir_len(&self) -> u32 {
        self.dir_len
    }

    #[wasm_bindgen(getter)]
    pub fn dir_crc32(&self) -> u32 {
        self.dir_crc32
    }

    #[wasm_bindgen(getter)]
    pub fn directory_json(&self) -> String {
        self.directory_json.clone()
    }
}

#[wasm_bindgen]
pub fn hash_bytes(raw: &[u8]) -> String {
    bucklite_core::hash_bytes(raw)
}

#[wasm_bindgen]
pub fn encode_chunk(raw: &[u8], compression: &str) -> Result<EncodedChunk, JsValue> {
    let comp = parse_compression(compression)?;
    let (hash, bytes) = bucklite_core::encode_chunk(raw, comp).map_err(to_js_err)?;
    Ok(EncodedChunk { hash, bytes })
}

#[wasm_bindgen]
pub fn decode_chunk(encoded: &[u8], expected_hash: Option<String>) -> Result<Vec<u8>, JsValue> {
    bucklite_core::decode_chunk(encoded, expected_hash.as_deref()).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn encode_ltx(
    meta_json: &str,
    page_nums: &[u32],
    pages_flat: &[u8],
) -> Result<EncodedLtxResult, JsValue> {
    let meta: EncodeLtxMeta = serde_json::from_str(meta_json)
        .map_err(|e| to_js_err(BuckliteError::invalid_input(format!("invalid meta_json: {e}"))))?;
    let page_size = meta.page_size as usize;
    let expected_len = page_nums
        .len()
        .checked_mul(page_size)
        .ok_or_else(|| to_js_err(BuckliteError::invalid_input("pages buffer length overflow")))?;
    if pages_flat.len() != expected_len {
        return Err(to_js_err(BuckliteError::invalid_input(format!(
            "pages_flat length {} does not match {} * {}",
            pages_flat.len(),
            page_nums.len(),
            page_size
        ))));
    }

    let mut pages = BTreeMap::new();
    for (i, &pnum) in page_nums.iter().enumerate() {
        let start = i * page_size;
        pages.insert(pnum, pages_flat[start..start + page_size].to_vec());
    }

    let encoded = bucklite_core::encode_ltx(
        &pages,
        &LtxEncodeOptions {
            is_snapshot: meta.is_snapshot,
            page_size: meta.page_size,
            page_count: meta.page_count,
            block_pages: meta.block_pages,
            min_tx: meta.min_tx,
            max_tx: meta.max_tx,
            timestamp_ms: meta.timestamp_ms,
            compression: parse_compression(&meta.compression)?,
        },
    )
    .map_err(to_js_err)?;

    let directory_json = dir_to_json(&encoded.directory)?;
    Ok(EncodedLtxResult {
        bytes: encoded.bytes,
        dir_offset: encoded.trailer.dir_offset as f64,
        dir_len: encoded.trailer.dir_len,
        dir_crc32: encoded.trailer.dir_crc32,
        directory_json,
    })
}

#[wasm_bindgen]
pub fn decode_dir_and_trailer(
    slice: &[u8],
    expected_dir_len: Option<u32>,
) -> Result<String, JsValue> {
    let (dir, _trailer) =
        bucklite_core::decode_dir_and_trailer(slice, expected_dir_len).map_err(to_js_err)?;
    dir_to_json(&dir)
}

#[wasm_bindgen]
pub fn decode_ltx_block(
    block_bytes: &[u8],
    comp_len: u32,
    raw_len: u32,
    zstd_blocks: bool,
) -> Result<Vec<u8>, JsValue> {
    let entry = bucklite_core::BlockEntry {
        file_offset: 0,
        comp_len,
        raw_len,
        first_page: 1,
        page_cnt: 0,
    };
    bucklite_core::decode_ltx_block(block_bytes, &entry, zstd_blocks).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn validate_bucket_format(json: &str) -> Result<String, JsValue> {
    let fmt: BucketFormat = serde_json::from_str(json)
        .map_err(|e| to_js_err(BuckliteError::corrupt_chunk(format!("invalid format.json: {e}"))))?;
    fmt.validate().map_err(to_js_err)?;
    serde_json::to_string(&fmt).map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
}

#[wasm_bindgen]
pub fn validate_head_manifest(json: &str) -> Result<String, JsValue> {
    let m: HeadManifest = serde_json::from_str(json)
        .map_err(|e| to_js_err(BuckliteError::corrupt_chunk(format!("invalid head.json: {e}"))))?;
    m.validate().map_err(to_js_err)?;
    serde_json::to_string(&m).map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
}

#[wasm_bindgen]
pub fn fs_chunk_key(prefix: &str, hash: &str) -> Result<String, JsValue> {
    keys::fs_chunk_key(prefix, hash).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn ltx_key(prefix: &str, epoch: u32, min_tx: f64, max_tx: f64) -> String {
    keys::ltx_key(prefix, epoch, min_tx as u64, max_tx as u64)
}

#[wasm_bindgen]
pub fn snapshot_key(prefix: &str, txid: f64) -> String {
    keys::snapshot_key(prefix, txid as u64)
}

#[wasm_bindgen]
pub fn parse_chunk_hash_from_key(key: &str) -> Option<String> {
    keys::parse_chunk_hash_from_key(key).map(str::to_string)
}

#[derive(Serialize, Deserialize)]
struct TypedCellDto {
    t: String,
    #[serde(default)]
    v: serde_json::Value,
}

#[derive(Serialize, Deserialize)]
struct ChangeOpDto {
    table: String,
    pk: Vec<TypedCellDto>,
    col: String,
    val: TypedCellDto,
    hlc: String,
    #[serde(default)]
    tombstone: bool,
}

#[derive(Serialize, Deserialize)]
struct ChangeBatchDto {
    node_id: String,
    seq: u32,
    hlc_min: String,
    hlc_max: String,
    ops: Vec<ChangeOpDto>,
}

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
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

fn b64_decode(input: &str) -> Result<Vec<u8>, JsValue> {
    let bytes = input.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err(to_js_err(BuckliteError::invalid_input(
            "invalid base64 length",
        )));
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let v0 = b64_val(chunk[0])
            .ok_or_else(|| to_js_err(BuckliteError::invalid_input("invalid base64 char")))?;
        let v1 = b64_val(chunk[1])
            .ok_or_else(|| to_js_err(BuckliteError::invalid_input("invalid base64 char")))?;
        let v2 = if chunk[2] == b'=' {
            None
        } else {
            Some(
                b64_val(chunk[2]).ok_or_else(|| {
                    to_js_err(BuckliteError::invalid_input("invalid base64 char"))
                })?,
            )
        };
        let v3 = if chunk[3] == b'=' {
            None
        } else {
            Some(
                b64_val(chunk[3]).ok_or_else(|| {
                    to_js_err(BuckliteError::invalid_input("invalid base64 char"))
                })?,
            )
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

fn dto_to_cell(dto: TypedCellDto) -> Result<CellValue, JsValue> {
    match dto.t.as_str() {
        "null" => Ok(CellValue::Null),
        "bool" => Ok(CellValue::Bool(dto.v.as_bool().unwrap_or(false))),
        "int" => Ok(CellValue::Integer(
            dto.v
                .as_i64()
                .ok_or_else(|| to_js_err(BuckliteError::invalid_input("expected integer cell")))?,
        )),
        "float" => Ok(CellValue::Float(
            dto.v
                .as_f64()
                .ok_or_else(|| to_js_err(BuckliteError::invalid_input("expected float cell")))?,
        )),
        "text" => Ok(CellValue::Text(dto.v.as_str().unwrap_or("").to_string())),
        "bytes" => {
            let b64 = dto.v.as_str().unwrap_or("");
            Ok(CellValue::Bytes(b64_decode(b64)?))
        }
        other => Err(to_js_err(BuckliteError::invalid_input(format!(
            "unknown cell type: {other:?}"
        )))),
    }
}

fn cell_to_dto(cell: CellValue) -> TypedCellDto {
    match cell {
        CellValue::Null => TypedCellDto {
            t: "null".to_string(),
            v: serde_json::Value::Null,
        },
        CellValue::Bool(b) => TypedCellDto {
            t: "bool".to_string(),
            v: serde_json::Value::Bool(b),
        },
        CellValue::Integer(i) => TypedCellDto {
            t: "int".to_string(),
            v: serde_json::Value::from(i),
        },
        CellValue::Float(f) => TypedCellDto {
            t: "float".to_string(),
            v: serde_json::Value::from(f),
        },
        CellValue::Text(s) => TypedCellDto {
            t: "text".to_string(),
            v: serde_json::Value::String(s),
        },
        CellValue::Bytes(b) => TypedCellDto {
            t: "bytes".to_string(),
            v: serde_json::Value::String(b64_encode(&b)),
        },
    }
}

#[wasm_bindgen]
pub fn encode_chg(batch_json: &str, compression: &str) -> Result<Vec<u8>, JsValue> {
    let dto: ChangeBatchDto = serde_json::from_str(batch_json)
        .map_err(|e| to_js_err(BuckliteError::invalid_input(format!("invalid batch_json: {e}"))))?;
    let hlc_min: Hlc = dto.hlc_min.parse().map_err(to_js_err)?;
    let hlc_max: Hlc = dto.hlc_max.parse().map_err(to_js_err)?;
    let mut ops = Vec::with_capacity(dto.ops.len());
    for op in dto.ops {
        let mut pk = Vec::with_capacity(op.pk.len());
        for p in op.pk {
            pk.push(dto_to_cell(p)?);
        }
        ops.push(ChangeOp {
            table: op.table,
            pk,
            col: op.col,
            val: dto_to_cell(op.val)?,
            hlc: op.hlc.parse().map_err(to_js_err)?,
            tombstone: op.tombstone,
        });
    }
    let batch = ChangeBatch {
        node_id: dto.node_id,
        seq: dto.seq,
        hlc_min,
        hlc_max,
        ops,
    };
    bucklite_core::encode_chg(&batch, parse_compression(compression)?).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn decode_chg(encoded: &[u8]) -> Result<String, JsValue> {
    let batch = bucklite_core::decode_chg(encoded).map_err(to_js_err)?;
    let dto = ChangeBatchDto {
        node_id: batch.node_id,
        seq: batch.seq,
        hlc_min: batch.hlc_min.to_string(),
        hlc_max: batch.hlc_max.to_string(),
        ops: batch
            .ops
            .into_iter()
            .map(|op| ChangeOpDto {
                table: op.table,
                pk: op.pk.into_iter().map(cell_to_dto).collect(),
                col: op.col,
                val: cell_to_dto(op.val),
                hlc: op.hlc.to_string(),
                tombstone: op.tombstone,
            })
            .collect(),
    };
    serde_json::to_string(&dto).map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
}

#[wasm_bindgen]
pub fn validate_node_manifest(json: &str) -> Result<String, JsValue> {
    let m: NodeManifest = serde_json::from_str(json).map_err(|e| {
        to_js_err(BuckliteError::corrupt_chunk(format!(
            "invalid node manifest JSON: {e}"
        )))
    })?;
    if m.node_id.is_empty() {
        return Err(to_js_err(BuckliteError::corrupt_chunk(
            "node manifest node_id must not be empty",
        )));
    }
    serde_json::to_string(&m).map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
}

#[wasm_bindgen]
pub fn change_key(prefix: &str, node_id: &str, hlc_max_ms: f64, seq: u32) -> Result<String, JsValue> {
    keys::change_key(prefix, node_id, hlc_max_ms as u64, seq).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn node_manifest_key(prefix: &str, node_id: &str) -> Result<String, JsValue> {
    keys::node_manifest_key(prefix, node_id).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn nodes_manifest_prefix(prefix: &str) -> String {
    keys::nodes_manifest_prefix(prefix)
}

#[derive(Serialize, Deserialize)]
struct Bke1HeaderDto {
    version: u8,
    cipher: u8,
    frame_size: u32,
    plaintext_len: f64,
    salt_hex: String,
    nonce_prefix_hex: String,
    flags: u16,
}

impl Bke1HeaderDto {
    fn from_header(h: &Bke1Header) -> Self {
        Self {
            version: h.version,
            cipher: h.cipher,
            frame_size: h.frame_size,
            plaintext_len: h.plaintext_len as f64,
            salt_hex: hex::encode(h.salt),
            nonce_prefix_hex: hex::encode(h.nonce_prefix),
            flags: h.flags,
        }
    }

    fn to_header(&self) -> Result<Bke1Header, JsValue> {
        let salt_bytes = hex::decode(&self.salt_hex)
            .map_err(|e| to_js_err(BuckliteError::corrupt_chunk(format!("invalid salt hex: {e}"))))?;
        let nonce_bytes = hex::decode(&self.nonce_prefix_hex).map_err(|e| {
            to_js_err(BuckliteError::corrupt_chunk(format!(
                "invalid nonce prefix hex: {e}"
            )))
        })?;
        let salt: [u8; 16] = salt_bytes
            .try_into()
            .map_err(|_| to_js_err(BuckliteError::corrupt_chunk("BKE1 salt must be 16 bytes")))?;
        let nonce_prefix: [u8; 8] = nonce_bytes.try_into().map_err(|_| {
            to_js_err(BuckliteError::corrupt_chunk(
                "BKE1 nonce prefix must be 8 bytes",
            ))
        })?;
        Ok(Bke1Header {
            version: self.version,
            cipher: self.cipher,
            frame_size: self.frame_size,
            plaintext_len: self.plaintext_len as u64,
            salt,
            nonce_prefix,
            flags: self.flags,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Bke1FrameSpanDto {
    first_frame: u32,
    last_frame: u32,
    ct_start: f64,
    ct_end: f64,
    plaintext_offset_in_first_frame: usize,
    plaintext_range_len: usize,
}

#[wasm_bindgen]
pub fn bke1_header_len() -> usize {
    BKE1_HEADER_LEN
}

#[wasm_bindgen]
pub fn encrypt_object_bke1(
    master_key: &str,
    object_key: &str,
    plaintext: &[u8],
) -> Result<Vec<u8>, JsValue> {
    let key = EncryptionKey::parse(master_key).map_err(to_js_err)?;
    bucklite_core::encrypt_object(&key, object_key, plaintext).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn decrypt_object_bke1(
    master_key: &str,
    object_key: &str,
    ciphertext: &[u8],
) -> Result<Vec<u8>, JsValue> {
    let key = EncryptionKey::parse(master_key).map_err(to_js_err)?;
    bucklite_core::decrypt_object(&key, object_key, ciphertext).map_err(to_js_err)
}

#[wasm_bindgen]
pub fn parse_bke1_header_json(bytes: &[u8]) -> Result<String, JsValue> {
    let hdr = bucklite_core::parse_bke1_header(bytes).map_err(to_js_err)?;
    serde_json::to_string(&Bke1HeaderDto::from_header(&hdr))
        .map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
}

#[wasm_bindgen]
pub fn bke1_ciphertext_range_json(
    header_json: &str,
    start: f64,
    end: f64,
) -> Result<Option<String>, JsValue> {
    let hdr_dto: Bke1HeaderDto = serde_json::from_str(header_json)
        .map_err(|e| to_js_err(BuckliteError::invalid_input(format!("invalid BKE1 header JSON: {e}"))))?;
    let hdr = hdr_dto.to_header()?;
    let span = bucklite_core::bke1_ciphertext_range_for_plaintext_range(
        &hdr,
        (start.max(0.0) as u64)..(end.max(0.0) as u64),
    )
    .map_err(to_js_err)?;
    match span {
        None => Ok(None),
        Some(s) => {
            let dto = Bke1FrameSpanDto {
                first_frame: s.first_frame,
                last_frame: s.last_frame,
                ct_start: s.ciphertext_range.start as f64,
                ct_end: s.ciphertext_range.end as f64,
                plaintext_offset_in_first_frame: s.plaintext_offset_in_first_frame,
                plaintext_range_len: s.plaintext_range_len,
            };
            serde_json::to_string(&dto)
                .map(Some)
                .map_err(|e| to_js_err(BuckliteError::internal(e.to_string())))
        }
    }
}

#[wasm_bindgen]
pub fn decrypt_bke1_frames_range(
    master_key: &str,
    object_key: &str,
    header_json: &str,
    span_json: &str,
    ciphertext_slice: &[u8],
) -> Result<Vec<u8>, JsValue> {
    let key = EncryptionKey::parse(master_key).map_err(to_js_err)?;
    let hdr_dto: Bke1HeaderDto = serde_json::from_str(header_json)
        .map_err(|e| to_js_err(BuckliteError::invalid_input(format!("invalid BKE1 header JSON: {e}"))))?;
    let hdr = hdr_dto.to_header()?;
    let span_dto: Bke1FrameSpanDto = serde_json::from_str(span_json)
        .map_err(|e| to_js_err(BuckliteError::invalid_input(format!("invalid BKE1 span JSON: {e}"))))?;
    let span = Bke1FrameSpan {
        first_frame: span_dto.first_frame,
        last_frame: span_dto.last_frame,
        ciphertext_range: (span_dto.ct_start as u64)..(span_dto.ct_end as u64),
        plaintext_offset_in_first_frame: span_dto.plaintext_offset_in_first_frame,
        plaintext_range_len: span_dto.plaintext_range_len,
    };
    bucklite_core::decrypt_bke1_frames_range(&key, object_key, &hdr, &span, ciphertext_slice)
        .map_err(to_js_err)
}
