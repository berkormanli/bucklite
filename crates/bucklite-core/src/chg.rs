use crate::compress::{DEFAULT_ZSTD_LEVEL, compress_zstd, decompress_zstd};
use crate::error::{BuckliteError, Result};
use crate::format::Compression;
use crate::hlc::Hlc;
use serde::{Deserialize, Serialize};

/// Change-set binary magic (`"BCHG"`).
pub const CHG_MAGIC: &[u8; 4] = b"BCHG";
/// Flag bit 0: CBOR payload is zstd-compressed.
pub const CHG_FLAG_ZSTD: u8 = 0x01;
/// Fixed header size of a `.chg` envelope: 4 (magic) + 1 (flags) + 4 (raw_len) + 4 (crc32).
pub const CHG_HEADER_LEN: usize = 13;

/// Typed cell value carried in a Mode B logical change operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CellValue {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
}

/// Single cell-level LWW mutation inside a `ChangeBatch`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeOp {
    pub table: String,
    pub pk: Vec<CellValue>,
    pub col: String,
    pub val: CellValue,
    pub hlc: Hlc,
    #[serde(default)]
    pub tombstone: bool,
}

/// Logical change-set batch encoded as CBOR inside `.chg` files.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeBatch {
    pub node_id: String,
    pub seq: u32,
    pub hlc_min: Hlc,
    pub hlc_max: Hlc,
    pub ops: Vec<ChangeOp>,
}

/// Encodes a `ChangeBatch` into the `BCHG` `.chg` binary envelope (CBOR + optional zstd).
pub fn encode_chg(batch: &ChangeBatch, compression: Compression) -> Result<Vec<u8>> {
    let mut raw_cbor = Vec::new();
    ciborium::into_writer(batch, &mut raw_cbor)
        .map_err(|e| BuckliteError::internal(format!("CBOR encode failed: {e}")))?;
    let raw_len: u32 = raw_cbor
        .len()
        .try_into()
        .map_err(|_| BuckliteError::invalid_input("change batch length exceeds u32::MAX"))?;

    let (flags, payload_owned);
    let payload: &[u8] = match compression {
        Compression::Zstd if !raw_cbor.is_empty() => {
            let compressed = compress_zstd(&raw_cbor, DEFAULT_ZSTD_LEVEL)?;
            if compressed.len() < raw_cbor.len() {
                flags = CHG_FLAG_ZSTD;
                payload_owned = compressed;
                &payload_owned
            } else {
                flags = 0;
                &raw_cbor
            }
        }
        _ => {
            flags = 0;
            &raw_cbor
        }
    };

    let crc = crc32c::crc32c(payload);
    let mut out = Vec::with_capacity(CHG_HEADER_LEN + payload.len());
    out.extend_from_slice(CHG_MAGIC);
    out.push(flags);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Decodes and verifies a `BCHG` `.chg` binary envelope.
pub fn decode_chg(encoded: &[u8]) -> Result<ChangeBatch> {
    if encoded.len() < CHG_HEADER_LEN {
        return Err(BuckliteError::corrupt_chunk(format!(
            "change batch too short: {} bytes",
            encoded.len()
        )));
    }
    if &encoded[0..4] != CHG_MAGIC {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid change batch magic: expected BCHG, got {:?}",
            &encoded[0..4]
        )));
    }
    let flags = encoded[4];
    if (flags & !CHG_FLAG_ZSTD) != 0 {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid change batch flags: 0x{flags:02x}"
        )));
    }
    let raw_len = u32::from_le_bytes(encoded[5..9].try_into().unwrap()) as usize;
    let stored_crc = u32::from_le_bytes(encoded[9..13].try_into().unwrap());
    let payload = &encoded[CHG_HEADER_LEN..];

    let actual_crc = crc32c::crc32c(payload);
    if actual_crc != stored_crc {
        return Err(BuckliteError::corrupt_chunk(format!(
            "change batch CRC-32C mismatch: expected 0x{stored_crc:08x}, got 0x{actual_crc:08x}"
        )));
    }

    let raw_cbor = if (flags & CHG_FLAG_ZSTD) != 0 {
        decompress_zstd(payload, Some(raw_len))?
    } else {
        if payload.len() != raw_len {
            return Err(BuckliteError::corrupt_chunk(format!(
                "change batch raw length mismatch: expected {raw_len}, got {}",
                payload.len()
            )));
        }
        payload.to_vec()
    };

    ciborium::from_reader(raw_cbor.as_slice())
        .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid CBOR change batch: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_change_batch() {
        let batch = ChangeBatch {
            node_id: "node-berlin-02".to_string(),
            seq: 108,
            hlc_min: "1766130000100:0000:node-berlin-02".parse().unwrap(),
            hlc_max: "1766130000450:0002:node-berlin-02".parse().unwrap(),
            ops: vec![ChangeOp {
                table: "reports".to_string(),
                pk: vec![CellValue::Text(
                    "019b3c4a-7e21-7000-8000-000000000001".to_string(),
                )],
                col: "title".to_string(),
                val: CellValue::Text("Q4 Final Report".to_string()),
                hlc: "1766130000450:0001:node-berlin-02".parse().unwrap(),
                tombstone: false,
            }],
        };
        let encoded = encode_chg(&batch, Compression::Zstd).unwrap();
        assert_eq!(&encoded[0..4], b"BCHG");
        let decoded = decode_chg(&encoded).unwrap();
        assert_eq!(decoded, batch);

        let mut corrupted = encoded;
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0x01;
        assert_eq!(
            decode_chg(&corrupted).unwrap_err().code(),
            crate::error::ErrorCode::CorruptChunk
        );
    }

    #[test]
    fn round_trip_all_cell_value_variants() {
        let hlc: Hlc = "1766130000100:0001:node-a".parse().unwrap();
        let make_op = |col: &str, val: CellValue, tombstone: bool| ChangeOp {
            table: "items".to_string(),
            pk: vec![CellValue::Text("pk-1".to_string()), CellValue::Integer(7)],
            col: col.to_string(),
            val,
            hlc: hlc.clone(),
            tombstone,
        };
        let batch = ChangeBatch {
            node_id: "node-a".to_string(),
            seq: 1,
            hlc_min: hlc.clone(),
            hlc_max: hlc.clone(),
            ops: vec![
                make_op("c_null", CellValue::Null, false),
                make_op("c_bool", CellValue::Bool(true), false),
                make_op("c_int", CellValue::Integer(-42), false),
                make_op("c_float", CellValue::Float(3.5), false),
                make_op("c_text", CellValue::Text("hello".to_string()), false),
                make_op("c_blob", CellValue::Bytes(vec![0, 1, 255]), false),
                make_op("c_empty_blob", CellValue::Bytes(vec![]), false),
                make_op("__deleted", CellValue::Null, true),
            ],
        };
        let encoded = encode_chg(&batch, Compression::Zstd).unwrap();
        let decoded = decode_chg(&encoded).unwrap();
        assert_eq!(decoded, batch);
    }
}
