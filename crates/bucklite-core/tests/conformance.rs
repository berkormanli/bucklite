use bucklite_core::{
    BucketFormat, CellValue, ChangeBatch, ChangeOp, Compression, HeadManifest, LtxEncodeOptions,
    NodeManifest, decode_chg, decode_chunk, decode_dir_and_trailer, decode_ltx_full, encode_chg,
    encode_chunk, encode_ltx, hash_bytes,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Serialize, Deserialize)]
struct VectorExpectations {
    chunk_raw_hash: String,
    chunk_raw_len: usize,
    chunk_zstd_hash: String,
    chunk_zstd_len: usize,
    delta_page_count: usize,
    delta_sample_page: u32,
    delta_min_tx: u64,
    delta_max_tx: u64,
    snap_page_count: usize,
    snap_txid: u64,
    change_batch_seq: u32,
    change_batch_ops: usize,
}

fn vectors_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/vectors")
}

fn splitmix_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed;
    let mut out = vec![0u8; len];
    for b in &mut out {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        *b = (z ^ (z >> 31)) as u8;
    }
    out
}

fn make_deterministic_page(page_num: u32, page_size: usize) -> Vec<u8> {
    let mut page = vec![(page_num & 0xff) as u8; page_size];
    page[0..4].copy_from_slice(&page_num.to_le_bytes());
    page
}

#[test]
#[ignore]
fn generate_golden_vectors() {
    let dir = vectors_dir();
    fs::create_dir_all(&dir).unwrap();

    // 1. JSON configs & manifests.
    let fmt = BucketFormat::default();
    fs::write(
        dir.join("format_v1.json"),
        serde_json::to_string_pretty(&fmt).unwrap(),
    )
    .unwrap();

    let head = HeadManifest {
        spec_version: 1,
        epoch: 1,
        txid: 42,
        page_size: 4096,
        page_count: 1024,
        writer_id: "node-us-east-1".to_string(),
        updated_at: 1766130000000,
        snapshot: Some(bucklite_core::SnapshotRef {
            txid: 30,
            key: "db/snapshots/000000000000001e.snap".to_string(),
            dir_offset: 4192000,
            dir_len: 2304,
        }),
        segments: vec![bucklite_core::SegmentRef {
            min_tx: 31,
            max_tx: 40,
            key: "db/ltx/00000001/000000000000001f-0000000000000028.ltx".to_string(),
            dir_offset: 84200,
            dir_len: 412,
        }],
    };
    fs::write(
        dir.join("head_manifest_v1.json"),
        serde_json::to_string_pretty(&head).unwrap(),
    )
    .unwrap();

    let node_manifest = NodeManifest {
        node_id: "node-berlin-02".to_string(),
        latest_seq: 108,
        hlc_max: "1766130000450:0002:node-berlin-02".to_string(),
        updated_at: 1766130000455,
        changes: vec![
            bucklite_core::ChangeRef {
                seq: 107,
                key: "db/changes/node-berlin-02/0000019b3c4a0000-0000006b.chg".to_string(),
            },
            bucklite_core::ChangeRef {
                seq: 108,
                key: "db/changes/node-berlin-02/0000019b3c4a015e-0000006c.chg".to_string(),
            },
        ],
    };
    fs::write(
        dir.join("node_manifest_v1.json"),
        serde_json::to_string_pretty(&node_manifest).unwrap(),
    )
    .unwrap();

    // 2. Chunks.
    let raw_payload = splitmix_bytes(2048, 0x1234_5678_9abc_def0);
    let (raw_hash, raw_chk) = encode_chunk(&raw_payload, Compression::Zstd).unwrap();
    assert_eq!(raw_chk[4], 0);
    fs::write(dir.join("chunk_raw.chk"), &raw_chk).unwrap();

    let zstd_payload = b"Bucklite Wire Format v1 golden compressible vector.\n".repeat(100);
    let (zstd_hash, zstd_chk) = encode_chunk(&zstd_payload, Compression::Zstd).unwrap();
    assert_eq!(zstd_chk[4], 1);
    fs::write(dir.join("chunk_zstd.chk"), &zstd_chk).unwrap();

    // 3. Delta .ltx segment (multi-block).
    let mut delta_pages = BTreeMap::new();
    for p in [1u32, 3, 7, 15, 16, 17, 32, 33, 64] {
        delta_pages.insert(p, make_deterministic_page(p, 4096));
    }
    let delta = encode_ltx(
        &delta_pages,
        &LtxEncodeOptions {
            is_snapshot: false,
            page_size: 4096,
            page_count: 64,
            block_pages: 4,
            min_tx: 31,
            max_tx: 40,
            timestamp_ms: 1766130000000,
            compression: Compression::Zstd,
        },
    )
    .unwrap();
    fs::write(dir.join("segment_delta.ltx"), &delta.bytes).unwrap();

    // 4. Base .snap snapshot.
    let mut snap_pages = BTreeMap::new();
    for p in 1..=20u32 {
        snap_pages.insert(p, make_deterministic_page(p, 4096));
    }
    let snap = encode_ltx(
        &snap_pages,
        &LtxEncodeOptions {
            is_snapshot: true,
            page_size: 4096,
            page_count: 20,
            block_pages: 16,
            min_tx: 1,
            max_tx: 30,
            timestamp_ms: 1766130000000,
            compression: Compression::Zstd,
        },
    )
    .unwrap();
    fs::write(dir.join("snapshot_base.snap"), &snap.bytes).unwrap();

    // 5. Mode B .chg change batch.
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
    let chg_bytes = encode_chg(&batch, Compression::Zstd).unwrap();
    fs::write(dir.join("change_batch.chg"), &chg_bytes).unwrap();

    let expectations = VectorExpectations {
        chunk_raw_hash: raw_hash,
        chunk_raw_len: raw_payload.len(),
        chunk_zstd_hash: zstd_hash,
        chunk_zstd_len: zstd_payload.len(),
        delta_page_count: delta_pages.len(),
        delta_sample_page: 33,
        delta_min_tx: 31,
        delta_max_tx: 40,
        snap_page_count: snap_pages.len(),
        snap_txid: 30,
        change_batch_seq: batch.seq,
        change_batch_ops: batch.ops.len(),
    };
    fs::write(
        dir.join("manifest_vectors.json"),
        serde_json::to_string_pretty(&expectations).unwrap(),
    )
    .unwrap();
}

#[test]
fn verify_golden_conformance_vectors() {
    let dir = vectors_dir();
    let expectations: VectorExpectations =
        serde_json::from_slice(&fs::read(dir.join("manifest_vectors.json")).unwrap()).unwrap();

    // JSON manifests.
    let fmt: BucketFormat =
        serde_json::from_slice(&fs::read(dir.join("format_v1.json")).unwrap()).unwrap();
    fmt.validate().unwrap();

    let head: HeadManifest =
        serde_json::from_slice(&fs::read(dir.join("head_manifest_v1.json")).unwrap()).unwrap();
    head.validate().unwrap();
    assert_eq!(head.txid, 42);

    let node: NodeManifest =
        serde_json::from_slice(&fs::read(dir.join("node_manifest_v1.json")).unwrap()).unwrap();
    assert_eq!(node.latest_seq, 108);

    // Chunks.
    let raw_chk = fs::read(dir.join("chunk_raw.chk")).unwrap();
    let raw = decode_chunk(&raw_chk, Some(&expectations.chunk_raw_hash)).unwrap();
    assert_eq!(raw.len(), expectations.chunk_raw_len);
    assert_eq!(hash_bytes(&raw), expectations.chunk_raw_hash);

    let zstd_chk = fs::read(dir.join("chunk_zstd.chk")).unwrap();
    let zstd_raw = decode_chunk(&zstd_chk, Some(&expectations.chunk_zstd_hash)).unwrap();
    assert_eq!(zstd_raw.len(), expectations.chunk_zstd_len);
    assert_eq!(hash_bytes(&zstd_raw), expectations.chunk_zstd_hash);

    // Delta .ltx.
    let delta_bytes = fs::read(dir.join("segment_delta.ltx")).unwrap();
    let delta = decode_ltx_full(&delta_bytes).unwrap();
    assert!(!delta.header.is_snapshot());
    assert_eq!(delta.header.min_tx, expectations.delta_min_tx);
    assert_eq!(delta.header.max_tx, expectations.delta_max_tx);
    assert_eq!(delta.pages.len(), expectations.delta_page_count);
    let (dir_from_range, _) = decode_dir_and_trailer(
        &delta_bytes[delta.trailer.dir_offset as usize..],
        Some(delta.trailer.dir_len),
    )
    .unwrap();
    assert!(
        dir_from_range
            .find_page(expectations.delta_sample_page)
            .is_some()
    );
    assert_eq!(
        delta.pages[&expectations.delta_sample_page],
        make_deterministic_page(expectations.delta_sample_page, 4096)
    );

    // Snapshot .snap.
    let snap_bytes = fs::read(dir.join("snapshot_base.snap")).unwrap();
    let snap = decode_ltx_full(&snap_bytes).unwrap();
    assert!(snap.header.is_snapshot());
    assert_eq!(snap.header.max_tx, expectations.snap_txid);
    assert_eq!(snap.pages.len(), expectations.snap_page_count);

    // Change batch .chg.
    let chg_bytes = fs::read(dir.join("change_batch.chg")).unwrap();
    let batch = decode_chg(&chg_bytes).unwrap();
    assert_eq!(batch.seq, expectations.change_batch_seq);
    assert_eq!(batch.ops.len(), expectations.change_batch_ops);
    assert_eq!(batch.ops[0].table, "reports");
}
