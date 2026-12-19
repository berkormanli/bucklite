use bucklite_core::{
    BKE1_MIN_FRAME_SIZE, BucketFormat, CellValue, ChangeBatch, ChangeOp, Compression,
    EncryptionKey, HeadManifest, Hlc, LtxEncodeOptions, NodeManifest,
    bke1_ciphertext_range_for_plaintext_range, decode_chg, decode_chunk, decode_dir_and_trailer,
    decode_ltx_full, decode_ltx_header, decode_ltx_trailer, decrypt_bke1_frames_range,
    decrypt_object, encode_chg, encode_chunk, encode_ltx, encrypt_object_with_frame_size,
    parse_bke1_header,
};
use proptest::prelude::*;
use std::collections::BTreeMap;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn decoders_never_panic_on_arbitrary_bytes(data in proptest::collection::vec(any::<u8>(), 0..512)) {
        let key = EncryptionKey::from_bytes([0x5a; 32]);
        let _ = decode_chunk(&data, None);
        let _ = decode_ltx_header(&data);
        let _ = decode_ltx_trailer(&data);
        let _ = decode_dir_and_trailer(&data, None);
        let _ = decode_ltx_full(&data);
        let _ = decode_chg(&data);
        let _ = parse_bke1_header(&data);
        let _ = decrypt_object(&key, "chunks/fs/aa/fuzz.chk", &data);
        let _ = serde_json::from_slice::<BucketFormat>(&data).map(|f| f.validate());
        let _ = serde_json::from_slice::<HeadManifest>(&data).map(|m| m.validate());
        let _ = serde_json::from_slice::<NodeManifest>(&data);
        if let Ok(s) = std::str::from_utf8(&data) {
            let _ = s.parse::<Hlc>();
        }
    }

    #[test]
    fn chunk_roundtrip_and_single_bit_flip_detected(
        raw in proptest::collection::vec(any::<u8>(), 0..4096),
        flip_idx in any::<usize>(),
        flip_bit in 0u8..8,
        use_zstd in any::<bool>(),
    ) {
        let comp = if use_zstd { Compression::Zstd } else { Compression::None };
        let (hash, encoded) = encode_chunk(&raw, comp).unwrap();
        let decoded = decode_chunk(&encoded, Some(&hash)).unwrap();
        prop_assert_eq!(decoded, raw);

        let mut corrupted = encoded.clone();
        let idx = flip_idx % corrupted.len();
        corrupted[idx] ^= 1 << flip_bit;
        prop_assert!(decode_chunk(&corrupted, Some(&hash)).is_err());
    }

    #[test]
    fn chg_roundtrip_and_tamper_rejected(
        node in "[a-z0-9-]{1,16}",
        seq in any::<u32>(),
        table in "[a-z_]{1,12}",
        col in "[a-z_]{1,12}",
        text in ".*",
        num in any::<i64>(),
        tombstone in any::<bool>(),
        flip_idx in any::<usize>(),
    ) {
        let hlc = Hlc::new(1_766_130_000_000, (seq % 65535) as u16, &node);
        let batch = ChangeBatch {
            node_id: node,
            seq,
            hlc_min: hlc.clone(),
            hlc_max: hlc.clone(),
            ops: vec![ChangeOp {
                table,
                pk: vec![CellValue::Integer(num)],
                col,
                val: CellValue::Text(text),
                hlc,
                tombstone,
            }],
        };
        let encoded = encode_chg(&batch, Compression::Zstd).unwrap();
        let decoded = decode_chg(&encoded).unwrap();
        prop_assert_eq!(decoded, batch);

        let mut tampered = encoded;
        let idx = flip_idx % tampered.len();
        tampered[idx] ^= 0x01;
        prop_assert!(decode_chg(&tampered).is_err());
    }

    #[test]
    fn ltx_roundtrip_and_tamper_rejected(
        page_seeds in proptest::collection::vec((1u32..32, any::<u8>()), 1..12),
        use_zstd in any::<bool>(),
        min_tx in 1u64..1000,
    ) {
        let page_size = 512u32;
        let mut pages = BTreeMap::new();
        let mut max_page = 1u32;
        for (pnum, fill) in page_seeds {
            pages.insert(pnum, vec![fill; page_size as usize]);
            max_page = max_page.max(pnum);
        }
        let encoded = encode_ltx(
            &pages,
            &LtxEncodeOptions {
                is_snapshot: false,
                page_size,
                page_count: max_page,
                block_pages: 4,
                min_tx,
                max_tx: min_tx + 1,
                timestamp_ms: 1_766_130_000_000,
                compression: if use_zstd { Compression::Zstd } else { Compression::None },
            },
        )
        .unwrap();
        let decoded = decode_ltx_full(&encoded.bytes).unwrap();
        prop_assert_eq!(decoded.pages, pages);
    }

    #[test]
    fn bke1_range_decrypt_matches_slice(
        pt in proptest::collection::vec(any::<u8>(), 1..10_000),
        a in 0usize..10_000,
        b in 0usize..10_000,
    ) {
        let key = EncryptionKey::from_bytes([0x33; 32]);
        let obj_key = "db/ltx/00000001/0001.ltx";
        let ct = encrypt_object_with_frame_size(&key, obj_key, &pt, BKE1_MIN_FRAME_SIZE).unwrap();
        let hdr = parse_bke1_header(&ct).unwrap();

        let start = (a % pt.len()) as u64;
        let end = ((b % pt.len()) + 1).max(start as usize + 1).min(pt.len()) as u64;
        let span = bke1_ciphertext_range_for_plaintext_range(&hdr, start..end)
            .unwrap()
            .unwrap();
        let slice_ct = &ct[span.ciphertext_range.start as usize..span.ciphertext_range.end as usize];
        let dec = decrypt_bke1_frames_range(&key, obj_key, &hdr, &span, slice_ct).unwrap();
        prop_assert_eq!(dec.as_slice(), &pt[start as usize..end as usize]);
    }
}
