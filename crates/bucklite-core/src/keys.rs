use crate::error::{BuckliteError, Result};

/// Normalizes a bucket key prefix: strips leading/trailing `/`.
/// Returns `""` when empty, or `"{trimmed}/"` when non-empty.
pub fn normalize_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("{trimmed}/")
    }
}

/// Validates that `hash` is a 64-character lowercase hexadecimal BLAKE3 digest.
pub fn validate_blake3_hex(hash: &str) -> Result<()> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(BuckliteError::invalid_input(format!(
            "invalid BLAKE3 hex hash: expected 64 lowercase hex chars, got {hash:?}"
        )));
    }
    Ok(())
}

/// Returns the immutable bucket configuration key: `<prefix>format.json`.
pub fn format_key(prefix: &str) -> String {
    format!("{}format.json", normalize_prefix(prefix))
}

/// Returns the sharded file chunk prefix: `<prefix>chunks/fs/`.
pub fn fs_chunks_prefix(prefix: &str) -> String {
    format!("{}chunks/fs/", normalize_prefix(prefix))
}

/// Returns the content-addressed file chunk key: `<prefix>chunks/fs/<h[0..2]>/<h>.chk`.
pub fn fs_chunk_key(prefix: &str, blake3_hex: &str) -> Result<String> {
    validate_blake3_hex(blake3_hex)?;
    Ok(format!(
        "{}chunks/fs/{}/{}.chk",
        normalize_prefix(prefix),
        &blake3_hex[0..2],
        blake3_hex
    ))
}

/// Extracts the 64-char BLAKE3 hex hash from a `chunks/fs/<hh>/<hash>.chk` key.
pub fn parse_chunk_hash_from_key(key: &str) -> Option<&str> {
    let pos = key.find("chunks/fs/")?;
    let rest = &key[pos + "chunks/fs/".len()..];
    let (shard, file) = rest.split_once('/')?;
    if shard.len() != 2 {
        return None;
    }
    let hash = file.strip_suffix(".chk")?;
    if validate_blake3_hex(hash).is_err() || !hash.starts_with(shard) {
        return None;
    }
    Some(hash)
}

/// Returns the snapshot object key: `<prefix>db/snapshots/<txid_16hex>.snap`.
pub fn snapshot_key(prefix: &str, txid: u64) -> String {
    format!("{}db/snapshots/{txid:016x}.snap", normalize_prefix(prefix))
}

/// Returns the LTX segment key: `<prefix>db/ltx/<epoch_8hex>/<min_tx_16hex>-<max_tx_16hex>.ltx`.
pub fn ltx_key(prefix: &str, epoch: u32, min_tx: u64, max_tx: u64) -> String {
    format!(
        "{}db/ltx/{epoch:08x}/{min_tx:016x}-{max_tx:016x}.ltx",
        normalize_prefix(prefix)
    )
}

/// Returns the Mode B change-set key: `<prefix>db/changes/<node_id>/<hlc_ms_16hex>-<seq_8hex>.chg`.
pub fn change_key(prefix: &str, node_id: &str, hlc_ms: u64, seq: u32) -> Result<String> {
    if node_id.is_empty() || node_id.contains('/') {
        return Err(BuckliteError::invalid_input(format!(
            "invalid node_id for change key: {node_id:?}"
        )));
    }
    Ok(format!(
        "{}db/changes/{node_id}/{hlc_ms:016x}-{seq:08x}.chg",
        normalize_prefix(prefix)
    ))
}

/// Returns the Mode A head manifest key: `<prefix>manifests/head.json`.
pub fn head_manifest_key(prefix: &str) -> String {
    format!("{}manifests/head.json", normalize_prefix(prefix))
}

/// Returns the Mode B node manifests prefix: `<prefix>manifests/nodes/`.
pub fn nodes_manifest_prefix(prefix: &str) -> String {
    format!("{}manifests/nodes/", normalize_prefix(prefix))
}

/// Returns the Mode B per-node manifest key: `<prefix>manifests/nodes/<node_id>.json`.
pub fn node_manifest_key(prefix: &str, node_id: &str) -> Result<String> {
    if node_id.is_empty() || node_id.contains('/') {
        return Err(BuckliteError::invalid_input(format!(
            "invalid node_id for manifest key: {node_id:?}"
        )));
    }
    Ok(format!(
        "{}manifests/nodes/{node_id}.json",
        normalize_prefix(prefix)
    ))
}

/// Returns the optional GC audit log key: `<prefix>gc/sweep-<unix_ms>.json`.
pub fn gc_sweep_key(prefix: &str, unix_ms: u64) -> String {
    format!("{}gc/sweep-{unix_ms}.json", normalize_prefix(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_normalization() {
        assert_eq!(normalize_prefix(""), "");
        assert_eq!(normalize_prefix("/"), "");
        assert_eq!(normalize_prefix("///"), "");
        assert_eq!(normalize_prefix("app"), "app/");
        assert_eq!(normalize_prefix("/tenants/acme/"), "tenants/acme/");
    }

    #[test]
    fn canonical_keys_match_spec() {
        let h = "a3f0".repeat(16);
        assert_eq!(format_key("app"), "app/format.json");
        assert_eq!(
            fs_chunk_key("", &h).unwrap(),
            format!("chunks/fs/a3/{h}.chk")
        );
        assert_eq!(
            parse_chunk_hash_from_key(&format!("app/chunks/fs/a3/{h}.chk")),
            Some(h.as_str())
        );
        assert_eq!(
            parse_chunk_hash_from_key(&format!("chunks/fs/ff/{h}.chk")),
            None
        );
        assert_eq!(snapshot_key("", 0x1e), "db/snapshots/000000000000001e.snap");
        assert_eq!(
            ltx_key("", 1, 0x1f, 0x28),
            "db/ltx/00000001/000000000000001f-0000000000000028.ltx"
        );
        assert_eq!(
            change_key("", "node-berlin-02", 0x019b_3c4a_015e, 0x6c).unwrap(),
            "db/changes/node-berlin-02/0000019b3c4a015e-0000006c.chg"
        );
        assert_eq!(head_manifest_key("/app/"), "app/manifests/head.json");
        assert_eq!(
            node_manifest_key("", "node-1").unwrap(),
            "manifests/nodes/node-1.json"
        );
        assert_eq!(
            gc_sweep_key("app", 1766130000000),
            "app/gc/sweep-1766130000000.json"
        );
    }

    #[test]
    fn rejects_invalid_hashes_and_node_ids() {
        assert!(fs_chunk_key("", "ABC").is_err());
        assert!(fs_chunk_key("", &"A".repeat(64)).is_err());
        assert!(change_key("", "bad/node", 1, 1).is_err());
        assert!(node_manifest_key("", "").is_err());
    }
}
