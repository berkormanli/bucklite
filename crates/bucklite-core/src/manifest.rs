use crate::error::{BuckliteError, Result};
use crate::format::SPEC_VERSION;
use serde::{Deserialize, Serialize};

/// Reference to a compacted `.snap` base snapshot inside `manifests/head.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub txid: u64,
    pub key: String,
    pub dir_offset: u64,
    pub dir_len: u32,
}

/// Reference to an incremental `.ltx` segment inside `manifests/head.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentRef {
    pub min_tx: u64,
    pub max_tx: u64,
    pub key: String,
    pub dir_offset: u64,
    pub dir_len: u32,
}

/// Mode A CAS-guarded database head manifest stored at `<prefix>manifests/head.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadManifest {
    pub spec_version: u32,
    pub epoch: u32,
    pub txid: u64,
    pub page_size: u32,
    pub page_count: u32,
    pub writer_id: String,
    pub updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotRef>,
    #[serde(default)]
    pub segments: Vec<SegmentRef>,
}

impl HeadManifest {
    pub fn validate(&self) -> Result<()> {
        if self.spec_version > SPEC_VERSION {
            return Err(BuckliteError::unsupported_version(format!(
                "head manifest spec_version {} is newer than supported version {SPEC_VERSION}",
                self.spec_version
            )));
        }
        if !self.page_size.is_power_of_two() || !(512..=65536).contains(&self.page_size) {
            return Err(BuckliteError::invalid_input(format!(
                "invalid page_size {} in head manifest",
                self.page_size
            )));
        }
        Ok(())
    }
}

/// Reference to an immutable `.chg` batch inside a per-node manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeRef {
    pub seq: u32,
    pub key: String,
}

/// Mode B per-node watermark manifest stored at `<prefix>manifests/nodes/<node_id>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeManifest {
    pub node_id: String,
    pub latest_seq: u32,
    pub hlc_max: String,
    pub updated_at: u64,
    #[serde(default)]
    pub changes: Vec<ChangeRef>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_manifest_matches_wire_spec_json() {
        let json = r#"{
            "spec_version": 1,
            "epoch": 1,
            "txid": 42,
            "page_size": 4096,
            "page_count": 1024,
            "writer_id": "node-us-east-1",
            "updated_at": 1766130000000,
            "snapshot": {
                "txid": 30,
                "key": "db/snapshots/000000000000001e.snap",
                "dir_offset": 4192000,
                "dir_len": 2304
            },
            "segments": [
                {
                    "min_tx": 31,
                    "max_tx": 40,
                    "key": "db/ltx/00000001/000000000000001f-0000000000000028.ltx",
                    "dir_offset": 84200,
                    "dir_len": 412
                }
            ]
        }"#;
        let m: HeadManifest = serde_json::from_str(json).unwrap();
        m.validate().unwrap();
        assert_eq!(m.txid, 42);
        assert_eq!(m.snapshot.as_ref().unwrap().txid, 30);
        assert_eq!(m.segments.len(), 1);
    }

    #[test]
    fn node_manifest_matches_wire_spec_json() {
        let json = r#"{
            "node_id": "node-berlin-02",
            "latest_seq": 108,
            "hlc_max": "1766130000450:0002:node-berlin-02",
            "updated_at": 1766130000455,
            "changes": [
                { "seq": 107, "key": "db/changes/node-berlin-02/0000019b3c4a0000-0000006b.chg" },
                { "seq": 108, "key": "db/changes/node-berlin-02/0000019b3c4a015e-0000006c.chg" }
            ]
        }"#;
        let m: NodeManifest = serde_json::from_str(json).unwrap();
        assert_eq!(m.latest_seq, 108);
        assert_eq!(m.changes.len(), 2);
    }
}
