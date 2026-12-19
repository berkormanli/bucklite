package bucklite

import "encoding/json"

// SyncMode selects the replication protocol stored in format.json.
type SyncMode string

const (
	SingleWriter SyncMode = "single_writer"
	// MultiWriter is experimental: lock-free CRDT/HLC logical change-set replication.
	// Does not yet support schema-evolution synchronization or .chg compaction.
	MultiWriter SyncMode = "multi_writer"
)

// DurabilityMode controls when local SQLite commits are synced to object storage.
type DurabilityMode string

const (
	// DurabilityManual keeps commits local until Sync() is called (or AutoSyncIntervalMs ticks).
	DurabilityManual DurabilityMode = "manual"
	// DurabilitySyncOnCommit calls Sync() automatically after every autocommit write or transaction commit.
	DurabilitySyncOnCommit DurabilityMode = "sync_on_commit"
)

// EncryptionConfig records client-side encryption metadata in plaintext format.json.
type EncryptionConfig struct {
	Algorithm string `json:"algorithm"`
	KeyID     string `json:"key_id,omitempty"`
}

// RestoreTarget selects a historical Mode A point-in-time restore target.
// Exactly one of TxID or TimestampMs should be set.
type RestoreTarget struct {
	TxID        *uint64 `json:"txid,omitempty"`
	TimestampMs *uint64 `json:"timestamp_ms,omitempty"`
}

// RestorePoint describes a reconstructable historical transaction.
type RestorePoint struct {
	TxID        uint64 `json:"txid"`
	MinTx       uint64 `json:"min_tx"`
	TimestampMs uint64 `json:"timestamp_ms"`
	IsSnapshot  bool   `json:"is_snapshot"`
	PageCount   uint32 `json:"page_count"`
	Key         string `json:"key"`
}

// RestoreResult summarizes a completed point-in-time restore.
type RestoreResult struct {
	RestoredFromTxID uint64 `json:"restored_from_txid"`
	NewTxID          uint64 `json:"new_txid"`
	Epoch            uint32 `json:"epoch"`
	PageCount        uint32 `json:"page_count"`
}

// HydrationMode controls how SQLite pages are fetched from object storage.
type HydrationMode string

const (
	Eager      HydrationMode = "eager"
	Background HydrationMode = "background"
	OnDemand   HydrationMode = "on_demand"
)

// Compression selects the chunk/segment compression algorithm.
type Compression string

const (
	CompressionZstd Compression = "zstd"
	CompressionNone Compression = "none"
)

// VfsConflictPolicy selects the Mode B conflict resolution rule for VFS paths.
type VfsConflictPolicy string

const (
	ConflictLWW  VfsConflictPolicy = "lww"
	ConflictCopy VfsConflictPolicy = "conflict_copy"
)

// Credentials holds explicit S3/R2 access credentials.
type Credentials struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
}

// Config configures OpenVault.
type Config struct {
	Bucket              string            `json:"bucket"`
	Endpoint            string            `json:"endpoint,omitempty"`
	Region              string            `json:"region,omitempty"`
	Credentials         *Credentials      `json:"credentials,omitempty"`
	SyncMode            SyncMode          `json:"sync_mode,omitempty"`
	Hydration           HydrationMode     `json:"hydration,omitempty"`
	Durability          DurabilityMode    `json:"durability,omitempty"`
	EncryptionKey       string            `json:"encryption_key,omitempty"`
	EncryptionKeyID     string            `json:"encryption_key_id,omitempty"`
	LocalCacheDir       string            `json:"local_cache_dir,omitempty"`
	MaxCacheBytes       uint64            `json:"max_cache_bytes,omitempty"`
	ReadOnly            bool              `json:"read_only,omitempty"`
	NodeID              string            `json:"node_id,omitempty"`
	FsChunkSize         uint32            `json:"fs_chunk_size,omitempty"`
	DbPageSize          uint32            `json:"db_page_size,omitempty"`
	DbBlockPages        uint32            `json:"db_block_pages,omitempty"`
	Compression         Compression       `json:"compression,omitempty"`
	CompactionThreshold uint32            `json:"compaction_threshold,omitempty"`
	VfsConflictPolicy   VfsConflictPolicy `json:"vfs_conflict_policy,omitempty"`
	AutoSyncIntervalMs  uint64            `json:"auto_sync_interval_ms,omitempty"`
}

// BucketFormat mirrors format.json.
type BucketFormat struct {
	SpecVersion  uint32      `json:"spec_version"`
	HashAlgo     string      `json:"hash_algo"`
	FsChunkSize  uint32      `json:"fs_chunk_size"`
	DbPageSize   uint32      `json:"db_page_size"`
	DbBlockPages uint32      `json:"db_block_pages"`
	Compression  Compression       `json:"compression"`
	SyncMode     SyncMode          `json:"sync_mode"`
	Encryption   *EncryptionConfig `json:"encryption,omitempty"`
}

// HydrationStatus reports local SQLite block hydration progress.
type HydrationStatus struct {
	TotalLiveBlocks uint64 `json:"total_live_blocks"`
	HydratedBlocks  uint64 `json:"hydrated_blocks"`
	IsComplete      bool   `json:"is_complete"`
}

// FileStat describes a file or directory node in `_vfs_nodes`.
type FileStat struct {
	ID        string          `json:"id"`
	Path      string          `json:"path"`
	Name      string          `json:"name"`
	Kind      string          `json:"kind"` // "file" | "dir"
	Size      uint64          `json:"size"`
	MimeType  *string         `json:"mime_type,omitempty"`
	Meta      json.RawMessage `json:"meta,omitempty"`
	CreatedAt uint64          `json:"created_at"`
	UpdatedAt uint64          `json:"updated_at"`
}

// WriteOptions configures file writes to VaultFS.
type WriteOptions struct {
	MimeType      string         `json:"mime_type,omitempty"`
	Meta          map[string]any `json:"meta,omitempty"`
	CreateParents *bool          `json:"create_parents,omitempty"`
}

// SyncResult summarizes a Vault.Sync call.
type SyncResult struct {
	PushedTxCount   uint64   `json:"pushed_tx_count"`
	PulledTxCount   uint64   `json:"pulled_tx_count"`
	CurrentTxID     uint64   `json:"current_tx_id"`
	MergedPeerNodes []string `json:"merged_peer_nodes"`
}

// GcOptions configures Vault.CompactAndGC.
type GcOptions struct {
	CompactionThreshold *uint32 `json:"compaction_threshold,omitempty"`
	ForceCompaction     bool    `json:"force_compaction"`
	RetentionWindowMs   *uint64 `json:"retention_window_ms,omitempty"`
	GracePeriodMs       *uint64 `json:"grace_period_ms,omitempty"`
	WriteAuditLog       bool    `json:"write_audit_log"`
}

// GcResult summarizes a Vault.CompactAndGC run.
type GcResult struct {
	Compacted       bool    `json:"compacted"`
	SnapshotTxID    *uint64 `json:"snapshot_tx_id,omitempty"`
	DeletedSegments uint64  `json:"deleted_segments"`
	ScannedChunks   uint64  `json:"scanned_chunks"`
	LiveChunks      uint64  `json:"live_chunks"`
	DeletedChunks   uint64  `json:"deleted_chunks"`
	ReclaimedBytes  uint64  `json:"reclaimed_bytes"`
}

// ExecuteResult summarizes a DDL/DML statement execution.
type ExecuteResult struct {
	RowsAffected    uint64 `json:"rows_affected"`
	LastInsertRowID int64  `json:"last_insert_rowid"`
}

// QueryTable represents a column-ordered SQL result set.
type QueryTable struct {
	Columns []string
	Rows    [][]any
}
