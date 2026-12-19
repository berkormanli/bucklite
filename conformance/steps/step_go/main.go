package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"

	bucklite "github.com/berkormanli/bucklite/bindings/go"
)

func main() {
	bucket := flag.String("bucket", "", "S3 URI")
	endpoint := flag.String("endpoint", "", "S3 mock endpoint")
	bucketName := flag.String("bucket-name", "conformance-bucket", "Raw bucket name for admin backdate")
	prefix := flag.String("prefix", "interop/", "Key prefix for admin backdate")
	flag.Parse()

	if *bucket == "" || *endpoint == "" {
		log.Fatal("missing --bucket or --endpoint")
	}

	ctx := context.Background()
	vault, err := bucklite.OpenVault(ctx, bucklite.Config{
		Bucket:    *bucket,
		Endpoint:  *endpoint,
		Region:    "us-east-1",
		Hydration: bucklite.OnDemand,
		NodeID:    "go-conformance",
		Credentials: &bucklite.Credentials{
			AccessKeyID:     "test",
			SecretAccessKey: "test",
		},
	})
	if err != nil {
		log.Fatalf("OpenVault failed: %v", err)
	}
	defer func() { _ = vault.Close() }()

	// Verify all 3 upstream rows via database/sql driver.
	sqlDB := vault.DB.SQLDB()
	defer func() { _ = sqlDB.Close() }()

	rows, err := sqlDB.QueryContext(ctx, "SELECT id, writer, note FROM ledger ORDER BY id")
	if err != nil {
		log.Fatalf("query ledger failed: %v", err)
	}
	type row struct {
		ID     int64
		Writer string
		Note   string
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.ID, &r.Writer, &r.Note); err != nil {
			log.Fatalf("scan failed: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 3 || got[0].Writer != "rust" || got[1].Writer != "node" || got[2].Writer != "bun" {
		log.Fatalf("unexpected rows before go append: %+v", got)
	}

	// Append row 4 and unlink temporary file scheduled for GC.
	if _, err := sqlDB.ExecContext(ctx, "INSERT INTO ledger (id, writer, note) VALUES (?, ?, ?)", 4, "go", "compacted-by-go"); err != nil {
		log.Fatalf("insert go row failed: %v", err)
	}
	if err := vault.FS.Unlink(ctx, "/shared/temp_to_gc.bin"); err != nil {
		log.Fatalf("unlink temp_to_gc.bin failed: %v", err)
	}
	if _, err := vault.Sync(ctx); err != nil {
		log.Fatalf("sync failed: %v", err)
	}

	// Backdate objects on the mock S3 server so GC sweeps orphaned chunks and old segments.
	backdateBody, _ := json.Marshal(map[string]any{
		"bucket": *bucketName,
		"prefix": *prefix,
		"tsMs":   1000,
	})
	resp, err := http.Post(*endpoint+"/__admin/backdate", "application/json", bytes.NewReader(backdateBody))
	if err != nil {
		log.Fatalf("backdate failed: %v", err)
	}
	_ = resp.Body.Close()

	zero := uint64(0)
	gc, err := vault.CompactAndGC(ctx, &bucklite.GcOptions{
		ForceCompaction:   true,
		RetentionWindowMs: &zero,
		GracePeriodMs:     &zero,
	})
	if err != nil {
		log.Fatalf("CompactAndGC failed: %v", err)
	}
	if !gc.Compacted {
		log.Fatalf("expected compacted=true, got %+v", gc)
	}
	if gc.DeletedSegments < 1 {
		log.Fatalf("expected deletedSegments >= 1, got %+v", gc)
	}
	if gc.DeletedChunks < 1 || gc.ReclaimedBytes == 0 {
		log.Fatalf("expected deletedChunks >= 1 and reclaimedBytes > 0, got %+v", gc)
	}

	fmt.Printf("PASS: go appended row 4, unlinked temp file, compacted=%v deletedSegments=%d deletedChunks=%d reclaimedBytes=%d\n",
		gc.Compacted, gc.DeletedSegments, gc.DeletedChunks, gc.ReclaimedBytes)
}
