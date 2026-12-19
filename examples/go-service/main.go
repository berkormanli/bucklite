package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"

	bucklite "github.com/berkormanli/bucklite/bindings/go"
)

func main() {
	bucket := flag.String("bucket", "memory://go-service-demo", "S3 or memory:// bucket URI")
	endpoint := flag.String("endpoint", "", "Optional S3-compatible endpoint")
	region := flag.String("region", "us-east-1", "AWS/R2 region")
	nodeID := flag.String("node-id", "go-service-1", "Stable writer node ID")
	flag.Parse()

	ctx := context.Background()
	cfg := bucklite.Config{
		Bucket:   *bucket,
		Endpoint: *endpoint,
		Region:   *region,
		NodeID:   *nodeID,
	}
	if *endpoint != "" && os.Getenv("AWS_ACCESS_KEY_ID") == "" {
		cfg.Credentials = &bucklite.Credentials{
			AccessKeyID:     "test",
			SecretAccessKey: "test",
		}
	}

	vault, err := bucklite.OpenVault(ctx, cfg)
	if err != nil {
		log.Fatalf("OpenVault: %v", err)
	}
	defer func() { _ = vault.Close() }()

	sqlDB := vault.DB.SQLDB()
	defer func() { _ = sqlDB.Close() }()

	if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
		log.Fatalf("create table: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, "INSERT OR REPLACE INTO jobs (id, name) VALUES (?, ?)", 1, "index-documents"); err != nil {
		log.Fatalf("insert job: %v", err)
	}
	if _, err := vault.FS.WriteFile(ctx, "/reports/status.txt", []byte("service healthy"), bucklite.WriteOptions{MimeType: "text/plain"}); err != nil {
		log.Fatalf("write status: %v", err)
	}
	syncRes, err := vault.Sync(ctx)
	if err != nil {
		log.Fatalf("sync: %v", err)
	}

	var name string
	if err := sqlDB.QueryRowContext(ctx, "SELECT name FROM jobs WHERE id = 1").Scan(&name); err != nil {
		log.Fatalf("query job: %v", err)
	}
	data, err := vault.FS.ReadFile(ctx, "/reports/status.txt")
	if err != nil {
		log.Fatalf("read status: %v", err)
	}
	fmt.Printf("PASS: go-service job=%q status=%q pushed_tx=%d\n", name, string(data), syncRes.PushedTxCount)
}
