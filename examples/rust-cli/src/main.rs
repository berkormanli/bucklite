use bucklite::{
    DurabilityMode, EncryptionKey, GcOptions, HydrationMode, MemoryStore, RestoreTarget,
    S3Credentials, SqlValue, SyncMode, VaultConfig, WriteOptions, open_vault,
};
use serde_json::{Map, Value as JsonValue};
use std::env;
use std::fs;
use std::sync::Arc;

#[derive(Default)]
struct CliOpts {
    bucket: Option<String>,
    endpoint: Option<String>,
    region: Option<String>,
    path: Option<String>,
    text: Option<String>,
    file: Option<String>,
    pattern_bytes: Option<usize>,
    offset: Option<u64>,
    length: Option<u64>,
    sql: Option<String>,
    no_sync: bool,
    force: bool,
    retention_ms: u64,
    grace_ms: u64,
    sync_mode: SyncMode,
    hydration: HydrationMode,
    durability: DurabilityMode,
    encryption_key: Option<String>,
    encryption_key_id: Option<String>,
    txid: Option<u64>,
    timestamp_ms: Option<u64>,
    node_id: Option<String>,
}

fn parse_opts(args: &[String]) -> Result<CliOpts, String> {
    let mut opts = CliOpts {
        retention_ms: 86_400_000,
        grace_ms: 86_400_000,
        ..Default::default()
    };
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let next = |idx: &mut usize| -> Result<String, String> {
            *idx += 1;
            args.get(*idx)
                .cloned()
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "--bucket" => opts.bucket = Some(next(&mut i)?),
            "--endpoint" => opts.endpoint = Some(next(&mut i)?),
            "--region" => opts.region = Some(next(&mut i)?),
            "--path" => opts.path = Some(next(&mut i)?),
            "--text" => opts.text = Some(next(&mut i)?),
            "--file" => opts.file = Some(next(&mut i)?),
            "--pattern-bytes" => {
                opts.pattern_bytes = Some(
                    next(&mut i)?
                        .parse()
                        .map_err(|e| format!("invalid --pattern-bytes: {e}"))?,
                );
            }
            "--offset" => {
                opts.offset = Some(
                    next(&mut i)?
                        .parse()
                        .map_err(|e| format!("invalid --offset: {e}"))?,
                );
            }
            "--length" => {
                opts.length = Some(
                    next(&mut i)?
                        .parse()
                        .map_err(|e| format!("invalid --length: {e}"))?,
                );
            }
            "--sql" => opts.sql = Some(next(&mut i)?),
            "--node-id" => opts.node_id = Some(next(&mut i)?),
            "--no-sync" => opts.no_sync = true,
            "--force" => opts.force = true,
            "--retention-ms" => {
                opts.retention_ms = next(&mut i)?
                    .parse()
                    .map_err(|e| format!("invalid --retention-ms: {e}"))?;
            }
            "--grace-ms" => {
                opts.grace_ms = next(&mut i)?
                    .parse()
                    .map_err(|e| format!("invalid --grace-ms: {e}"))?;
            }
            "--sync-mode" => match next(&mut i)?.as_str() {
                "single_writer" => opts.sync_mode = SyncMode::SingleWriter,
                "multi_writer" => opts.sync_mode = SyncMode::MultiWriter,
                other => return Err(format!("invalid --sync-mode: {other}")),
            },
            "--hydration" => match next(&mut i)?.as_str() {
                "eager" => opts.hydration = HydrationMode::Eager,
                "background" => opts.hydration = HydrationMode::Background,
                "on_demand" => opts.hydration = HydrationMode::OnDemand,
                other => return Err(format!("invalid --hydration: {other}")),
            },
            "--durability" => match next(&mut i)?.as_str() {
                "manual" => opts.durability = DurabilityMode::Manual,
                "sync_on_commit" => opts.durability = DurabilityMode::SyncOnCommit,
                other => return Err(format!("invalid --durability: {other}")),
            },
            "--encryption-key" => opts.encryption_key = Some(next(&mut i)?),
            "--encryption-key-id" => opts.encryption_key_id = Some(next(&mut i)?),
            "--txid" => {
                opts.txid = Some(
                    next(&mut i)?
                        .parse()
                        .map_err(|e| format!("invalid --txid: {e}"))?,
                );
            }
            "--timestamp-ms" => {
                opts.timestamp_ms = Some(
                    next(&mut i)?
                        .parse()
                        .map_err(|e| format!("invalid --timestamp-ms: {e}"))?,
                );
            }
            other => return Err(format!("unknown flag: {other}")),
        }
        i += 1;
    }
    Ok(opts)
}

fn build_config(opts: &CliOpts) -> Result<VaultConfig, String> {
    let bucket = opts
        .bucket
        .as_deref()
        .ok_or_else(|| "missing --bucket <s3://bucket[/prefix] | file:///path>".to_string())?;
    let mut cfg = VaultConfig::from_uri(bucket)
        .map_err(|e| e.to_string())?
        .sync_mode(opts.sync_mode)
        .hydration(opts.hydration)
        .durability(opts.durability);
    if let Some(raw_key) = &opts.encryption_key {
        let key = EncryptionKey::parse(raw_key).map_err(|e| e.to_string())?;
        cfg = cfg.encryption_key(key);
    }
    if let Some(key_id) = &opts.encryption_key_id {
        cfg = cfg.encryption_key_id(key_id);
    }
    if let Some(ep) = &opts.endpoint {
        cfg = cfg.endpoint(ep);
    }
    if let Some(reg) = &opts.region {
        cfg = cfg.region(reg);
    } else {
        cfg = cfg.region("us-east-1");
    }
    if let Some(nid) = &opts.node_id {
        cfg = cfg.node_id(nid);
    }
    let ak = env::var("AWS_ACCESS_KEY_ID").ok();
    let sk = env::var("AWS_SECRET_ACCESS_KEY").ok();
    if let (Some(access_key_id), Some(secret_access_key)) = (ak, sk) {
        cfg = cfg.credentials(S3Credentials {
            access_key_id,
            secret_access_key,
            session_token: env::var("AWS_SESSION_TOKEN").ok(),
        });
    } else if opts
        .endpoint
        .as_deref()
        .is_some_and(|e| e.starts_with("http://"))
    {
        // Local S3 mock/MinIO convenience fallback when credentials aren't exported.
        cfg = cfg.credentials(S3Credentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        });
    }
    Ok(cfg)
}

fn sql_value_to_json(v: SqlValue) -> JsonValue {
    match v {
        SqlValue::Null => JsonValue::Null,
        SqlValue::Integer(i) => JsonValue::from(i),
        SqlValue::Real(f) => JsonValue::from(f),
        SqlValue::Text(s) => JsonValue::String(s),
        SqlValue::Blob(b) => JsonValue::String(format!("blob:{}bytes", b.len())),
    }
}

async fn run_demo() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::new());
    let vault = open_vault(VaultConfig::with_store(store).node_id("rust-cli-demo")).await?;
    vault
        .db()
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, msg TEXT NOT NULL);",
        )
        .await?;
    vault
        .db()
        .execute(
            "INSERT INTO events (id, msg) VALUES (?, ?)",
            vec![
                SqlValue::from(1i64),
                SqlValue::from("hello from bucklite-cli"),
            ],
        )
        .await?;
    vault
        .fs()
        .write_file(
            "/docs/welcome.txt",
            b"Welcome to Bucklite Rust CLI!",
            WriteOptions {
                mime_type: Some("text/plain".to_string()),
                ..Default::default()
            },
        )
        .await?;
    let sync = vault.sync().await?;
    let slice = vault.fs().read_range("/docs/welcome.txt", 11, 8).await?;
    let rows = vault
        .db()
        .query("SELECT id, msg FROM events ORDER BY id", vec![])
        .await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "ok": true,
            "pushed_tx_count": sync.pushed_tx_count,
            "range_slice": String::from_utf8_lossy(&slice),
            "rows": rows.len()
        }))?
    );
    vault.close();
    Ok(())
}

fn deterministic_pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i * 31 + 7) & 0xff) as u8).collect()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        eprintln!(
            "Usage: bucklite-cli <demo|write-file|read-file|exec|query|compact|restore-points|restore> [options]"
        );
        std::process::exit(2);
    };

    if cmd == "demo" {
        return run_demo().await;
    }

    let opts = parse_opts(&args[1..])?;
    let cfg = build_config(&opts)?;

    match cmd {
        "write-file" => {
            let path = opts.path.as_deref().ok_or("missing --path")?;
            let data = if let Some(text) = &opts.text {
                text.as_bytes().to_vec()
            } else if let Some(file) = &opts.file {
                fs::read(file)?
            } else if let Some(n) = opts.pattern_bytes {
                deterministic_pattern(n)
            } else {
                return Err("provide one of --text, --file, or --pattern-bytes".into());
            };
            let vault = open_vault(cfg).await?;
            let stat = vault
                .fs()
                .write_file(path, &data, WriteOptions::default())
                .await?;
            if !opts.no_sync {
                vault.sync().await?;
            }
            println!("{}", serde_json::to_string(&stat)?);
            vault.close();
        }
        "read-file" => {
            let path = opts.path.as_deref().ok_or("missing --path")?;
            let cfg = cfg.read_only(true);
            let vault = open_vault(cfg).await?;
            let bytes = match (opts.offset, opts.length) {
                (Some(off), Some(len)) => vault.fs().read_range(path, off, len).await?,
                _ => vault.fs().read_file(path).await?,
            };
            use std::io::Write;
            std::io::stdout().write_all(&bytes)?;
            vault.close();
        }
        "exec" => {
            let sql = opts.sql.as_deref().ok_or("missing --sql")?;
            let vault = open_vault(cfg).await?;
            vault.db().execute_batch(sql).await?;
            if !opts.no_sync {
                let res = vault.sync().await?;
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": true,
                        "pushed_tx_count": res.pushed_tx_count,
                        "current_tx_id": res.current_txid,
                    })
                );
            } else {
                println!("{}", serde_json::json!({ "ok": true }));
            }
            vault.close();
        }
        "query" => {
            let sql = opts.sql.as_deref().ok_or("missing --sql")?;
            let vault = open_vault(cfg.read_only(true)).await?;
            let rows = vault.db().query(sql, vec![]).await?;
            let out: Vec<JsonValue> = rows
                .into_iter()
                .map(|r| {
                    let mut m = Map::new();
                    for (c, v) in r.columns.into_iter().zip(r.values.into_iter()) {
                        m.insert(c, sql_value_to_json(v));
                    }
                    JsonValue::Object(m)
                })
                .collect();
            println!("{}", serde_json::to_string(&out)?);
            vault.close();
        }
        "compact" => {
            let vault = open_vault(cfg).await?;
            let res = vault
                .compact_and_gc(GcOptions {
                    compaction_threshold: None,
                    force_compaction: opts.force,
                    retention_window_ms: opts.retention_ms,
                    grace_period_ms: opts.grace_ms,
                    write_audit_log: false,
                })
                .await?;
            println!(
                "{}",
                serde_json::json!({
                    "compacted": res.compacted,
                    "snapshot_tx_id": res.snapshot_txid,
                    "deleted_segments": res.deleted_segments,
                    "scanned_chunks": res.scanned_chunks,
                    "live_chunks": res.live_chunks,
                    "deleted_chunks": res.deleted_chunks,
                    "reclaimed_bytes": res.reclaimed_bytes,
                })
            );
            vault.close();
        }
        "restore-points" => {
            let vault = open_vault(cfg.read_only(true)).await?;
            let pts = vault.list_restore_points().await?;
            let out: Vec<JsonValue> = pts
                .into_iter()
                .map(|p| {
                    serde_json::json!({
                        "txid": p.txid,
                        "min_tx": p.min_tx,
                        "timestamp_ms": p.timestamp_ms,
                        "is_snapshot": p.is_snapshot,
                        "page_count": p.page_count,
                        "key": p.key,
                    })
                })
                .collect();
            println!("{}", serde_json::to_string_pretty(&out)?);
            vault.close();
        }
        "restore" => {
            let target = match (opts.txid, opts.timestamp_ms) {
                (Some(txid), None) => RestoreTarget::TxId(txid),
                (None, Some(ts)) => RestoreTarget::TimestampMs(ts),
                _ => return Err("provide exactly one of --txid or --timestamp-ms".into()),
            };
            let vault = open_vault(cfg).await?;
            let res = vault.restore(target).await?;
            println!(
                "{}",
                serde_json::json!({
                    "restored_from_txid": res.restored_from_txid,
                    "new_txid": res.new_txid,
                    "epoch": res.epoch,
                    "page_count": res.page_count,
                })
            );
            vault.close();
        }
        other => return Err(format!("unknown subcommand: {other}").into()),
    }

    Ok(())
}
