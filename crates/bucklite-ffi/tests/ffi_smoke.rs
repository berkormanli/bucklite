use bucklite_ffi::{
    bucklite_free_bytes, bucklite_free_string, bucklite_last_error_code, bucklite_memory_backdate,
    bucklite_memory_reset, bucklite_read_stream_close, bucklite_read_stream_next,
    bucklite_read_stream_open, bucklite_vault_close, bucklite_vault_compact_and_gc_json,
    bucklite_vault_db_enable_multi_writer_table, bucklite_vault_db_execute_batch,
    bucklite_vault_db_execute_json, bucklite_vault_db_query_json,
    bucklite_vault_list_restore_points_json, bucklite_vault_mkdir_json, bucklite_vault_open,
    bucklite_vault_open_memory, bucklite_vault_read_file, bucklite_vault_read_range,
    bucklite_vault_readdir_json, bucklite_vault_rename, bucklite_vault_restore_json,
    bucklite_vault_rmdir, bucklite_vault_stat_json, bucklite_vault_sync, bucklite_vault_sync_json,
    bucklite_vault_unlink, bucklite_vault_write_file, bucklite_vault_write_file_opts,
    bucklite_version, bucklite_write_stream_finish_json, bucklite_write_stream_open,
    bucklite_write_stream_write,
};
use serde_json::Value;
use std::ffi::{CStr, CString};
use std::ptr;

unsafe fn take_cstr(ptr: *mut std::ffi::c_char) -> String {
    assert!(!ptr.is_null(), "unexpected null C string");
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().unwrap().to_string();
    unsafe { bucklite_free_string(ptr) };
    s
}

unsafe fn take_last_error_code() -> String {
    let p = bucklite_last_error_code();
    unsafe { take_cstr(p) }
}

#[test]
fn ffi_round_trip_smoke_test() {
    unsafe {
        let ver = CStr::from_ptr(bucklite_version()).to_str().unwrap();
        assert_eq!(ver, "0.1.0");

        let handle = bucklite_vault_open_memory();
        assert!(!handle.is_null());

        let path = CString::new("/ffi/hello.txt").unwrap();
        let data = b"hello from C ABI";
        assert_eq!(
            bucklite_vault_write_file(handle, path.as_ptr(), data.as_ptr(), data.len()),
            0
        );
        assert!(bucklite_last_error_code().is_null());

        let mut out_ptr: *mut u8 = ptr::null_mut();
        let mut out_len: usize = 0;
        assert_eq!(
            bucklite_vault_read_file(handle, path.as_ptr(), &mut out_ptr, &mut out_len),
            0
        );
        let read_back = std::slice::from_raw_parts(out_ptr, out_len);
        assert_eq!(read_back, data);
        bucklite_free_bytes(out_ptr, out_len);

        assert_eq!(bucklite_vault_sync(handle), 0);

        let missing = CString::new("/missing.txt").unwrap();
        assert_eq!(
            bucklite_vault_read_file(handle, missing.as_ptr(), &mut out_ptr, &mut out_len),
            -1
        );
        assert_eq!(take_last_error_code(), "ERR_NOT_FOUND");

        bucklite_vault_close(handle);
    }
}

#[test]
fn ffi_full_surface_vfs_db_streams_gc_and_errors() {
    unsafe {
        let uri = "memory://ffi-full-surface";
        let uri_c = CString::new(uri).unwrap();
        assert_eq!(bucklite_memory_reset(uri_c.as_ptr()), 0);

        let cfg = CString::new(
            serde_json::json!({
                "bucket": uri,
                "sync_mode": "single_writer",
                "hydration": "on_demand",
                "node_id": "ffi-writer-a",
                "fs_chunk_size": 65536
            })
            .to_string(),
        )
        .unwrap();
        let h = bucklite_vault_open(cfg.as_ptr());
        assert!(!h.is_null());

        // Write with options + range read.
        let p_doc = CString::new("/docs/note.txt").unwrap();
        let payload = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let opts = CString::new(r#"{"mime_type":"text/plain","create_parents":true}"#).unwrap();
        let stat_json: Value = serde_json::from_str(&take_cstr(bucklite_vault_write_file_opts(
            h,
            p_doc.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            opts.as_ptr(),
        )))
        .unwrap();
        assert_eq!(stat_json["size"], payload.len());
        assert_eq!(stat_json["mime_type"], "text/plain");

        let mut out_ptr: *mut u8 = ptr::null_mut();
        let mut out_len: usize = 0;
        assert_eq!(
            bucklite_vault_read_range(h, p_doc.as_ptr(), 10, 5, &mut out_ptr, &mut out_len),
            0
        );
        assert_eq!(std::slice::from_raw_parts(out_ptr, out_len), b"abcde");
        bucklite_free_bytes(out_ptr, out_len);

        // Streams.
        let p_stream = CString::new("/docs/stream.bin").unwrap();
        let ws = bucklite_write_stream_open(h, p_stream.as_ptr(), ptr::null());
        assert!(!ws.is_null());
        assert_eq!(bucklite_write_stream_write(ws, b"hello ".as_ptr(), 6), 0);
        assert_eq!(bucklite_write_stream_write(ws, b"stream".as_ptr(), 6), 0);
        let s_stat: Value =
            serde_json::from_str(&take_cstr(bucklite_write_stream_finish_json(ws))).unwrap();
        assert_eq!(s_stat["size"], 12);

        let rs = bucklite_read_stream_open(h, p_stream.as_ptr());
        assert!(!rs.is_null());
        let mut collected = Vec::new();
        loop {
            let rc = bucklite_read_stream_next(rs, &mut out_ptr, &mut out_len);
            if rc == 0 {
                break;
            }
            assert_eq!(rc, 1);
            collected.extend_from_slice(std::slice::from_raw_parts(out_ptr, out_len));
            bucklite_free_bytes(out_ptr, out_len);
        }
        bucklite_read_stream_close(rs);
        assert_eq!(collected, b"hello stream");

        // Directory ops.
        let p_dir = CString::new("/archive").unwrap();
        let dir_stat: Value =
            serde_json::from_str(&take_cstr(bucklite_vault_mkdir_json(h, p_dir.as_ptr(), 1)))
                .unwrap();
        assert_eq!(dir_stat["kind"], "dir");

        let p_moved = CString::new("/archive/stream.bin").unwrap();
        assert_eq!(
            bucklite_vault_rename(h, p_stream.as_ptr(), p_moved.as_ptr()),
            0
        );
        let entries: Value =
            serde_json::from_str(&take_cstr(bucklite_vault_readdir_json(h, p_dir.as_ptr())))
                .unwrap();
        assert_eq!(entries.as_array().unwrap().len(), 1);
        assert_eq!(bucklite_vault_unlink(h, p_moved.as_ptr()), 0);
        let gone = take_cstr(bucklite_vault_stat_json(h, p_moved.as_ptr()));
        assert_eq!(gone, "null");
        assert_eq!(bucklite_vault_rmdir(h, p_dir.as_ptr(), 0), 0);

        // SQLite DDL / DML / BLOB query.
        let ddl =
            CString::new("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, raw BLOB);")
                .unwrap();
        assert_eq!(bucklite_vault_db_execute_batch(h, ddl.as_ptr()), 0);
        let ins = CString::new("INSERT INTO items (id, label, raw) VALUES (?, ?, ?)").unwrap();
        let params = CString::new(r#"[1, "alpha", {"$bucklite_blob_b64": "AQID"}]"#).unwrap();
        let exec_res: Value = serde_json::from_str(&take_cstr(bucklite_vault_db_execute_json(
            h,
            ins.as_ptr(),
            params.as_ptr(),
        )))
        .unwrap();
        assert_eq!(exec_res["rows_affected"], 1);

        let q = CString::new("SELECT id, label, raw FROM items ORDER BY id").unwrap();
        let q_res: Value = serde_json::from_str(&take_cstr(bucklite_vault_db_query_json(
            h,
            q.as_ptr(),
            ptr::null(),
        )))
        .unwrap();
        assert_eq!(q_res["columns"], serde_json::json!(["id", "label", "raw"]));
        assert_eq!(q_res["rows"][0][1], "alpha");
        assert_eq!(q_res["rows"][0][2]["$bucklite_blob_b64"], "AQID");

        let sync_res: Value =
            serde_json::from_str(&take_cstr(bucklite_vault_sync_json(h))).unwrap();
        assert!(sync_res["pushed_tx_count"].as_u64().unwrap() >= 1);

        // Backdate & compact+GC.
        let updated = bucklite_memory_backdate(uri_c.as_ptr(), ptr::null(), 1_000);
        assert!(updated > 0);
        let gc_opts = CString::new(
            r#"{"force_compaction":true,"retention_window_ms":0,"grace_period_ms":0}"#,
        )
        .unwrap();
        let gc_res: Value = serde_json::from_str(&take_cstr(bucklite_vault_compact_and_gc_json(
            h,
            gc_opts.as_ptr(),
        )))
        .unwrap();
        assert_eq!(gc_res["compacted"], true);
        assert!(gc_res["deleted_chunks"].as_u64().unwrap() >= 1);

        // Read-only error check.
        let ro_cfg = CString::new(
            serde_json::json!({ "bucket": uri, "read_only": true, "hydration": "on_demand" })
                .to_string(),
        )
        .unwrap();
        let ro = bucklite_vault_open(ro_cfg.as_ptr());
        assert!(!ro.is_null());
        assert_eq!(
            bucklite_vault_write_file(ro, p_doc.as_ptr(), b"nope".as_ptr(), 4),
            -1
        );
        assert_eq!(take_last_error_code(), "ERR_READ_ONLY");
        bucklite_vault_close(ro);

        // Stale writer fencing error check.
        let b_cfg = CString::new(
            serde_json::json!({ "bucket": uri, "node_id": "ffi-writer-b" }).to_string(),
        )
        .unwrap();
        let hb = bucklite_vault_open(b_cfg.as_ptr());
        assert!(!hb.is_null());
        let ins_b =
            CString::new("INSERT INTO items (id, label, raw) VALUES (2, 'beta', NULL)").unwrap();
        assert!(!bucklite_vault_db_execute_json(hb, ins_b.as_ptr(), ptr::null()).is_null());
        assert!(!bucklite_vault_sync_json(hb).is_null());
        bucklite_vault_close(hb);

        let ins_a =
            CString::new("INSERT INTO items (id, label, raw) VALUES (3, 'stale', NULL)").unwrap();
        assert!(!bucklite_vault_db_execute_json(h, ins_a.as_ptr(), ptr::null()).is_null());
        assert_eq!(bucklite_vault_sync(h), -1);
        assert_eq!(take_last_error_code(), "ERR_FENCED");

        bucklite_vault_close(h);
        assert_eq!(bucklite_memory_reset(uri_c.as_ptr()), 0);
    }
}

#[test]
fn ffi_mode_b_multi_writer_table() {
    unsafe {
        let uri = "memory://ffi-mode-b";
        let uri_c = CString::new(uri).unwrap();
        assert_eq!(bucklite_memory_reset(uri_c.as_ptr()), 0);
        let cfg = CString::new(
            serde_json::json!({
                "bucket": uri,
                "sync_mode": "multi_writer",
                "node_id": "ffi-n1"
            })
            .to_string(),
        )
        .unwrap();
        let h = bucklite_vault_open(cfg.as_ptr());
        assert!(!h.is_null());
        let ddl = CString::new("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT);").unwrap();
        assert_eq!(bucklite_vault_db_execute_batch(h, ddl.as_ptr()), 0);
        let tbl = CString::new("kv").unwrap();
        assert_eq!(
            bucklite_vault_db_enable_multi_writer_table(h, tbl.as_ptr()),
            0
        );
        let ins = CString::new("INSERT INTO kv (k, v) VALUES ('a', '1')").unwrap();
        assert!(!bucklite_vault_db_execute_json(h, ins.as_ptr(), ptr::null()).is_null());
        let sync_res: Value =
            serde_json::from_str(&take_cstr(bucklite_vault_sync_json(h))).unwrap();
        assert!(sync_res["pushed_tx_count"].as_u64().unwrap() >= 1);
        bucklite_vault_close(h);
        assert_eq!(bucklite_memory_reset(uri_c.as_ptr()), 0);
    }
}

#[test]
fn ffi_local_dir_encryption_sync_on_commit_and_pitr() {
    let dir = std::env::temp_dir().join(format!(
        "bucklite-ffi-pitr-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    unsafe {
        let uri = format!("file://{}", dir.display());
        let key = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
        let cfg = CString::new(
            serde_json::json!({
                "bucket": uri,
                "durability": "sync_on_commit",
                "encryption_key": key,
                "encryption_key_id": "ffi-k1",
                "node_id": "ffi-pitr"
            })
            .to_string(),
        )
        .unwrap();
        let h = bucklite_vault_open(cfg.as_ptr());
        assert!(!h.is_null());

        let ddl = CString::new("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);").unwrap();
        assert_eq!(bucklite_vault_db_execute_batch(h, ddl.as_ptr()), 0);
        let ins1 = CString::new("INSERT INTO notes (id, body) VALUES (1, 'first')").unwrap();
        assert!(!bucklite_vault_db_execute_json(h, ins1.as_ptr(), ptr::null()).is_null());
        let s1: Value = serde_json::from_str(&take_cstr(bucklite_vault_sync_json(h))).unwrap();
        let tx1 = s1["current_tx_id"].as_u64().unwrap();

        let ins2 = CString::new("INSERT INTO notes (id, body) VALUES (2, 'second')").unwrap();
        assert!(!bucklite_vault_db_execute_json(h, ins2.as_ptr(), ptr::null()).is_null());

        let pts: Value =
            serde_json::from_str(&take_cstr(bucklite_vault_list_restore_points_json(h))).unwrap();
        assert!(pts.as_array().unwrap().len() >= 2);

        let target = CString::new(serde_json::json!({ "txid": tx1 }).to_string()).unwrap();
        let restored: Value =
            serde_json::from_str(&take_cstr(bucklite_vault_restore_json(h, target.as_ptr())))
                .unwrap();
        assert_eq!(restored["restored_from_txid"].as_u64(), Some(tx1));

        let q = CString::new("SELECT COUNT(*) FROM notes").unwrap();
        let res: Value = serde_json::from_str(&take_cstr(bucklite_vault_db_query_json(
            h,
            q.as_ptr(),
            ptr::null(),
        )))
        .unwrap();
        assert_eq!(res["rows"][0][0].as_i64(), Some(1));
        bucklite_vault_close(h);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
