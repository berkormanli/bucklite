#ifndef BUCKLITE_H
#define BUCKLITE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct BuckliteVaultHandle BuckliteVaultHandle;
typedef struct BuckliteReadStreamHandle BuckliteReadStreamHandle;
typedef struct BuckliteWriteStreamHandle BuckliteWriteStreamHandle;

const char *bucklite_version(void);
char *bucklite_last_error_code(void);
char *bucklite_last_error_message(void);
void bucklite_free_string(char *ptr);
void bucklite_free_bytes(uint8_t *ptr, size_t len);

BuckliteVaultHandle *bucklite_vault_open_memory(void);
BuckliteVaultHandle *bucklite_vault_open(const char *config_json);
char *bucklite_vault_format_json(BuckliteVaultHandle *handle);
char *bucklite_vault_hydration_status_json(BuckliteVaultHandle *handle);
int32_t bucklite_vault_wait_for_hydration(BuckliteVaultHandle *handle);
int32_t bucklite_vault_sync(BuckliteVaultHandle *handle);
char *bucklite_vault_sync_json(BuckliteVaultHandle *handle);
char *bucklite_vault_list_restore_points_json(BuckliteVaultHandle *handle);
char *bucklite_vault_restore_json(BuckliteVaultHandle *handle, const char *target_json);
char *bucklite_vault_compact_and_gc_json(BuckliteVaultHandle *handle, const char *opts_json);
void bucklite_vault_close(BuckliteVaultHandle *handle);

/* App-Level VFS */
int32_t bucklite_vault_write_file(
    BuckliteVaultHandle *handle,
    const char *path,
    const uint8_t *data,
    size_t len
);
char *bucklite_vault_write_file_opts(
    BuckliteVaultHandle *handle,
    const char *path,
    const uint8_t *data,
    size_t len,
    const char *opts_json
);
int32_t bucklite_vault_read_file(
    BuckliteVaultHandle *handle,
    const char *path,
    uint8_t **out_data,
    size_t *out_len
);
int32_t bucklite_vault_read_range(
    BuckliteVaultHandle *handle,
    const char *path,
    uint64_t offset,
    uint64_t length,
    uint8_t **out_data,
    size_t *out_len
);
char *bucklite_vault_stat_json(BuckliteVaultHandle *handle, const char *path);
char *bucklite_vault_readdir_json(BuckliteVaultHandle *handle, const char *path);
char *bucklite_vault_mkdir_json(BuckliteVaultHandle *handle, const char *path, int32_t recursive);
int32_t bucklite_vault_rename(
    BuckliteVaultHandle *handle,
    const char *old_path,
    const char *new_path
);
int32_t bucklite_vault_unlink(BuckliteVaultHandle *handle, const char *path);
int32_t bucklite_vault_rmdir(BuckliteVaultHandle *handle, const char *path, int32_t recursive);

/* VFS Streams */
BuckliteReadStreamHandle *bucklite_read_stream_open(
    BuckliteVaultHandle *handle,
    const char *path
);
int32_t bucklite_read_stream_next(
    BuckliteReadStreamHandle *stream,
    uint8_t **out_data,
    size_t *out_len
);
void bucklite_read_stream_close(BuckliteReadStreamHandle *stream);

BuckliteWriteStreamHandle *bucklite_write_stream_open(
    BuckliteVaultHandle *handle,
    const char *path,
    const char *opts_json
);
int32_t bucklite_write_stream_write(
    BuckliteWriteStreamHandle *stream,
    const uint8_t *data,
    size_t len
);
char *bucklite_write_stream_finish_json(BuckliteWriteStreamHandle *stream);
void bucklite_write_stream_abort(BuckliteWriteStreamHandle *stream);

/* Synced SQLite DB */
char *bucklite_vault_db_execute_json(
    BuckliteVaultHandle *handle,
    const char *sql,
    const char *params_json
);
int32_t bucklite_vault_db_execute_batch(BuckliteVaultHandle *handle, const char *sql);
char *bucklite_vault_db_query_json(
    BuckliteVaultHandle *handle,
    const char *sql,
    const char *params_json
);
int32_t bucklite_vault_db_enable_multi_writer_table(
    BuckliteVaultHandle *handle,
    const char *table_name
);

/* Memory store test helpers */
int64_t bucklite_memory_backdate(const char *bucket_uri, const char *prefix, uint64_t ts_ms);
int32_t bucklite_memory_reset(const char *bucket_uri);
int32_t bucklite_memory_put_raw(
    const char *bucket_uri,
    const char *key,
    const uint8_t *data,
    size_t len
);
char *bucklite_memory_list_json(const char *bucket_uri, const char *prefix);

#ifdef __cplusplus
}
#endif

#endif /* BUCKLITE_H */
