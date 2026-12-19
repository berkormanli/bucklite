package bucklite

/*
#cgo CFLAGS: -I${SRCDIR}/../../crates/bucklite-ffi/include
#cgo darwin LDFLAGS: -L${SRCDIR}/../../target/release -Wl,-rpath,${SRCDIR}/../../target/release -lbucklite_ffi
#cgo linux LDFLAGS: -L${SRCDIR}/../../target/release -Wl,-rpath,${SRCDIR}/../../target/release -lbucklite_ffi -lpthread -ldl -lm
#cgo windows LDFLAGS: -L${SRCDIR}/../../target/release -lbucklite_ffi -lws2_32 -luserenv -lbcrypt -lntdll
#include "bucklite.h"
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"runtime"
	"sync"
	"unsafe"
)

const blobTag = "$bucklite_blob_b64"

// Version returns the underlying bucklite-ffi crate version.
func Version() string {
	return C.GoString(C.bucklite_version())
}

// readLastErrorLocked MUST be called on the same OS thread that executed the failing C call.
func readLastErrorLocked() error {
	codePtr := C.bucklite_last_error_code()
	msgPtr := C.bucklite_last_error_message()
	code := ErrInternal
	msg := "unknown bucklite error"
	if codePtr != nil {
		code = ErrorCode(C.GoString(codePtr))
		C.bucklite_free_string(codePtr)
	}
	if msgPtr != nil {
		msg = C.GoString(msgPtr)
		C.bucklite_free_string(msgPtr)
	}
	return &Error{Code: code, Message: msg}
}

func takeCString(ptr *C.char) string {
	s := C.GoString(ptr)
	C.bucklite_free_string(ptr)
	return s
}

func takeCBytes(ptr *C.uint8_t, length C.size_t) []byte {
	if ptr == nil || length == 0 {
		if ptr != nil {
			C.bucklite_free_bytes(ptr, length)
		}
		return []byte{}
	}
	out := C.GoBytes(unsafe.Pointer(ptr), C.int(length))
	C.bucklite_free_bytes(ptr, length)
	return out
}

// MemoryBackdate backdates last_modified_ms on matching keys in a memory:// store (test helper).
func MemoryBackdate(bucketURI, prefix string, tsMs uint64) (int64, error) {
	cURI := C.CString(bucketURI)
	defer C.free(unsafe.Pointer(cURI))
	var cPrefix *C.char
	if prefix != "" {
		cPrefix = C.CString(prefix)
		defer C.free(unsafe.Pointer(cPrefix))
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	n := C.bucklite_memory_backdate(cURI, cPrefix, C.uint64_t(tsMs))
	if n < 0 {
		return 0, readLastErrorLocked()
	}
	return int64(n), nil
}

// MemoryReset removes a named memory:// store from the process registry (test helper).
func MemoryReset(bucketURI string) error {
	cURI := C.CString(bucketURI)
	defer C.free(unsafe.Pointer(cURI))
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if C.bucklite_memory_reset(cURI) != 0 {
		return readLastErrorLocked()
	}
	return nil
}

// MemoryPutRaw writes raw bytes directly to key in a memory:// store (test helper).
func MemoryPutRaw(bucketURI, key string, data []byte) error {
	cURI := C.CString(bucketURI)
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cURI))
	defer C.free(unsafe.Pointer(cKey))
	var ptr *C.uint8_t
	if len(data) > 0 {
		ptr = (*C.uint8_t)(unsafe.Pointer(&data[0]))
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if C.bucklite_memory_put_raw(cURI, cKey, ptr, C.size_t(len(data))) != 0 {
		return readLastErrorLocked()
	}
	return nil
}

// MemoryListKeys lists keys matching prefix in a memory:// store (test helper).
func MemoryListKeys(bucketURI, prefix string) ([]string, error) {
	cURI := C.CString(bucketURI)
	defer C.free(unsafe.Pointer(cURI))
	var cPrefix *C.char
	if prefix != "" {
		cPrefix = C.CString(prefix)
		defer C.free(unsafe.Pointer(cPrefix))
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p := C.bucklite_memory_list_json(cURI, cPrefix)
	if p == nil {
		return nil, readLastErrorLocked()
	}
	var keys []string
	if err := json.Unmarshal([]byte(takeCString(p)), &keys); err != nil {
		return nil, err
	}
	return keys, nil
}

// Vault is the unified Bucklite handle exposing FS, DB, Sync, and CompactAndGC.
type Vault struct {
	mu     sync.RWMutex
	handle *C.BuckliteVaultHandle
	closed bool

	FS *VaultFS
	DB *VaultDB
}

// OpenVault opens (or initializes if empty) a Bucklite vault.
func OpenVault(ctx context.Context, cfg Config) (*Vault, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return nil, &Error{Code: ErrInvalidInput, Message: err.Error()}
	}
	cCfg := C.CString(string(raw))
	defer C.free(unsafe.Pointer(cCfg))

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	h := C.bucklite_vault_open(cCfg)
	if h == nil {
		return nil, readLastErrorLocked()
	}

	v := &Vault{handle: h}
	v.FS = &VaultFS{vault: v}
	v.DB = &VaultDB{vault: v}
	return v, nil
}

func (v *Vault) withHandle(fn func(h *C.BuckliteVaultHandle) error) error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed || v.handle == nil {
		return &Error{Code: ErrInvalidInput, Message: "vault is closed"}
	}
	return fn(v.handle)
}

// Format returns the bucket's format.json metadata.
func (v *Vault) Format() (*BucketFormat, error) {
	var out BucketFormat
	err := v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_format_json(h)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &out)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// HydrationStatus returns the current SQLite block hydration progress.
func (v *Vault) HydrationStatus() (*HydrationStatus, error) {
	var out HydrationStatus
	err := v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_hydration_status_json(h)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &out)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// WaitForHydration blocks until background hydration finishes.
func (v *Vault) WaitForHydration(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if C.bucklite_vault_wait_for_hydration(h) != 0 {
			return readLastErrorLocked()
		}
		return nil
	})
}

// Sync synchronizes local state with object storage.
func (v *Vault) Sync(ctx context.Context) (*SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out SyncResult
	err := v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_sync_json(h)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &out)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ListRestorePoints lists all reconstructable Mode A point-in-time restore points.
func (v *Vault) ListRestorePoints(ctx context.Context) ([]RestorePoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []RestorePoint
	err := v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_list_restore_points_json(h)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &out)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Restore restores a Mode A vault to a historical TxID or TimestampMs target
// by publishing a forward snapshot and CAS-updating manifests/head.json.
func (v *Vault) Restore(ctx context.Context, target RestoreTarget) (*RestoreResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(target)
	if err != nil {
		return nil, &Error{Code: ErrInvalidInput, Message: err.Error()}
	}
	cTarget := C.CString(string(raw))
	defer C.free(unsafe.Pointer(cTarget))

	var out RestoreResult
	err = v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_restore_json(h, cTarget)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &out)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// CompactAndGC runs compaction and mark-and-sweep chunk garbage collection.
func (v *Vault) CompactAndGC(ctx context.Context, opts *GcOptions) (*GcResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var cOpts *C.char
	if opts != nil {
		raw, err := json.Marshal(opts)
		if err != nil {
			return nil, &Error{Code: ErrInvalidInput, Message: err.Error()}
		}
		cOpts = C.CString(string(raw))
		defer C.free(unsafe.Pointer(cOpts))
	}
	var out GcResult
	err := v.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_compact_and_gc_json(h, cOpts)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &out)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// Close closes the vault handle. Safe to call multiple times.
func (v *Vault) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed || v.handle == nil {
		return nil
	}
	C.bucklite_vault_close(v.handle)
	v.handle = nil
	v.closed = true
	return nil
}

// VaultFS exposes Bucklite's App-Level Virtual Filesystem.
type VaultFS struct {
	vault *Vault
}

func marshalWriteOpts(opts *WriteOptions) (*C.char, func(), error) {
	if opts == nil {
		return nil, func() {}, nil
	}
	raw, err := json.Marshal(opts)
	if err != nil {
		return nil, func() {}, &Error{Code: ErrInvalidInput, Message: err.Error()}
	}
	cs := C.CString(string(raw))
	return cs, func() { C.free(unsafe.Pointer(cs)) }, nil
}

func (f *VaultFS) WriteFile(ctx context.Context, path string, data []byte, opts ...WriteOptions) (*FileStat, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var optPtr *WriteOptions
	if len(opts) > 0 {
		optPtr = &opts[0]
	}
	cOpts, freeOpts, err := marshalWriteOpts(optPtr)
	if err != nil {
		return nil, err
	}
	defer freeOpts()

	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))

	var dataPtr *C.uint8_t
	if len(data) > 0 {
		dataPtr = (*C.uint8_t)(unsafe.Pointer(&data[0]))
	}
	var stat FileStat
	err = f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_write_file_opts(h, cPath, dataPtr, C.size_t(len(data)), cOpts)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &stat)
	})
	if err != nil {
		return nil, err
	}
	return &stat, nil
}

func (f *VaultFS) ReadFile(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var out []byte
	err := f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		var ptr *C.uint8_t
		var length C.size_t
		if C.bucklite_vault_read_file(h, cPath, &ptr, &length) != 0 {
			return readLastErrorLocked()
		}
		out = takeCBytes(ptr, length)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (f *VaultFS) ReadRange(ctx context.Context, path string, offset, length uint64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var out []byte
	err := f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		var ptr *C.uint8_t
		var outLen C.size_t
		if C.bucklite_vault_read_range(h, cPath, C.uint64_t(offset), C.uint64_t(length), &ptr, &outLen) != 0 {
			return readLastErrorLocked()
		}
		out = takeCBytes(ptr, outLen)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (f *VaultFS) Stat(ctx context.Context, path string) (*FileStat, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var raw string
	err := f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_stat_json(h, cPath)
		if p == nil {
			return readLastErrorLocked()
		}
		raw = takeCString(p)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if raw == "null" {
		return nil, nil
	}
	var stat FileStat
	if err := json.Unmarshal([]byte(raw), &stat); err != nil {
		return nil, err
	}
	return &stat, nil
}

func (f *VaultFS) ReadDir(ctx context.Context, path string) ([]FileStat, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var entries []FileStat
	err := f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_readdir_json(h, cPath)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &entries)
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func (f *VaultFS) Mkdir(ctx context.Context, path string, recursive bool) (*FileStat, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var rec C.int32_t
	if recursive {
		rec = 1
	}
	var stat FileStat
	err := f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_mkdir_json(h, cPath, rec)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &stat)
	})
	if err != nil {
		return nil, err
	}
	return &stat, nil
}

func (f *VaultFS) Rename(ctx context.Context, oldPath, newPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cOld := C.CString(oldPath)
	cNew := C.CString(newPath)
	defer C.free(unsafe.Pointer(cOld))
	defer C.free(unsafe.Pointer(cNew))
	return f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if C.bucklite_vault_rename(h, cOld, cNew) != 0 {
			return readLastErrorLocked()
		}
		return nil
	})
}

func (f *VaultFS) Unlink(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	return f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if C.bucklite_vault_unlink(h, cPath) != 0 {
			return readLastErrorLocked()
		}
		return nil
	})
}

func (f *VaultFS) Rmdir(ctx context.Context, path string, recursive bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var rec C.int32_t
	if recursive {
		rec = 1
	}
	return f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if C.bucklite_vault_rmdir(h, cPath, rec) != 0 {
			return readLastErrorLocked()
		}
		return nil
	})
}

// ReadStream implements io.ReadCloser over a Bucklite VFS read stream.
type ReadStream struct {
	mu     sync.Mutex
	handle *C.BuckliteReadStreamHandle
	buf    []byte
	eof    bool
	closed bool
}

func (f *VaultFS) OpenReadStream(ctx context.Context, path string) (*ReadStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var rs *C.BuckliteReadStreamHandle
	err := f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		rs = C.bucklite_read_stream_open(h, cPath)
		if rs == nil {
			return readLastErrorLocked()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ReadStream{handle: rs}, nil
}

func (r *ReadStream) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if len(r.buf) == 0 {
		if r.eof {
			return 0, io.EOF
		}
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		var ptr *C.uint8_t
		var outLen C.size_t
		rc := C.bucklite_read_stream_next(r.handle, &ptr, &outLen)
		if rc < 0 {
			return 0, readLastErrorLocked()
		}
		if rc == 0 {
			r.eof = true
			return 0, io.EOF
		}
		r.buf = takeCBytes(ptr, outLen)
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *ReadStream) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.handle == nil {
		return nil
	}
	C.bucklite_read_stream_close(r.handle)
	r.handle = nil
	r.closed = true
	return nil
}

// WriteStream streams bytes directly to object storage chunks and commits metadata on Finish.
type WriteStream struct {
	mu     sync.Mutex
	handle *C.BuckliteWriteStreamHandle
	closed bool
}

func (f *VaultFS) OpenWriteStream(ctx context.Context, path string, opts ...WriteOptions) (*WriteStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var optPtr *WriteOptions
	if len(opts) > 0 {
		optPtr = &opts[0]
	}
	cOpts, freeOpts, err := marshalWriteOpts(optPtr)
	if err != nil {
		return nil, err
	}
	defer freeOpts()
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var ws *C.BuckliteWriteStreamHandle
	err = f.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		ws = C.bucklite_write_stream_open(h, cPath, cOpts)
		if ws == nil {
			return readLastErrorLocked()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &WriteStream{handle: ws}, nil
}

func (w *WriteStream) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.handle == nil {
		return 0, &Error{Code: ErrInvalidInput, Message: "write stream already closed"}
	}
	var ptr *C.uint8_t
	if len(p) > 0 {
		ptr = (*C.uint8_t)(unsafe.Pointer(&p[0]))
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if C.bucklite_write_stream_write(w.handle, ptr, C.size_t(len(p))) != 0 {
		return 0, readLastErrorLocked()
	}
	return len(p), nil
}

func (w *WriteStream) Finish() (*FileStat, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.handle == nil {
		return nil, &Error{Code: ErrInvalidInput, Message: "write stream already closed"}
	}
	h := w.handle
	w.handle = nil
	w.closed = true
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	p := C.bucklite_write_stream_finish_json(h)
	if p == nil {
		return nil, readLastErrorLocked()
	}
	var stat FileStat
	if err := json.Unmarshal([]byte(takeCString(p)), &stat); err != nil {
		return nil, err
	}
	return &stat, nil
}

func (w *WriteStream) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.handle == nil {
		return nil
	}
	C.bucklite_write_stream_abort(w.handle)
	w.handle = nil
	w.closed = true
	return nil
}

// VaultDB exposes Bucklite's synced SQLite database.
type VaultDB struct {
	vault *Vault
}

func encodeParams(params []any) (*C.char, func(), error) {
	if len(params) == 0 {
		return nil, func() {}, nil
	}
	encoded := make([]any, len(params))
	for i, p := range params {
		switch v := p.(type) {
		case []byte:
			encoded[i] = map[string]string{blobTag: base64.StdEncoding.EncodeToString(v)}
		case bool:
			if v {
				encoded[i] = 1
			} else {
				encoded[i] = 0
			}
		default:
			encoded[i] = v
		}
	}
	raw, err := json.Marshal(encoded)
	if err != nil {
		return nil, func() {}, &Error{Code: ErrInvalidInput, Message: err.Error()}
	}
	cs := C.CString(string(raw))
	return cs, func() { C.free(unsafe.Pointer(cs)) }, nil
}

func decodeValue(raw any) any {
	switch v := raw.(type) {
	case map[string]any:
		if len(v) == 1 {
			if b64, ok := v[blobTag].(string); ok {
				if decoded, err := base64.StdEncoding.DecodeString(b64); err == nil {
					return decoded
				}
			}
		}
		return v
	default:
		return v
	}
}

func (d *VaultDB) Execute(ctx context.Context, sqlStr string, params ...any) (*ExecuteResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cSQL := C.CString(sqlStr)
	defer C.free(unsafe.Pointer(cSQL))
	cParams, freeParams, err := encodeParams(params)
	if err != nil {
		return nil, err
	}
	defer freeParams()
	var res ExecuteResult
	err = d.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_db_execute_json(h, cSQL, cParams)
		if p == nil {
			return readLastErrorLocked()
		}
		return json.Unmarshal([]byte(takeCString(p)), &res)
	})
	if err != nil {
		return nil, err
	}
	return &res, nil
}

func (d *VaultDB) ExecuteBatch(ctx context.Context, sqlStr string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cSQL := C.CString(sqlStr)
	defer C.free(unsafe.Pointer(cSQL))
	return d.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if C.bucklite_vault_db_execute_batch(h, cSQL) != 0 {
			return readLastErrorLocked()
		}
		return nil
	})
}

func (d *VaultDB) QueryTable(ctx context.Context, sqlStr string, params ...any) (*QueryTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cSQL := C.CString(sqlStr)
	defer C.free(unsafe.Pointer(cSQL))
	cParams, freeParams, err := encodeParams(params)
	if err != nil {
		return nil, err
	}
	defer freeParams()
	var payload struct {
		Columns []string `json:"columns"`
		Rows    [][]any  `json:"rows"`
	}
	err = d.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		p := C.bucklite_vault_db_query_json(h, cSQL, cParams)
		if p == nil {
			return readLastErrorLocked()
		}
		dec := json.NewDecoder(stringsNewReader(takeCString(p)))
		dec.UseNumber()
		return dec.Decode(&payload)
	})
	if err != nil {
		return nil, err
	}
	rows := make([][]any, len(payload.Rows))
	for i, r := range payload.Rows {
		out := make([]any, len(r))
		for j, v := range r {
			out[j] = normalizeJSONNumber(decodeValue(v))
		}
		rows[i] = out
	}
	return &QueryTable{Columns: payload.Columns, Rows: rows}, nil
}

func normalizeJSONNumber(v any) any {
	num, ok := v.(json.Number)
	if !ok {
		return v
	}
	if i, err := num.Int64(); err == nil {
		return i
	}
	if f, err := num.Float64(); err == nil {
		return f
	}
	return string(num)
}

func (d *VaultDB) Query(ctx context.Context, sqlStr string, params ...any) ([]map[string]any, error) {
	tbl, err := d.QueryTable(ctx, sqlStr, params...)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, len(tbl.Rows))
	for i, r := range tbl.Rows {
		m := make(map[string]any, len(tbl.Columns))
		for j, col := range tbl.Columns {
			if j < len(r) {
				m[col] = r[j]
			}
		}
		out[i] = m
	}
	return out, nil
}

func (d *VaultDB) QueryOne(ctx context.Context, sqlStr string, params ...any) (map[string]any, error) {
	rows, err := d.Query(ctx, sqlStr, params...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

func (d *VaultDB) Transaction(ctx context.Context, fn func(tx *VaultDB) error) error {
	if _, err := d.Execute(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	if err := fn(d); err != nil {
		_, _ = d.Execute(context.Background(), "ROLLBACK")
		return err
	}
	_, err := d.Execute(ctx, "COMMIT")
	return err
}

// EnableMultiWriterTable enables experimental Mode B CRDT/HLC tracking for tableName.
func (d *VaultDB) EnableMultiWriterTable(ctx context.Context, tableName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cTable := C.CString(tableName)
	defer C.free(unsafe.Pointer(cTable))
	return d.vault.withHandle(func(h *C.BuckliteVaultHandle) error {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if C.bucklite_vault_db_enable_multi_writer_table(h, cTable) != 0 {
			return readLastErrorLocked()
		}
		return nil
	})
}
