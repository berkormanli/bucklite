package bucklite

import (
	"context"
	"io"
	"io/fs"
	"strings"
	"sync"

	_ "modernc.org/sqlite"
	"modernc.org/sqlite/vfs"
)

func isSidecarPath(name string) bool {
	return strings.HasSuffix(name, "-journal") ||
		strings.HasSuffix(name, "-wal") ||
		strings.HasSuffix(name, "-shm")
}

func normalizeVFSPath(name string) string {
	p := strings.TrimSpace(name)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// RegisterModerncVFS registers a Bucklite-backed modernc.org/sqlite VFS.
//
// Callers can then open SQLite databases stored inside vault.FS via:
//
//	db, err := sql.Open("sqlite", "file:/dbs/app.sqlite?vfs="+name)
func RegisterModerncVFS(vault *Vault) (name string, handle *vfs.FS, err error) {
	return vfs.Register(&buckliteModerncVFS{
		vault:    vault,
		sidecars: make(map[string][]byte),
	})
}

type buckliteModerncVFS struct {
	vault    *Vault
	mu       sync.Mutex
	sidecars map[string][]byte
}

func (v *buckliteModerncVFS) FullPathname(name string) (string, error) {
	return normalizeVFSPath(name), nil
}

func (v *buckliteModerncVFS) Access(name string, flags vfs.AccessFlag) (bool, error) {
	p := normalizeVFSPath(name)
	if isSidecarPath(p) {
		v.mu.Lock()
		_, ok := v.sidecars[p]
		v.mu.Unlock()
		return ok, nil
	}
	stat, err := v.vault.FS.Stat(context.Background(), p)
	if err != nil {
		return false, err
	}
	return stat != nil, nil
}

func (v *buckliteModerncVFS) Delete(name string, _ bool) error {
	p := normalizeVFSPath(name)
	if isSidecarPath(p) {
		v.mu.Lock()
		_, ok := v.sidecars[p]
		delete(v.sidecars, p)
		v.mu.Unlock()
		if !ok {
			return fs.ErrNotExist
		}
		return nil
	}
	stat, err := v.vault.FS.Stat(context.Background(), p)
	if err != nil {
		return err
	}
	if stat == nil {
		return fs.ErrNotExist
	}
	return v.vault.FS.Unlink(context.Background(), p)
}

func (v *buckliteModerncVFS) Open(name string, flags vfs.OpenFlag) (vfs.File, vfs.OpenFlag, error) {
	p := normalizeVFSPath(name)
	if isSidecarPath(p) {
		v.mu.Lock()
		buf, ok := v.sidecars[p]
		if !ok {
			if flags&vfs.OpenCreate == 0 {
				v.mu.Unlock()
				return nil, 0, fs.ErrNotExist
			}
			buf = []byte{}
			v.sidecars[p] = buf
		}
		v.mu.Unlock()
		return &buckliteModerncFile{
			parent:  v,
			path:    p,
			sidecar: true,
			buf:     buf,
		}, flags, nil
	}

	stat, err := v.vault.FS.Stat(context.Background(), p)
	if err != nil {
		return nil, 0, err
	}
	if stat == nil {
		if flags&vfs.OpenCreate == 0 {
			return nil, 0, fs.ErrNotExist
		}
		return &buckliteModerncFile{
			parent: v,
			path:   p,
			buf:    []byte{},
			loaded: true,
		}, flags, nil
	}
	return &buckliteModerncFile{
		parent: v,
		path:   p,
		size:   int64(stat.Size),
	}, flags, nil
}

type buckliteModerncFile struct {
	parent  *buckliteModerncVFS
	path    string
	sidecar bool

	mu     sync.Mutex
	buf    []byte
	size   int64
	loaded bool
	dirty  bool
}

func (f *buckliteModerncFile) ensureLoadedLocked() error {
	if f.loaded || f.sidecar {
		return nil
	}
	data, err := f.parent.vault.FS.ReadFile(context.Background(), f.path)
	if err != nil {
		if IsCode(err, ErrNotFound) {
			f.buf = []byte{}
			f.size = 0
			f.loaded = true
			return nil
		}
		return err
	}
	f.buf = data
	f.size = int64(len(data))
	f.loaded = true
	return nil
}

func (f *buckliteModerncFile) persistLocked() error {
	if f.sidecar {
		f.parent.mu.Lock()
		cp := make([]byte, len(f.buf))
		copy(cp, f.buf)
		f.parent.sidecars[f.path] = cp
		f.parent.mu.Unlock()
		f.dirty = false
		return nil
	}
	if !f.dirty {
		return nil
	}
	_, err := f.parent.vault.FS.WriteFile(
		context.Background(),
		f.path,
		f.buf,
		WriteOptions{MimeType: "application/x-sqlite3"},
	)
	if err != nil {
		return err
	}
	f.size = int64(len(f.buf))
	f.dirty = false
	return nil
}

func (f *buckliteModerncFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sidecar || f.loaded {
		if off >= int64(len(f.buf)) {
			return 0, io.EOF
		}
		n := copy(p, f.buf[off:])
		if n < len(p) {
			return n, io.EOF
		}
		return n, nil
	}
	if off >= f.size {
		return 0, io.EOF
	}
	toRead := uint64(len(p))
	if off+int64(toRead) > f.size {
		toRead = uint64(f.size - off)
	}
	chunk, err := f.parent.vault.FS.ReadRange(context.Background(), f.path, uint64(off), toRead)
	if err != nil {
		return 0, err
	}
	n := copy(p, chunk)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *buckliteModerncFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ensureLoadedLocked(); err != nil {
		return 0, err
	}
	end := off + int64(len(p))
	if end > int64(len(f.buf)) {
		grown := make([]byte, end)
		copy(grown, f.buf)
		f.buf = grown
	}
	copy(f.buf[off:end], p)
	f.size = int64(len(f.buf))
	f.dirty = true
	if f.sidecar {
		_ = f.persistLocked()
	}
	return len(p), nil
}

func (f *buckliteModerncFile) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ensureLoadedLocked(); err != nil {
		return err
	}
	if size < int64(len(f.buf)) {
		f.buf = f.buf[:size]
	} else if size > int64(len(f.buf)) {
		grown := make([]byte, size)
		copy(grown, f.buf)
		f.buf = grown
	}
	f.size = size
	f.dirty = true
	if f.sidecar {
		_ = f.persistLocked()
	}
	return nil
}

func (f *buckliteModerncFile) Sync(_ vfs.SyncFlag) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.persistLocked()
}

func (f *buckliteModerncFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.persistLocked()
}

func (f *buckliteModerncFile) Size() (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sidecar || f.loaded {
		return int64(len(f.buf)), nil
	}
	return f.size, nil
}
