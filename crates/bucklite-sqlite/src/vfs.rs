//! Custom `sqlite3_vfs` implementation routing SQLite main DB I/O through `PagerState`
//! and sidecar/temp files (such as rollback journals) through isolated in-memory buffers.
//!
//! This is the ONLY module in `bucklite-sqlite` permitted to contain `unsafe` code.

use crate::pager::PagerState;
use libsqlite3_sys::{
    SQLITE_ACCESS_EXISTS, SQLITE_ACCESS_READ, SQLITE_ACCESS_READWRITE, SQLITE_CANTOPEN,
    SQLITE_FCNTL_COMMIT_PHASETWO, SQLITE_FCNTL_HAS_MOVED, SQLITE_FCNTL_SIZE_HINT,
    SQLITE_FCNTL_SYNC, SQLITE_IOCAP_ATOMIC4K, SQLITE_IOCAP_POWERSAFE_OVERWRITE, SQLITE_IOERR,
    SQLITE_IOERR_READ, SQLITE_IOERR_SHORT_READ, SQLITE_IOERR_TRUNCATE, SQLITE_IOERR_WRITE,
    SQLITE_LOCK_NONE, SQLITE_NOTFOUND, SQLITE_OK, SQLITE_OPEN_MAIN_DB, SQLITE_READONLY,
    sqlite3_file, sqlite3_int64, sqlite3_io_methods, sqlite3_vfs, sqlite3_vfs_register,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::panic::catch_unwind;
use std::ptr;
use std::sync::{Arc, Once, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub const VFS_NAME: &str = "bucklite";

struct VfsInstance {
    pager: Arc<PagerState>,
    sidecars: Mutex<HashMap<String, Vec<u8>>>,
}

fn registry() -> &'static Mutex<HashMap<String, Arc<VfsInstance>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<String, Arc<VfsInstance>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Registers the singleton `"bucklite"` `sqlite3_vfs` with SQLite (idempotent).
pub fn ensure_vfs_registered() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let name = CString::new(VFS_NAME).expect("VFS_NAME has no nul bytes");
        let name_ptr = name.into_raw();
        let vfs = Box::new(sqlite3_vfs {
            iVersion: 2,
            szOsFile: std::mem::size_of::<BuckliteFile>() as c_int,
            mxPathname: 512,
            pNext: ptr::null_mut(),
            zName: name_ptr,
            pAppData: ptr::null_mut(),
            xOpen: Some(vfs_open),
            xDelete: Some(vfs_delete),
            xAccess: Some(vfs_access),
            xFullPathname: Some(vfs_full_pathname),
            xDlOpen: None,
            xDlError: None,
            xDlSym: None,
            xDlClose: None,
            xRandomness: Some(vfs_randomness),
            xSleep: Some(vfs_sleep),
            xCurrentTime: Some(vfs_current_time),
            xGetLastError: Some(vfs_get_last_error),
            xCurrentTimeInt64: Some(vfs_current_time_int64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        });
        let vfs_ptr = Box::into_raw(vfs);
        // SAFETY: `vfs_ptr` and `name_ptr` are intentionally leaked for the process lifetime
        // because SQLite holds a permanent pointer to registered VFS structs.
        let rc = unsafe { sqlite3_vfs_register(vfs_ptr, 0) };
        assert_eq!(rc, SQLITE_OK, "sqlite3_vfs_register failed with code {rc}");
    });
}

/// Registers a database instance under a unique virtual path `/bucklite/<id>.db`.
pub fn register_instance(db_name: &str, pager: Arc<PagerState>) {
    ensure_vfs_registered();
    let instance = Arc::new(VfsInstance {
        pager,
        sidecars: Mutex::new(HashMap::new()),
    });
    registry().lock().insert(db_name.to_string(), instance);
}

/// Removes a database instance from the VFS registry after its connection closes.
pub fn unregister_instance(db_name: &str) {
    registry().lock().remove(db_name);
}

fn find_instance(path: &str) -> Option<(String, Arc<VfsInstance>)> {
    let reg = registry().lock();
    if let Some(inst) = reg.get(path) {
        return Some((path.to_string(), Arc::clone(inst)));
    }
    // Match sidecar files such as `<db_name>-journal`, `<db_name>-wal`, `<db_name>-shm`.
    for (db_name, inst) in reg.iter() {
        if path.starts_with(db_name.as_str()) {
            return Some((db_name.clone(), Arc::clone(inst)));
        }
    }
    None
}

enum FileBackend {
    Main {
        pager: Arc<PagerState>,
    },
    Sidecar {
        instance: Arc<VfsInstance>,
        name: String,
    },
    Anonymous {
        data: Vec<u8>,
    },
}

#[repr(C)]
struct BuckliteFile {
    base: sqlite3_file,
    inner: *mut FileState,
}

struct FileState {
    backend: FileBackend,
    lock_level: c_int,
    delete_on_close: bool,
}

static IO_METHODS: sqlite3_io_methods = sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(file_close),
    xRead: Some(file_read),
    xWrite: Some(file_write),
    xTruncate: Some(file_truncate),
    xSync: Some(file_sync),
    xFileSize: Some(file_size),
    xLock: Some(file_lock),
    xUnlock: Some(file_unlock),
    xCheckReservedLock: Some(file_check_reserved_lock),
    xFileControl: Some(file_control),
    xSectorSize: Some(file_sector_size),
    xDeviceCharacteristics: Some(file_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

unsafe extern "C" fn vfs_open(
    _vfs: *mut sqlite3_vfs,
    z_name: *const c_char,
    p_file: *mut sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    let result = catch_unwind(|| {
        if p_file.is_null() {
            return SQLITE_CANTOPEN;
        }
        // SAFETY: `p_file` is guaranteed non-null and points to `szOsFile` bytes allocated by SQLite.
        // Clear `pMethods` immediately per SQLite contract so `xClose` is not called on error.
        let bf = unsafe { &mut *(p_file as *mut BuckliteFile) };
        bf.base.pMethods = ptr::null();
        bf.inner = ptr::null_mut();

        let is_main = (flags & SQLITE_OPEN_MAIN_DB) != 0;
        let delete_on_close = (flags & libsqlite3_sys::SQLITE_OPEN_DELETEONCLOSE) != 0;

        let backend = if z_name.is_null() {
            FileBackend::Anonymous { data: Vec::new() }
        } else {
            // SAFETY: SQLite passes a valid NUL-terminated UTF-8 pathname when non-null.
            let name = match unsafe { CStr::from_ptr(z_name) }.to_str() {
                Ok(s) => s.to_string(),
                Err(_) => return SQLITE_CANTOPEN,
            };
            match find_instance(&name) {
                None => {
                    if is_main {
                        return SQLITE_CANTOPEN;
                    }
                    FileBackend::Anonymous { data: Vec::new() }
                }
                Some((_db_name, instance)) => {
                    if is_main {
                        if !p_out_flags.is_null() {
                            let out = if instance.pager.read_only() {
                                libsqlite3_sys::SQLITE_OPEN_READONLY
                            } else {
                                flags
                            };
                            // SAFETY: Checked non-null above.
                            unsafe { *p_out_flags = out };
                        }
                        FileBackend::Main {
                            pager: Arc::clone(&instance.pager),
                        }
                    } else {
                        {
                            let mut sc = instance.sidecars.lock();
                            sc.entry(name.clone()).or_default();
                        }
                        FileBackend::Sidecar { instance, name }
                    }
                }
            }
        };

        let state = Box::new(FileState {
            backend,
            lock_level: SQLITE_LOCK_NONE,
            delete_on_close,
        });
        bf.inner = Box::into_raw(state);
        bf.base.pMethods = &IO_METHODS;
        SQLITE_OK
    });
    result.unwrap_or(SQLITE_IOERR)
}

unsafe extern "C" fn vfs_delete(
    _vfs: *mut sqlite3_vfs,
    z_name: *const c_char,
    _sync_dir: c_int,
) -> c_int {
    let result = catch_unwind(|| {
        if z_name.is_null() {
            return SQLITE_OK;
        }
        // SAFETY: Non-null C string provided by SQLite.
        let Ok(name) = unsafe { CStr::from_ptr(z_name) }.to_str() else {
            return SQLITE_IOERR;
        };
        if let Some((_db_name, instance)) = find_instance(name) {
            instance.sidecars.lock().remove(name);
        }
        SQLITE_OK
    });
    result.unwrap_or(SQLITE_IOERR)
}

unsafe extern "C" fn vfs_access(
    _vfs: *mut sqlite3_vfs,
    z_name: *const c_char,
    flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    let result = catch_unwind(|| {
        if p_res_out.is_null() {
            return SQLITE_IOERR;
        }
        let mut exists = 0;
        let mut writable = true;
        if !z_name.is_null()
            // SAFETY: Non-null C string provided by SQLite.
            && let Ok(name) = unsafe { CStr::from_ptr(z_name) }.to_str()
            && let Some((db_name, instance)) = find_instance(name)
        {
            if name == db_name {
                exists = 1;
                writable = !instance.pager.read_only();
            } else {
                exists = i32::from(instance.sidecars.lock().contains_key(name));
                writable = true;
            }
        }
        let out = match flags {
            SQLITE_ACCESS_EXISTS | SQLITE_ACCESS_READ => exists,
            SQLITE_ACCESS_READWRITE => i32::from(exists == 1 && writable),
            _ => 0,
        };
        // SAFETY: Checked non-null above.
        unsafe { *p_res_out = out };
        SQLITE_OK
    });
    result.unwrap_or(SQLITE_IOERR)
}

unsafe extern "C" fn vfs_full_pathname(
    _vfs: *mut sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    let result = catch_unwind(|| {
        if z_name.is_null() || z_out.is_null() || n_out <= 0 {
            return SQLITE_CANTOPEN;
        }
        // SAFETY: Non-null C string provided by SQLite.
        let bytes = unsafe { CStr::from_ptr(z_name) }.to_bytes_with_nul();
        if bytes.len() > n_out as usize {
            return SQLITE_CANTOPEN;
        }
        // SAFETY: Verified `bytes.len() <= n_out` and non-null `z_out`.
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), z_out as *mut u8, bytes.len());
        }
        SQLITE_OK
    });
    result.unwrap_or(SQLITE_CANTOPEN)
}

unsafe extern "C" fn vfs_randomness(
    _vfs: *mut sqlite3_vfs,
    n_byte: c_int,
    z_out: *mut c_char,
) -> c_int {
    if z_out.is_null() || n_byte <= 0 {
        return 0;
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x5a5a_a5a5);
    let mut state = nanos ^ (z_out as usize as u64);
    // SAFETY: Caller guarantees `z_out` has space for `n_byte` bytes.
    let slice = unsafe { std::slice::from_raw_parts_mut(z_out as *mut u8, n_byte as usize) };
    for b in slice.iter_mut() {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        *b = (z ^ (z >> 31)) as u8;
    }
    n_byte
}

unsafe extern "C" fn vfs_sleep(_vfs: *mut sqlite3_vfs, microseconds: c_int) -> c_int {
    if microseconds > 0 {
        std::thread::sleep(std::time::Duration::from_micros(microseconds as u64));
    }
    microseconds.max(0)
}

unsafe extern "C" fn vfs_current_time(_vfs: *mut sqlite3_vfs, p_time: *mut f64) -> c_int {
    if p_time.is_null() {
        return SQLITE_IOERR;
    }
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0);
    let julian = ms / 86_400_000.0 + 2_440_587.5;
    // SAFETY: Checked non-null above.
    unsafe { *p_time = julian };
    SQLITE_OK
}

unsafe extern "C" fn vfs_current_time_int64(
    _vfs: *mut sqlite3_vfs,
    p_time: *mut sqlite3_int64,
) -> c_int {
    if p_time.is_null() {
        return SQLITE_IOERR;
    }
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    // Unix epoch in Julian ms = 2_440_587.5 * 86_400_000 = 210_866_760_000_000.
    // SAFETY: Checked non-null above.
    unsafe { *p_time = ms + 210_866_760_000_000 };
    SQLITE_OK
}

unsafe extern "C" fn vfs_get_last_error(
    _vfs: *mut sqlite3_vfs,
    n_buf: c_int,
    z_buf: *mut c_char,
) -> c_int {
    if !z_buf.is_null() && n_buf > 0 {
        // SAFETY: Verified non-null and positive length.
        unsafe { *z_buf = 0 };
    }
    0
}

/// Helper to mutably borrow `FileState` from a `sqlite3_file` pointer.
///
/// # Safety
/// `p_file` must be an open `BuckliteFile` created by `vfs_open` whose `inner` has not been closed.
unsafe fn state_mut<'a>(p_file: *mut sqlite3_file) -> Option<&'a mut FileState> {
    if p_file.is_null() {
        return None;
    }
    // SAFETY: Caller guarantees `p_file` is an open `BuckliteFile`.
    let bf = unsafe { &mut *(p_file as *mut BuckliteFile) };
    if bf.inner.is_null() {
        return None;
    }
    // SAFETY: `bf.inner` was allocated via `Box::into_raw` and is freed only in `file_close`.
    Some(unsafe { &mut *bf.inner })
}

unsafe extern "C" fn file_close(p_file: *mut sqlite3_file) -> c_int {
    let result = catch_unwind(|| {
        if p_file.is_null() {
            return SQLITE_OK;
        }
        // SAFETY: `p_file` was initialized by `vfs_open`.
        let bf = unsafe { &mut *(p_file as *mut BuckliteFile) };
        if !bf.inner.is_null() {
            // SAFETY: Takes ownership back from `Box::into_raw` exactly once.
            let state = unsafe { Box::from_raw(bf.inner) };
            bf.inner = ptr::null_mut();
            if state.delete_on_close
                && let FileBackend::Sidecar { instance, name } = state.backend
            {
                instance.sidecars.lock().remove(&name);
            }
        }
        bf.base.pMethods = ptr::null();
        SQLITE_OK
    });
    result.unwrap_or(SQLITE_IOERR)
}

unsafe extern "C" fn file_read(
    p_file: *mut sqlite3_file,
    z_buf: *mut c_void,
    i_amt: c_int,
    i_ofst: sqlite3_int64,
) -> c_int {
    let result = catch_unwind(|| {
        if i_amt < 0 || i_ofst < 0 || (i_amt > 0 && z_buf.is_null()) {
            return SQLITE_IOERR_READ;
        }
        if i_amt == 0 {
            return SQLITE_OK;
        }
        // SAFETY: Valid open `BuckliteFile`.
        let Some(state) = (unsafe { state_mut(p_file) }) else {
            return SQLITE_IOERR_READ;
        };
        // SAFETY: Caller guarantees `z_buf` is writable for `i_amt` bytes.
        let out = unsafe { std::slice::from_raw_parts_mut(z_buf as *mut u8, i_amt as usize) };
        let offset = i_ofst as u64;

        match &mut state.backend {
            FileBackend::Main { pager } => match pager.read_bytes(offset, out) {
                Ok(true) => SQLITE_OK,
                Ok(false) => SQLITE_IOERR_SHORT_READ,
                Err(e) => {
                    pager.record_error(e.to_string());
                    SQLITE_IOERR_READ
                }
            },
            FileBackend::Sidecar { instance, name } => {
                let sc = instance.sidecars.lock();
                let data = sc.get(name).map(|v| v.as_slice()).unwrap_or(&[]);
                read_from_slice(data, offset, out)
            }
            FileBackend::Anonymous { data } => read_from_slice(data, offset, out),
        }
    });
    result.unwrap_or(SQLITE_IOERR_READ)
}

fn read_from_slice(data: &[u8], offset: u64, out: &mut [u8]) -> c_int {
    let start = offset as usize;
    if start >= data.len() {
        out.fill(0);
        return SQLITE_IOERR_SHORT_READ;
    }
    let available = (data.len() - start).min(out.len());
    out[..available].copy_from_slice(&data[start..start + available]);
    if available < out.len() {
        out[available..].fill(0);
        SQLITE_IOERR_SHORT_READ
    } else {
        SQLITE_OK
    }
}

unsafe extern "C" fn file_write(
    p_file: *mut sqlite3_file,
    z_buf: *const c_void,
    i_amt: c_int,
    i_ofst: sqlite3_int64,
) -> c_int {
    let result = catch_unwind(|| {
        if i_amt < 0 || i_ofst < 0 || (i_amt > 0 && z_buf.is_null()) {
            return SQLITE_IOERR_WRITE;
        }
        if i_amt == 0 {
            return SQLITE_OK;
        }
        // SAFETY: Valid open `BuckliteFile`.
        let Some(state) = (unsafe { state_mut(p_file) }) else {
            return SQLITE_IOERR_WRITE;
        };
        // SAFETY: Caller guarantees `z_buf` is readable for `i_amt` bytes.
        let src = unsafe { std::slice::from_raw_parts(z_buf as *const u8, i_amt as usize) };
        let offset = i_ofst as u64;

        match &mut state.backend {
            FileBackend::Main { pager } => match pager.write_bytes(offset, src) {
                Ok(()) => SQLITE_OK,
                Err(bucklite_core::BuckliteError::ReadOnly { .. }) => SQLITE_READONLY,
                Err(e) => {
                    pager.record_error(e.to_string());
                    SQLITE_IOERR_WRITE
                }
            },
            FileBackend::Sidecar { instance, name } => {
                let mut sc = instance.sidecars.lock();
                let buf = sc.entry(name.clone()).or_default();
                write_to_vec(buf, offset as usize, src);
                SQLITE_OK
            }
            FileBackend::Anonymous { data } => {
                write_to_vec(data, offset as usize, src);
                SQLITE_OK
            }
        }
    });
    result.unwrap_or(SQLITE_IOERR_WRITE)
}

fn write_to_vec(buf: &mut Vec<u8>, offset: usize, src: &[u8]) {
    let end = offset + src.len();
    if end > buf.len() {
        buf.resize(end, 0);
    }
    buf[offset..end].copy_from_slice(src);
}

unsafe extern "C" fn file_truncate(p_file: *mut sqlite3_file, size: sqlite3_int64) -> c_int {
    let result = catch_unwind(|| {
        if size < 0 {
            return SQLITE_IOERR_TRUNCATE;
        }
        // SAFETY: Valid open `BuckliteFile`.
        let Some(state) = (unsafe { state_mut(p_file) }) else {
            return SQLITE_IOERR_TRUNCATE;
        };
        match &mut state.backend {
            FileBackend::Main { pager } => match pager.truncate(size as u64) {
                Ok(()) => SQLITE_OK,
                Err(bucklite_core::BuckliteError::ReadOnly { .. }) => SQLITE_READONLY,
                Err(e) => {
                    pager.record_error(e.to_string());
                    SQLITE_IOERR_TRUNCATE
                }
            },
            FileBackend::Sidecar { instance, name } => {
                let mut sc = instance.sidecars.lock();
                if let Some(buf) = sc.get_mut(name) {
                    buf.truncate(size as usize);
                }
                SQLITE_OK
            }
            FileBackend::Anonymous { data } => {
                data.truncate(size as usize);
                SQLITE_OK
            }
        }
    });
    result.unwrap_or(SQLITE_IOERR_TRUNCATE)
}

unsafe extern "C" fn file_sync(_p_file: *mut sqlite3_file, _flags: c_int) -> c_int {
    // Durability to S3/R2 is performed explicitly via `vault.sync()` so multi-statement
    // transactions and local commits remain fast and atomic at the LTX level.
    SQLITE_OK
}

unsafe extern "C" fn file_size(p_file: *mut sqlite3_file, p_size: *mut sqlite3_int64) -> c_int {
    let result = catch_unwind(|| {
        if p_size.is_null() {
            return SQLITE_IOERR;
        }
        // SAFETY: Valid open `BuckliteFile`.
        let Some(state) = (unsafe { state_mut(p_file) }) else {
            return SQLITE_IOERR;
        };
        let sz = match &state.backend {
            FileBackend::Main { pager } => pager.db_file_size() as i64,
            FileBackend::Sidecar { instance, name } => instance
                .sidecars
                .lock()
                .get(name)
                .map(|v| v.len() as i64)
                .unwrap_or(0),
            FileBackend::Anonymous { data } => data.len() as i64,
        };
        // SAFETY: Checked non-null above.
        unsafe { *p_size = sz };
        SQLITE_OK
    });
    result.unwrap_or(SQLITE_IOERR)
}

unsafe extern "C" fn file_lock(p_file: *mut sqlite3_file, e_lock: c_int) -> c_int {
    // SAFETY: Valid open `BuckliteFile`.
    if let Some(state) = unsafe { state_mut(p_file) } {
        state.lock_level = e_lock;
    }
    SQLITE_OK
}

unsafe extern "C" fn file_unlock(p_file: *mut sqlite3_file, e_lock: c_int) -> c_int {
    // SAFETY: Valid open `BuckliteFile`.
    if let Some(state) = unsafe { state_mut(p_file) } {
        state.lock_level = e_lock;
    }
    SQLITE_OK
}

unsafe extern "C" fn file_check_reserved_lock(
    _p_file: *mut sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    if !p_res_out.is_null() {
        // SAFETY: Checked non-null above.
        unsafe { *p_res_out = 0 };
    }
    SQLITE_OK
}

unsafe extern "C" fn file_control(
    _p_file: *mut sqlite3_file,
    op: c_int,
    p_arg: *mut c_void,
) -> c_int {
    match op {
        SQLITE_FCNTL_HAS_MOVED => {
            if !p_arg.is_null() {
                // SAFETY: SQLite guarantees `p_arg` points to a `c_int` for `HAS_MOVED`.
                unsafe { *(p_arg as *mut c_int) = 0 };
            }
            SQLITE_OK
        }
        SQLITE_FCNTL_SIZE_HINT | SQLITE_FCNTL_SYNC | SQLITE_FCNTL_COMMIT_PHASETWO => SQLITE_OK,
        _ => SQLITE_NOTFOUND,
    }
}

unsafe extern "C" fn file_sector_size(p_file: *mut sqlite3_file) -> c_int {
    // SAFETY: Valid open `BuckliteFile`.
    match unsafe { state_mut(p_file) } {
        Some(state) => match &state.backend {
            FileBackend::Main { pager } => pager.page_size() as c_int,
            _ => 4096,
        },
        None => 4096,
    }
}

unsafe extern "C" fn file_device_characteristics(_p_file: *mut sqlite3_file) -> c_int {
    SQLITE_IOCAP_ATOMIC4K | SQLITE_IOCAP_POWERSAFE_OVERWRITE
}
