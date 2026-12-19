use crate::types::{
    CompactOptions, CompactResult, HydrationStatus, RestorePoint, RestoreResult, RestoreTarget,
    SyncResult,
};
use bucklite_core::keys::{head_manifest_key, ltx_key, snapshot_key};
use bucklite_core::lru::ByteLruCache;
use bucklite_core::{
    BucketFormat, BuckliteError, Compression, HeadManifest, LTX_HEADER_LEN, LTX_TRAILER_LEN,
    LtxEncodeOptions, LtxHeader, PageDirectory, SPEC_VERSION, SegmentRef, SnapshotRef,
    decode_dir_and_trailer, decode_ltx_block, decode_ltx_header, decode_ltx_trailer, encode_ltx,
};
use bucklite_storage::{ConditionalGet, DiskCacheStore, ObjectStore, now_unix_ms};
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot};

const EAGER_CONCURRENCY: usize = 8;
const BACKGROUND_CONCURRENCY: usize = 4;

/// A loaded `.snap` or `.ltx` segment descriptor (without eagerly holding block bytes).
#[derive(Debug, Clone)]
pub(crate) struct SegmentSource {
    key: String,
    zstd_blocks: bool,
    directory: PageDirectory,
    /// Precomputed reverse index: `block_idx -> Vec<(page_num, offset_in_block)>`.
    block_pages: Vec<Vec<(u32, u32)>>,
}

impl SegmentSource {
    fn new(key: String, zstd_blocks: bool, directory: PageDirectory) -> Self {
        let mut block_pages = vec![Vec::new(); directory.blocks.len()];
        for pe in &directory.pages {
            if let Some(bucket) = block_pages.get_mut(pe.block_idx as usize) {
                bucket.push((pe.page_num, pe.offset_in_block));
            }
        }
        Self {
            key,
            zstd_blocks,
            directory,
            block_pages,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PageLocation {
    source_idx: usize,
    block_idx: u32,
    offset_in_block: u32,
}

#[derive(Debug, Clone)]
struct PendingBlock {
    src_idx: usize,
    block_idx: u32,
    seg_key: String,
    entry: bucklite_core::BlockEntry,
    zstd_blocks: bool,
    siblings: Vec<(u32, u32)>,
}

#[derive(Debug)]
struct PagerInner {
    manifest: Option<HeadManifest>,
    manifest_etag: Option<String>,
    sources: Vec<SegmentSource>,
    page_map: HashMap<u32, PageLocation>,
    ram_cache: ByteLruCache<u32, Vec<u8>>,
    hydrated_blocks: HashSet<(usize, u32)>,
    dirty_pages: BTreeMap<u32, Vec<u8>>,
    db_page_count: u32,
    last_error: Option<String>,
}

/// Core state shared between the custom `sqlite3_vfs`, `SqliteDb`, and background hydrator.
#[derive(Debug)]
pub struct PagerState {
    store: Arc<dyn ObjectStore>,
    format: BucketFormat,
    read_only: bool,
    writer_id: String,
    rt_handle: Handle,
    disk_cache: Option<Arc<DiskCacheStore>>,
    inner: RwLock<PagerInner>,
    cancel_hydration: AtomicBool,
    hydration_notify: Notify,
}

impl PagerState {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        format: BucketFormat,
        read_only: bool,
        writer_id: String,
        max_cache_bytes: usize,
        disk_cache: Option<Arc<DiskCacheStore>>,
        rt_handle: Handle,
    ) -> Self {
        Self {
            store,
            format,
            read_only,
            writer_id,
            rt_handle,
            disk_cache,
            inner: RwLock::new(PagerInner {
                manifest: None,
                manifest_etag: None,
                sources: Vec::new(),
                page_map: HashMap::new(),
                ram_cache: ByteLruCache::new(max_cache_bytes),
                hydrated_blocks: HashSet::new(),
                dirty_pages: BTreeMap::new(),
                db_page_count: 0,
                last_error: None,
            }),
            cancel_hydration: AtomicBool::new(false),
            hydration_notify: Notify::new(),
        }
    }

    pub fn format(&self) -> &BucketFormat {
        &self.format
    }

    pub fn read_only(&self) -> bool {
        self.read_only
    }

    pub fn page_size(&self) -> u32 {
        self.format.db_page_size
    }

    pub fn current_txid(&self) -> u64 {
        self.inner
            .read()
            .manifest
            .as_ref()
            .map(|m| m.txid)
            .unwrap_or(0)
    }

    pub fn db_file_size(&self) -> u64 {
        let inner = self.inner.read();
        inner.db_page_count as u64 * self.format.db_page_size as u64
    }

    pub fn has_dirty_pages(&self) -> bool {
        !self.inner.read().dirty_pages.is_empty()
    }

    pub fn take_last_error(&self) -> Option<String> {
        self.inner.write().last_error.take()
    }

    pub fn record_error(&self, msg: String) {
        self.inner.write().last_error = Some(msg);
    }

    pub fn cancel_hydration(&self) {
        self.cancel_hydration.store(true, Ordering::Release);
        self.hydration_notify.notify_waiters();
    }

    fn disk_cache_key(seg_key: &str, page_num: u32) -> String {
        format!("seg:{seg_key}:p:{page_num}")
    }

    /// Bootstraps manifest + Page Directories from remote object storage via single Range GETs.
    pub async fn bootstrap_from_remote(&self) -> bucklite_core::Result<()> {
        let manifest_key = head_manifest_key("");
        let (manifest, etag) = match self.store.get(&manifest_key).await {
            Ok(out) => {
                let m: HeadManifest = serde_json::from_slice(&out.data)
                    .map_err(|e| BuckliteError::corrupt_chunk(format!("invalid head.json: {e}")))?;
                m.validate()?;
                if m.page_size != self.format.db_page_size {
                    return Err(BuckliteError::invalid_input(format!(
                        "head.json page_size {} does not match format.json db_page_size {}",
                        m.page_size, self.format.db_page_size
                    )));
                }
                (m, out.meta.etag)
            }
            Err(BuckliteError::NotFound { .. }) => {
                // Fresh empty vault.
                return Ok(());
            }
            Err(e) => return Err(e),
        };

        let zstd_blocks = matches!(self.format.compression, Compression::Zstd);
        let mut sources = Vec::new();
        let mut page_map = HashMap::new();

        if let Some(snap) = &manifest.snapshot {
            let dir =
                fetch_directory(&self.store, &snap.key, snap.dir_offset, snap.dir_len).await?;
            let src_idx = sources.len();
            let src = SegmentSource::new(snap.key.clone(), zstd_blocks, dir);
            apply_source_to_page_map(src_idx, &src, &mut page_map);
            sources.push(src);
        }

        for seg in &manifest.segments {
            let dir = fetch_directory(&self.store, &seg.key, seg.dir_offset, seg.dir_len).await?;
            let src_idx = sources.len();
            let src = SegmentSource::new(seg.key.clone(), zstd_blocks, dir);
            apply_source_to_page_map(src_idx, &src, &mut page_map);
            sources.push(src);
        }

        let mut inner = self.inner.write();
        inner.db_page_count = manifest.page_count;
        inner.manifest = Some(manifest);
        inner.manifest_etag = Some(etag);
        inner.sources = sources;
        inner.page_map = page_map;
        inner.hydrated_blocks.clear();
        inner.ram_cache.clear();
        Ok(())
    }

    /// Reads `[offset, offset + buf.len())` from the virtual SQLite DB file.
    ///
    /// Returns `Ok(true)` if the entire range was satisfied, or `Ok(false)` for a
    /// short read (the unread tail of `buf` is zero-filled per SQLite contract).
    pub fn read_bytes(&self, offset: u64, buf: &mut [u8]) -> bucklite_core::Result<bool> {
        let page_size = self.format.db_page_size as u64;
        let file_size = self.db_file_size();
        if offset >= file_size {
            buf.fill(0);
            return Ok(false);
        }

        let available = (file_size - offset).min(buf.len() as u64) as usize;
        let full = available == buf.len();
        if !full {
            buf[available..].fill(0);
        }

        let mut written = 0usize;
        while written < available {
            let cur_off = offset + written as u64;
            let page_num = (cur_off / page_size) as u32 + 1;
            let in_page = (cur_off % page_size) as usize;
            let copy_len = (page_size as usize - in_page).min(available - written);

            let page = self.read_page_sync(page_num)?;
            buf[written..written + copy_len].copy_from_slice(&page[in_page..in_page + copy_len]);
            written += copy_len;
        }

        Ok(full)
    }

    /// Writes `data` at `offset` into the local dirty-page overlay.
    pub fn write_bytes(&self, offset: u64, data: &[u8]) -> bucklite_core::Result<()> {
        if self.read_only {
            return Err(BuckliteError::read_only(
                "cannot write to a read-only Bucklite vault",
            ));
        }

        let page_size = self.format.db_page_size as u64;
        let mut written = 0usize;
        while written < data.len() {
            let cur_off = offset + written as u64;
            let page_num = (cur_off / page_size) as u32 + 1;
            let in_page = (cur_off % page_size) as usize;
            let copy_len = (page_size as usize - in_page).min(data.len() - written);

            let mut page = if copy_len == page_size as usize {
                vec![0u8; page_size as usize]
            } else {
                // Read-modify-write existing page if this is a sub-page write.
                self.read_page_sync(page_num)
                    .unwrap_or_else(|_| vec![0u8; page_size as usize])
            };
            page[in_page..in_page + copy_len].copy_from_slice(&data[written..written + copy_len]);

            let mut inner = self.inner.write();
            inner.ram_cache.insert(page_num, page.clone(), page.len());
            inner.dirty_pages.insert(page_num, page);
            if page_num > inner.db_page_count {
                inner.db_page_count = page_num;
            }
            written += copy_len;
        }
        Ok(())
    }

    /// Truncates the virtual SQLite DB file to `new_size` bytes.
    pub fn truncate(&self, new_size: u64) -> bucklite_core::Result<()> {
        if self.read_only {
            return Err(BuckliteError::read_only(
                "cannot truncate a read-only Bucklite vault",
            ));
        }
        let page_size = self.format.db_page_size as u64;
        let new_page_count = new_size.div_ceil(page_size) as u32;
        let mut inner = self.inner.write();
        inner.db_page_count = new_page_count;
        inner.dirty_pages.retain(|&p, _| p <= new_page_count);
        Ok(())
    }

    /// Reads a single 1-indexed page: dirty -> RAM LRU -> DiskCache -> remote 16-page block Range GET.
    fn read_page_sync(&self, page_num: u32) -> bucklite_core::Result<Vec<u8>> {
        let lookup = {
            let mut inner = self.inner.write();
            if let Some(dirty) = inner.dirty_pages.get(&page_num) {
                return Ok(dirty.clone());
            }
            if let Some(cached) = inner.ram_cache.get(&page_num) {
                return Ok(cached.clone());
            }
            let Some(loc) = inner.page_map.get(&page_num).copied() else {
                return Ok(vec![0u8; self.format.db_page_size as usize]);
            };
            let src = &inner.sources[loc.source_idx];
            let block_entry = src.directory.blocks[loc.block_idx as usize];
            let seg_key = src.key.clone();
            let zstd_blocks = src.zstd_blocks;
            let siblings = src.block_pages[loc.block_idx as usize].clone();
            (loc, seg_key, block_entry, zstd_blocks, siblings)
        };

        let (loc, seg_key, block_entry, zstd_blocks, siblings) = lookup;

        // Check persistent disk cache before hitting S3/R2.
        if let Some(disk) = &self.disk_cache {
            let dkey = Self::disk_cache_key(&seg_key, page_num);
            if let Some(bytes) = disk.get(&dkey)
                && bytes.len() == self.format.db_page_size as usize
            {
                let mut inner = self.inner.write();
                if inner.page_map.get(&page_num).copied() == Some(loc) {
                    inner.ram_cache.insert(page_num, bytes.clone(), bytes.len());
                }
                return Ok(bytes);
            }
        }

        // Bridge sync xRead -> async Range GET via rt_handle.spawn + blocking_recv.
        // Never calls block_on on a Tokio worker thread.
        let store = Arc::clone(&self.store);
        let key_for_task = seg_key.clone();
        let range = block_entry.file_offset..block_entry.file_offset + block_entry.comp_len as u64;
        let (tx, rx) = oneshot::channel();
        self.rt_handle.spawn(async move {
            let res = store.get_range(&key_for_task, range).await;
            let _ = tx.send(res);
        });
        let block_bytes = rx
            .blocking_recv()
            .map_err(|_| BuckliteError::internal("remote page fetch task cancelled"))??;

        let raw_block = decode_ltx_block(&block_bytes, &block_entry, zstd_blocks)?;
        let page_size = self.format.db_page_size as usize;

        let mut target_page = None;
        let mut to_disk = Vec::with_capacity(siblings.len());
        {
            let mut inner = self.inner.write();
            for (sib_page_num, off_in_block) in siblings {
                let start = off_in_block as usize;
                let end = start + page_size;
                if end > raw_block.len() {
                    return Err(BuckliteError::corrupt_chunk(format!(
                        "page {sib_page_num} offset {start}..{end} exceeds block size {}",
                        raw_block.len()
                    )));
                }
                let pbytes = raw_block[start..end].to_vec();
                if sib_page_num == page_num {
                    target_page = Some(pbytes.clone());
                }
                // Only cache pages whose winning location in `page_map` still points to this block.
                if inner.page_map.get(&sib_page_num).copied()
                    == Some(PageLocation {
                        source_idx: loc.source_idx,
                        block_idx: loc.block_idx,
                        offset_in_block: off_in_block,
                    })
                    && !inner.dirty_pages.contains_key(&sib_page_num)
                {
                    inner
                        .ram_cache
                        .insert(sib_page_num, pbytes.clone(), pbytes.len());
                    if self.disk_cache.is_some() {
                        to_disk.push((sib_page_num, pbytes));
                    }
                }
            }
            if inner
                .sources
                .get(loc.source_idx)
                .is_some_and(|s| s.key == seg_key)
            {
                inner
                    .hydrated_blocks
                    .insert((loc.source_idx, loc.block_idx));
            }
        }

        if let Some(disk) = &self.disk_cache {
            for (pnum, pbytes) in to_disk {
                let _ = disk.put(&Self::disk_cache_key(&seg_key, pnum), &pbytes);
            }
        }

        target_page.ok_or_else(|| {
            BuckliteError::corrupt_chunk(format!(
                "page {page_num} missing from block {} in {seg_key}",
                loc.block_idx
            ))
        })
    }

    /// Computes live `(source_idx, block_idx)` pairs referenced by `page_map`.
    fn pending_hydration_blocks(&self) -> (usize, Vec<PendingBlock>) {
        let inner = self.inner.read();
        let mut live = BTreeSet::new();
        for loc in inner.page_map.values() {
            live.insert((loc.source_idx, loc.block_idx));
        }
        let total = live.len();
        let pending = live
            .into_iter()
            .filter(|k| !inner.hydrated_blocks.contains(k))
            .filter_map(|(src_idx, block_idx)| {
                let src = inner.sources.get(src_idx)?;
                let entry = *src.directory.blocks.get(block_idx as usize)?;
                let siblings = src.block_pages.get(block_idx as usize)?.clone();
                Some(PendingBlock {
                    src_idx,
                    block_idx,
                    seg_key: src.key.clone(),
                    entry,
                    zstd_blocks: src.zstd_blocks,
                    siblings,
                })
            })
            .collect();
        (total, pending)
    }

    pub fn hydration_status(&self) -> HydrationStatus {
        let inner = self.inner.read();
        let mut live = HashSet::new();
        for loc in inner.page_map.values() {
            live.insert((loc.source_idx, loc.block_idx));
        }
        let total_live_blocks = live.len();
        let hydrated_blocks = live
            .iter()
            .filter(|k| inner.hydrated_blocks.contains(k))
            .count();
        HydrationStatus {
            total_live_blocks,
            hydrated_blocks,
            is_complete: hydrated_blocks == total_live_blocks,
        }
    }

    /// Downloads all unhydrated live blocks into local cache.
    pub async fn hydrate_all(&self, concurrency: usize) -> bucklite_core::Result<()> {
        let (_, pending) = self.pending_hydration_blocks();
        if pending.is_empty() {
            self.hydration_notify.notify_waiters();
            return Ok(());
        }

        let page_size = self.format.db_page_size as usize;
        let mut results = stream::iter(pending.into_iter().map(|block| async move {
            let PendingBlock {
                src_idx,
                block_idx,
                seg_key,
                entry,
                zstd_blocks,
                siblings,
            } = block;
            if self.cancel_hydration.load(Ordering::Acquire) {
                return Ok(());
            }
            let range = entry.file_offset..entry.file_offset + entry.comp_len as u64;
            let block_bytes = self.store.get_range(&seg_key, range).await?;
            let raw_block = decode_ltx_block(&block_bytes, &entry, zstd_blocks)?;

            let mut to_disk = Vec::with_capacity(siblings.len());
            {
                let mut inner = self.inner.write();
                // Bail if segment table changed while fetching.
                if inner.sources.get(src_idx).is_none_or(|s| s.key != seg_key) {
                    return Ok(());
                }
                for (pnum, off_in_block) in siblings {
                    let start = off_in_block as usize;
                    let end = start + page_size;
                    if end > raw_block.len() {
                        return Err(BuckliteError::corrupt_chunk(format!(
                            "hydrated block page {pnum} out of bounds"
                        )));
                    }
                    let pbytes = raw_block[start..end].to_vec();
                    if inner.page_map.get(&pnum).copied()
                        == Some(PageLocation {
                            source_idx: src_idx,
                            block_idx,
                            offset_in_block: off_in_block,
                        })
                        && !inner.dirty_pages.contains_key(&pnum)
                    {
                        inner.ram_cache.insert(pnum, pbytes.clone(), pbytes.len());
                        if self.disk_cache.is_some() {
                            to_disk.push((pnum, pbytes));
                        }
                    }
                }
                inner.hydrated_blocks.insert((src_idx, block_idx));
            }
            if let Some(disk) = &self.disk_cache {
                for (pnum, pbytes) in to_disk {
                    let _ = disk.put(&Self::disk_cache_key(&seg_key, pnum), &pbytes);
                }
            }
            Ok(())
        }))
        .buffer_unordered(concurrency.max(1));

        while let Some(res) = results.next().await {
            res?;
        }
        self.hydration_notify.notify_waiters();
        Ok(())
    }

    pub async fn wait_for_hydration(&self) {
        loop {
            let notified = self.hydration_notify.notified();
            if self.hydration_status().is_complete || self.cancel_hydration.load(Ordering::Acquire)
            {
                return;
            }
            notified.await;
        }
    }

    pub fn spawn_background_hydrator(self: &Arc<Self>) {
        let pager = Arc::clone(self);
        self.rt_handle.spawn(async move {
            if let Err(e) = pager.hydrate_all(BACKGROUND_CONCURRENCY).await {
                tracing::debug!(error = %e, "background hydration stopped");
            }
        });
    }

    pub async fn hydrate_eager(&self) -> bucklite_core::Result<()> {
        self.hydrate_all(EAGER_CONCURRENCY).await
    }

    /// Synchronizes local dirty pages (push) or pulls newer remote segments (pull).
    pub async fn sync_mode_a(&self) -> bucklite_core::Result<SyncResult> {
        let dirty_snapshot = {
            let inner = self.inner.read();
            if inner.dirty_pages.is_empty() {
                None
            } else {
                Some((
                    inner.dirty_pages.clone(),
                    inner.manifest.clone(),
                    inner.manifest_etag.clone(),
                    inner.db_page_count,
                ))
            }
        };

        if let Some((dirty_pages, prev_manifest, prev_etag, page_count)) = dirty_snapshot {
            if self.read_only {
                return Err(BuckliteError::read_only(
                    "cannot push dirty pages from a read-only vault",
                ));
            }
            let prev_tx = prev_manifest.as_ref().map(|m| m.txid).unwrap_or(0);
            let epoch = prev_manifest.as_ref().map(|m| m.epoch).unwrap_or(1);
            let new_tx = prev_tx + 1;
            let now_ms = now_unix_ms();

            let seg_key = ltx_key("", epoch, new_tx, new_tx);
            let encoded = encode_ltx(
                &dirty_pages,
                &LtxEncodeOptions {
                    is_snapshot: false,
                    page_size: self.format.db_page_size,
                    page_count,
                    block_pages: self.format.db_block_pages,
                    min_tx: new_tx,
                    max_tx: new_tx,
                    timestamp_ms: now_ms,
                    compression: self.format.compression,
                },
            )?;

            // Upload immutable .ltx segment first; collision implies another writer raced us.
            if let Err(e) = self
                .store
                .put_if_not_exists(&seg_key, Bytes::from(encoded.bytes))
                .await
            {
                if matches!(e, BuckliteError::AlreadyExists { .. }) {
                    return Err(BuckliteError::fenced(format!(
                        "LTX segment {seg_key} already exists; writer is fenced"
                    )));
                }
                return Err(e);
            }

            let seg_ref = SegmentRef {
                min_tx: new_tx,
                max_tx: new_tx,
                key: seg_key.clone(),
                dir_offset: encoded.trailer.dir_offset,
                dir_len: encoded.trailer.dir_len,
            };

            let mut segments = prev_manifest
                .as_ref()
                .map(|m| m.segments.clone())
                .unwrap_or_default();
            segments.push(seg_ref);

            let new_manifest = HeadManifest {
                spec_version: SPEC_VERSION,
                epoch,
                txid: new_tx,
                page_size: self.format.db_page_size,
                page_count,
                writer_id: self.writer_id.clone(),
                updated_at: now_ms,
                snapshot: prev_manifest.and_then(|m| m.snapshot),
                segments,
            };
            let manifest_bytes = serde_json::to_vec_pretty(&new_manifest)
                .map_err(|e| BuckliteError::internal(format!("manifest serialize failed: {e}")))?;

            let mkey = head_manifest_key("");
            let put_meta = match prev_etag {
                Some(etag) => {
                    self.store
                        .put_if_match(&mkey, Bytes::from(manifest_bytes), &etag)
                        .await?
                }
                None => match self
                    .store
                    .put_if_not_exists(&mkey, Bytes::from(manifest_bytes))
                    .await
                {
                    Ok(meta) => meta,
                    Err(BuckliteError::AlreadyExists { .. }) => {
                        return Err(BuckliteError::fenced(
                            "manifests/head.json already created by another writer",
                        ));
                    }
                    Err(e) => return Err(e),
                },
            };

            let zstd_blocks = matches!(self.format.compression, Compression::Zstd);
            let mut inner = self.inner.write();
            let src_idx = inner.sources.len();
            let src = SegmentSource::new(seg_key.clone(), zstd_blocks, encoded.directory);
            let mut page_map = std::mem::take(&mut inner.page_map);
            apply_source_to_page_map(src_idx, &src, &mut page_map);
            // Update local cache and clear pushed dirty pages.
            for (pnum, pbytes) in &dirty_pages {
                if let Some(disk) = &self.disk_cache {
                    let _ = disk.put(&Self::disk_cache_key(&seg_key, *pnum), pbytes);
                }
                inner.ram_cache.insert(*pnum, pbytes.clone(), pbytes.len());
                inner.dirty_pages.remove(pnum);
            }
            let total_blocks = src.directory.blocks.len() as u32;
            for b in 0..total_blocks {
                inner.hydrated_blocks.insert((src_idx, b));
            }
            inner.sources.push(src);
            inner.page_map = page_map;
            inner.manifest = Some(new_manifest);
            inner.manifest_etag = Some(put_meta.etag);

            return Ok(SyncResult {
                pushed_tx_count: 1,
                pulled_tx_count: 0,
                current_txid: new_tx,
                merged_peer_nodes: Vec::new(),
            });
        }

        // No dirty pages -> pull remote head manifest.
        let (local_tx, local_etag, local_snap_key, local_seg_count) = {
            let inner = self.inner.read();
            let tx = inner.manifest.as_ref().map(|m| m.txid).unwrap_or(0);
            let snap_key = inner
                .manifest
                .as_ref()
                .and_then(|m| m.snapshot.as_ref())
                .map(|s| s.key.clone());
            let seg_count = inner
                .manifest
                .as_ref()
                .map(|m| m.segments.len())
                .unwrap_or(0);
            (tx, inner.manifest_etag.clone(), snap_key, seg_count)
        };

        let mkey = head_manifest_key("");
        let (remote_manifest, remote_etag) = match &local_etag {
            Some(etag) => match self.store.get_if_none_match(&mkey, etag).await {
                Ok(ConditionalGet::NotModified) => {
                    return Ok(SyncResult {
                        pushed_tx_count: 0,
                        pulled_tx_count: 0,
                        current_txid: local_tx,
                        merged_peer_nodes: Vec::new(),
                    });
                }
                Ok(ConditionalGet::Modified(out)) => {
                    let m: HeadManifest = serde_json::from_slice(&out.data).map_err(|e| {
                        BuckliteError::corrupt_chunk(format!("invalid head.json: {e}"))
                    })?;
                    m.validate()?;
                    (m, out.meta.etag)
                }
                Err(BuckliteError::NotFound { .. }) => {
                    return Ok(SyncResult {
                        pushed_tx_count: 0,
                        pulled_tx_count: 0,
                        current_txid: local_tx,
                        merged_peer_nodes: Vec::new(),
                    });
                }
                Err(e) => return Err(e),
            },
            None => match self.store.get(&mkey).await {
                Ok(out) => {
                    let m: HeadManifest = serde_json::from_slice(&out.data).map_err(|e| {
                        BuckliteError::corrupt_chunk(format!("invalid head.json: {e}"))
                    })?;
                    m.validate()?;
                    (m, out.meta.etag)
                }
                Err(BuckliteError::NotFound { .. }) => {
                    return Ok(SyncResult {
                        pushed_tx_count: 0,
                        pulled_tx_count: 0,
                        current_txid: local_tx,
                        merged_peer_nodes: Vec::new(),
                    });
                }
                Err(e) => return Err(e),
            },
        };

        if remote_manifest.txid <= local_tx {
            // Possibly compacted at the same txid; check if snapshot key changed.
            let remote_snap_key = remote_manifest.snapshot.as_ref().map(|s| s.key.clone());
            if remote_snap_key != local_snap_key {
                self.bootstrap_from_remote().await?;
            }
            return Ok(SyncResult {
                pushed_tx_count: 0,
                pulled_tx_count: 0,
                current_txid: local_tx,
                merged_peer_nodes: Vec::new(),
            });
        }

        let zstd_blocks = matches!(self.format.compression, Compression::Zstd);
        let remote_snap_key = remote_manifest.snapshot.as_ref().map(|s| s.key.clone());
        let pulled_tx = remote_manifest.txid - local_tx;

        // If snapshot changed or we had no previous manifest, rebuild full page map.
        if remote_snap_key != local_snap_key || remote_manifest.segments.len() < local_seg_count {
            let mut sources = Vec::new();
            let mut page_map = HashMap::new();
            if let Some(snap) = &remote_manifest.snapshot {
                let dir =
                    fetch_directory(&self.store, &snap.key, snap.dir_offset, snap.dir_len).await?;
                let src = SegmentSource::new(snap.key.clone(), zstd_blocks, dir);
                apply_source_to_page_map(sources.len(), &src, &mut page_map);
                sources.push(src);
            }
            for seg in &remote_manifest.segments {
                let dir =
                    fetch_directory(&self.store, &seg.key, seg.dir_offset, seg.dir_len).await?;
                let src = SegmentSource::new(seg.key.clone(), zstd_blocks, dir);
                apply_source_to_page_map(sources.len(), &src, &mut page_map);
                sources.push(src);
            }
            let new_txid = remote_manifest.txid;
            let mut inner = self.inner.write();
            inner.db_page_count = remote_manifest.page_count;
            inner.manifest = Some(remote_manifest);
            inner.manifest_etag = Some(remote_etag);
            inner.sources = sources;
            inner.page_map = page_map;
            inner.hydrated_blocks.clear();
            inner.ram_cache.clear();
            return Ok(SyncResult {
                pushed_tx_count: 0,
                pulled_tx_count: pulled_tx,
                current_txid: new_txid,
                merged_peer_nodes: Vec::new(),
            });
        }

        // Incremental pull: fetch ONLY the newly appended segment directories.
        let mut new_sources = Vec::new();
        for seg in &remote_manifest.segments[local_seg_count..] {
            let dir = fetch_directory(&self.store, &seg.key, seg.dir_offset, seg.dir_len).await?;
            new_sources.push(SegmentSource::new(seg.key.clone(), zstd_blocks, dir));
        }

        let new_txid = remote_manifest.txid;
        {
            let mut inner = self.inner.write();
            let mut page_map = std::mem::take(&mut inner.page_map);
            for src in new_sources {
                let src_idx = inner.sources.len();
                for pe in &src.directory.pages {
                    inner.ram_cache.remove(&pe.page_num);
                }
                apply_source_to_page_map(src_idx, &src, &mut page_map);
                inner.sources.push(src);
            }
            inner.page_map = page_map;
            inner.db_page_count = remote_manifest.page_count;
            inner.manifest = Some(remote_manifest);
            inner.manifest_etag = Some(remote_etag);
        }

        Ok(SyncResult {
            pushed_tx_count: 0,
            pulled_tx_count: pulled_tx,
            current_txid: new_txid,
            merged_peer_nodes: Vec::new(),
        })
    }

    /// Merges `snapshot + segments[]` into a single fresh `.snap` and CAS-swaps `manifests/head.json`.
    pub async fn compact(&self, opts: CompactOptions) -> bucklite_core::Result<CompactResult> {
        if self.read_only {
            return Err(BuckliteError::read_only(
                "cannot compact a read-only Bucklite vault",
            ));
        }
        if self.has_dirty_pages() {
            return Err(BuckliteError::invalid_input(
                "call sync() to flush pending dirty pages before compacting",
            ));
        }

        let (manifest, etag) = {
            let inner = self.inner.read();
            let Some(m) = inner.manifest.clone() else {
                return Ok(CompactResult {
                    compacted: false,
                    snapshot_txid: None,
                    deleted_segments: 0,
                });
            };
            let Some(e) = inner.manifest_etag.clone() else {
                return Ok(CompactResult {
                    compacted: false,
                    snapshot_txid: None,
                    deleted_segments: 0,
                });
            };
            (m, e)
        };

        if manifest.txid == 0 || (!opts.force && manifest.segments.len() < opts.threshold) {
            return Ok(CompactResult {
                compacted: false,
                snapshot_txid: manifest.snapshot.as_ref().map(|s| s.txid),
                deleted_segments: 0,
            });
        }
        if manifest.segments.is_empty() && manifest.snapshot.is_some() {
            // Still sweep expired old snapshots/segments if requested.
            let deleted = self
                .sweep_expired_db_objects(&manifest, opts.retention_window_ms)
                .await?;
            return Ok(CompactResult {
                compacted: false,
                snapshot_txid: manifest.snapshot.as_ref().map(|s| s.txid),
                deleted_segments: deleted,
            });
        }

        // Materialize all live pages 1..=page_count.
        let pager_pages = self.read_all_live_pages(manifest.page_count).await?;
        let now_ms = now_unix_ms();
        let snap_key = snapshot_key("", manifest.txid);
        let encoded = encode_ltx(
            &pager_pages,
            &LtxEncodeOptions {
                is_snapshot: true,
                page_size: self.format.db_page_size,
                page_count: manifest.page_count,
                block_pages: self.format.db_block_pages,
                min_tx: 1,
                max_tx: manifest.txid,
                timestamp_ms: now_ms,
                compression: self.format.compression,
            },
        )?;

        match self
            .store
            .put_if_not_exists(&snap_key, Bytes::from(encoded.bytes))
            .await
        {
            Ok(_) | Err(BuckliteError::AlreadyExists { .. }) => {}
            Err(e) => return Err(e),
        }

        let new_manifest = HeadManifest {
            spec_version: SPEC_VERSION,
            epoch: manifest.epoch,
            txid: manifest.txid,
            page_size: manifest.page_size,
            page_count: manifest.page_count,
            writer_id: self.writer_id.clone(),
            updated_at: now_ms,
            snapshot: Some(SnapshotRef {
                txid: manifest.txid,
                key: snap_key.clone(),
                dir_offset: encoded.trailer.dir_offset,
                dir_len: encoded.trailer.dir_len,
            }),
            segments: Vec::new(),
        };

        let manifest_bytes = serde_json::to_vec_pretty(&new_manifest)
            .map_err(|e| BuckliteError::internal(format!("manifest serialize failed: {e}")))?;
        let put_meta = self
            .store
            .put_if_match(&head_manifest_key(""), Bytes::from(manifest_bytes), &etag)
            .await?;

        let zstd_blocks = matches!(self.format.compression, Compression::Zstd);
        {
            let mut inner = self.inner.write();
            let src = SegmentSource::new(snap_key.clone(), zstd_blocks, encoded.directory);
            let mut page_map = HashMap::new();
            apply_source_to_page_map(0, &src, &mut page_map);
            let total_blocks = src.directory.blocks.len() as u32;
            inner.sources = vec![src];
            inner.page_map = page_map;
            inner.hydrated_blocks.clear();
            for b in 0..total_blocks {
                inner.hydrated_blocks.insert((0, b));
            }
            for (pnum, pbytes) in pager_pages {
                inner
                    .ram_cache
                    .insert(pnum, pbytes, self.format.db_page_size as usize);
            }
            inner.manifest = Some(new_manifest.clone());
            inner.manifest_etag = Some(put_meta.etag);
        }

        let deleted_segments = self
            .sweep_expired_db_objects(&new_manifest, opts.retention_window_ms)
            .await?;

        Ok(CompactResult {
            compacted: true,
            snapshot_txid: Some(new_manifest.txid),
            deleted_segments,
        })
    }

    async fn read_all_live_pages(
        &self,
        page_count: u32,
    ) -> bucklite_core::Result<BTreeMap<u32, Vec<u8>>> {
        // Hydrate all live blocks first so compaction fetches each block once in parallel.
        self.hydrate_all(EAGER_CONCURRENCY).await?;
        let page_size = self.format.db_page_size as usize;
        let mut out = BTreeMap::new();
        for page_num in 1..=page_count {
            let from_cache = {
                let mut inner = self.inner.write();
                inner.ram_cache.get(&page_num).cloned()
            };
            let bytes = match from_cache {
                Some(b) => b,
                None => {
                    let target = {
                        let this = self.inner.read();
                        this.page_map.get(&page_num).copied().map(|loc| {
                            let src = &this.sources[loc.source_idx];
                            (
                                loc,
                                src.key.clone(),
                                src.directory.blocks[loc.block_idx as usize],
                                src.zstd_blocks,
                            )
                        })
                    };
                    let Some((loc, key, entry, zstd_blocks)) = target else {
                        out.insert(page_num, vec![0u8; page_size]);
                        continue;
                    };

                    if let Some(disk) = &self.disk_cache
                        && let Some(b) = disk.get(&Self::disk_cache_key(&key, page_num))
                        && b.len() == page_size
                    {
                        b
                    } else {
                        let raw = self
                            .store
                            .get_range(
                                &key,
                                entry.file_offset..entry.file_offset + entry.comp_len as u64,
                            )
                            .await?;
                        let dec = decode_ltx_block(&raw, &entry, zstd_blocks)?;
                        let start = loc.offset_in_block as usize;
                        dec[start..start + page_size].to_vec()
                    }
                }
            };
            out.insert(page_num, bytes);
        }
        Ok(out)
    }

    async fn sweep_expired_db_objects(
        &self,
        active: &HeadManifest,
        retention_window_ms: u64,
    ) -> bucklite_core::Result<u64> {
        let mut keep: HashSet<&str> = HashSet::new();
        if let Some(snap) = &active.snapshot {
            keep.insert(snap.key.as_str());
        }
        for seg in &active.segments {
            keep.insert(seg.key.as_str());
        }
        let now = now_unix_ms();
        let mut deleted = 0u64;

        for prefix in ["db/snapshots/", "db/ltx/"] {
            let objects = self.store.list(prefix).await?;
            for obj in objects {
                if keep.contains(obj.key.as_str()) {
                    continue;
                }
                if obj.last_modified_ms.saturating_add(retention_window_ms) <= now {
                    self.store.delete(&obj.key).await?;
                    deleted += 1;
                }
            }
        }
        Ok(deleted)
    }

    /// Lists all reconstructable Mode A restore points discovered in `db/snapshots/` and `db/ltx/`.
    pub async fn list_restore_points(&self) -> bucklite_core::Result<Vec<RestorePoint>> {
        let entries = self.scan_db_objects().await?;
        Ok(build_restore_points(&entries))
    }

    /// Restores the Mode A database to a historical `txid` or Unix timestamp (ms) by writing
    /// a new forward snapshot at `current_txid + 1` in `epoch + 1` and CAS-swapping `head.json`.
    pub async fn restore(&self, target: RestoreTarget) -> bucklite_core::Result<RestoreResult> {
        if self.read_only {
            return Err(BuckliteError::read_only(
                "cannot restore a read-only Bucklite vault",
            ));
        }
        if self.has_dirty_pages() {
            return Err(BuckliteError::invalid_input(
                "call sync() or discard local changes before restoring",
            ));
        }

        let (current_manifest, current_etag) = {
            let inner = self.inner.read();
            let Some(m) = inner.manifest.clone() else {
                return Err(BuckliteError::not_found(
                    "cannot restore: vault has no committed transactions",
                ));
            };
            let Some(e) = inner.manifest_etag.clone() else {
                return Err(BuckliteError::not_found(
                    "cannot restore: missing head.json ETag",
                ));
            };
            (m, e)
        };

        let entries = self.scan_db_objects().await?;
        let points = build_restore_points(&entries);
        let chosen = match target {
            RestoreTarget::TxId(txid) => {
                points.into_iter().find(|p| p.txid == txid).ok_or_else(|| {
                    BuckliteError::not_found(format!("no restore point available for txid {txid}"))
                })?
            }
            RestoreTarget::TimestampMs(ts) => points
                .into_iter()
                .filter(|p| p.timestamp_ms <= ts)
                .max_by_key(|p| p.txid)
                .ok_or_else(|| {
                    BuckliteError::not_found(format!(
                        "no restore point available at or before timestamp {ts}"
                    ))
                })?,
        };

        let chain = build_restore_chain(&entries, chosen.txid).ok_or_else(|| {
            BuckliteError::not_found(format!(
                "missing contiguous segment chain to reconstruct txid {}",
                chosen.txid
            ))
        })?;

        let zstd_blocks = matches!(self.format.compression, Compression::Zstd);
        let mut sources = Vec::with_capacity(chain.len());
        let mut page_map = HashMap::new();
        for item in &chain {
            let trailer_start = item
                .size
                .checked_sub(LTX_TRAILER_LEN as u64)
                .ok_or_else(|| BuckliteError::corrupt_chunk("segment smaller than LTX trailer"))?;
            let trailer_bytes = self
                .store
                .get_range(&item.key, trailer_start..item.size)
                .await?;
            let trailer = decode_ltx_trailer(&trailer_bytes)?;
            let dir = fetch_directory(&self.store, &item.key, trailer.dir_offset, trailer.dir_len)
                .await?;
            let src = SegmentSource::new(item.key.clone(), zstd_blocks, dir);
            apply_source_to_page_map(sources.len(), &src, &mut page_map);
            sources.push(src);
        }

        // Reconstruct all live pages 1..=chosen.page_count from the historical chain.
        let page_size = self.format.db_page_size as usize;
        let mut block_cache: HashMap<(usize, u32), Vec<u8>> = HashMap::new();
        let mut restored_pages = BTreeMap::new();
        for page_num in 1..=chosen.page_count {
            let Some(loc) = page_map.get(&page_num).copied() else {
                restored_pages.insert(page_num, vec![0u8; page_size]);
                continue;
            };
            let key = (loc.source_idx, loc.block_idx);
            let raw_block = if let Some(b) = block_cache.get(&key) {
                b
            } else {
                let src = &sources[loc.source_idx];
                let entry = src.directory.blocks[loc.block_idx as usize];
                let range = entry.file_offset..entry.file_offset + entry.comp_len as u64;
                let comp = self.store.get_range(&src.key, range).await?;
                let dec = decode_ltx_block(&comp, &entry, src.zstd_blocks)?;
                block_cache.insert(key, dec);
                block_cache.get(&key).unwrap()
            };
            let start = loc.offset_in_block as usize;
            let end = start + page_size;
            if end > raw_block.len() {
                return Err(BuckliteError::corrupt_chunk(format!(
                    "restored page {page_num} exceeds block bounds"
                )));
            }
            restored_pages.insert(page_num, raw_block[start..end].to_vec());
        }

        let new_txid = current_manifest.txid + 1;
        let new_epoch = current_manifest.epoch + 1;
        let now_ms = now_unix_ms();
        let snap_key = snapshot_key("", new_txid);
        let encoded = encode_ltx(
            &restored_pages,
            &LtxEncodeOptions {
                is_snapshot: true,
                page_size: self.format.db_page_size,
                page_count: chosen.page_count,
                block_pages: self.format.db_block_pages,
                min_tx: 1,
                max_tx: new_txid,
                timestamp_ms: now_ms,
                compression: self.format.compression,
            },
        )?;

        if let Err(e) = self
            .store
            .put_if_not_exists(&snap_key, Bytes::from(encoded.bytes))
            .await
            && !matches!(e, BuckliteError::AlreadyExists { .. })
        {
            return Err(e);
        }

        let new_manifest = HeadManifest {
            spec_version: SPEC_VERSION,
            epoch: new_epoch,
            txid: new_txid,
            page_size: self.format.db_page_size,
            page_count: chosen.page_count,
            writer_id: self.writer_id.clone(),
            updated_at: now_ms,
            snapshot: Some(SnapshotRef {
                txid: new_txid,
                key: snap_key.clone(),
                dir_offset: encoded.trailer.dir_offset,
                dir_len: encoded.trailer.dir_len,
            }),
            segments: Vec::new(),
        };
        let manifest_bytes = serde_json::to_vec_pretty(&new_manifest)
            .map_err(|e| BuckliteError::internal(format!("manifest serialize failed: {e}")))?;
        let put_meta = self
            .store
            .put_if_match(
                &head_manifest_key(""),
                Bytes::from(manifest_bytes),
                &current_etag,
            )
            .await?;

        {
            let mut inner = self.inner.write();
            let src = SegmentSource::new(snap_key, zstd_blocks, encoded.directory);
            let mut new_page_map = HashMap::new();
            apply_source_to_page_map(0, &src, &mut new_page_map);
            let total_blocks = src.directory.blocks.len() as u32;
            inner.sources = vec![src];
            inner.page_map = new_page_map;
            inner.hydrated_blocks.clear();
            for b in 0..total_blocks {
                inner.hydrated_blocks.insert((0, b));
            }
            inner.ram_cache.clear();
            for (pnum, pbytes) in restored_pages {
                inner.ram_cache.insert(pnum, pbytes, page_size);
            }
            inner.db_page_count = chosen.page_count;
            inner.manifest = Some(new_manifest);
            inner.manifest_etag = Some(put_meta.etag);
        }

        Ok(RestoreResult {
            restored_from_txid: chosen.txid,
            new_txid,
            epoch: new_epoch,
            page_count: chosen.page_count,
        })
    }

    async fn scan_db_objects(&self) -> bucklite_core::Result<Vec<ScannedDbObject>> {
        let mut out = Vec::new();
        for prefix in ["db/snapshots/", "db/ltx/"] {
            let objects = self.store.list(prefix).await?;
            for obj in objects {
                if obj.size < (LTX_HEADER_LEN + LTX_TRAILER_LEN) as u64 {
                    continue;
                }
                let size = match self.store.head(&obj.key).await {
                    Ok(meta) => meta.size,
                    Err(_) => obj.size,
                };
                if size < (LTX_HEADER_LEN + LTX_TRAILER_LEN) as u64 {
                    continue;
                }
                let hdr_bytes = match self
                    .store
                    .get_range(&obj.key, 0..LTX_HEADER_LEN as u64)
                    .await
                {
                    Ok(b) => b,
                    Err(_) => continue,
                };
                if let Ok(header) = decode_ltx_header(&hdr_bytes) {
                    out.push(ScannedDbObject {
                        key: obj.key,
                        size,
                        header,
                    });
                }
            }
        }
        Ok(out)
    }
}

#[derive(Debug, Clone)]
struct ScannedDbObject {
    key: String,
    size: u64,
    header: LtxHeader,
}

fn build_restore_chain(
    entries: &[ScannedDbObject],
    target_txid: u64,
) -> Option<Vec<ScannedDbObject>> {
    // Prefer the latest snapshot with max_tx <= target_txid as the base.
    let base_snap = entries
        .iter()
        .filter(|e| e.header.is_snapshot() && e.header.max_tx <= target_txid)
        .max_by_key(|e| e.header.max_tx)
        .cloned();

    let mut chain = Vec::new();
    let mut covered_tx = match base_snap {
        Some(snap) => {
            let max_tx = snap.header.max_tx;
            chain.push(snap);
            max_tx
        }
        None => 0,
    };

    if covered_tx == target_txid {
        return Some(chain);
    }

    // Greedily advance across contiguous incremental LTX segments until target_txid.
    let mut segs: Vec<&ScannedDbObject> = entries
        .iter()
        .filter(|e| !e.header.is_snapshot() && e.header.max_tx <= target_txid)
        .collect();
    segs.sort_by_key(|e| (e.header.min_tx, e.header.max_tx));

    while covered_tx < target_txid {
        let next_needed = covered_tx + 1;
        let candidate = segs
            .iter()
            .filter(|e| e.header.min_tx <= next_needed && e.header.max_tx > covered_tx)
            .max_by_key(|e| e.header.max_tx)
            .copied()?;
        covered_tx = candidate.header.max_tx;
        chain.push(candidate.clone());
    }

    Some(chain)
}

fn build_restore_points(entries: &[ScannedDbObject]) -> Vec<RestorePoint> {
    let mut by_tx: BTreeMap<u64, RestorePoint> = BTreeMap::new();
    for entry in entries {
        let txid = entry.header.max_tx;
        if build_restore_chain(entries, txid).is_none() {
            continue;
        }
        let rp = RestorePoint {
            txid,
            min_tx: entry.header.min_tx,
            timestamp_ms: entry.header.timestamp_ms,
            is_snapshot: entry.header.is_snapshot(),
            page_count: entry.header.page_count,
            key: entry.key.clone(),
        };
        by_tx
            .entry(txid)
            .and_modify(|existing| {
                // Prefer snapshot entry when both snapshot and segment exist for the same txid.
                if rp.is_snapshot && !existing.is_snapshot {
                    *existing = rp.clone();
                }
            })
            .or_insert(rp);
    }
    by_tx.into_values().collect()
}

fn apply_source_to_page_map(
    source_idx: usize,
    src: &SegmentSource,
    page_map: &mut HashMap<u32, PageLocation>,
) {
    for pe in &src.directory.pages {
        page_map.insert(
            pe.page_num,
            PageLocation {
                source_idx,
                block_idx: pe.block_idx,
                offset_in_block: pe.offset_in_block,
            },
        );
    }
}

async fn fetch_directory(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    dir_offset: u64,
    dir_len: u32,
) -> bucklite_core::Result<PageDirectory> {
    let end = dir_offset
        .checked_add(dir_len as u64)
        .and_then(|v| v.checked_add(LTX_TRAILER_LEN as u64))
        .ok_or_else(|| BuckliteError::corrupt_chunk("directory range overflow"))?;
    let slice = store.get_range(key, dir_offset..end).await?;
    let (dir, _) = decode_dir_and_trailer(&slice, Some(dir_len))?;
    Ok(dir)
}
