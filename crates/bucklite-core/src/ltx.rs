use crate::compress::{DEFAULT_ZSTD_LEVEL, compress_zstd, decompress_zstd};
use crate::error::{BuckliteError, Result};
use crate::format::Compression;
use std::collections::BTreeMap;

/// LTX header magic (`"BLTX"`).
pub const LTX_MAGIC: &[u8; 4] = b"BLTX";
/// LTX trailer magic (`"XTLB"`).
pub const LTX_MAGIC_END: &[u8; 4] = b"XTLB";
/// LTX format version.
pub const LTX_VERSION: u16 = 1;
/// Header flag bit 0: segment is a full base snapshot (`.snap`).
pub const LTX_FLAG_SNAPSHOT: u16 = 0x0001;
/// Header flag bit 1: page blocks are zstd-compressed.
pub const LTX_FLAG_ZSTD_BLOCKS: u16 = 0x0002;
/// Fixed header size in bytes.
pub const LTX_HEADER_LEN: usize = 48;
/// Fixed trailer size in bytes.
pub const LTX_TRAILER_LEN: usize = 20;
/// Serialized byte size of a single `BlockEntry` inside the Page Directory.
pub const BLOCK_ENTRY_LEN: usize = 24;
/// Serialized byte size of a single `PageEntry` inside the Page Directory.
pub const PAGE_ENTRY_LEN: usize = 12;

/// Parsed 48-byte `.snap` / `.ltx` header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtxHeader {
    pub version: u16,
    pub flags: u16,
    pub page_size: u32,
    pub page_count: u32,
    pub min_tx: u64,
    pub max_tx: u64,
    pub timestamp_ms: u64,
}

impl LtxHeader {
    pub fn is_snapshot(&self) -> bool {
        (self.flags & LTX_FLAG_SNAPSHOT) != 0
    }

    pub fn has_zstd_blocks(&self) -> bool {
        (self.flags & LTX_FLAG_ZSTD_BLOCKS) != 0
    }

    pub fn encode(&self) -> [u8; LTX_HEADER_LEN] {
        let mut buf = [0u8; LTX_HEADER_LEN];
        buf[0..4].copy_from_slice(LTX_MAGIC);
        buf[4..6].copy_from_slice(&self.version.to_le_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_le_bytes());
        buf[8..12].copy_from_slice(&self.page_size.to_le_bytes());
        buf[12..16].copy_from_slice(&self.page_count.to_le_bytes());
        buf[16..24].copy_from_slice(&self.min_tx.to_le_bytes());
        buf[24..32].copy_from_slice(&self.max_tx.to_le_bytes());
        buf[32..40].copy_from_slice(&self.timestamp_ms.to_le_bytes());
        // Bytes 40..48 are reserved zeros.
        buf
    }
}

/// Parsed 20-byte `.snap` / `.ltx` trailer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtxTrailer {
    pub dir_offset: u64,
    pub dir_len: u32,
    pub dir_crc32: u32,
}

impl LtxTrailer {
    pub fn encode(&self) -> [u8; LTX_TRAILER_LEN] {
        let mut buf = [0u8; LTX_TRAILER_LEN];
        buf[0..8].copy_from_slice(&self.dir_offset.to_le_bytes());
        buf[8..12].copy_from_slice(&self.dir_len.to_le_bytes());
        buf[12..16].copy_from_slice(&self.dir_crc32.to_le_bytes());
        buf[16..20].copy_from_slice(LTX_MAGIC_END);
        buf
    }
}

/// Entry describing one compressed block of up to `db_block_pages` pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockEntry {
    pub file_offset: u64,
    pub comp_len: u32,
    pub raw_len: u32,
    pub first_page: u32,
    pub page_cnt: u16,
}

/// Entry mapping a 1-indexed SQLite page number to its block and byte offset within that block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageEntry {
    pub page_num: u32,
    pub block_idx: u32,
    pub offset_in_block: u32,
}

/// Decoded Page Directory stored near EOF of every `.snap` / `.ltx` segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageDirectory {
    pub blocks: Vec<BlockEntry>,
    /// Sorted strictly ascending by `page_num`.
    pub pages: Vec<PageEntry>,
}

impl PageDirectory {
    /// Binary-searches for `page_num` in the directory.
    pub fn find_page(&self, page_num: u32) -> Option<(PageEntry, BlockEntry)> {
        let idx = self
            .pages
            .binary_search_by_key(&page_num, |entry| entry.page_num)
            .ok()?;
        let page = self.pages[idx];
        let block = *self.blocks.get(page.block_idx as usize)?;
        Some((page, block))
    }

    /// Encodes the directory to raw binary bytes (before zstd framing).
    pub fn encode_raw(&self) -> Result<Vec<u8>> {
        let block_count: u32 = self
            .blocks
            .len()
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("too many blocks in page directory"))?;
        let page_count: u32 = self
            .pages
            .len()
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("too many pages in page directory"))?;
        let total = 4 + self.blocks.len() * BLOCK_ENTRY_LEN + 4 + self.pages.len() * PAGE_ENTRY_LEN;
        let mut buf = Vec::with_capacity(total);

        buf.extend_from_slice(&block_count.to_le_bytes());
        for b in &self.blocks {
            buf.extend_from_slice(&b.file_offset.to_le_bytes());
            buf.extend_from_slice(&b.comp_len.to_le_bytes());
            buf.extend_from_slice(&b.raw_len.to_le_bytes());
            buf.extend_from_slice(&b.first_page.to_le_bytes());
            buf.extend_from_slice(&b.page_cnt.to_le_bytes());
            buf.extend_from_slice(&0u16.to_le_bytes()); // _pad
        }

        buf.extend_from_slice(&page_count.to_le_bytes());
        for p in &self.pages {
            buf.extend_from_slice(&p.page_num.to_le_bytes());
            buf.extend_from_slice(&p.block_idx.to_le_bytes());
            buf.extend_from_slice(&p.offset_in_block.to_le_bytes());
        }

        Ok(buf)
    }

    /// Encodes and zstd-compresses the directory.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let raw = self.encode_raw()?;
        compress_zstd(&raw, DEFAULT_ZSTD_LEVEL)
    }

    /// Decompresses and parses a zstd-compressed Page Directory.
    pub fn decode(compressed: &[u8]) -> Result<Self> {
        let raw = decompress_zstd(compressed, None)?;
        Self::decode_raw(&raw)
    }

    /// Parses an uncompressed Page Directory binary buffer.
    pub fn decode_raw(raw: &[u8]) -> Result<Self> {
        let mut cursor = 0usize;

        let read_u16 = |c: &mut usize| -> Result<u16> {
            let end = c
                .checked_add(2)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| BuckliteError::corrupt_chunk("truncated page directory (u16)"))?;
            let val = u16::from_le_bytes(raw[*c..end].try_into().unwrap());
            *c = end;
            Ok(val)
        };
        let read_u32 = |c: &mut usize| -> Result<u32> {
            let end = c
                .checked_add(4)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| BuckliteError::corrupt_chunk("truncated page directory (u32)"))?;
            let val = u32::from_le_bytes(raw[*c..end].try_into().unwrap());
            *c = end;
            Ok(val)
        };
        let read_u64 = |c: &mut usize| -> Result<u64> {
            let end = c
                .checked_add(8)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| BuckliteError::corrupt_chunk("truncated page directory (u64)"))?;
            let val = u64::from_le_bytes(raw[*c..end].try_into().unwrap());
            *c = end;
            Ok(val)
        };

        let block_count = read_u32(&mut cursor)? as usize;
        let blocks_bytes = block_count
            .checked_mul(BLOCK_ENTRY_LEN)
            .ok_or_else(|| BuckliteError::corrupt_chunk("block_count overflow"))?;
        if blocks_bytes > raw.len().saturating_sub(cursor) {
            return Err(BuckliteError::corrupt_chunk(
                "truncated page directory block table",
            ));
        }

        let mut blocks = Vec::with_capacity(block_count);
        for _ in 0..block_count {
            let file_offset = read_u64(&mut cursor)?;
            let comp_len = read_u32(&mut cursor)?;
            let raw_len = read_u32(&mut cursor)?;
            let first_page = read_u32(&mut cursor)?;
            let page_cnt = read_u16(&mut cursor)?;
            let _pad = read_u16(&mut cursor)?;
            blocks.push(BlockEntry {
                file_offset,
                comp_len,
                raw_len,
                first_page,
                page_cnt,
            });
        }

        let page_count = read_u32(&mut cursor)? as usize;
        let pages_bytes = page_count
            .checked_mul(PAGE_ENTRY_LEN)
            .ok_or_else(|| BuckliteError::corrupt_chunk("page_count overflow"))?;
        if pages_bytes > raw.len().saturating_sub(cursor) {
            return Err(BuckliteError::corrupt_chunk(
                "truncated page directory page table",
            ));
        }

        let mut pages = Vec::with_capacity(page_count);
        let mut prev_page: Option<u32> = None;
        for _ in 0..page_count {
            let page_num = read_u32(&mut cursor)?;
            let block_idx = read_u32(&mut cursor)?;
            let offset_in_block = read_u32(&mut cursor)?;
            if let Some(prev) = prev_page
                && page_num <= prev
            {
                return Err(BuckliteError::corrupt_chunk(
                    "page directory entries are not strictly sorted by page_num",
                ));
            }
            if block_idx as usize >= blocks.len() {
                return Err(BuckliteError::corrupt_chunk(format!(
                    "page entry {page_num} references out-of-range block {block_idx}"
                )));
            }
            prev_page = Some(page_num);
            pages.push(PageEntry {
                page_num,
                block_idx,
                offset_in_block,
            });
        }

        if cursor != raw.len() {
            return Err(BuckliteError::corrupt_chunk(format!(
                "trailing bytes in page directory: {} unexpected bytes",
                raw.len() - cursor
            )));
        }

        Ok(Self { blocks, pages })
    }
}

/// Parameters for encoding a `.snap` or `.ltx` segment.
#[derive(Debug, Clone)]
pub struct LtxEncodeOptions {
    pub is_snapshot: bool,
    pub page_size: u32,
    pub page_count: u32,
    pub block_pages: u32,
    pub min_tx: u64,
    pub max_tx: u64,
    pub timestamp_ms: u64,
    pub compression: Compression,
}

/// Result of encoding a `.snap` or `.ltx` segment.
#[derive(Debug, Clone)]
pub struct EncodedLtx {
    pub bytes: Vec<u8>,
    pub header: LtxHeader,
    pub trailer: LtxTrailer,
    pub directory: PageDirectory,
}

/// Encodes a map of `(page_num -> page_bytes)` into the canonical `BLTX` binary segment format.
///
/// Pages are automatically sorted ascending by 1-indexed `page_num` and grouped into
/// independently compressed blocks of up to `opts.block_pages` pages.
pub fn encode_ltx(pages: &BTreeMap<u32, Vec<u8>>, opts: &LtxEncodeOptions) -> Result<EncodedLtx> {
    if !opts.page_size.is_power_of_two() || !(512..=65536).contains(&opts.page_size) {
        return Err(BuckliteError::invalid_input(format!(
            "invalid page_size {}",
            opts.page_size
        )));
    }
    if opts.block_pages == 0 {
        return Err(BuckliteError::invalid_input("block_pages must be >= 1"));
    }

    let page_size = opts.page_size as usize;
    let block_pages = opts.block_pages as usize;
    let use_zstd = matches!(opts.compression, Compression::Zstd);

    let mut flags = 0u16;
    if opts.is_snapshot {
        flags |= LTX_FLAG_SNAPSHOT;
    }
    if use_zstd {
        flags |= LTX_FLAG_ZSTD_BLOCKS;
    }

    let header = LtxHeader {
        version: LTX_VERSION,
        flags,
        page_size: opts.page_size,
        page_count: opts.page_count,
        min_tx: opts.min_tx,
        max_tx: opts.max_tx,
        timestamp_ms: opts.timestamp_ms,
    };

    let mut out = Vec::new();
    out.extend_from_slice(&header.encode());

    let sorted: Vec<(&u32, &Vec<u8>)> = pages.iter().collect();
    let mut blocks = Vec::new();
    let mut page_entries = Vec::with_capacity(sorted.len());

    for (block_idx, group) in sorted.chunks(block_pages).enumerate() {
        let block_idx_u32: u32 = block_idx
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("block index overflow"))?;
        let mut raw_block = Vec::with_capacity(group.len() * page_size);
        let first_page = *group[0].0;
        if first_page == 0 {
            return Err(BuckliteError::invalid_input(
                "SQLite page numbers are 1-indexed",
            ));
        }

        for (i, &(page_num, data)) in group.iter().enumerate() {
            let page_num = *page_num;
            if page_num == 0 {
                return Err(BuckliteError::invalid_input(
                    "SQLite page numbers are 1-indexed",
                ));
            }
            if data.len() != page_size {
                return Err(BuckliteError::invalid_input(format!(
                    "page {page_num} length {} does not match page_size {page_size}",
                    data.len()
                )));
            }
            let offset_in_block = (i * page_size) as u32;
            raw_block.extend_from_slice(data);
            page_entries.push(PageEntry {
                page_num,
                block_idx: block_idx_u32,
                offset_in_block,
            });
        }

        let raw_len: u32 = raw_block
            .len()
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("block raw_len overflow"))?;
        let file_offset = out.len() as u64;
        let block_bytes = if use_zstd {
            compress_zstd(&raw_block, DEFAULT_ZSTD_LEVEL)?
        } else {
            raw_block
        };
        let comp_len: u32 = block_bytes
            .len()
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("block comp_len overflow"))?;
        let page_cnt: u16 = group
            .len()
            .try_into()
            .map_err(|_| BuckliteError::invalid_input("block page_cnt overflow"))?;

        out.extend_from_slice(&block_bytes);
        blocks.push(BlockEntry {
            file_offset,
            comp_len,
            raw_len,
            first_page,
            page_cnt,
        });
    }

    let directory = PageDirectory {
        blocks,
        pages: page_entries,
    };
    let dir_bytes = directory.encode()?;
    let dir_offset = out.len() as u64;
    let dir_len: u32 = dir_bytes
        .len()
        .try_into()
        .map_err(|_| BuckliteError::invalid_input("page directory length overflow"))?;
    let dir_crc32 = crc32c::crc32c(&dir_bytes);

    let trailer = LtxTrailer {
        dir_offset,
        dir_len,
        dir_crc32,
    };

    out.extend_from_slice(&dir_bytes);
    out.extend_from_slice(&trailer.encode());

    Ok(EncodedLtx {
        bytes: out,
        header,
        trailer,
        directory,
    })
}

/// Decodes and validates a 48-byte `BLTX` header.
pub fn decode_ltx_header(bytes: &[u8]) -> Result<LtxHeader> {
    if bytes.len() < LTX_HEADER_LEN {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX header too short: {} bytes",
            bytes.len()
        )));
    }
    if &bytes[0..4] != LTX_MAGIC {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid LTX magic: expected BLTX, got {:?}",
            &bytes[0..4]
        )));
    }
    let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
    if version > LTX_VERSION {
        return Err(BuckliteError::unsupported_version(format!(
            "LTX version {version} is newer than supported version {LTX_VERSION}"
        )));
    }
    if version == 0 {
        return Err(BuckliteError::corrupt_chunk("invalid LTX version 0"));
    }
    let flags = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
    let page_size = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    if !page_size.is_power_of_two() || !(512..=65536).contains(&page_size) {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid LTX page_size {page_size}"
        )));
    }
    let page_count = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    let min_tx = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    let max_tx = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
    let timestamp_ms = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
    Ok(LtxHeader {
        version,
        flags,
        page_size,
        page_count,
        min_tx,
        max_tx,
        timestamp_ms,
    })
}

/// Decodes and validates a 20-byte `XTLB` trailer (from the last 20 bytes of a segment).
pub fn decode_ltx_trailer(bytes: &[u8]) -> Result<LtxTrailer> {
    if bytes.len() < LTX_TRAILER_LEN {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX trailer too short: {} bytes",
            bytes.len()
        )));
    }
    let start = bytes.len() - LTX_TRAILER_LEN;
    let t = &bytes[start..];
    if &t[16..20] != LTX_MAGIC_END {
        return Err(BuckliteError::corrupt_chunk(format!(
            "invalid LTX trailer magic: expected XTLB, got {:?}",
            &t[16..20]
        )));
    }
    let dir_offset = u64::from_le_bytes(t[0..8].try_into().unwrap());
    let dir_len = u32::from_le_bytes(t[8..12].try_into().unwrap());
    let dir_crc32 = u32::from_le_bytes(t[12..16].try_into().unwrap());
    Ok(LtxTrailer {
        dir_offset,
        dir_len,
        dir_crc32,
    })
}

/// Verifies trailer CRC-32C against a fetched `[dir_bytes || trailer_bytes]` slice and decodes the directory.
pub fn decode_dir_and_trailer(
    slice: &[u8],
    expected_dir_len: Option<u32>,
) -> Result<(PageDirectory, LtxTrailer)> {
    let trailer = decode_ltx_trailer(slice)?;
    if let Some(expected) = expected_dir_len
        && trailer.dir_len != expected
    {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX dir_len mismatch: manifest says {expected}, trailer says {}",
            trailer.dir_len
        )));
    }
    let expected_total = (trailer.dir_len as usize)
        .checked_add(LTX_TRAILER_LEN)
        .ok_or_else(|| BuckliteError::corrupt_chunk("LTX dir_len overflow"))?;
    if slice.len() != expected_total {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX dir+trailer slice length mismatch: expected {expected_total}, got {}",
            slice.len()
        )));
    }
    let dir_bytes = &slice[..trailer.dir_len as usize];
    let actual_crc = crc32c::crc32c(dir_bytes);
    if actual_crc != trailer.dir_crc32 {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX page directory CRC-32C mismatch: expected 0x{:08x}, got 0x{actual_crc:08x}",
            trailer.dir_crc32
        )));
    }
    let directory = PageDirectory::decode(dir_bytes)?;
    Ok((directory, trailer))
}

/// Decompresses (if flagged) and verifies the length of a single fetched block.
pub fn decode_ltx_block(
    block_bytes: &[u8],
    entry: &BlockEntry,
    zstd_blocks: bool,
) -> Result<Vec<u8>> {
    if block_bytes.len() != entry.comp_len as usize {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX block comp_len mismatch: expected {}, got {}",
            entry.comp_len,
            block_bytes.len()
        )));
    }
    if zstd_blocks {
        decompress_zstd(block_bytes, Some(entry.raw_len as usize))
    } else {
        if block_bytes.len() != entry.raw_len as usize {
            return Err(BuckliteError::corrupt_chunk(format!(
                "LTX raw block length mismatch: expected {}, got {}",
                entry.raw_len,
                block_bytes.len()
            )));
        }
        Ok(block_bytes.to_vec())
    }
}

/// Decoded full `.snap` / `.ltx` segment (used by tests, conformance, and compaction helpers).
#[derive(Debug, Clone)]
pub struct DecodedLtx {
    pub header: LtxHeader,
    pub trailer: LtxTrailer,
    pub directory: PageDirectory,
    pub pages: BTreeMap<u32, Vec<u8>>,
}

/// Decodes and validates an entire `.snap` / `.ltx` segment in memory.
pub fn decode_ltx_full(bytes: &[u8]) -> Result<DecodedLtx> {
    let header = decode_ltx_header(bytes)?;
    let trailer = decode_ltx_trailer(bytes)?;

    let dir_start = trailer.dir_offset as usize;
    if dir_start < LTX_HEADER_LEN {
        return Err(BuckliteError::corrupt_chunk(
            "LTX dir_offset overlaps header",
        ));
    }
    let dir_end = dir_start
        .checked_add(trailer.dir_len as usize)
        .ok_or_else(|| BuckliteError::corrupt_chunk("LTX dir_offset + dir_len overflow"))?;
    let total_expected = dir_end
        .checked_add(LTX_TRAILER_LEN)
        .ok_or_else(|| BuckliteError::corrupt_chunk("LTX trailer offset overflow"))?;
    if total_expected != bytes.len() {
        return Err(BuckliteError::corrupt_chunk(
            "LTX directory does not end directly before trailer",
        ));
    }

    let dir_bytes = &bytes[dir_start..dir_end];
    let actual_crc = crc32c::crc32c(dir_bytes);
    if actual_crc != trailer.dir_crc32 {
        return Err(BuckliteError::corrupt_chunk(format!(
            "LTX page directory CRC-32C mismatch: expected 0x{:08x}, got 0x{actual_crc:08x}",
            trailer.dir_crc32
        )));
    }
    let directory = PageDirectory::decode(dir_bytes)?;

    let page_size = header.page_size as usize;
    let zstd_blocks = header.has_zstd_blocks();
    let mut decompressed_blocks = Vec::with_capacity(directory.blocks.len());
    for entry in &directory.blocks {
        let start = entry.file_offset as usize;
        let end = start
            .checked_add(entry.comp_len as usize)
            .filter(|&e| e <= dir_start)
            .ok_or_else(|| BuckliteError::corrupt_chunk("LTX block range out of bounds"))?;
        decompressed_blocks.push(decode_ltx_block(&bytes[start..end], entry, zstd_blocks)?);
    }

    let mut pages = BTreeMap::new();
    for p in &directory.pages {
        let block = &decompressed_blocks[p.block_idx as usize];
        let start = p.offset_in_block as usize;
        let end = start
            .checked_add(page_size)
            .filter(|&e| e <= block.len())
            .ok_or_else(|| BuckliteError::corrupt_chunk("LTX page offset out of bounds"))?;
        pages.insert(p.page_num, block[start..end].to_vec());
    }

    Ok(DecodedLtx {
        header,
        trailer,
        directory,
        pages,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;

    fn make_page(page_num: u32, page_size: usize) -> Vec<u8> {
        let mut p = vec![(page_num & 0xff) as u8; page_size];
        p[0..4].copy_from_slice(&page_num.to_le_bytes());
        p
    }

    #[test]
    fn round_trip_multi_block_ltx_and_range_lookup() {
        let page_size = 4096;
        let mut pages = BTreeMap::new();
        for n in [
            1, 2, 5, 10, 17, 18, 19, 32, 33, 50, 100, 101, 102, 103, 104, 105, 106, 107,
        ] {
            pages.insert(n, make_page(n, page_size));
        }

        let opts = LtxEncodeOptions {
            is_snapshot: false,
            page_size: page_size as u32,
            page_count: 107,
            block_pages: 4,
            min_tx: 5,
            max_tx: 9,
            timestamp_ms: 1766130000000,
            compression: Compression::Zstd,
        };
        let encoded = encode_ltx(&pages, &opts).unwrap();
        assert_eq!(encoded.directory.blocks.len(), 5);
        assert_eq!(encoded.directory.pages.len(), pages.len());

        // Simulate range read of dir+trailer.
        let slice_start = encoded.trailer.dir_offset as usize;
        let (dir, trailer) =
            decode_dir_and_trailer(&encoded.bytes[slice_start..], Some(encoded.trailer.dir_len))
                .unwrap();
        assert_eq!(trailer, encoded.trailer);
        assert_eq!(dir, encoded.directory);

        // Lookup a single page via binary search and decode only its block.
        let (pe, be) = dir.find_page(105).unwrap();
        let b_start = be.file_offset as usize;
        let b_end = b_start + be.comp_len as usize;
        let block = decode_ltx_block(&encoded.bytes[b_start..b_end], &be, true).unwrap();
        let p_start = pe.offset_in_block as usize;
        assert_eq!(&block[p_start..p_start + page_size], pages[&105].as_slice());
        assert!(dir.find_page(999).is_none());

        // Full decode matches original map exactly.
        let full = decode_ltx_full(&encoded.bytes).unwrap();
        assert_eq!(full.header, encoded.header);
        assert_eq!(full.pages, pages);
    }

    #[test]
    fn round_trip_uncompressed_snapshot() {
        let mut pages = BTreeMap::new();
        pages.insert(1, make_page(1, 4096));
        pages.insert(2, make_page(2, 4096));
        let encoded = encode_ltx(
            &pages,
            &LtxEncodeOptions {
                is_snapshot: true,
                page_size: 4096,
                page_count: 2,
                block_pages: 16,
                min_tx: 1,
                max_tx: 1,
                timestamp_ms: 1766130000000,
                compression: Compression::None,
            },
        )
        .unwrap();
        let decoded = decode_ltx_full(&encoded.bytes).unwrap();
        assert!(decoded.header.is_snapshot());
        assert!(!decoded.header.has_zstd_blocks());
        assert_eq!(decoded.pages, pages);
    }

    #[test]
    fn detects_corrupt_header_trailer_and_dir_crc() {
        let mut pages = BTreeMap::new();
        pages.insert(1, make_page(1, 4096));
        let encoded = encode_ltx(
            &pages,
            &LtxEncodeOptions {
                is_snapshot: true,
                page_size: 4096,
                page_count: 1,
                block_pages: 16,
                min_tx: 1,
                max_tx: 1,
                timestamp_ms: 100,
                compression: Compression::Zstd,
            },
        )
        .unwrap();

        let mut bad_hdr = encoded.bytes.clone();
        bad_hdr[0] = b'Z';
        assert_eq!(
            decode_ltx_full(&bad_hdr).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );

        let mut bad_trl = encoded.bytes.clone();
        let last = bad_trl.len() - 1;
        bad_trl[last] = b'Z';
        assert_eq!(
            decode_ltx_full(&bad_trl).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );

        let mut bad_dir = encoded.bytes.clone();
        let idx = encoded.trailer.dir_offset as usize;
        bad_dir[idx] ^= 0xff;
        assert_eq!(
            decode_ltx_full(&bad_dir).unwrap_err().code(),
            ErrorCode::CorruptChunk
        );
    }
}
