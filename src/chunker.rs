use crate::types::{Hash, WriteFile, CHUNK_SIZE, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE};
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;

const CDC_WINDOW: usize = 64;
const CDC_BASE: u64 = 257;
const CDC_BASE_POW: u64 = 0xbe7a866c26a13f01; // 257^63 modulo 2^64
const CDC_MASK: u64 = (1 << 18) - 1; // average target: roughly one boundary per 256 KiB

#[derive(Clone, Copy, Debug)]
pub(crate) struct PreparedChunk {
    pub hash: Hash,
    pub start: usize,
    pub len: u32,
}

impl PreparedChunk {
    pub(crate) fn bytes<'a>(&self, file: &'a PreparedFile) -> &'a [u8] {
        &file.data[self.start..self.start + self.len as usize]
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedFile {
    pub path: String,
    pub size: u64,
    pub attrs: BTreeMap<String, String>,
    pub provenance: Vec<crate::types::Provenance>,
    pub data: Arc<Vec<u8>>,
    pub chunks: Vec<PreparedChunk>,
}

pub(crate) fn prepare_files(writes: Vec<WriteFile>) -> Vec<PreparedFile> {
    let file_count = writes.len();
    let parallelize_chunks = file_count < rayon::current_num_threads();
    writes
        .into_par_iter()
        .map(|write| {
            let crate::types::WriteFile {
                path,
                data,
                attrs,
                provenance,
            } = write;
            let size = data.len() as u64;
            let data = Arc::new(data);
            let ranges = chunk_ranges(&data);
            let chunks: Vec<PreparedChunk> = if ranges.len() <= 1 || !parallelize_chunks {
                ranges
                    .iter()
                    .map(|(start, len)| prepare_chunk(&data, *start, *len))
                    .collect()
            } else {
                ranges
                    .par_iter()
                    .map(|(start, len)| prepare_chunk(&data, *start, *len))
                    .collect()
            };
            PreparedFile {
                path,
                size,
                attrs,
                provenance,
                data,
                chunks,
            }
        })
        .collect()
}

fn prepare_chunk(data: &[u8], start: usize, len: u32) -> PreparedChunk {
    let end = start + len as usize;
    PreparedChunk {
        hash: *blake3::hash(&data[start..end]).as_bytes(),
        start,
        len,
    }
}

fn chunk_ranges(data: &[u8]) -> Vec<(usize, u32)> {
    if data.len() <= MAX_CHUNK_SIZE {
        return data
            .chunks(CHUNK_SIZE)
            .enumerate()
            .map(|(index, chunk)| (index * CHUNK_SIZE, chunk.len() as u32))
            .collect();
    }
    content_defined_ranges(data)
}

/// Content-defined chunking using a 64-byte rolling polynomial window.
///
/// The rolling hash only chooses boundaries; identity still comes from BLAKE3,
/// so collisions in the rolling hash cannot corrupt or incorrectly deduplicate data.
fn content_defined_ranges(data: &[u8]) -> Vec<(usize, u32)> {
    const PARALLEL_CDC_MIN_BYTES: usize = 4 * 1024 * 1024;
    const PARALLEL_CDC_SEGMENT_BYTES: usize = 4 * 1024 * 1024;

    if data.len() < PARALLEL_CDC_MIN_BYTES || rayon::current_num_threads() <= 1 {
        return content_defined_ranges_serial(data);
    }

    let workers = rayon::current_num_threads()
        .min(8)
        .min(data.len() / PARALLEL_CDC_SEGMENT_BYTES)
        .max(1);
    if workers <= 1 {
        return content_defined_ranges_serial(data);
    }
    let segment_len = data.len().div_ceil(workers);
    let hit_segments: Vec<Vec<usize>> = (0..workers)
        .into_par_iter()
        .map(|index| {
            let start = index * segment_len;
            let end = (start + segment_len).min(data.len());
            rolling_hits(data, start, end)
        })
        .collect();

    let mut ranges = Vec::with_capacity(data.len() / CHUNK_SIZE + 2);
    let mut start = 0usize;
    for hits in hit_segments {
        for hit in hits {
            let end = hit + 1;
            while end - start > MAX_CHUNK_SIZE {
                ranges.push((start, MAX_CHUNK_SIZE as u32));
                start += MAX_CHUNK_SIZE;
            }
            if end - start >= MIN_CHUNK_SIZE {
                ranges.push((start, (end - start) as u32));
                start = end;
            }
        }
    }
    while data.len() - start > MAX_CHUNK_SIZE {
        ranges.push((start, MAX_CHUNK_SIZE as u32));
        start += MAX_CHUNK_SIZE;
    }
    if start < data.len() {
        ranges.push((start, (data.len() - start) as u32));
    }
    ranges
}

fn rolling_hits(data: &[u8], start: usize, end: usize) -> Vec<usize> {
    let mut rolling = RollingWindow::new();
    for byte in &data[start.saturating_sub(CDC_WINDOW)..start] {
        rolling.push(*byte);
    }
    let mut hits = Vec::new();
    for (index, byte) in data[start..end].iter().enumerate() {
        rolling.push(*byte);
        if rolling.hash & CDC_MASK == CDC_MASK {
            hits.push(start + index);
        }
    }
    hits
}

fn content_defined_ranges_serial(data: &[u8]) -> Vec<(usize, u32)> {
    let mut ranges = Vec::with_capacity(data.len() / CHUNK_SIZE + 2);
    let mut rolling = RollingWindow::new();
    let mut start = 0usize;

    for (index, byte) in data.iter().enumerate() {
        rolling.push(*byte);
        let len = index + 1 - start;
        let boundary =
            len >= MAX_CHUNK_SIZE || (len >= MIN_CHUNK_SIZE && rolling.hash & CDC_MASK == CDC_MASK);
        if boundary {
            ranges.push((start, len as u32));
            start = index + 1;
        }
    }
    if start < data.len() {
        ranges.push((start, (data.len() - start) as u32));
    }
    ranges
}

struct RollingWindow {
    window: [u8; CDC_WINDOW],
    position: usize,
    len: usize,
    hash: u64,
}

impl RollingWindow {
    fn new() -> Self {
        Self {
            window: [0; CDC_WINDOW],
            position: 0,
            len: 0,
            hash: 0,
        }
    }

    #[inline]
    fn push(&mut self, byte: u8) {
        if self.len < CDC_WINDOW {
            self.hash = self.hash.wrapping_mul(CDC_BASE).wrapping_add(byte as u64);
            self.window[self.position] = byte;
            self.position = (self.position + 1) % CDC_WINDOW;
            self.len += 1;
            return;
        }

        let outgoing = self.window[self.position] as u64;
        self.hash = self
            .hash
            .wrapping_sub(outgoing.wrapping_mul(CDC_BASE_POW))
            .wrapping_mul(CDC_BASE)
            .wrapping_add(byte as u64);
        self.window[self.position] = byte;
        self.position = (self.position + 1) % CDC_WINDOW;
    }
}

/// Incremental content-defined chunker for streaming writes.
///
/// Unlike `prepare_files`, this never requires the whole logical file. Memory use is
/// bounded by the maximum chunk size plus the caller's read buffer.
pub(crate) struct StreamingChunker {
    rolling: RollingWindow,
    current: Vec<u8>,
}

impl StreamingChunker {
    pub(crate) fn new() -> Self {
        Self {
            rolling: RollingWindow::new(),
            current: Vec::with_capacity(CHUNK_SIZE),
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut completed = Vec::new();
        // The rolling boundary calculation is inherently byte-serial, but the
        // input copy is not. Scan positions first and append whole slices to
        // the current chunk instead of pushing every byte individually.
        let mut unflushed = 0usize;
        for (index, byte) in bytes.iter().enumerate() {
            self.rolling.push(*byte);
            let len = self.current.len() + (index + 1 - unflushed);
            let boundary = len >= MAX_CHUNK_SIZE
                || (len >= MIN_CHUNK_SIZE && self.rolling.hash & CDC_MASK == CDC_MASK);
            if boundary {
                self.current.extend_from_slice(&bytes[unflushed..=index]);
                completed.push(std::mem::take(&mut self.current));
                self.rolling = RollingWindow::new();
                self.current = Vec::with_capacity(CHUNK_SIZE);
                unflushed = index + 1;
            }
        }
        if unflushed < bytes.len() {
            self.current.extend_from_slice(&bytes[unflushed..]);
        }
        completed
    }

    pub(crate) fn finish(&mut self) -> Option<Vec<u8>> {
        if self.current.is_empty() {
            None
        } else {
            Some(std::mem::take(&mut self.current))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::content_defined_ranges;
    use crate::types::MAX_CHUNK_SIZE;

    #[test]
    fn content_defined_chunks_cover_input_once() {
        let mut data = vec![0u8; 3 * 1024 * 1024 + 17];
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = (index as u32).wrapping_mul(2654435761) as u8;
        }
        let ranges = content_defined_ranges(&data);
        assert!(!ranges.is_empty());
        assert_eq!(ranges[0].0, 0);
        assert_eq!(
            ranges.iter().map(|(_, len)| *len as usize).sum::<usize>(),
            data.len()
        );
        for window in ranges.windows(2) {
            assert_eq!(window[1].0, window[0].0 + window[0].1 as usize);
        }
        assert!(ranges
            .iter()
            .all(|(_, len)| *len as usize <= MAX_CHUNK_SIZE));
    }

    #[test]
    fn parallel_content_defined_ranges_match_serial_boundaries() {
        let mut data = vec![0u8; 5 * 1024 * 1024 + 733];
        let mut state = 0x9e3779b97f4a7c15u64;
        for byte in &mut data {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = state as u8;
        }
        assert_eq!(
            super::content_defined_ranges(&data),
            super::content_defined_ranges_serial(&data)
        );
    }
}
