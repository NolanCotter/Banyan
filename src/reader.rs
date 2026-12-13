use crate::volume::ReadSnapshot;
use crate::{FileMeta, Result, Volume};
use std::io::Read;
use std::sync::Arc;

/// Incremental reader over one immutable file metadata snapshot.
///
/// The reader never materializes the complete file. Memory use is bounded by the
/// caller's output buffer and at most one chunk-sized temporary allocation.
pub struct VolumeReader<'v> {
    volume: &'v Volume,
    meta: FileMeta,
    snap: Option<Arc<ReadSnapshot>>,
    position: u64,
    chunk_index: usize,
    chunk_offset: u64,
}

impl<'v> VolumeReader<'v> {
    pub(crate) fn new(volume: &'v Volume, meta: FileMeta) -> Self {
        Self {
            volume,
            meta,
            snap: None,
            position: 0,
            chunk_index: 0,
            chunk_offset: 0,
        }
    }

    pub(crate) fn new_with_snapshot(
        volume: &'v Volume,
        meta: FileMeta,
        snap: Arc<ReadSnapshot>,
    ) -> Self {
        Self {
            volume,
            meta,
            snap: Some(snap),
            position: 0,
            chunk_index: 0,
            chunk_offset: 0,
        }
    }

    pub fn size(&self) -> u64 {
        self.meta.size
    }

    pub fn position(&self) -> u64 {
        self.position
    }
}

impl Read for VolumeReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() || self.position >= self.meta.size {
            return Ok(0);
        }
        while self.chunk_index < self.meta.chunks.len() {
            let desc = &self.meta.chunks[self.chunk_index];
            let chunk_len = desc.len as u64;
            if self.chunk_offset >= chunk_len {
                self.chunk_index += 1;
                self.chunk_offset = 0;
                continue;
            }
            let remaining_file = self.meta.size - self.position;
            let remaining_chunk = chunk_len - self.chunk_offset;
            let wanted = (out.len() as u64).min(remaining_file).min(remaining_chunk);
            if wanted == 0 {
                return Ok(0);
            }
            let part = match &self.snap {
                Some(snap) => {
                    self.volume
                        .read_chunk_part_snap(snap, desc, self.chunk_offset, wanted)
                }
                None => self.volume.read_chunk_part(desc, self.chunk_offset, wanted),
            }
            .map_err(std::io::Error::other)?;
            out[..part.len()].copy_from_slice(&part);
            self.position += part.len() as u64;
            self.chunk_offset += part.len() as u64;
            return Ok(part.len());
        }
        Ok(0)
    }
}

impl Volume {
    /// Open a streaming reader for one file. The metadata snapshot is stable because
    /// chunk content is immutable, even if the path is later overwritten or deleted.
    pub fn open_reader(&self, worldline: &str, path: &str) -> Result<VolumeReader<'_>> {
        let snap = self.snapshot();
        let meta = self.meta_snap(&snap, worldline, path)?;
        Ok(VolumeReader::new_with_snapshot(self, meta, snap))
    }
}

/// Count non-overlapping `needle` matches in a stream and capture the
/// ±48-byte snippet around the first match. Memory stays bounded by one
/// read block plus the needle, regardless of stream size; matches and
/// snippets crossing read boundaries behave exactly as a whole-buffer scan.
///
/// Callers must pass a non-empty needle (empty-needle scoring is handled by
/// query callers before streaming).
/// Exact ASCII identifier-token match over a stream: tokens are
/// `[A-Za-z0-9_]` runs of at least two bytes and a hit requires the token
/// to equal `id` exactly. Needs `id.len() >= 2`; tracked across read-block
/// boundaries without materializing the stream.
pub(crate) fn stream_identifier_match<R: Read>(mut reader: R, id: &[u8]) -> std::io::Result<bool> {
    let mut token: Vec<u8> = Vec::new();
    let mut too_long = false;
    let mut block = vec![0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut block)?;
        if n == 0 {
            break;
        }
        for byte in &block[..n] {
            if byte.is_ascii_alphanumeric() || *byte == b'_' {
                if token.len() <= id.len() {
                    token.push(*byte);
                } else {
                    too_long = true;
                }
            } else {
                if !too_long && token.len() >= 2 && token == id {
                    return Ok(true);
                }
                token.clear();
                too_long = false;
            }
        }
    }
    Ok(!too_long && token.len() >= 2 && token == id)
}

pub(crate) fn stream_contains<R: Read>(
    mut reader: R,
    needle: &[u8],
) -> std::io::Result<Option<(usize, String)>> {
    const SNIPPET_CONTEXT: usize = 48;
    let mut pending: Vec<u8> = Vec::new();
    let mut context: Vec<u8> = Vec::new();
    let mut count = 0usize;
    let mut snippet: Option<Vec<u8>> = None;
    let mut snippet_after_needed = 0usize;
    let mut block = vec![0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut block)?;
        if n == 0 {
            break;
        }
        let chunk = &block[..n];
        if snippet_after_needed > 0 {
            if let Some(active) = snippet.as_mut() {
                let take = snippet_after_needed.min(chunk.len());
                active.extend_from_slice(&chunk[..take]);
                snippet_after_needed -= take;
            }
        }
        pending.extend_from_slice(chunk);
        let mut search_from = 0usize;
        while let Some(rel) = memchr::memmem::find(&pending[search_from..], needle) {
            let m = search_from + rel;
            count += 1;
            if snippet.is_none() {
                let mut captured = Vec::new();
                if m >= SNIPPET_CONTEXT {
                    captured.extend_from_slice(&pending[m - SNIPPET_CONTEXT..m]);
                } else {
                    let mut avail = context.clone();
                    avail.extend_from_slice(&pending[..m]);
                    let take_from = avail.len().saturating_sub(SNIPPET_CONTEXT);
                    captured.extend_from_slice(&avail[take_from..]);
                }
                captured.extend_from_slice(needle);
                let after_start = m + needle.len();
                let take = SNIPPET_CONTEXT.min(pending.len() - after_start);
                captured.extend_from_slice(&pending[after_start..after_start + take]);
                snippet_after_needed = SNIPPET_CONTEXT - take;
                snippet = Some(captured);
            }
            search_from = m + needle.len();
        }
        let retain_from =
            search_from.max(pending.len().saturating_sub(needle.len().saturating_sub(1)));
        if retain_from > 0 {
            context.extend_from_slice(&pending[..retain_from]);
            if context.len() > SNIPPET_CONTEXT {
                let excess = context.len() - SNIPPET_CONTEXT;
                context.drain(..excess);
            }
            pending.drain(..retain_from);
        }
    }
    Ok(snippet.map(|bytes| (count, String::from_utf8_lossy(&bytes).into_owned())))
}
