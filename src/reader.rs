use crate::{FileMeta, Result, Volume};
use std::io::Read;

/// Incremental reader over one immutable file metadata snapshot.
///
/// The reader never materializes the complete file. Memory use is bounded by the
/// caller's output buffer and at most one chunk-sized temporary allocation.
pub struct VolumeReader<'v> {
    volume: &'v Volume,
    meta: FileMeta,
    position: u64,
    chunk_index: usize,
    chunk_offset: u64,
}

impl<'v> VolumeReader<'v> {
    pub(crate) fn new(volume: &'v Volume, meta: FileMeta) -> Self {
        Self {
            volume,
            meta,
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
            let part = self
                .volume
                .read_chunk_part(desc, self.chunk_offset, wanted)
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
        let meta = self.meta(worldline, path)?;
        Ok(VolumeReader::new(self, meta))
    }
}
