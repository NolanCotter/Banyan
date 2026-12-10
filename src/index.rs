use crate::types::Hash;
use crate::Result;
use bincode::Options as _;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const INDEX_MAGIC: u64 = u64::from_le_bytes(*b"AFSTRI\0\0");
const INDEX_VERSION: u64 = 3;
const MAX_INDEXED_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_POSTING_REFERENCES: usize = 1_000_000;
pub(crate) const MAX_INDEXED_FILE_BYTES: usize = 64 * 1024 * 1024;

/// Serialize with a CRC32 trailer (see `deserialize_with_crc`).
pub(crate) fn serialize_with_crc<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut bytes = bincode::serialize(value)?;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&bytes);
    bytes.extend_from_slice(&hasher.finalize().to_le_bytes());
    Ok(bytes)
}

/// Inverse of `serialize_with_crc`. A checksum mismatch falls back to a
/// strict legacy decode (exact-consume, fixint) so pre-CRC files written
/// by older versions still load, while corrupted current-format files —
/// whose trailing CRC bytes strict decoding rejects — yield `None`.
pub(crate) fn deserialize_with_crc<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    if bytes.len() > 4 {
        let (payload, crc_bytes) = bytes.split_at(bytes.len() - 4);
        let expected = u32::from_le_bytes(crc_bytes.try_into().expect("slice len"));
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(payload);
        if hasher.finalize() == expected {
            return bincode::deserialize(payload).ok();
        }
    }
    bincode::options()
        .with_fixint_encoding()
        .deserialize(bytes)
        .ok()
}

#[derive(Default)]
pub(crate) struct TrigramIndex {
    postings: BTreeMap<[u8; 3], BTreeSet<Hash>>,
    identifiers: BTreeMap<String, BTreeSet<Hash>>,
    indexed: BTreeSet<Hash>,
    skipped: BTreeSet<Hash>,
    indexed_bytes: usize,
    posting_references: usize,
}

#[derive(Serialize, Deserialize)]
struct IndexFile {
    magic: u64,
    version: u64,
    postings: BTreeMap<[u8; 3], BTreeSet<Hash>>,
    identifiers: BTreeMap<String, BTreeSet<Hash>>,
    indexed: BTreeSet<Hash>,
    skipped: BTreeSet<Hash>,
    indexed_bytes: usize,
}

impl TrigramIndex {
    pub(crate) fn load(root: &Path) -> Self {
        let path = index_path(root);
        let Ok(bytes) = std::fs::read(path) else {
            return Self::default();
        };
        let Some(file) = deserialize_with_crc::<IndexFile>(&bytes) else {
            return Self::default();
        };
        if file.magic != INDEX_MAGIC || file.version != INDEX_VERSION {
            return Self::default();
        }
        let indexed_bytes = file.indexed_bytes;
        let posting_references = file.postings.values().map(BTreeSet::len).sum::<usize>()
            + file.identifiers.values().map(BTreeSet::len).sum::<usize>();
        Self {
            postings: file.postings,
            identifiers: file.identifiers,
            indexed: file.indexed,
            skipped: file.skipped,
            indexed_bytes,
            posting_references,
        }
    }

    /// Doctor probe: an absent index file is healthy (lazily built); a
    /// present file that fails to parse or has the wrong magic/version is
    /// not. The index is derived state, so corruption never affects truth.
    pub(crate) fn file_is_healthy(root: &Path) -> bool {
        let path = index_path(root);
        // `exists()` cannot tell "no index file" from "cannot stat it" —
        // an unverifiable index reports unhealthy so it gets rebuilt
        // rather than passing a probe it never answered.
        match std::fs::metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
            Err(_) => return false,
            Ok(_) => {}
        }
        let Ok(bytes) = std::fs::read(&path) else {
            return false;
        };
        let Some(file) = deserialize_with_crc::<IndexFile>(&bytes) else {
            return false;
        };
        file.magic == INDEX_MAGIC && file.version == INDEX_VERSION
    }

    pub(crate) fn save(&self, root: &Path) -> Result<()> {
        let dir = root.join("indexes");
        std::fs::create_dir_all(&dir)?;
        let file = IndexFile {
            magic: INDEX_MAGIC,
            version: INDEX_VERSION,
            postings: self.postings.clone(),
            identifiers: self.identifiers.clone(),
            indexed: self.indexed.clone(),
            skipped: self.skipped.clone(),
            indexed_bytes: self.indexed_bytes,
        };
        let bytes = serialize_with_crc(&file)?;
        let tmp = dir.join("trigram.tmp");
        let final_path = index_path(root);
        std::fs::write(&tmp, bytes)?;
        FileSync::sync_path(&tmp)?;
        std::fs::rename(&tmp, final_path)?;
        FileSync::sync_dir(&dir)?;
        Ok(())
    }

    /// Whether this content has been processed by the indexer. Processed content is
    /// either indexed or deliberately skipped, so it is not reprocessed on every query.
    pub(crate) fn is_processed(&self, content_key: &Hash) -> bool {
        self.indexed.contains(content_key) || self.skipped.contains(content_key)
    }

    /// Whether derived postings exist for this content. Skipped content must fall back
    /// to exact verification scans; treating it as an empty posting would be incorrect.
    pub(crate) fn is_indexed(&self, content_key: &Hash) -> bool {
        self.indexed.contains(content_key)
    }

    /// Mark content as processed-but-unindexed. Query preselection must fall
    /// back to exact scans for skipped content.
    pub(crate) fn mark_skipped(&mut self, content_key: Hash) {
        if !self.indexed.contains(&content_key) {
            self.skipped.insert(content_key);
        }
    }

    /// Insert pre-collected distinct trigrams and identifier tokens (built by
    /// a streaming scanner) while enforcing deterministic memory/disk bounds.
    /// High-entropy binary data can make a trigram inverted index larger than
    /// the data itself; such content is marked as skipped instead.
    pub(crate) fn insert_collected(
        &mut self,
        content_key: Hash,
        size: usize,
        trigrams: &BTreeSet<[u8; 3]>,
        identifiers: &BTreeSet<String>,
    ) {
        if self.indexed.contains(&content_key) || self.skipped.contains(&content_key) {
            return;
        }
        if self.indexed_bytes + size > MAX_INDEXED_BYTES
            || self.posting_references + trigrams.len() + identifiers.len() > MAX_POSTING_REFERENCES
        {
            self.skipped.insert(content_key);
            return;
        }

        self.indexed.insert(content_key);
        self.indexed_bytes += size;
        for trigram in trigrams {
            let posting = self.postings.entry(*trigram).or_default();
            if posting.insert(content_key) {
                self.posting_references += 1;
            }
        }
        for identifier in identifiers {
            let posting = self.identifiers.entry(identifier.clone()).or_default();
            if posting.insert(content_key) {
                self.posting_references += 1;
            }
        }
    }

    /// Return content keys known to contain an ASCII identifier token when the index
    /// was correctly built. Callers still verify because this is derived state.
    pub(crate) fn identifier_candidates(&self, identifier: &str) -> BTreeSet<Hash> {
        self.identifiers
            .get(identifier)
            .cloned()
            .unwrap_or_default()
    }

    /// Return possible content keys for a needle. Every file containing the needle
    /// must contain all of its trigrams; callers verify candidates because postings
    /// can have false positives across positions.
    pub(crate) fn candidates(&self, needle: &[u8]) -> Option<BTreeSet<Hash>> {
        if needle.len() < 3 {
            return None;
        }
        let mut trigrams = BTreeSet::new();
        for trigram in needle.windows(3) {
            trigrams.insert([trigram[0], trigram[1], trigram[2]]);
        }
        let mut iter = trigrams.into_iter();
        let first = iter.next().expect("needle len >= 3");
        let mut candidates = self.postings.get(&first).cloned().unwrap_or_default();
        for trigram in iter {
            let posting = self.postings.get(&trigram).cloned().unwrap_or_default();
            candidates = candidates
                .intersection(&posting)
                .copied()
                .collect::<BTreeSet<_>>();
            if candidates.is_empty() {
                break;
            }
        }
        Some(candidates)
    }
}

fn index_path(root: &Path) -> std::path::PathBuf {
    root.join("indexes").join("trigram.bin")
}

pub(crate) fn content_key(size: u64, chunks: &[crate::types::ChunkDesc]) -> Hash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&size.to_le_bytes());
    for chunk in chunks {
        hasher.update(&chunk.hash);
        hasher.update(&chunk.len.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

struct FileSync;

impl FileSync {
    fn sync_path(path: &Path) -> Result<()> {
        std::fs::File::open(path)?.sync_data()?;
        Ok(())
    }

    fn sync_dir(path: &Path) -> Result<()> {
        std::fs::File::open(path)?.sync_all()?;
        Ok(())
    }
}

pub(crate) fn should_index(bytes: &[u8]) -> bool {
    if bytes.is_empty() || bytes.len() > MAX_INDEXED_FILE_BYTES {
        return false;
    }
    let sample_len = bytes.len().min(8192);
    let sample = &bytes[..sample_len];
    if sample.contains(&0) {
        return false;
    }
    let text_like = sample
        .iter()
        .filter(|byte| byte.is_ascii_graphic() || byte.is_ascii_whitespace())
        .count();
    text_like * 100 >= sample_len * 70
}

#[cfg(test)]
mod tests {
    use super::{deserialize_with_crc, serialize_with_crc};

    #[test]
    fn crc_checked_roundtrip_and_corruption() {
        let value = vec!["alpha".to_string(), "beta".to_string()];
        let bytes = serialize_with_crc(&value).unwrap();
        let decoded: Option<Vec<String>> = deserialize_with_crc(&bytes);
        assert_eq!(decoded, Some(value.clone()));

        // Any single-byte flip in payload or trailer must be rejected
        // (legacy strict decode also rejects the CRC-trailing form).
        for offset in [0usize, bytes.len() / 2, bytes.len() - 1] {
            let mut corrupt = bytes.clone();
            corrupt[offset] ^= 0xff;
            let decoded: Option<Vec<String>> = deserialize_with_crc(&corrupt);
            assert_eq!(decoded, None, "offset {offset} must not decode");
        }
    }

    #[test]
    fn legacy_plain_bincode_still_decodes() {
        let value = vec!["legacy".to_string()];
        let bytes = bincode::serialize(&value).unwrap();
        let decoded: Option<Vec<String>> = deserialize_with_crc(&bytes);
        assert_eq!(decoded, Some(value));
    }
}
