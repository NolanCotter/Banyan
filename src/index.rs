use crate::types::Hash;
use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const INDEX_MAGIC: u64 = u64::from_le_bytes(*b"AFSTRI\0\0");
const INDEX_VERSION: u64 = 3;
const MAX_INDEXED_BYTES: usize = 256 * 1024 * 1024;
const MAX_POSTING_REFERENCES: usize = 1_000_000;
const MAX_INDEXED_FILE_BYTES: usize = 64 * 1024 * 1024;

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
        let Ok(file): std::result::Result<IndexFile, _> = bincode::deserialize(&bytes) else {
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
        let bytes = bincode::serialize(&file)?;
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

    /// Insert text-like content while enforcing deterministic memory/disk bounds.
    /// High-entropy binary data can make a trigram inverted index larger than the data
    /// itself. Such content is marked as skipped and queried by exact fallback scan.
    pub(crate) fn insert(&mut self, content_key: Hash, bytes: &[u8]) {
        if self.indexed.contains(&content_key) || self.skipped.contains(&content_key) {
            return;
        }
        if !should_index(bytes)
            || self.indexed_bytes + bytes.len() > MAX_INDEXED_BYTES
            || self.posting_references + bytes.len().saturating_sub(2) > MAX_POSTING_REFERENCES
        {
            self.skipped.insert(content_key);
            return;
        }

        self.indexed.insert(content_key);
        self.indexed_bytes += bytes.len();
        for trigram in bytes.windows(3) {
            let posting = self
                .postings
                .entry([trigram[0], trigram[1], trigram[2]])
                .or_default();
            if posting.insert(content_key) {
                self.posting_references += 1;
            }
        }
        for identifier in identifiers(bytes) {
            let posting = self.identifiers.entry(identifier).or_default();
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

pub(crate) fn identifiers(bytes: &[u8]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut current = Vec::new();
    for byte in bytes.iter().copied().chain(std::iter::once(b' ')) {
        if byte.is_ascii_alphanumeric() || byte == b'_' {
            current.push(byte);
        } else {
            if current.len() >= 2 {
                out.insert(String::from_utf8_lossy(&current).into_owned());
            }
            current.clear();
        }
    }
    out
}

pub(crate) fn contains_identifier(bytes: &[u8], identifier: &str) -> bool {
    identifiers(bytes).contains(identifier)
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

fn should_index(bytes: &[u8]) -> bool {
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
