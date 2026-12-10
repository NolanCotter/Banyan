use crate::types::Hash;
use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

const CACHE_MAGIC: u64 = u64::from_le_bytes(*b"AFSCOMP\0");
const CACHE_VERSION: u64 = 2;
pub(crate) const COMPUTE_ABI_VERSION: u32 = 1;
const MAX_CACHE_BYTES: usize = 256 * 1024 * 1024;
const ESTIMATED_KEY_BYTES: usize = 128;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ComputeCacheKey {
    abi_version: u32,
    module_hash: Hash,
    input_hash: Hash,
    fuel: u64,
    max_memory: u64,
    max_output: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ComputeCacheEntry {
    output: Vec<u8>,
    last_used: u64,
}

#[derive(Default)]
pub(crate) struct ComputeCache {
    entries: BTreeMap<ComputeCacheKey, ComputeCacheEntry>,
    total_bytes: usize,
    clock: u64,
}

#[derive(Serialize, Deserialize)]
struct CacheFile {
    magic: u64,
    version: u64,
    entries: BTreeMap<ComputeCacheKey, ComputeCacheEntry>,
    clock: u64,
}

impl ComputeCache {
    pub(crate) fn load(root: &Path) -> Self {
        let Ok(bytes) = std::fs::read(cache_path(root)) else {
            return Self::default();
        };
        let Some(file) = crate::index::deserialize_with_crc::<CacheFile>(&bytes) else {
            return Self::default();
        };
        if file.magic != CACHE_MAGIC || file.version != CACHE_VERSION {
            return Self::default();
        }
        let total_bytes = file
            .entries
            .values()
            .map(|entry| entry.output.len() + ESTIMATED_KEY_BYTES)
            .sum();
        Self {
            entries: file.entries,
            total_bytes,
            clock: file.clock,
        }
    }

    /// Doctor probe: an absent cache file is healthy (lazily built); a
    /// present file that fails to parse or has the wrong magic/version is
    /// not. The cache is derived state, so corruption never affects truth.
    pub(crate) fn file_is_healthy(root: &Path) -> bool {
        let path = cache_path(root);
        // `exists()` cannot tell "no cache file" from "cannot stat it" —
        // an unverifiable cache reports unhealthy so it gets rebuilt
        // rather than passing a probe it never answered.
        match std::fs::metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
            Err(_) => return false,
            Ok(_) => {}
        }
        let Ok(bytes) = std::fs::read(&path) else {
            return false;
        };
        let Some(file) = crate::index::deserialize_with_crc::<CacheFile>(&bytes) else {
            return false;
        };
        file.magic == CACHE_MAGIC && file.version == CACHE_VERSION
    }

    pub(crate) fn key(
        module_bytes: &[u8],
        input: &[u8],
        fuel: u64,
        max_memory: u64,
        max_output: u64,
    ) -> ComputeCacheKey {
        ComputeCacheKey {
            abi_version: COMPUTE_ABI_VERSION,
            module_hash: *blake3::hash(module_bytes).as_bytes(),
            input_hash: *blake3::hash(input).as_bytes(),
            fuel,
            max_memory,
            max_output,
        }
    }

    pub(crate) fn get(&mut self, key: &ComputeCacheKey) -> Option<Vec<u8>> {
        self.clock += 1;
        let entry = self.entries.get_mut(key)?;
        entry.last_used = self.clock;
        Some(entry.output.clone())
    }

    /// Insert into the bounded derived cache, evicting least-recently-used entries
    /// when necessary. Oversized individual outputs are refused. Memoization is an
    /// optimization, so refusal is not a computation failure.
    pub(crate) fn insert(&mut self, key: ComputeCacheKey, output: Vec<u8>) -> bool {
        self.insert_bounded(key, output, MAX_CACHE_BYTES)
    }

    fn insert_bounded(&mut self, key: ComputeCacheKey, output: Vec<u8>, limit: usize) -> bool {
        let cost = output.len() + ESTIMATED_KEY_BYTES;
        if cost > limit {
            return false;
        }
        self.clock += 1;
        if let Some(existing) = self.entries.get_mut(&key) {
            existing.last_used = self.clock;
            return true;
        }
        while self.total_bytes + cost > limit && !self.entries.is_empty() {
            let Some((oldest_key, oldest_cost)) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, entry)| (key.clone(), entry.output.len() + ESTIMATED_KEY_BYTES))
            else {
                break;
            };
            self.entries.remove(&oldest_key);
            self.total_bytes = self.total_bytes.saturating_sub(oldest_cost);
        }
        if self.total_bytes + cost > limit {
            return false;
        }
        self.total_bytes += cost;
        self.entries.insert(
            key,
            ComputeCacheEntry {
                output,
                last_used: self.clock,
            },
        );
        true
    }

    pub(crate) fn save(&self, root: &Path) -> Result<()> {
        let dir = root.join("indexes");
        std::fs::create_dir_all(&dir)?;
        let file = CacheFile {
            magic: CACHE_MAGIC,
            version: CACHE_VERSION,
            entries: self.entries.clone(),
            clock: self.clock,
        };
        let bytes = crate::index::serialize_with_crc(&file)?;
        let tmp = dir.join("compute.tmp");
        let final_path = cache_path(root);
        std::fs::write(&tmp, bytes)?;
        std::fs::File::open(&tmp)?.sync_data()?;
        std::fs::rename(&tmp, final_path)?;
        std::fs::File::open(&dir)?.sync_all()?;
        Ok(())
    }
}

fn cache_path(root: &Path) -> std::path::PathBuf {
    root.join("indexes").join("compute.bin")
}

#[cfg(test)]
mod tests {
    use super::{ComputeCache, ESTIMATED_KEY_BYTES};

    fn key(byte: u8) -> super::ComputeCacheKey {
        super::ComputeCacheKey {
            abi_version: 1,
            module_hash: [byte; 32],
            input_hash: [byte.wrapping_add(1); 32],
            fuel: 1,
            max_memory: 1,
            max_output: 1,
        }
    }

    #[test]
    fn cache_evicts_least_recently_used_entries() {
        let limit = 2 * ESTIMATED_KEY_BYTES + 3;
        let mut cache = ComputeCache::default();
        assert!(cache.insert_bounded(key(1), vec![1], limit));
        assert!(cache.insert_bounded(key(2), vec![2], limit));
        assert!(cache.get(&key(1)).is_some());
        assert!(cache.insert_bounded(key(3), vec![3], limit));
        assert!(cache.get(&key(1)).is_some());
        assert!(cache.get(&key(2)).is_none());
        assert!(cache.get(&key(3)).is_some());
    }

    #[test]
    fn cache_rejects_oversized_output() {
        let mut cache = ComputeCache::default();
        assert!(!cache.insert_bounded(key(9), vec![0; 128], ESTIMATED_KEY_BYTES));
    }
}
