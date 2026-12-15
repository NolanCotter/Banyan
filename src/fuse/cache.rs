//! Native disposable cache subtrees for writable AgentFuse mounts.
//!
//! When a caller opts in (see
//! `AgentFuse::writable_snapshot_with_native_caches`), every path whose
//! components contain one of [`NATIVE_CACHE_DIR_NAMES`] is served from a
//! plain host directory instead of the volume: the subtree is not written
//! to the branch, so it never appears in diffs or merges, tools get native
//! filesystem semantics (executable bits, symlinks, hard links), and the
//! whole subtree can be deleted at any time without touching the branch.
//! Each worldline gets its own subdirectory of the caller-supplied cache
//! root, so branches mounted with the same cache root never share cache
//! files.
//!
//! Matching is by exact path component at any depth: `target/x`,
//! `crates/foo/target/x`, and `packages/web/node_modules/x` are cache
//! paths, while a file merely named `target.txt` or a directory named
//! `mytarget` is not. While the opt-in is active, cache-named paths already
//! committed in the volume are shadowed by the native subtree (an empty
//! native directory reads as empty); mounting without the opt-in exposes
//! the committed copies again. Nothing here is format state: the cache
//! root is host scratch space and is never deleted by AgentFuse.

use crate::Result;
use std::path::{Path, PathBuf};

/// Directory names treated as native disposable caches when opted in.
pub(crate) const NATIVE_CACHE_DIR_NAMES: [&str; 3] = ["target", "node_modules", ".venv"];

/// Whether `key` (a slash-separated AgentFuse path) is under a native
/// cache directory.
pub(crate) fn is_native_cache_key(key: &str) -> bool {
    key.split('/')
        .any(|part| NATIVE_CACHE_DIR_NAMES.contains(&part))
}

/// Host directory name for one worldline inside a shared cache root.
///
/// Worldline names are validated to contain no `/`, but they may contain
/// characters that are awkward or colliding on a host filesystem (`..`,
/// spaces, punctuation). Names that survive sanitisation unchanged are
/// used verbatim. Encoded names use a separate namespace: a literal
/// branch name cannot collide with another branch's encoded name.
pub(crate) fn branch_dir_name(worldline: &str) -> String {
    if !matches!(worldline, "" | "." | "..")
        && worldline.len() <= 64
        && worldline
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return worldline.to_owned();
    }
    format!("~{}", blake3::hash(worldline.as_bytes()).to_hex())
}

/// Resolved native cache directory for one worldline.
#[derive(Debug, Clone)]
pub(crate) struct NativeCacheRoot {
    branch_root: PathBuf,
}

impl NativeCacheRoot {
    /// Create (or reuse) `<cache_root>/<worldline>` and canonicalise it so
    /// every path derived from it is stable for the life of the mount.
    pub(crate) fn new(cache_root: &Path, worldline: &str) -> Result<Self> {
        let branch_root = cache_root.join(branch_dir_name(worldline));
        std::fs::create_dir_all(&branch_root)?;
        let branch_root = branch_root.canonicalize()?;
        Ok(Self { branch_root })
    }

    pub(crate) fn branch_root(&self) -> &Path {
        &self.branch_root
    }

    /// Recreate the branch root if it was deleted externally (the cache
    /// is disposable host state; losing it must not wedge the mount).
    pub(crate) fn ensure_branch_root(&self) -> Result<()> {
        std::fs::create_dir_all(&self.branch_root)?;
        Ok(())
    }

    /// Host path for a virtual key. Callers only pass cache keys; the
    /// component handling additionally refuses to let a stray `.`/`..`
    /// component escape the branch root.
    pub(crate) fn path_for_key(&self, key: &str) -> PathBuf {
        let mut path = self.branch_root.clone();
        for part in key.split('/') {
            if part.is_empty() || part == "." {
                continue;
            } else if part == ".." {
                path.push("_");
            } else {
                path.push(part);
            }
        }
        path
    }

    /// Create the host parent directory of `key` (mirroring volume
    /// ancestor directories inside the cache root) and return the host
    /// path for `key` itself.
    pub(crate) fn ensure_parent_dir(&self, key: &str) -> Result<PathBuf> {
        self.ensure_branch_root()?;
        if let Some((parent, _)) = key.rsplit_once('/') {
            std::fs::create_dir_all(self.path_for_key(parent))?;
        }
        Ok(self.path_for_key(key))
    }
}

#[cfg(test)]
mod tests {
    use super::{branch_dir_name, is_native_cache_key, NativeCacheRoot, NATIVE_CACHE_DIR_NAMES};

    #[test]
    fn cache_names_match_exact_components_at_any_depth() {
        for name in NATIVE_CACHE_DIR_NAMES {
            assert!(is_native_cache_key(name), "{name}");
            assert!(is_native_cache_key(&format!("{name}/file")), "{name}/file");
            assert!(
                is_native_cache_key(&format!("crates/foo/{name}/debug/x")),
                "nested {name}"
            );
            assert!(
                is_native_cache_key(&format!("a/{name}")),
                "a/{name} as leaf"
            );
        }
        for key in [
            "",
            "src/main.rs",
            "target.txt",
            "mytarget/x",
            "foo/targetx",
            ".venv2/bin/python",
            "src/.venvs/x",
            "node_modules_backup/x",
        ] {
            assert!(!is_native_cache_key(key), "{key} must not be a cache key");
        }
    }

    #[test]
    fn branch_dir_names_are_plain_and_collision_free() {
        assert_eq!(branch_dir_name("main"), "main");
        assert_eq!(branch_dir_name("feature-1.x_y"), "feature-1.x_y");
        // Sanitisation must never alias two distinct worldlines.
        assert_ne!(branch_dir_name("a/b"), branch_dir_name("a_b"));
        assert_ne!(branch_dir_name("a b"), branch_dir_name("a_b"));
        for name in ["", ".", "..", "a/b", "x y", "trailing/"] {
            let dir = branch_dir_name(name);
            assert!(!dir.is_empty(), "{name:?}");
            assert_ne!(dir, ".", "{name:?}");
            assert_ne!(dir, "..", "{name:?}");
            assert!(!dir.contains('/'), "{name:?} -> {dir}");
            assert!(!dir.contains('\\'), "{name:?} -> {dir}");
        }
        let long = "x".repeat(100);
        assert!(branch_dir_name(&long).len() <= 65);
        let encoded = branch_dir_name("a b");
        assert_ne!(branch_dir_name(&encoded), encoded);
        assert_ne!(branch_dir_name(&long), branch_dir_name(&"x".repeat(99)));
    }

    #[test]
    fn native_root_maps_keys_under_the_branch_directory() {
        let temp = tempfile::tempdir().unwrap();
        let root = NativeCacheRoot::new(temp.path(), "main").unwrap();
        assert_eq!(
            root.branch_root().file_name().unwrap().to_str().unwrap(),
            "main"
        );
        assert_eq!(
            root.path_for_key("crates/foo/target/debug/app"),
            root.branch_root().join("crates/foo/target/debug/app")
        );
        // A traversal component can never escape the branch root.
        let escaped = root.path_for_key("target/../src/main.rs");
        assert!(escaped.starts_with(root.branch_root()));
        let parent = root.ensure_parent_dir("node_modules/pkg/index.js").unwrap();
        assert!(parent.parent().unwrap().is_dir());
        assert_eq!(parent, root.path_for_key("node_modules/pkg/index.js"));
        // A second worldline in the same cache root is fully separate.
        let other = NativeCacheRoot::new(temp.path(), "feature").unwrap();
        assert_ne!(other.branch_root(), root.branch_root());
        assert_ne!(
            other.path_for_key("target/x"),
            root.path_for_key("target/x")
        );
    }
}
