import Foundation

/// Virtual paths inside a projected worldline.
///
/// Banyan object keys are slash-separated and flat; the projection turns
/// prefixes into directories. Paths here are always relative to the volume
/// root, use `/` separators, and never escape the root: a `..` that would
/// climb above the root makes normalization fail instead of being clamped,
/// so a hostile or buggy caller cannot silently alias two locations.
public enum WorldlinePath {
    /// The path of the volume root.
    public static let root = ""

    /// FUSE-projection marker for open-unlinked/replaced files, mirrored
    /// from `ORPHAN_PREFIX` in `src/fuse.rs`. Such objects are internal
    /// bookkeeping and must never surface as user files (or be indexed).
    public static let internalOrphanPrefix = "\u{1}banyan/orphan"

    /// Pre-rename orphan namespace written by AgentFS v0.1.x mounts.
    /// Legacy entries are committed volume state and must stay hidden.
    public static let legacyInternalOrphanPrefix = "\u{1}agentfs/orphan"

    /// Normalizes `path` to root-relative form, or returns `nil` when the
    /// path is empty-named (empty string, only separators), escapes the
    /// root via `..`, or contains a NUL byte.
    public static func normalize(_ path: String) -> String? {
        if path.contains("\0") {
            return nil
        }
        var components: [String] = []
        for raw in path.split(separator: "/", omittingEmptySubsequences: true) {
            let component = String(raw)
            switch component {
            case ".":
                continue
            case "..":
                guard !components.isEmpty else { return nil }
                components.removeLast()
            default:
                components.append(component)
            }
        }
        // The empty result is the root itself; callers that need a file
        // path reject it via `isRoot`.
        return components.joined(separator: "/")
    }

    public static func isRoot(_ normalizedPath: String) -> Bool {
        normalizedPath == root
    }

    public static func isInternal(_ normalizedPath: String) -> Bool {
        normalizedPath == internalOrphanPrefix
            || normalizedPath.hasPrefix(internalOrphanPrefix + "/")
            || normalizedPath == legacyInternalOrphanPrefix
            || normalizedPath.hasPrefix(legacyInternalOrphanPrefix + "/")
    }

    /// Joins an already-normalized parent with a single file name.
    /// Returns `nil` if the name is not a single component.
    public static func child(of parent: String, name: String) -> String? {
        guard !name.isEmpty,
            !name.contains("/"),
            !name.contains("\0"),
            name != ".",
            name != ".."
        else { return nil }
        if parent.isEmpty {
            return name
        }
        return parent + "/" + name
    }

    public static func parent(of normalizedPath: String) -> String {
        guard let slash = normalizedPath.lastIndex(of: "/") else { return root }
        return String(normalizedPath[..<slash])
    }

    public static func lastComponent(of normalizedPath: String) -> String {
        guard let slash = normalizedPath.lastIndex(of: "/") else { return normalizedPath }
        return String(normalizedPath[normalizedPath.index(after: slash)...])
    }
}
