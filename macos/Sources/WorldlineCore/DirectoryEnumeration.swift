import Foundation

/// Pure helpers behind FSKit directory enumeration.
///
/// Apple's `enumerateDirectory` discussion requires the implementation to
/// reply with "a new verifier value, a nonzero value that reflects the
/// directory's current version", and to fail with an invalid-cookie error
/// when the cookie FSKit hands back does not resolve to a valid entry.
/// The FSKit layer keeps one snapshot per in-flight enumeration and keys
/// it by this verifier; these helpers are the portable, Linux-testable
/// half of that contract (snapshot construction itself lives in the
/// FSKit-only volume layer).
public enum DirectoryEnumeration {
    /// One packed enumeration entry, reduced to the fields the verifier
    /// hashes. `attrs` is the AgentFS file-attrs dictionary that already
    /// carries POSIX mode/uid/gid and xattrs for listed entries.
    public struct Entry: Equatable, Sendable {
        public var name: String
        public var path: String
        public var objectID: UInt64
        public var size: UInt64
        public var modifiedTx: UInt64
        public var attrs: [String: String]

        public init(
            name: String,
            path: String,
            objectID: UInt64,
            size: UInt64,
            modifiedTx: UInt64,
            attrs: [String: String] = [:]
        ) {
            self.name = name
            self.path = path
            self.objectID = objectID
            self.size = size
            self.modifiedTx = modifiedTx
            self.attrs = attrs
        }
    }

    /// Nonzero FNV-1a verifier over the directory path, the volume's
    /// mutation generation, and every entry in snapshot order. Any
    /// namespace or listed-metadata change (add/remove/rename/resize/
    /// re-attr, or a mutation performed through the volume, which bumps
    /// `generation`) changes the value. Snapshots identical within one
    /// generation rebuild to the identical value, which is what makes a
    /// cache-miss rebuild safe to compare against the verifier FSKit
    /// handed back.
    public static func verifier(directoryPath: String, generation: UInt64, entries: [Entry]) -> UInt64 {
        var hash: UInt64 = 0xcbf2_9ce4_8422_2325
        func mix(_ value: UInt64) {
            hash ^= value
            hash &*= 0x0000_0100_0000_01b3
        }
        func mixString(_ string: String) {
            for byte in string.utf8 {
                mix(UInt64(byte))
            }
            mix(0)
        }
        mixString(directoryPath)
        mix(generation)
        mix(UInt64(entries.count))
        for entry in entries {
            mixString(entry.path)
            mixString(entry.name)
            mix(entry.objectID)
            mix(entry.size)
            mix(entry.modifiedTx)
            mix(UInt64(entry.attrs.count))
            for key in entry.attrs.keys.sorted() {
                mixString(key)
                mixString(entry.attrs[key] ?? "")
            }
        }
        return hash == 0 ? 1 : hash
    }

    /// Resolves a caller cookie to a snapshot index, or `nil` when the
    /// cookie does not resolve (see the type discussion). Cookies minted
    /// by the volume layer are `index + 1` of the last packed entry, so
    /// the raw value is the next index to pack; `snapshotCount` itself
    /// (end of snapshot) is valid and yields an empty final page.
    public static func startIndex(cookieRawValue: UInt64, isInitial: Bool, snapshotCount: Int) -> Int? {
        if isInitial {
            return 0
        }
        guard let index = Int(exactly: cookieRawValue), index >= 0, index <= snapshotCount else {
            return nil
        }
        return index
    }
}
