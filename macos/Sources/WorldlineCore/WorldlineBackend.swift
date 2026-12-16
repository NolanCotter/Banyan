import Foundation

/// One file in a worldline, as the projection needs it. AgentFS keys are
/// flat files; directories are synthesized from path prefixes by the
/// caller, except explicit directory-marker entries (see
/// `PosixObjectMarker`), which the caller must treat as directories.
public struct WorldlineEntry: Equatable, Sendable {
    public var path: String
    /// AgentFS object identity (`FileInfo.object`); stable across renames.
    public var objectID: UInt64
    public var size: UInt64
    public var modifiedTx: UInt64
    /// AgentFS file attrs (`FileInfo.attrs`). Carried through so the
    /// projection can recognize explicit POSIX directory markers (see
    /// `PosixObjectMarker`) without re-stat'ing every listed entry.
    public var attrs: [String: String]

    public init(
        path: String, objectID: UInt64, size: UInt64, modifiedTx: UInt64,
        attrs: [String: String] = [:]
    ) {
        self.path = path
        self.objectID = objectID
        self.size = size
        self.modifiedTx = modifiedTx
        self.attrs = attrs
    }

    public var isDirectoryMarker: Bool {
        PosixObjectMarker.isDirectory(attrs: attrs)
    }

    public var isSymlink: Bool {
        PosixObjectMarker.isSymlink(attrs: attrs)
    }
}

public struct WorldlineAttributes: Equatable, Sendable {
    public var path: String
    public var objectID: UInt64
    public var size: UInt64
    public var createdTx: UInt64
    public var modifiedTx: UInt64
    public var attrs: [String: String]

    public init(
        path: String,
        objectID: UInt64,
        size: UInt64,
        createdTx: UInt64,
        modifiedTx: UInt64,
        attrs: [String: String]
    ) {
        self.path = path
        self.objectID = objectID
        self.size = size
        self.createdTx = createdTx
        self.modifiedTx = modifiedTx
        self.attrs = attrs
    }

    public var isDirectoryMarker: Bool {
        PosixObjectMarker.isDirectory(attrs: attrs)
    }

    public var isSymlink: Bool {
        PosixObjectMarker.isSymlink(attrs: attrs)
    }
}

/// Explicit POSIX object markers stored in AgentFS file attrs.
///
/// The Linux FUSE projection (`POSIX_DIR_ATTR` in `src/fuse.rs`)
/// represents an explicitly created directory as a real, empty AgentFS
/// object whose attrs carry `agentfs.posix.type=dir`, so that empty
/// directories persist (implicit path prefixes alone cannot). Matching
/// is exact and case-sensitive, mirroring the FUSE check. `fifo` is
/// deliberately not classified here: the FSKit projection does not support
/// that type yet.
public enum PosixObjectMarker {
    public static let typeAttributeKey = "agentfs.posix.type"
    public static let directoryValue = "dir"

    public static func isDirectory(attrs: [String: String]) -> Bool {
        attrs[typeAttributeKey] == directoryValue
    }

    public static func isSymlink(attrs: [String: String]) -> Bool {
        attrs[typeAttributeKey] == symlinkValue
    }

    public static let symlinkValue = "symlink"
}

/// POSIX ownership/mode metadata keys shared with the Linux FUSE projection.
public enum PosixMetadata {
    public static let modeAttributeKey = "agentfs.posix.mode"
    public static let uidAttributeKey = "agentfs.posix.uid"
    public static let gidAttributeKey = "agentfs.posix.gid"

    public static func encodeMode(_ mode: UInt32) -> String {
        String(mode & 0o7777, radix: 8)
    }

    public static func decodeMode(_ encoded: String) -> UInt32? {
        UInt32(encoded, radix: 8)
    }
}

/// xattr encoding shared with the Linux FUSE projection. macOS xattr names
/// are flat, while Linux accepts user xattrs as `user.<name>`; the portable
/// projection therefore stores every macOS xattr as
/// `agentfs.xattr.user.<macOS-name>` with lowercase hex-encoded bytes. This
/// is reversible and lets a macOS xattr named `note` round-trip as the
/// Linux user xattr `user.note`.
public enum PosixXattr {
    public static let attributePrefix = "agentfs.xattr."
    public static let linuxUserNamespace = "user."

    public static func storageKey(forName name: String) -> String? {
        guard !name.isEmpty, !name.contains("\0") else { return nil }
        return attributePrefix + linuxUserNamespace + name
    }

    public static func name(forStorageKey key: String) -> String? {
        guard key.hasPrefix(attributePrefix) else { return nil }
        let namespaced = String(key.dropFirst(attributePrefix.count))
        guard namespaced.hasPrefix(linuxUserNamespace) else { return nil }
        let name = String(namespaced.dropFirst(linuxUserNamespace.count))
        return name.isEmpty ? nil : name
    }

    public static func encode(_ data: Data) -> String {
        HexCodec.encode(data)
    }

    public static func decode(_ encoded: String) -> Data? {
        HexCodec.decode(encoded)
    }
}

public enum WorldlineBackendError: Error, Equatable, Sendable {
    case worldlineNotFound(String)
    case fileNotFound(String)
    case alreadyExists(String)
    case invalidPath(String)
    case backendUnavailable(String)
    case corruptResponse(String)

    /// Classifies the stable not-found diagnostics emitted by the paired
    /// Rust engine while leaving every other backend failure unavailable.
    public static func failure(_ message: String) -> WorldlineBackendError {
        if message.contains("invalid input: target already exists:") {
            return .alreadyExists(message)
        }
        if message.contains("was not found in worldline") {
            return .fileNotFound(message)
        }
        if message.contains("worldline `"), message.contains("was not found") {
            return .worldlineNotFound(message)
        }
        return .backendUnavailable(message)
    }
}

/// The storage seam behind the FSKit projection.
///
/// FSKit runs these synchronous operations on a serial queue per volume.
/// `ProcessWorldlineBackend` invokes the development CLI and
/// `BrokeredWorldlineBackend` speaks to `worldlined` without touching the
/// storage directory directly. See README.md, "Integration notes".
public protocol WorldlineBackend: Sendable {
    func list(worldline: String, prefix: String) throws -> [WorldlineEntry]
    func stat(worldline: String, path: String) throws -> WorldlineAttributes
    func read(worldline: String, path: String, offset: UInt64, length: Int) throws -> Data
    func put(worldline: String, path: String, data: Data) throws
    func write(worldline: String, path: String, offset: UInt64, data: Data) throws
    func truncate(worldline: String, path: String, size: UInt64) throws
    func delete(worldline: String, paths: [String]) throws
    func createDirectory(worldline: String, path: String) throws
    func createSpecial(worldline: String, path: String, type: String, rdev: UInt32) throws
    func rename(worldline: String, source: String, target: String) throws
    func hardLink(worldline: String, source: String, target: String) throws
    func createSymbolicLink(worldline: String, path: String, target: String) throws
    func setAttribute(worldline: String, path: String, key: String, value: String) throws
    func removeAttribute(worldline: String, path: String, key: String) throws
    func logicalOccupancy(worldline: String) throws -> (bytes: UInt64, files: UInt64)
    func worldlines() throws -> [String]
}
