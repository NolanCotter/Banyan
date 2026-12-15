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
}

/// Explicit POSIX object markers stored in AgentFS file attrs.
///
/// The Linux FUSE projection (`POSIX_DIR_ATTR` in `src/fuse.rs`)
/// represents an explicitly created directory as a real, empty AgentFS
/// object whose attrs carry `agentfs.posix.type=dir`, so that empty
/// directories persist (implicit path prefixes alone cannot). Matching
/// is exact and case-sensitive, mirroring the FUSE check. Other marker
/// values (`symlink`, `fifo`) are deliberately not classified here:
/// the FSKit projection does not support those types yet.
public enum PosixObjectMarker {
    public static let typeAttributeKey = "agentfs.posix.type"
    public static let directoryValue = "dir"

    public static func isDirectory(attrs: [String: String]) -> Bool {
        attrs[typeAttributeKey] == directoryValue
    }
}

public enum WorldlineBackendError: Error, Equatable, Sendable {
    case worldlineNotFound(String)
    case fileNotFound(String)
    case invalidPath(String)
    case backendUnavailable(String)
    case corruptResponse(String)
}

/// The storage seam behind the FSKit projection.
///
/// Implementations are synchronous; FSKit reply-handler callbacks run
/// on the caller's queue, so the FSKit layer dispatches backend work
/// off the reply path before calling in. The shipped implementation is
/// `ProcessWorldlineBackend` (the `afs` CLI); an in-process Rust FFI
/// backend can replace it without touching the projection — see
/// README.md, "Integration notes".
public protocol WorldlineBackend: Sendable {
    func list(worldline: String, prefix: String) throws -> [WorldlineEntry]
    func stat(worldline: String, path: String) throws -> WorldlineAttributes
    func read(worldline: String, path: String, offset: UInt64, length: Int) throws -> Data
    func put(worldline: String, path: String, data: Data) throws
    func write(worldline: String, path: String, offset: UInt64, data: Data) throws
    func delete(worldline: String, paths: [String]) throws
    func logicalOccupancy(worldline: String) throws -> (bytes: UInt64, files: UInt64)
    func worldlines() throws -> [String]
}
