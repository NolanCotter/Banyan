import Foundation

/// One file in a worldline, as the projection needs it. AgentFS keys are
/// flat files; directories are synthesized from path prefixes by the
/// caller, so `isDirectory` is never true in these entries.
public struct WorldlineEntry: Equatable, Sendable {
    public var path: String
    /// AgentFS object identity (`FileInfo.object`); stable across renames.
    public var objectID: UInt64
    public var size: UInt64
    public var modifiedTx: UInt64

    public init(path: String, objectID: UInt64, size: UInt64, modifiedTx: UInt64) {
        self.path = path
        self.objectID = objectID
        self.size = size
        self.modifiedTx = modifiedTx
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
