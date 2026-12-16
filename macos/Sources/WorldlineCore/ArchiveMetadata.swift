import Foundation

/// Decimal Unix seconds with exact nanoseconds. POSIX normalizes negative
/// times using floor seconds, so (-1, 750000000) encodes as -0.250000000.
public enum ArchiveMetadata {
    public static func encode(_ time: timespec) throws -> String {
        guard (0..<1_000_000_000).contains(time.tv_nsec) else { throw POSIXError(.EINVAL) }
        let negative = time.tv_sec < 0
        let borrow = negative && time.tv_nsec != 0
        let seconds = time.tv_sec.magnitude - (borrow ? 1 : 0)
        let fraction = borrow ? 1_000_000_000 - time.tv_nsec : time.tv_nsec
        return (negative ? "-" : "") + String(seconds) + "." + String(format: "%09d", Int32(fraction))
    }

    public static func decode(_ value: String) -> timespec? {
        let parts = value.split(separator: ".", omittingEmptySubsequences: false)
        guard parts.count == 2, let seconds = Int(parts[0]), parts[1].utf8.count == 9,
              parts[1].utf8.allSatisfy({ (48...57).contains($0) }),
              let nanos = Int(parts[1]) else { return nil }
        if value.hasPrefix("-"), nanos != 0 {
            guard seconds != Int.min else { return nil }
            return timespec(tv_sec: seconds - 1, tv_nsec: 1_000_000_000 - nanos)
        }
        return timespec(tv_sec: seconds, tv_nsec: nanos)
    }

    public static let documentName = "org.agentfs.document-id"

    public static func documentID(volume: UUID, worldline: String, object: UInt64) -> String {
        "\(volume.uuidString)/\(worldline.utf8.count):\(worldline)/\(object)"
    }
}

public extension WorldlineBackend {
    /// Lookup by persistent engine ID, including every surviving hard link.
    func paths(worldline: String, objectID: UInt64) throws -> [String] {
        try list(worldline: worldline, prefix: "").filter {
            $0.objectID == objectID && !WorldlinePath.isInternal($0.path)
        }.map(\.path).sorted()
    }
}
