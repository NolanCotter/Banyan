import Foundation

/// Finder-visible volume naming for a projected worldline.
///
/// A mounted worldline appears in the Finder sidebar and under `/Volumes`
/// as `Forkweave-<worldline>`, the same name in both places, so the drive a
/// user sees is identifiable as an AgentFS worldline without opening it.
public enum WorldlineVolumeName {
    public static let prefix = "Forkweave-"

    /// APFS volume labels and Finder sidebar names tolerate far more than
    /// this; 63 bytes keeps the result inside conservative volume-name
    /// limits and leaves room for a ` 1`-style Finder de-duplication suffix.
    public static let maximumByteLength = 63

    /// Returns the Finder volume name for `worldline`.
    ///
    /// Characters outside `[A-Za-z0-9._-]` become `-`, leading/trailing
    /// separators are trimmed, and the result is truncated on a scalar
    /// boundary. A worldline that sanitizes to nothing falls back to
    /// `main`, AgentFS's default worldline.
    public static func name(forWorldline worldline: String) -> String {
        var sanitized = ""
        sanitized.reserveCapacity(worldline.count)
        for scalar in worldline.unicodeScalars {
            if isAllowed(scalar) {
                sanitized.unicodeScalars.append(scalar)
            } else {
                sanitized.append("-")
            }
        }
        while sanitized.first == "-" || sanitized.first == "." {
            sanitized.removeFirst()
        }
        while sanitized.last == "-" || sanitized.last == "." {
            sanitized.removeLast()
        }
        if sanitized.isEmpty {
            sanitized = "main"
        }
        var candidate = prefix + sanitized
        while candidate.utf8.count > maximumByteLength && candidate.count > prefix.count {
            candidate.removeLast()
        }
        while candidate.last == "-" || candidate.last == "." {
            candidate.removeLast()
        }
        return candidate
    }

    /// Inverse of `name(forWorldline:)` for names this type produced.
    /// Accepts both Forkweave and legacy Worldline prefixes.
    public static func worldline(fromVolumeName name: String) -> String? {
        guard let prefix = [Self.prefix, "Worldline-"].first(where: { name.hasPrefix($0) }) else { return nil }
        let rest = String(name.dropFirst(prefix.count))
        return rest.isEmpty ? nil : rest
    }

    private static func isAllowed(_ scalar: UnicodeScalar) -> Bool {
        switch scalar {
        case "a"..."z", "A"..."Z", "0"..."9", ".", "_", "-":
            return true
        default:
            return false
        }
    }
}
