import Foundation

/// Metadata Spotlight (via `mds`) can index for one file in a projected
/// worldline. FSKit exposes no Spotlight-specific API (searched the
/// FSKit documentation set 2026-12-14; the volume `SupportedCapabilities`
/// offers `supportsDocumentID` / persistent IDs instead), so indexing
/// works through normal vnode visibility: stable file IDs, readable
/// content, and this metadata. Whether `mds` actually indexes an FSKit
/// volume must be confirmed on a Mac (`mdutil -s`, `mdfind`); see
/// README.md. This type is the decision layer for that contract.
public struct SpotlightMetadata: Equatable, Sendable {
    public var path: String
    public var displayName: String
    public var contentTypeIdentifier: String
    /// Path components and file-name words, lowercased, for keyword search.
    public var keywords: [String]
    /// Normalized plain-text excerpt, when the content is textual.
    public var text: String?

    public init(
        path: String,
        displayName: String,
        contentTypeIdentifier: String,
        keywords: [String],
        text: String?
    ) {
        self.path = path
        self.displayName = displayName
        self.contentTypeIdentifier = contentTypeIdentifier
        self.keywords = keywords
        self.text = text
    }
}

public enum SpotlightSkipReason: String, Equatable, Sendable {
    case directory
    case hiddenOrSystemPath
    case internalObject
    case tooLarge
    case binaryContent
    case emptyFile
}

public enum SpotlightDecision: Equatable, Sendable {
    case index(SpotlightMetadata)
    case skip(SpotlightSkipReason)
}

/// Decides which worldline files Spotlight should index and extracts
/// the metadata it needs. Pure and platform-independent so the policy
/// is testable without macOS (`mds` behavior itself is not).
public enum SpotlightPolicy {
    /// Files larger than this are not content-indexed (name/metadata
    /// indexing through enumeration still applies on a real Mac).
    public static let maximumIndexedBytes: UInt64 = 10 * 1024 * 1024
    /// Bytes sampled for text detection/excerpt extraction.
    public static let maximumSampleBytes = 64 * 1024
    /// Characters kept from the normalized excerpt.
    public static let maximumExcerptCharacters = 8000

    /// Extensions whose content is treated as text when the sampled
    /// bytes look textual, mapped to their primary UTType identifier.
    public static let textContentTypes: [String: String] = [
        "txt": "net.daringfireball.markdown",
        "md": "net.daringfireball.markdown",
        "markdown": "net.daringfireball.markdown",
        "swift": "public.swift-source",
        "rs": "public.rust-source",
        "py": "public.python-script",
        "c": "public.c-source",
        "h": "public.c-header",
        "json": "public.json",
        "plist": "com.apple.property-list",
        "html": "public.html",
        "htm": "public.html",
        "csv": "public.comma-separated-values-text",
        "log": "public.plain-text",
        "yaml": "public.yaml",
        "yml": "public.yaml",
        "toml": "public.toml",
        "sh": "public.shell-script",
    ]

    /// Extensions indexed for name/metadata only; content is never
    /// sampled for text, whatever it contains.
    public static let metadataOnlyContentTypes: [String: String] = [
        "pdf": "com.adobe.pdf",
        "png": "public.png",
        "jpg": "public.jpeg",
        "jpeg": "public.jpeg",
        "gif": "com.compuserve.gif",
        "heic": "public.heic",
        "mp3": "public.mp3",
        "wav": "com.microsoft.waveform-audio",
        "mp4": "public.mpeg-4",
        "mov": "com.apple.quicktime-movie",
    ]

    /// - Parameters:
    ///   - normalizedPath: root-relative worldline path.
    ///   - sample: up to `maximumSampleBytes` of leading content, when
    ///     the caller wants text extraction. Ignored for metadata-only
    ///     types (pass `nil` for them).
    public static func evaluate(
        normalizedPath: String,
        sizeBytes: UInt64,
        isDirectory: Bool,
        sample: Data?
    ) -> SpotlightDecision {
        if isDirectory {
            return .skip(.directory)
        }
        if WorldlinePath.isInternal(normalizedPath) {
            return .skip(.internalObject)
        }
        let components = normalizedPath.split(separator: "/").map(String.init)
        if components.contains(where: { $0.hasPrefix(".") }) {
            return .skip(.hiddenOrSystemPath)
        }
        if sizeBytes == 0 {
            return .skip(.emptyFile)
        }
        if sizeBytes > maximumIndexedBytes {
            return .skip(.tooLarge)
        }

        let fileName = components.last ?? normalizedPath
        let ext = fileExtension(of: fileName)
        let metadataOnly = metadataOnlyContentTypes[ext]
        let textType = textContentTypes[ext]

        let contentType: String
        var text: String? = nil
        if let metadataOnly {
            contentType = metadataOnly
        } else if let textType {
            contentType = textType
            guard let sample, !sample.isEmpty else {
                // No sample requested: index by name/type only.
                return .index(
                    makeMetadata(
                        path: normalizedPath,
                        fileName: fileName,
                        contentType: contentType,
                        text: nil
                    ))
            }
            guard let excerpt = textExcerpt(from: sample) else {
                return .skip(.binaryContent)
            }
            text = excerpt
        } else {
            // Unknown extension: index only when the bytes are
            // demonstrably text; never guess binary content into search.
            contentType = "public.data"
            if let sample, !sample.isEmpty {
                guard let excerpt = textExcerpt(from: sample) else {
                    return .skip(.binaryContent)
                }
                text = excerpt
            }
        }

        return .index(
            makeMetadata(
                path: normalizedPath,
                fileName: fileName,
                contentType: contentType,
                text: text
            ))
    }

    /// True when `sample` has no NUL byte in its first 4 KiB and decodes
    /// as UTF-8 (lossy decoding is rejected: replacement characters in
    /// the sample mean it was not clean UTF-8 text).
    public static func looksTextual(_ sample: Data) -> Bool {
        textExcerpt(from: sample) != nil
    }

    /// Whitespace-normalized text excerpt, or `nil` when the sample
    /// does not look textual.
    public static func textExcerpt(from sample: Data) -> String? {
        let probe = sample.prefix(4096)
        if probe.contains(0) {
            return nil
        }
        guard let decoded = String(data: sample, encoding: .utf8) else {
            return nil
        }
        if decoded.contains("\u{fffd}") {
            return nil
        }
        var normalized = ""
        normalized.reserveCapacity(min(decoded.count, maximumExcerptCharacters))
        var pendingSpace = false
        for character in decoded {
            if character.isWhitespace {
                pendingSpace = !normalized.isEmpty
            } else {
                if pendingSpace {
                    normalized.append(" ")
                    pendingSpace = false
                }
                normalized.append(character)
                if normalized.count >= maximumExcerptCharacters {
                    break
                }
            }
        }
        return normalized.isEmpty ? nil : normalized
    }

    static func fileExtension(of fileName: String) -> String {
        guard let dot = fileName.lastIndex(of: "."), dot != fileName.startIndex else {
            return ""
        }
        return String(fileName[fileName.index(after: dot)...]).lowercased()
    }

    private static func makeMetadata(
        path: String,
        fileName: String,
        contentType: String,
        text: String?
    ) -> SpotlightMetadata {
        var keywords: [String] = []
        var seen = Set<String>()
        for component in path.split(separator: "/") {
            for word in String(component).split(whereSeparator: { !$0.isLetter && !$0.isNumber }) {
                let lowered = word.lowercased()
                if lowered.count >= 2, seen.insert(lowered).inserted {
                    keywords.append(lowered)
                }
            }
        }
        return SpotlightMetadata(
            path: path,
            displayName: fileName,
            contentTypeIdentifier: contentType,
            keywords: keywords,
            text: text
        )
    }
}
