#if canImport(FSKit)
    import Foundation
    import FSKit
    import WorldlineCore

    /// One item (file or synthesized directory) in a projected worldline.
    ///
    /// `FSItem` is documented as a mostly-opaque snapshot carrier whose
    /// subclass defines the identity the volume implementation needs
    /// (Apple, "FSItem", fetched 2026-12-14). AgentFS file identity is
    /// its object ID, stable across renames; implicit directories get
    /// IDs derived from their path by the volume, while explicit
    /// directory-marker objects carry a real object ID.
    ///
    /// Verification status: NOT type-checked against a macOS SDK (no
    /// macOS SDK was available to this change; see README.md). The
    /// `FSItem` subclassing shape follows Apple's passthrough sample
    /// documentation; confirm against the SDK's `FSKit.swiftinterface`
    /// on a Mac before building. Parse-checked on Linux only.
    final class WorldlineItem: FSItem {
        /// Root-relative normalized path (`""` for the volume root).
        let path: String
        let isDirectory: Bool
        let isSymbolicLink: Bool
        /// AgentFS object ID for files and explicit directory markers;
        /// path-derived for implicit directories.
        let objectID: UInt64

        init(path: String, isDirectory: Bool, objectID: UInt64, isSymbolicLink: Bool = false) {
            self.path = path
            self.isDirectory = isDirectory
            self.objectID = objectID
            self.isSymbolicLink = isSymbolicLink
            super.init()
        }

        var itemType: FSItem.ItemType {
            if isSymbolicLink { return .symlink }
            return isDirectory ? .directory : .file
        }

        func fillAttributes(
            _ attributes: FSItem.Attributes,
            size: UInt64,
            linkCount: UInt32,
            posixAttrs: [String: String]
        ) {
            // `FSItem.Identifier.init(_:)` takes a UInt64 raw value
            // (documented); UNVERIFIED-SDK assignment shape.
            attributes.fileID = FSItem.Identifier(objectID)
            attributes.type = itemType
            attributes.size = size
            attributes.linkCount = linkCount
            let defaultMode: UInt32 = isDirectory ? 0o755 : (isSymbolicLink ? 0o777 : 0o644)
            attributes.mode = posixAttrs[PosixMetadata.modeAttributeKey]
                .flatMap(PosixMetadata.decodeMode) ?? defaultMode
            attributes.uid = posixAttrs[PosixMetadata.uidAttributeKey]
                .flatMap(UInt32.init) ?? getuid()
            attributes.gid = posixAttrs[PosixMetadata.gidAttributeKey]
                .flatMap(UInt32.init) ?? getgid()
        }
    }
#endif
