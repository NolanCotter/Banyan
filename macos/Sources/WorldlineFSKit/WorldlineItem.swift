#if canImport(FSKit)
    import Foundation
    import FSKit
    import WorldlineCore

    /// One item (file or synthesized directory) in a projected worldline.
    ///
    /// `FSItem` is documented as a mostly-opaque snapshot carrier whose
    /// subclass defines the identity the volume implementation needs
    /// (Apple, "FSItem", fetched 2026-12-14). Banyan file identity is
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
        /// Mutable because FSKit expects one stable item object across a
        /// rename; access is serialized so handlers never observe a torn
        /// path while the volume moves its cache entries.
        private let pathLock = NSLock()
        private var storedPath: String
        var path: String {
            pathLock.lock()
            defer { pathLock.unlock() }
            return storedPath
        }
        let isDirectory: Bool
        let isSymbolicLink: Bool
        /// Banyan object ID for files and explicit directory markers;
        /// a session-allocated synthetic ID for implicit directories.
        private(set) var objectID: UInt64
        /// Size/attrs/modification stamp captured by the latest `list`/`stat`
        /// observation of this stable item, when available. The volume layer
        /// builds attributes from a snapshot in batch (directory enumeration
        /// must not re-stat every child); `nil` means "not captured — stat
        /// on demand". These are mutable because the kernel item outlives
        /// individual backend observations.
        private var storedCachedSize: UInt64?
        private var storedCachedAttrs: [String: String]?
        private var storedCachedModifiedTx: UInt64?
        private var storedCachedLinkCount: UInt32?
        var cachedSize: UInt64? {
            pathLock.lock()
            defer { pathLock.unlock() }
            return storedCachedSize
        }
        var cachedAttrs: [String: String]? {
            pathLock.lock()
            defer { pathLock.unlock() }
            return storedCachedAttrs
        }
        var cachedModifiedTx: UInt64? {
            pathLock.lock()
            defer { pathLock.unlock() }
            return storedCachedModifiedTx
        }
        var cachedLinkCount: UInt32? {
            pathLock.lock()
            defer { pathLock.unlock() }
            return storedCachedLinkCount
        }
        private(set) var usesSyntheticDirectoryID: Bool

        // Called only on the volume queue while rekeying the item cache.
        func adoptMarker(_ id: UInt64) {
            objectID = id
            usesSyntheticDirectoryID = false
        }

        init(
            path: String,
            isDirectory: Bool,
            objectID: UInt64,
            isSymbolicLink: Bool = false,
            cachedSize: UInt64? = nil,
            cachedAttrs: [String: String]? = nil,
            cachedModifiedTx: UInt64? = nil,
            cachedLinkCount: UInt32? = nil,
            usesSyntheticDirectoryID: Bool = false
        ) {
            self.storedPath = path
            self.isDirectory = isDirectory
            self.objectID = objectID
            self.isSymbolicLink = isSymbolicLink
            self.storedCachedSize = cachedSize
            self.storedCachedAttrs = cachedAttrs
            self.storedCachedModifiedTx = cachedModifiedTx
            self.storedCachedLinkCount = cachedLinkCount
            self.usesSyntheticDirectoryID = usesSyntheticDirectoryID
            super.init()
        }

        /// Replaces the lookup-time metadata snapshot after a fresh backend
        /// observation. Enumeration entries are separate prototype items, so
        /// updating the interned kernel item cannot mutate an in-flight page.
        func updateSnapshot(
            size: UInt64?,
            attrs: [String: String]?,
            modifiedTx: UInt64?,
            linkCount: UInt32?
        ) {
            pathLock.lock()
            storedCachedSize = size
            storedCachedAttrs = attrs
            storedCachedModifiedTx = modifiedTx
            storedCachedLinkCount = linkCount
            pathLock.unlock()
        }

        /// Retarget this stable kernel item after a rename. Only the
        /// volume's cache coordinator calls this, while holding no lock
        /// that another path reader can invert against.
        func updatePath(_ newPath: String) {
            pathLock.lock()
            storedPath = newPath
            pathLock.unlock()
        }

        /// FSKit reserves object IDs 0/1/2 for invalid, parent-of-root,
        /// and root-directory. Banyan object IDs start at 1, so real
        /// objects are shifted above that reserved range; synthetic
        /// directory IDs already live in the high-bit namespace.
        var fskitObjectID: UInt64 {
            usesSyntheticDirectoryID ? objectID : objectID &+ 2
        }

        var itemType: FSItem.ItemType {
            if isSymbolicLink { return .symlink }
            if isDirectory { return .directory }
            switch cachedAttrs.flatMap({ $0.posixProjectedValue("banyan.posix.type") }) {
            case "fifo": return .fifo
            case "socket": return .socket
            case "char": return .charDevice
            case "block": return .blockDevice
            default: return .file
            }
        }

        func fillAttributes(
            _ attributes: FSItem.Attributes,
            size: UInt64,
            linkCount: UInt32,
            posixAttrs: [String: String],
            parentID: UInt64? = nil
        ) {
            // `FSItem.Identifier.init(_:)` takes a UInt64 raw value
            // (documented); UNVERIFIED-SDK assignment shape.
            attributes.fileID = FSItem.Identifier(rawValue: fskitObjectID)!
            if let parentID {
                attributes.parentID = FSItem.Identifier(rawValue: parentID)!
            }
            attributes.type = itemType
            if let time = posixAttrs.posixProjectedValue("banyan.posix.atime").flatMap(ArchiveMetadata.decode) {
                attributes.accessTime = time
            }
            if let time = posixAttrs.posixProjectedValue("banyan.posix.mtime").flatMap(ArchiveMetadata.decode) {
                attributes.modifyTime = time
            }
            if let time = posixAttrs.posixProjectedValue("banyan.posix.ctime").flatMap(ArchiveMetadata.decode) {
                attributes.changeTime = time
            }
            if let time = posixAttrs.posixProjectedValue("banyan.posix.btime").flatMap(ArchiveMetadata.decode) {
                attributes.birthTime = time
            }
            if let time = posixAttrs.posixProjectedValue("banyan.posix.backup").flatMap(ArchiveMetadata.decode) {
                attributes.backupTime = time
            }
            if let time = posixAttrs.posixProjectedValue("banyan.posix.added").flatMap(ArchiveMetadata.decode) {
                attributes.addedTime = time
            }
            attributes.size = size
            attributes.allocSize = size
            attributes.linkCount = linkCount
            let defaultMode: UInt32 = isDirectory ? 0o755 : (isSymbolicLink ? 0o777 : 0o644)
            attributes.mode = posixAttrs.posixProjectedValue(PosixMetadata.modeAttributeKey)
                .flatMap(PosixMetadata.decodeMode) ?? defaultMode
            attributes.uid = posixAttrs.posixProjectedValue(PosixMetadata.uidAttributeKey)
                .flatMap(UInt32.init) ?? getuid()
            attributes.gid = posixAttrs.posixProjectedValue(PosixMetadata.gidAttributeKey)
                .flatMap(UInt32.init) ?? getgid()
        }
    }
#endif
