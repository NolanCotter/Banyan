#if canImport(FSKit)
    import Foundation
    import FSKit
    import WorldlineCore

    /// One projected worldline as an FSKit volume (a Finder drive).
    ///
    /// Conforms to the required `FSVolume.Handler` operations plus
    /// `FSVolume.ReadWriteHandler`. Signatures follow Apple's FSKit
    /// documentation (handler pages fetched 2026-12-14); see README.md
    /// for the per-symbol verification table. This file has NOT been
    /// type-checked against a macOS SDK: no macOS SDK was available to
    /// this change, so treat every FSKit call below as
    /// documented-but-unverified until first built in Xcode.
    ///
    /// Storage behavior of the current backend:
    /// - Directory creation, rename, symlinks, hard links, and xattrs use
    ///   the atomic namespace/metadata verbs exposed by the paired `afs`
    ///   binary. FIFOs and other special files remain unsupported.
    /// - Writes use one engine range transaction per callback.
    final class WorldlineVolume: FSVolume, FSVolume.Handler, FSVolume.ReadWriteHandler, FSVolume.XattrHandler {
        let worldline: String
        let backend: any WorldlineBackend
        /// Host directory holding the AgentFS volume (capacity source).
        let volumeDirectory: String

        private let statsCacheLock = NSLock()
        private var cachedStatistics: VolumeStatistics?
        private var cachedStatisticsAt = Date.distantPast

        init(worldline: String, backend: any WorldlineBackend, volumeDirectory: String) {
            self.worldline = worldline
            self.backend = backend
            self.volumeDirectory = volumeDirectory
            let identifier = FSVolume.Identifier(
                uuid: UUID(uuidString: "77451D2E-57AF-4C0E-9C4A-576F726C646E")!)
            super.init(
                volumeID: identifier,
                volumeName: FSFileName(string: WorldlineVolumeName.name(forWorldline: worldline))
            )
        }

        // MARK: - PathConf

        var maximumLinkCount: Int { 65000 }
        var maximumNameLength: Int { 255 }
        var restrictsOwnershipChanges: Bool { true }
        var truncatesLongNames: Bool { false }
        var enableOpenUnlinkEmulation: Bool { true }

        // MARK: - Common operations

        func mount(options: FSTaskOptions, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            reply(nil)
        }

        func unmount(replyHandler reply: @escaping @Sendable () -> Void) {
            reply()
        }

        func activateVolume(options: FSTaskOptions, replyHandler reply: @escaping @Sendable (FSActivateResult?, (any Error)?) -> Void) {
            reply(FSActivateResult(rootItem: rootItem()), nil)
        }

        func synchronize(flags: FSSyncFlags, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            // Every CLI backend mutation is a durable AgentFS commit
            // before it returns, so there is nothing to flush.
            reply(nil)
        }

        func reclaimItem(_ item: FSItem, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            reply(nil)
        }

        // MARK: - Capabilities and capacity (Finder Get Info)

        var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
            let capabilities = FSVolume.SupportedCapabilities()
            capabilities.supportsPersistentObjectIDs = true
            capabilities.supports64BitObjectIDs = true
            // Document IDs are the Spotlight/CoreServices hook FSKit
            // offers; see SpotlightPolicy in WorldlineCore.
            capabilities.supportsDocumentID = true
            capabilities.supportsSymbolicLinks = true
            capabilities.supportsHardLinks = true
            capabilities.supportsSparseFiles = false
            capabilities.supportsHiddenFiles = true
            capabilities.supportsFastStatFS = false
            return capabilities
        }

        var volumeStatistics: FSStatFSResult {
            let stats = currentStatistics()
            let result = FSStatFSResult(fileSystemTypeName: "worldline")
            result.totalBytes = stats.totalBytes
            result.freeBytes = stats.freeBytes
            result.availableBytes = stats.availableBytes
            result.usedBytes = stats.usedBytes
            result.totalFiles = stats.totalFiles
            result.freeFiles = stats.freeFiles
            result.blockSize = Int(clamping: stats.blockSize)
            result.ioSize = Int(clamping: stats.ioSize)
            result.totalBlocks = stats.totalBlocks
            result.freeBlocks = stats.freeBlocks
            result.availableBlocks = stats.availableBlocks
            result.usedBlocks = stats.usedBlocks
            return result
        }

        private func currentStatistics() -> VolumeStatistics {
            statsCacheLock.lock()
            defer { statsCacheLock.unlock() }
            if let cachedStatistics, Date().timeIntervalSince(cachedStatisticsAt) < 5 {
                return cachedStatistics
            }
            let host = HostFileSystemStatistics.forPath(volumeDirectory)
            let occupancy = try? backend.logicalOccupancy(worldline: worldline)
            let computed = CapacityPolicy.statistics(
                host: host,
                logicalBytes: occupancy?.bytes ?? 0,
                filesInWorldline: occupancy?.files ?? 0
            )
            cachedStatistics = computed
            cachedStatisticsAt = Date()
            return computed
        }

        // MARK: - Item operations

        func lookupItem(named name: FSFileName, in directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSLookupItemResult?, (any Error)?) -> Void) {
            guard let dir = directory as? WorldlineItem, let childName = name.string, !childName.isEmpty,
                let child = WorldlinePath.child(of: dir.path, name: childName)
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            if let item = resolve(path: child) {
                let attributes = attributes(for: item)
                reply(FSLookupItemResult(foundItem: item, itemName: name, itemAttributes: attributes), nil)
            } else {
                reply(nil, POSIXError(.ENOENT))
            }
        }

        func createItem(named name: FSFileName, type: FSItem.ItemType, in directory: FSItem, attributes newAttributes: FSItem.SetAttributesRequest, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateItemResult?, (any Error)?) -> Void) {
            guard let dir = directory as? WorldlineItem, let childName = name.string,
                let child = WorldlinePath.child(of: dir.path, name: childName)
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                if let collision = try collisionError(for: child) {
                    reply(nil, collision)
                    return
                }
                switch type {
                case .file:
                    try backend.put(worldline: worldline, path: child, data: Data())
                case .directory:
                    try backend.createDirectory(worldline: worldline, path: child)
                default:
                    reply(nil, POSIXError(.ENOTSUP))
                    return
                }
                invalidateStatisticsCache()
                guard let resolved = resolve(path: child) else {
                    reply(nil, POSIXError(.EIO))
                    return
                }
                let consumed = try applyPosixAttributes(
                    newAttributes,
                    to: resolved,
                    includeSize: false
                )
                newAttributes.consumedAttributes = newAttributes.consumedAttributes.union(consumed)
                if let result = FSCreateItemResult(
                    newItem: resolved,
                    newItemName: name,
                    newItemAttributes: attributes(for: resolved),
                    directoryAttributes: attributes(for: dir),
                    freeSpace: nil
                ) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        func removeItem(_ item: FSItem, named name: FSFileName, from directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSRemoveItemResult?, (any Error)?) -> Void) {
            guard let dir = directory as? WorldlineItem, let childName = name.string,
                let child = WorldlinePath.child(of: dir.path, name: childName),
                let resolved = resolve(path: child)
            else {
                reply(nil, POSIXError(.ENOENT))
                return
            }
            do {
                if resolved.isDirectory {
                    let prefix = child + "/"
                    let entries = try backend.list(worldline: worldline, prefix: prefix)
                    if entries.contains(where: { $0.path.hasPrefix(prefix) }) {
                        reply(nil, POSIXError(.ENOTEMPTY))
                        return
                    }
                }
                try backend.delete(worldline: worldline, paths: [child])
                invalidateStatisticsCache()
                reply(
                    FSRemoveItemResult(
                        itemAttributes: attributes(for: resolved),
                        directoryAttributes: attributes(for: dir),
                        freeSpace: nil
                    ), nil)
            } catch {
                reply(nil, error)
            }
        }

        func renameItem(_ item: FSItem, inDirectory sourceDirectory: FSItem, named sourceName: FSFileName, to destinationName: FSFileName, inDirectory destinationDirectory: FSItem, overItem: FSItem?, context: FSContext, replyHandler reply: @escaping @Sendable (FSRenameItemResult?, (any Error)?) -> Void) {
            guard let sourceItem = item as? WorldlineItem,
                let sourceDir = sourceDirectory as? WorldlineItem,
                let destinationDir = destinationDirectory as? WorldlineItem,
                let destinationNameString = destinationName.string,
                let destination = WorldlinePath.child(of: destinationDir.path, name: destinationNameString)
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                if let overwritten = overItem as? WorldlineItem {
                    if sourceItem.isDirectory && !overwritten.isDirectory {
                        reply(nil, POSIXError(.ENOTDIR))
                        return
                    }
                    if !sourceItem.isDirectory && overwritten.isDirectory {
                        reply(nil, POSIXError(.EISDIR))
                        return
                    }
                }
                // AgentFS performs the namespace rewrite as one journal
                // transaction. For a directory this is an atomic prefix
                // rename; file bytes are never copied. An exact existing
                // target is replaced in that transaction, while nonempty
                // target directories are rejected by the engine.
                try backend.rename(worldline: worldline, source: sourceItem.path, target: destination)
                invalidateStatisticsCache()
                guard let renamed = resolve(path: destination) else {
                    reply(nil, POSIXError(.EIO))
                    return
                }
                let overAttributes = overItem.flatMap { over -> FSItem.Attributes? in
                    guard let over = over as? WorldlineItem else { return nil }
                    return attributes(for: over)
                }
                if let result = FSRenameItemResult(
                    newName: destinationName,
                    renamedItemAttributes: attributes(for: renamed),
                    sourceDirectoryAttributes: attributes(for: sourceDir),
                    destinationDirectoryAttributes: attributes(for: destinationDir),
                    overItemAttributes: overAttributes,
                    freeSpace: nil
                ) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        func createLink(to item: FSItem, named name: FSFileName, in directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateLinkResult?, (any Error)?) -> Void) {
            guard let source = item as? WorldlineItem,
                let dir = directory as? WorldlineItem,
                let linkName = name.string,
                let target = WorldlinePath.child(of: dir.path, name: linkName)
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            guard !source.isDirectory else {
                reply(nil, POSIXError(.EPERM))
                return
            }
            do {
                try backend.hardLink(worldline: worldline, source: source.path, target: target)
                invalidateStatisticsCache()
                guard let linked = resolve(path: target) else {
                    reply(nil, POSIXError(.EIO))
                    return
                }
                if let result = FSCreateLinkResult(
                    linkName: name,
                    linkAttributes: attributes(for: linked),
                    directoryAttributes: attributes(for: dir),
                    freeSpace: nil
                ) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        func createSymbolicLink(named name: FSFileName, in directory: FSItem, attributes newAttributes: FSItem.SetAttributesRequest, linkContents: FSFileName, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateSymlinkResult?, (any Error)?) -> Void) {
            guard let dir = directory as? WorldlineItem,
                let linkName = name.string,
                let targetPath = WorldlinePath.child(of: dir.path, name: linkName),
                let contents = linkContents.string
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                if let collision = try collisionError(for: targetPath) {
                    reply(nil, collision)
                    return
                }
                try backend.createSymbolicLink(worldline: worldline, path: targetPath, target: contents)
                invalidateStatisticsCache()
                guard let linked = resolve(path: targetPath) else {
                    reply(nil, POSIXError(.EIO))
                    return
                }
                if let result = FSCreateSymlinkResult(
                    newItem: linked,
                    newItemName: name,
                    newItemAttributes: attributes(for: linked),
                    directoryAttributes: attributes(for: dir),
                    freeSpace: nil
                ) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        func readSymbolicLink(_ item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSReadSymlinkResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem, item.isSymbolicLink else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                let size = try backend.stat(worldline: worldline, path: item.path).size
                let data = try backend.read(worldline: worldline, path: item.path, offset: 0, length: Int(size))
                guard let contents = String(data: data, encoding: .utf8) else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                if let result = FSReadSymlinkResult(
                    contents: FSFileName(string: contents),
                    symlinkAttributes: attributes(for: item)
                ) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        // MARK: - Attributes

        func getAttributes(_ desiredAttributes: FSItem.GetAttributesRequest, of item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSGetAttributesResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            reply(FSGetAttributesResult(attributes: attributes(for: item)), nil)
        }

        func setAttributes(_ newAttributes: FSItem.SetAttributesRequest, on item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSSetAttributesResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            // AgentFS range writes preserve the tail, so O_TRUNC-style
            // resizing must be its own atomic engine transaction. POSIX
            // mode/uid/gid are stored in the same attrs namespace used by
            // the Linux FUSE projection. Timestamps and BSD flags are not
            // consumed here; leave them out of consumedAttributes rather
            // than faking success.
            do {
                let consumed = try applyPosixAttributes(
                    newAttributes,
                    to: item,
                    includeSize: true
                )
                newAttributes.consumedAttributes = newAttributes.consumedAttributes.union(consumed)
                let resolved = resolve(path: item.path) ?? item
                reply(FSSetAttributesResult(attributes: attributes(for: resolved), freeSpace: nil), nil)
            } catch {
                reply(nil, error)
            }
        }

        /// Applies the POSIX metadata this projection can persist and
        /// returns the FSKit bits that were actually consumed. Each backend
        /// attribute update is atomic at the AgentFS journal layer; mode,
        /// uid, gid, and size are separate transactions because the CLI
        /// compatibility backend exposes single-key metadata updates.
        private func applyPosixAttributes(
            _ request: FSItem.SetAttributesRequest,
            to item: WorldlineItem,
            includeSize: Bool
        ) throws -> FSItem.Attribute {
            var consumed: FSItem.Attribute = []
            if request.isValid(.mode) {
                try backend.setAttribute(
                    worldline: worldline,
                    path: item.path,
                    key: PosixMetadata.modeAttributeKey,
                    value: PosixMetadata.encodeMode(request.mode)
                )
                consumed.insert(.mode)
            }
            if request.isValid(.uid) {
                try backend.setAttribute(
                    worldline: worldline,
                    path: item.path,
                    key: PosixMetadata.uidAttributeKey,
                    value: String(request.uid)
                )
                consumed.insert(.uid)
            }
            if request.isValid(.gid) {
                try backend.setAttribute(
                    worldline: worldline,
                    path: item.path,
                    key: PosixMetadata.gidAttributeKey,
                    value: String(request.gid)
                )
                consumed.insert(.gid)
            }
            if includeSize, request.isValid(.size), !item.isDirectory, !item.isSymbolicLink {
                try backend.truncate(
                    worldline: worldline,
                    path: item.path,
                    size: request.size
                )
                consumed.insert(.size)
                invalidateStatisticsCache()
            }
            return consumed
        }

        // MARK: - Extended attributes

        var xattrOperationsInhibited: Bool { false }

        func getXattr(named name: FSFileName, of item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSGetXattrResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem,
                let xattrName = name.string,
                let storageKey = PosixXattr.storageKey(forName: xattrName)
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                let attrs = try backend.stat(worldline: worldline, path: item.path)
                guard let encoded = attrs.attrs[storageKey], let value = PosixXattr.decode(encoded) else {
                    reply(nil, POSIXError(.ENODATA))
                    return
                }
                if let result = FSGetXattrResult(xattrValue: value) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        func listXattrs(of item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSListXattrsResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                let attrs = try backend.stat(worldline: worldline, path: item.path)
                let names = attrs.attrs.keys.compactMap { PosixXattr.name(forStorageKey: $0) }.sorted()
                    .map { FSFileName(string: $0) }
                if let result = FSListXattrsResult(xattrNames: names) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        func setXattr(named name: FSFileName, to value: Data?, on item: FSItem, policy: FSVolume.SetXattrPolicy, context: FSContext, replyHandler reply: @escaping @Sendable (FSSetXattrResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem,
                let xattrName = name.string,
                let storageKey = PosixXattr.storageKey(forName: xattrName)
            else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                let attrs = try backend.stat(worldline: worldline, path: item.path)
                let exists = attrs.attrs[storageKey] != nil
                if policy == .mustCreate && exists {
                    reply(nil, POSIXError(.EEXIST))
                    return
                }
                if (policy == .mustReplace || policy == .delete) && !exists {
                    reply(nil, POSIXError(.ENODATA))
                    return
                }
                if policy == .delete {
                    guard value == nil else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    try backend.removeAttribute(worldline: worldline, path: item.path, key: storageKey)
                } else {
                    guard let value else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    try backend.setAttribute(
                        worldline: worldline,
                        path: item.path,
                        key: storageKey,
                        value: PosixXattr.encode(value)
                    )
                }
                invalidateStatisticsCache()
                if let result = FSSetXattrResult(freeSpace: nil) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            } catch {
                reply(nil, error)
            }
        }

        // MARK: - Directory enumeration

        func enumerateDirectory(_ directory: FSItem, startingAt cookie: FSDirectoryCookie, verifier: FSDirectoryVerifier, attributes: FSItem.GetAttributesRequest?, packer: FSDirectoryEntryPacker, context: FSContext, replyHandler reply: @escaping @Sendable (FSEnumerateDirectoryResult?, (any Error)?) -> Void) {
            guard let dir = directory as? WorldlineItem else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            let children = immediateChildren(of: dir.path)
            let start = cookie == .initial ? 0 : Int(clamping: cookie.rawValue)
            let batchSize = 128
            var packed = 0
            var index = start
            while index < children.count, packed < batchSize {
                let child = children[index]
                let next = FSDirectoryCookie(UInt64(index + 1))
                guard packer.packEntry(
                    name: FSFileName(string: WorldlinePath.lastComponent(of: child.path)),
                    itemType: child.itemType,
                    itemID: FSItem.Identifier(child.objectID),
                    nextCookie: next,
                    attributes: attributes(for: child)
                ) else { break }
                packed += 1
                index += 1
            }
            reply(FSEnumerateDirectoryResult(verifier: verifier), nil)
        }

        // MARK: - Read/write

        func read(from item: FSItem, at offset: off_t, length: Int, into buffer: FSMutableFileDataBuffer, replyHandler reply: @escaping @Sendable (FSReadFileResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem, !item.isDirectory, offset >= 0, length >= 0 else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                let data = try backend.read(
                    worldline: worldline, path: item.path,
                    offset: UInt64(offset), length: length)
                var readLength = 0
                buffer.withUnsafeMutableBytes { raw in
                    readLength = data.copyBytes(to: raw.bindMemory(to: UInt8.self))
                }
                reply(FSReadFileResult(bytesRead: readLength, itemAttributes: attributes(for: item)), nil)
            } catch {
                reply(nil, error)
            }
        }

        func write(contents: Data, to item: FSItem, at offset: off_t, replyHandler reply: @escaping @Sendable (FSWriteFileResult?, (any Error)?) -> Void) {
            guard let item = item as? WorldlineItem, !item.isDirectory, offset >= 0 else {
                reply(nil, POSIXError(.EINVAL))
                return
            }
            do {
                try backend.write(worldline: worldline, path: item.path,
                                  offset: UInt64(offset), data: contents)
                invalidateStatisticsCache()
                let resolved = resolve(path: item.path) ?? item
                reply(FSWriteFileResult(bytesWritten: contents.count, itemAttributes: attributes(for: resolved), freeSpace: nil), nil)
            } catch {
                reply(nil, error)
            }
        }

        // MARK: - Resolution helpers

        /// POSIX collision classification for a would-be created path.
        /// AgentFS directories can be explicit marker objects or implicit
        /// path prefixes; both forms must reject file creation with EISDIR.
        private func collisionError(for path: String) throws -> POSIXError? {
            let entries = try backend.list(worldline: worldline, prefix: path)
            if entries.contains(where: { $0.path.hasPrefix(path + "/") || ($0.path == path && $0.isDirectoryMarker) }) {
                return POSIXError(.EISDIR)
            }
            if entries.contains(where: { $0.path == path }) {
                return POSIXError(.EEXIST)
            }
            return nil
        }

        private func rootItem() -> WorldlineItem {
            WorldlineItem(path: WorldlinePath.root, isDirectory: true, objectID: 1)
        }

        /// Resolves a normalized path to a file or synthesized directory,
        /// or `nil` when neither exists in the worldline.
        private func resolve(path: String) -> WorldlineItem? {
            if path.isEmpty {
                return rootItem()
            }
            if WorldlinePath.isInternal(path) {
                return nil
            }
            if let attrs = try? backend.stat(worldline: worldline, path: path) {
                // Explicit directory markers (created by either POSIX
                // projection) are real AgentFS objects of size 0. Without this
                // check they resolve as empty files: Finder cannot open
                // them as folders and enumeration treats them as files.
                if attrs.isDirectoryMarker {
                    return WorldlineItem(path: path, isDirectory: true, objectID: attrs.objectID)
                }
                return WorldlineItem(
                    path: path,
                    isDirectory: false,
                    objectID: attrs.objectID,
                    isSymbolicLink: attrs.isSymlink
                )
            }
            // Implicit directory: any entry under `path/`.
            let prefix = path + "/"
            if let entries = try? backend.list(worldline: worldline, prefix: prefix),
                entries.contains(where: { $0.path.hasPrefix(prefix) })
            {
                return WorldlineItem(path: path, isDirectory: true, objectID: directoryObjectID(for: path))
            }
            return nil
        }

        private func immediateChildren(of directoryPath: String) -> [WorldlineItem] {
            guard let entries = try? backend.list(worldline: worldline, prefix: directoryPath) else {
                return []
            }
            let prefix = directoryPath.isEmpty ? "" : directoryPath + "/"
            var files: [String: WorldlineItem] = [:]
            var directories: [String: WorldlineItem] = [:]
            for entry in entries where entry.path.hasPrefix(prefix) {
                let remainder = String(entry.path.dropFirst(prefix.count))
                guard !remainder.isEmpty, !WorldlinePath.isInternal(entry.path) else { continue }
                if let slash = remainder.firstIndex(of: "/") {
                    let dirComponent = String(remainder[..<slash])
                    let dirPath = prefix + dirComponent
                    // Never overwrite an existing entry here: an explicit
                    // marker for the same directory (handled below) must
                    // win over this synthesized implicit one, whichever
                    // order the backend lists them in, so the directory
                    // keeps the marker's real object ID.
                    if directories[dirPath] == nil {
                        directories[dirPath] = WorldlineItem(
                            path: dirPath, isDirectory: true,
                            objectID: directoryObjectID(for: dirPath))
                    }
                } else if entry.isDirectoryMarker {
                    directories[entry.path] = WorldlineItem(
                        path: entry.path, isDirectory: true, objectID: entry.objectID)
                } else {
                    files[entry.path] = WorldlineItem(
                        path: entry.path,
                        isDirectory: false,
                        objectID: entry.objectID,
                        isSymbolicLink: entry.isSymlink)
                }
            }
            let all = Array(files.values) + Array(directories.values)
            return all.sorted { WorldlinePath.lastComponent(of: $0.path) < WorldlinePath.lastComponent(of: $1.path) }
        }

        /// FNV-1a over the path, offset so it cannot collide with the
        /// root item's ID 1. Directory IDs only need stability within a
        /// mount session for enumeration; file IDs are AgentFS object IDs.
        private func directoryObjectID(for path: String) -> UInt64 {
            var hash: UInt64 = 0xcbf2_9ce4_8422_2325
            for byte in path.utf8 {
                hash ^= UInt64(byte)
                hash &*= 0x0000_0100_0000_01b3
            }
            return (hash % (UInt64.max - 2)) + 2
        }

        private func attributes(for item: WorldlineItem) -> FSItem.Attributes {
            let attributes = FSItem.Attributes()
            var size: UInt64 = 0
            var posixAttrs: [String: String] = [:]
            if let stat = try? backend.stat(worldline: worldline, path: item.path) {
                if !item.isDirectory {
                    size = stat.size
                }
                posixAttrs = stat.attrs
            }
            item.fillAttributes(
                attributes,
                size: size,
                linkCount: linkCount(for: item),
                posixAttrs: posixAttrs
            )
            return attributes
        }

        /// POSIX link count matching the Linux FUSE projection: directories
        /// are `2 + immediate subdirectory count`, symlinks are 1, and files
        /// sharing one AgentFS object ID are hard links.
        private func linkCount(for item: WorldlineItem) -> UInt32 {
            if item.isSymbolicLink { return 1 }
            if item.isDirectory {
                let subdirectories = immediateChildren(of: item.path).filter(\.isDirectory).count
                return UInt32(clamping: subdirectories + 2)
            }
            guard item.objectID != 0,
                let entries = try? backend.list(worldline: worldline, prefix: "")
            else { return 1 }
            let count = entries.filter {
                !$0.isDirectoryMarker && !$0.isSymlink && $0.objectID == item.objectID
            }.count
            return UInt32(clamping: max(count, 1))
        }

        private func invalidateStatisticsCache() {
            statsCacheLock.lock()
            cachedStatistics = nil
            cachedStatisticsAt = .distantPast
            statsCacheLock.unlock()
        }
    }

#endif
