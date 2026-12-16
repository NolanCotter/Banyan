#if canImport(FSKit)
    import Foundation
    import FSKit
    import WorldlineCore

    /// One entry of a directory-enumeration snapshot: the item plus the
    /// size/attrs/link count captured from the snapshot's single backend
    /// `list`, so packing a page needs no per-entry backend calls.
    private struct EnumerationEntry {
        var name: String
        var item: WorldlineItem
        var size: UInt64
        var attrs: [String: String]
        var linkCount: UInt32
    }

    /// Immutable snapshot of one directory taken at enumeration start.
    /// Later pages of the same enumeration pack from this array, so
    /// cookies (array indices) cannot skew between pages.
    private struct DirectorySnapshot {
        var directoryPath: String
        var entries: [EnumerationEntry]
        var verifierValue: UInt64
        var generation: UInt64
    }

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
    ///   binary. Special nodes store metadata only, never host device handles.
    /// - Writes use one engine range transaction per callback.
    /// - Directory enumeration serves pages from one cached snapshot per
    ///   in-flight enumeration (one backend `list` per snapshot); the
    ///   snapshot's content-hash verifier is what FSKit hands back on the
    ///   next page, and mutations through this volume invalidate cached
    ///   snapshots instead of serving skewed indices.
    final class WorldlineVolume: FSVolume, FSVolume.Handler, FSVolume.ReadWriteHandler, FSVolume.XattrHandler {
        let worldline: String
        let backend: any WorldlineBackend
        private let identityNamespace: UUID
        private let operations = DispatchQueue(label: "org.agentfs.worldline.operations")
        /// Host directory holding the AgentFS volume (capacity source).
        let volumeDirectory: String

        private let statsCacheLock = NSLock()
        private var cachedStatistics: VolumeStatistics?
        private var cachedStatisticsAt = Date.distantPast
        private var refreshingStatistics = false

        // Enumeration snapshots, keyed by verifier value. Guarded by
        // `enumerationLock`, which is never held across a backend call.
        private let enumerationLock = NSLock()
        private var enumerationSnapshots: [UInt64: DirectorySnapshot] = [:]
        private var enumerationGeneration: UInt64 = 1

        // Stable kernel item objects. FSKit expects the same FSItem instance
        // for the life of a vnode; minting a fresh object for each lookup can
        // make later remove/reclaim callbacks miss the item entirely. The
        // cache is keyed by the FSKit object number and indexes every known
        // hard-link path for that object. It is never held across backend I/O.
        private let itemCacheLock = NSLock()
        private var itemsByObjectID: [UInt64: WorldlineItem] = [:]
        private var pathsByObjectID: [UInt64: Set<String>] = [:]
        private var objectIDByPath: [String: UInt64] = [:]
        private var syntheticDirectoryIDsByPath: [String: UInt64] = [:]
        private var nextSyntheticDirectoryID: UInt64 = 1 << 63

        init(worldline: String, backend: any WorldlineBackend, volumeDirectory: String, volumeUUID: UUID) {
            self.identityNamespace = volumeUUID
            self.worldline = worldline
            self.backend = backend
            self.volumeDirectory = volumeDirectory
            let identifier = FSVolume.Identifier(uuid: volumeUUID)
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
            operations.async(execute: DispatchWorkItem {
                reply(nil)
            })
        }

        func unmount(replyHandler reply: @escaping @Sendable () -> Void) {
            operations.async(execute: DispatchWorkItem {
                reply()
            })
        }

        func activateVolume(options: FSTaskOptions, replyHandler reply: @escaping @Sendable (FSActivateResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                if let result = FSActivateResult(rootItem: rootItem()) {
                    reply(result, nil)
                } else {
                    reply(nil, POSIXError(.EIO))
                }
            })
        }

        func deactivateVolume(options: FSDeactivateOptions, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem {
                // Correct no-op: by the time FSKit calls this it has already
                // reclaimed every item and synced the volume (Apple,
                // `FSVolume.Handler/deactivateVolume` discussion), and every
                // backend mutation here commits before replying, so there is
                // nothing left to flush or release.
                reply(nil)
            })
        }

        func synchronize(flags: FSSyncFlags, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem {
                // Every CLI backend mutation is a durable AgentFS commit
                // before it returns, so there is nothing to flush.
                reply(nil)
            })
        }

        func reclaimItem(_ item: FSItem, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem else {
                    reply(nil)
                    return
                }
                itemCacheLock.lock()
                let objectID = item.fskitObjectID
                if itemsByObjectID[objectID] === item {
                    itemsByObjectID.removeValue(forKey: objectID)
                    for path in pathsByObjectID.removeValue(forKey: objectID) ?? [] {
                        if objectIDByPath[path] == objectID {
                            objectIDByPath.removeValue(forKey: path)
                        }
                    }
                }
                itemCacheLock.unlock()
                reply(nil)
            })
        }

        // MARK: - Capabilities and capacity (Finder Get Info)

        var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
            let capabilities = FSVolume.SupportedCapabilities()
            // Implicit-directory IDs are session-scoped synthetic IDs, so
            // the volume must not claim persistent object or document IDs.
            capabilities.supportsPersistentObjectIDs = false
            capabilities.supports64BitObjectIDs = true
            capabilities.supportsDocumentID = false
            capabilities.supportsSymbolicLinks = true
            capabilities.supportsHardLinks = true
            capabilities.caseFormat = .sensitive
            capabilities.doesNotSupportImmutableFiles = true
            capabilities.doesNotSupportRootTimes = true
            capabilities.supportsSparseFiles = false
            capabilities.supportsHiddenFiles = false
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
            if let cachedStatistics, Date().timeIntervalSince(cachedStatisticsAt) < 5 {
                statsCacheLock.unlock()
                return cachedStatistics
            }
            // FSKit requires a synchronous result. Return the most recent
            // sample while one queued refresh computes worldline occupancy.
            let last = cachedStatistics
            let schedule = !refreshingStatistics
            refreshingStatistics = true
            statsCacheLock.unlock()
            if schedule {
                operations.async(execute: DispatchWorkItem { [self] in
                    let host = HostFileSystemStatistics.forPath(volumeDirectory)
                    let occupancy = try? backend.logicalOccupancy(worldline: worldline)
                    let sample = CapacityPolicy.statistics(
                        host: host, logicalBytes: occupancy?.bytes ?? 0,
                        filesInWorldline: occupancy?.files ?? 0)
                    statsCacheLock.lock()
                    cachedStatistics = sample
                    cachedStatisticsAt = Date()
                    refreshingStatistics = false
                    statsCacheLock.unlock()
                })
            }
            return last ?? CapacityPolicy.statistics(
                host: HostFileSystemStatistics.forPath(volumeDirectory),
                logicalBytes: 0, filesInWorldline: 0)
        }

        // MARK: - Item operations

        func lookupItem(named name: FSFileName, in directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSLookupItemResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let dir = directory as? WorldlineItem, let childName = name.string, !childName.isEmpty
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard dir.isDirectory else {
                    reply(nil, POSIXError(.ENOTDIR))
                    return
                }
                do {
                    let dirPath = try validatedBackingPath(for: dir)
                    guard let child = WorldlinePath.child(of: dirPath, name: childName) else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    // `resolve` distinguishes backend failure (throws) from a
                    // proven miss (nil → ENOENT); see its documentation.
                    guard let item = try resolve(path: child) else {
                        reply(nil, POSIXError(.ENOENT))
                        return
                    }
                    let attributes = try attributes(for: item)
                    if let result = FSLookupItemResult(foundItem: item, itemName: name, itemAttributes: attributes) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func createItem(named name: FSFileName, type: FSItem.ItemType, in directory: FSItem, attributes newAttributes: FSItem.SetAttributesRequest, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateItemResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let dir = directory as? WorldlineItem, let childName = name.string
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard dir.isDirectory else {
                    reply(nil, POSIXError(.ENOTDIR))
                    return
                }
                do {
                    let dirPath = try validatedBackingPath(for: dir)
                    guard let child = WorldlinePath.child(of: dirPath, name: childName) else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    if let collision = try collisionError(for: child) {
                        reply(nil, collision)
                        return
                    }
                    switch type {
                    case .file:
                        try backend.put(worldline: worldline, path: child, data: Data())
                    case .fifo, .socket, .charDevice, .blockDevice:
                        let kind: String
                        switch type {
                        case .fifo: kind = "fifo"
                        case .socket: kind = "socket"
                        case .charDevice: kind = "char"
                        default: kind = "block"
                        }
                        try backend.createSpecial(worldline: worldline, path: child, type: kind, rdev: 0)
                    case .directory:
                        try backend.createDirectory(worldline: worldline, path: child)
                    default:
                        reply(nil, POSIXError(.ENOTSUP))
                        return
                    }
                    invalidateStatisticsCache()
                    invalidateEnumerationSnapshots()
                    guard let resolved = try resolve(path: child) else {
                        reply(nil, POSIXError(.EIO))
                        return
                    }
                    let consumed = try applyPosixAttributes(
                        newAttributes,
                        to: resolved,
                        includeSize: false
                    )
                    newAttributes.consumedAttributes = newAttributes.consumedAttributes.union(consumed)
                    guard let current = try resolve(path: child) else {
                        reply(nil, POSIXError(.EIO))
                        return
                    }
                    let newItemAttributes = try freshAttributes(for: current)
                    let directoryAttributes = try freshAttributes(for: dir)
                    if let result = FSCreateItemResult(
                        newItem: current,
                        newItemName: name,
                        newItemAttributes: newItemAttributes,
                        directoryAttributes: directoryAttributes,
                        freeSpace: nil
                    ) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func removeItem(_ item: FSItem, named name: FSFileName, from directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSRemoveItemResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let dir = directory as? WorldlineItem, let childName = name.string
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard dir.isDirectory else {
                    reply(nil, POSIXError(.ENOTDIR))
                    return
                }
                do {
                    let dirPath = try validatedBackingPath(for: dir)
                    guard let child = WorldlinePath.child(of: dirPath, name: childName) else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    guard let resolved = try resolve(path: child) else {
                        reply(nil, POSIXError(.ENOENT))
                        return
                    }
                    if resolved.isDirectory {
                        let prefix = child + "/"
                        let entries = try backend.list(worldline: worldline, prefix: prefix)
                        if entries.contains(where: { $0.path.hasPrefix(prefix) }) {
                            reply(nil, POSIXError(.ENOTEMPTY))
                            return
                        }
                    }
                    // Capture the vnode attributes while the object still
                    // exists; the remove result is a pre-delete snapshot.
                    let itemAttributes = try freshAttributes(for: resolved)
                    // If the object has another hard link that this mount has
                    // not looked up yet, remember it before deleting this name.
                    // The scan happens pre-commit: a listing failure must not
                    // falsely report failure after the namespace mutation landed.
                    var survivingLink: WorldlineEntry?
                    if !resolved.isDirectory, itemAttributes.linkCount > 1 {
                        survivingLink = try backend.list(worldline: worldline, prefix: "").first {
                            !$0.isDirectoryMarker && !WorldlinePath.isInternal($0.path) &&
                                $0.objectID == resolved.objectID && $0.path != child
                        }
                    }
                    try backend.delete(worldline: worldline, paths: [child])
                    invalidateStatisticsCache()
                    invalidateEnumerationSnapshots()
                    evictCachedTree(at: child)
                    if let survivingLink {
                        _ = internedItem(WorldlineItem(
                            path: survivingLink.path,
                            isDirectory: false,
                            objectID: survivingLink.objectID,
                            isSymbolicLink: survivingLink.isSymlink,
                            cachedSize: survivingLink.size,
                            cachedAttrs: survivingLink.attrs,
                            cachedModifiedTx: survivingLink.modifiedTx))
                    }
                    let directoryAttributes = try freshAttributes(for: dir)
                    if let result = FSRemoveItemResult(
                        itemAttributes: itemAttributes,
                        directoryAttributes: directoryAttributes,
                        freeSpace: nil
                    ) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func renameItem(_ item: FSItem, inDirectory sourceDirectory: FSItem, named sourceName: FSFileName, to destinationName: FSFileName, inDirectory destinationDirectory: FSItem, overItem: FSItem?, context: FSContext, replyHandler reply: @escaping @Sendable (FSRenameItemResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let sourceItem = item as? WorldlineItem,
                    let sourceDir = sourceDirectory as? WorldlineItem,
                    let destinationDir = destinationDirectory as? WorldlineItem,
                    let sourceNameString = sourceName.string,
                    let destinationNameString = destinationName.string
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                do {
                    let sourceDirectoryPath = try validatedBackingPath(for: sourceDir)
                    let destinationDirectoryPath = try validatedBackingPath(for: destinationDir)
                    guard let source = WorldlinePath.child(of: sourceDirectoryPath, name: sourceNameString),
                        let destination = WorldlinePath.child(of: destinationDirectoryPath, name: destinationNameString)
                    else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    if sourceItem.isDirectory, destination.hasPrefix(source + "/") {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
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
                    // Capture overwritten-item attributes before the namespace
                    // transaction. After the rename, `destination` denotes the
                    // renamed object, so a late stat could falsely report the
                    // replacement's attributes as the overwritten object's.
                    var overAttributes: FSItem.Attributes?
                    if let overItem, let over = overItem as? WorldlineItem {
                        overAttributes = try freshAttributes(for: over)
                    }
                    // Namespace identity comes from the parent directory plus
                    // the source name, not from whatever hard-link path first
                    // interned the shared object. This matters when one inode
                    // is linked under several names.
                    if source != destination {
                        try backend.rename(worldline: worldline, source: source, target: destination)
                        invalidateStatisticsCache()
                        invalidateEnumerationSnapshots()
                        if overItem != nil {
                            evictCachedTree(at: destination)
                        }
                        moveCachedTree(from: source, to: destination)
                        if sourceItem.path == source {
                            sourceItem.updatePath(destination)
                        }
                    }
                    guard let renamed = try resolve(path: destination) else {
                        reply(nil, POSIXError(.EIO))
                        return
                    }
                    let renamedItemAttributes = try freshAttributes(for: renamed)
                    let sourceDirectoryAttributes = try freshAttributes(for: sourceDir)
                    let destinationDirectoryAttributes = try freshAttributes(for: destinationDir)
                    if let result = FSRenameItemResult(
                        newName: destinationName,
                        renamedItemAttributes: renamedItemAttributes,
                        sourceDirectoryAttributes: sourceDirectoryAttributes,
                        destinationDirectoryAttributes: destinationDirectoryAttributes,
                        overItemAttributes: overAttributes,
                        freeSpace: nil
                    ) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func createLink(to item: FSItem, named name: FSFileName, in directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateLinkResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let source = item as? WorldlineItem,
                    let dir = directory as? WorldlineItem,
                    let linkName = name.string
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard !source.isDirectory else {
                    reply(nil, POSIXError(.EPERM))
                    return
                }
                do {
                    let dirPath = try validatedBackingPath(for: dir)
                    guard let target = WorldlinePath.child(of: dirPath, name: linkName) else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    if let collision = try collisionError(for: target) {
                        reply(nil, collision)
                        return
                    }
                    let sourcePath = try validatedBackingPath(for: source)
                    try backend.hardLink(worldline: worldline, source: sourcePath, target: target)
                    invalidateStatisticsCache()
                    invalidateEnumerationSnapshots()
                    guard let linked = try resolve(path: target) else {
                        reply(nil, POSIXError(.EIO))
                        return
                    }
                    let linkAttributes = try freshAttributes(for: linked)
                    let directoryAttributes = try freshAttributes(for: dir)
                    if let result = FSCreateLinkResult(
                        linkName: name,
                        linkAttributes: linkAttributes,
                        directoryAttributes: directoryAttributes,
                        freeSpace: nil
                    ) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func createSymbolicLink(named name: FSFileName, in directory: FSItem, attributes newAttributes: FSItem.SetAttributesRequest, linkContents: FSFileName, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateSymlinkResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let dir = directory as? WorldlineItem,
                    let linkName = name.string,
                    let contents = linkContents.string
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                do {
                    let dirPath = try validatedBackingPath(for: dir)
                    guard let targetPath = WorldlinePath.child(of: dirPath, name: linkName) else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    if let collision = try collisionError(for: targetPath) {
                        reply(nil, collision)
                        return
                    }
                    try backend.createSymbolicLink(worldline: worldline, path: targetPath, target: contents)
                    invalidateStatisticsCache()
                    invalidateEnumerationSnapshots()
                    guard let linked = try resolve(path: targetPath) else {
                        reply(nil, POSIXError(.EIO))
                        return
                    }
                    let newItemAttributes = try attributes(for: linked)
                    let directoryAttributes = try attributes(for: dir)
                    if let result = FSCreateSymlinkResult(
                        newItem: linked,
                        newItemName: name,
                        newItemAttributes: newItemAttributes,
                        directoryAttributes: directoryAttributes,
                        freeSpace: nil
                    ) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func readSymbolicLink(_ item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSReadSymlinkResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem, item.isSymbolicLink else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                do {
                    let path = try validatedBackingPath(for: item)
                    let size = try backend.stat(worldline: worldline, path: path).size
                    let data = try backend.read(worldline: worldline, path: path, offset: 0, length: Int(size))
                    guard let contents = String(data: data, encoding: .utf8) else {
                        reply(nil, POSIXError(.EINVAL))
                        return
                    }
                    let symlinkAttributes = try attributes(for: item)
                    if let result = FSReadSymlinkResult(
                        contents: FSFileName(string: contents),
                        symlinkAttributes: symlinkAttributes
                    ) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        // MARK: - Attributes

        func getAttributes(_ desiredAttributes: FSItem.GetAttributesRequest, of item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSGetAttributesResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                do {
                    // Fresh stat, not the item's lookup-time cache: this is the
                    // call FSKit uses for "current" attributes. Backend failure
                    // surfaces as an error instead of fabricated size-0 attrs.
                    let attributes = try freshAttributes(for: item)
                    if let result = FSGetAttributesResult(attributes: attributes) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func setAttributes(_ newAttributes: FSItem.SetAttributesRequest, on item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSSetAttributesResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                // AgentFS range writes preserve the tail, so O_TRUNC-style
                // resizing must be its own atomic engine transaction. POSIX
                // mode/uid/gid are stored in the same attrs namespace used by
                // the Linux FUSE projection.
                do {
                    let consumed = try applyPosixAttributes(
                        newAttributes,
                        to: item,
                        includeSize: true
                    )
                    newAttributes.consumedAttributes = newAttributes.consumedAttributes.union(consumed)
                    let path = try validatedBackingPath(for: item)
                    let resolved = try resolve(path: path) ?? item
                    let attributes = try freshAttributes(for: resolved)
                    if let result = FSSetAttributesResult(attributes: attributes, freeSpace: nil) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        /// Applies the POSIX metadata this projection can persist and
        /// returns the FSKit bits that were actually consumed. Each backend
        /// attribute update is atomic at the AgentFS journal layer; mode,
        /// uid, gid, and size are separate transactions because the CLI
        /// compatibility backend exposes single-key metadata updates.
        private func ensureMarker(for item: WorldlineItem) throws {
            guard item.usesSyntheticDirectoryID else { return }
            guard !item.path.isEmpty else { throw POSIXError(.ENOTSUP) }
            let path = try validatedBackingPath(for: item)
            if try resolve(path: path)?.usesSyntheticDirectoryID == true {
                try backend.createDirectory(worldline: worldline, path: path)
            }
            let marker = try backend.stat(worldline: worldline, path: path)
            guard marker.isDirectoryMarker else { throw POSIXError(.ENOTDIR) }
            itemCacheLock.lock()
            let old = item.fskitObjectID
            itemsByObjectID.removeValue(forKey: old)
            pathsByObjectID.removeValue(forKey: old)
            syntheticDirectoryIDsByPath.removeValue(forKey: path)
            item.adoptMarker(marker.objectID)
            itemsByObjectID[item.fskitObjectID] = item
            objectIDByPath[path] = item.fskitObjectID
            pathsByObjectID[item.fskitObjectID] = [path]
            itemCacheLock.unlock()
            invalidateEnumerationSnapshots()
        }

        private func applyPosixAttributes(
            _ request: FSItem.SetAttributesRequest,
            to item: WorldlineItem,
            includeSize: Bool
        ) throws -> FSItem.Attribute {
            var consumed: FSItem.Attribute = []
            if item.usesSyntheticDirectoryID {
                try ensureMarker(for: item)
            }
            if request.isValid(.mode) {
                let path = try validatedBackingPath(for: item)
                try backend.setAttribute(
                    worldline: worldline,
                    path: path,
                    key: PosixMetadata.modeAttributeKey,
                    value: PosixMetadata.encodeMode(request.mode)
                )
                consumed.insert(.mode)
            }
            if request.isValid(.uid) {
                let path = try validatedBackingPath(for: item)
                try backend.setAttribute(
                    worldline: worldline,
                    path: path,
                    key: PosixMetadata.uidAttributeKey,
                    value: String(request.uid)
                )
                consumed.insert(.uid)
            }
            if request.isValid(.gid) {
                let path = try validatedBackingPath(for: item)
                try backend.setAttribute(
                    worldline: worldline,
                    path: path,
                    key: PosixMetadata.gidAttributeKey,
                    value: String(request.gid)
                )
                consumed.insert(.gid)
            }
            // Size on a regular file is real truncation: a backend failure
            // throws out of `setAttributes` (never a false success), and
            // `.size` is reported consumed only after it lands. Size on a
            // directory/symlink is left unconsumed, which Apple's
            // setAttributes discussion sanctions for unsupported attributes.
            if includeSize, request.isValid(.size), item.itemType == .file {
                let path = try validatedBackingPath(for: item)
                try backend.truncate(
                    worldline: worldline,
                    path: path,
                    size: request.size
                )
                consumed.insert(.size)
                invalidateStatisticsCache()
            }
            func store(_ attribute: FSItem.Attribute, _ key: String, _ time: @autoclosure () -> timespec) throws {
                guard request.isValid(attribute) else { return }
                try backend.setAttribute(worldline: worldline, path: validatedBackingPath(for: item),
                                         key: "agentfs.posix." + key, value: ArchiveMetadata.encode(time()))
                consumed.insert(attribute)
            }
            try store(.accessTime, "atime", request.accessTime)
            try store(.modifyTime, "mtime", request.modifyTime)
            try store(.birthTime, "btime", request.birthTime)
            try store(.backupTime, "backup", request.backupTime)
            try store(.addedTime, "added", request.addedTime)
            if !consumed.isEmpty {
                invalidateEnumerationSnapshots()
            }
            return consumed
        }

        // MARK: - Extended attributes

        var xattrOperationsInhibited: Bool { false }

        func getXattr(named name: FSFileName, of item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSGetXattrResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem,
                    let xattrName = name.string,
                    let storageKey = PosixXattr.storageKey(forName: xattrName)
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                if item.usesSyntheticDirectoryID {
                    reply(nil, noAttributeError)
                    return
                }
                do {
                    let path = try validatedBackingPath(for: item)
                    let attrs = try backend.stat(worldline: worldline, path: path)
                    if xattrName == ArchiveMetadata.documentName {
                        let id = ArchiveMetadata.documentID(volume: identityNamespace, worldline: worldline, object: attrs.objectID)
                        guard let result = FSGetXattrResult(xattrValue: Data(id.utf8)) else { throw POSIXError(.EIO) }
                        reply(result, nil)
                        return
                    }
                    guard let encoded = attrs.attrs[storageKey], let value = PosixXattr.decode(encoded) else {
                        reply(nil, noAttributeError)
                        return
                    }
                    if let result = FSGetXattrResult(xattrValue: value) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func listXattrs(of item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSListXattrsResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                if item.usesSyntheticDirectoryID {
                    if let result = FSListXattrsResult(xattrNames: []) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                    return
                }
                do {
                    let path = try validatedBackingPath(for: item)
                    let attrs = try backend.stat(worldline: worldline, path: path)
                    let names = Set(attrs.attrs.keys.compactMap { PosixXattr.name(forStorageKey: $0) }).union([ArchiveMetadata.documentName]).sorted()
                        .map { FSFileName(string: $0) }
                    if let result = FSListXattrsResult(xattrNames: names) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func setXattr(named name: FSFileName, to value: Data?, on item: FSItem, policy: FSVolume.SetXattrPolicy, context: FSContext, replyHandler reply: @escaping @Sendable (FSSetXattrResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem,
                    let xattrName = name.string,
                    let storageKey = PosixXattr.storageKey(forName: xattrName)
                else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard xattrName != ArchiveMetadata.documentName else {
                    reply(nil, POSIXError(.EPERM))
                    return
                }
                do {
                    if item.usesSyntheticDirectoryID {
                        guard policy != .mustReplace, policy != .delete else {
                            reply(nil, noAttributeError)
                            return
                        }
                        guard value != nil else { throw POSIXError(.EINVAL) }
                        try ensureMarker(for: item)
                    }
                    var path = try validatedBackingPath(for: item)
                    let attrs = try backend.stat(worldline: worldline, path: path)
                    let exists = attrs.attrs[storageKey] != nil
                    if policy == .mustCreate && exists {
                        reply(nil, POSIXError(.EEXIST))
                        return
                    }
                    if (policy == .mustReplace || policy == .delete) && !exists {
                        reply(nil, noAttributeError)
                        return
                    }
                    if policy == .delete {
                        guard value == nil else {
                            reply(nil, POSIXError(.EINVAL))
                            return
                        }
                        path = try validatedBackingPath(for: item)
                        try backend.removeAttribute(worldline: worldline, path: path, key: storageKey)
                    } else {
                        guard let value else {
                            reply(nil, POSIXError(.EINVAL))
                            return
                        }
                        path = try validatedBackingPath(for: item)
                        try backend.setAttribute(
                            worldline: worldline,
                            path: path,
                            key: storageKey,
                            value: PosixXattr.encode(value)
                        )
                    }
                    invalidateStatisticsCache()
                    invalidateEnumerationSnapshots()
                    if let result = FSSetXattrResult(freeSpace: nil) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        // MARK: - Directory enumeration

        func enumerateDirectory(_ directory: FSItem, startingAt cookie: FSDirectoryCookie, verifier: FSDirectoryVerifier, attributes: FSItem.GetAttributesRequest?, packer: FSDirectoryEntryPacker, context: FSContext, replyHandler reply: @escaping @Sendable (FSEnumerateDirectoryResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let dir = directory as? WorldlineItem else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard dir.isDirectory else {
                    reply(nil, POSIXError(.ENOTDIR))
                    return
                }
                // Apple's discussion: pack `.`/`..` exactly when no attributes
                // were requested; never pack them when attributes were.
                let includeDotEntries = attributes == nil
                do {
                    let dirPath = try validatedBackingPath(for: dir)
                    let snapshot: DirectorySnapshot
                    if cookie == .initial {
                        snapshot = try makeSnapshot(for: dir, includeDotEntries: includeDotEntries)
                        storeSnapshot(snapshot)
                    } else if let cached = cachedSnapshot(verifier: verifier.rawValue, directoryPath: dirPath) {
                        // Same enumeration, later page: pack from the snapshot
                        // taken at the first page so indices cannot skew.
                        snapshot = cached
                    } else {
                        // Snapshot expired/evicted, or a mutation through this
                        // volume invalidated it. Rebuild once and compare
                        // versions: a changed directory means the cookie no
                        // longer resolves against the new snapshot.
                        let rebuilt = try makeSnapshot(for: dir, includeDotEntries: includeDotEntries)
                        if verifier != .initial, rebuilt.verifierValue != verifier.rawValue {
                            reply(nil, invalidDirectoryCookieError)
                            return
                        }
                        snapshot = rebuilt
                        storeSnapshot(snapshot)
                    }
                    guard let start = DirectoryEnumeration.startIndex(
                        cookieRawValue: cookie.rawValue,
                        isInitial: cookie == .initial,
                        snapshotCount: snapshot.entries.count
                    ) else {
                        reply(nil, invalidDirectoryCookieError)
                        return
                    }
                    let batchSize = 128
                    var packed = 0
                    var index = start
                    while index < snapshot.entries.count, packed < batchSize {
                        let entry = snapshot.entries[index]
                        let entryAttributes: FSItem.Attributes? = attributes == nil ? nil : makeAttributes(
                            for: entry.item,
                            size: entry.item.isDirectory ? 0 : entry.size,
                            posixAttrs: entry.attrs,
                            linkCount: entry.linkCount,
                            parentID: cachedParentID(for: entry.item.path)
                        )
                        guard packer.packEntry(
                            name: FSFileName(string: entry.name),
                            itemType: entry.item.itemType,
                            itemID: FSItem.Identifier(entry.item.fskitObjectID),
                            nextCookie: FSDirectoryCookie(UInt64(index + 1)),
                            attributes: entryAttributes
                        ) else { break }
                        packed += 1
                        index += 1
                    }
                    // `verifier:` takes a UInt64 (Apple declaration), never the
                    // FSDirectoryVerifier struct, and never the echoed input:
                    // the snapshot's nonzero content-hash version goes back.
                    if let result = FSEnumerateDirectoryResult(verifier: snapshot.verifierValue) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    // Backend failure surfaces as an error; it must never
                    // masquerade as a successfully empty directory.
                    reply(nil, kernelError(error))
                }
            })
        }

        /// Apple's `enumerateDirectory` discussion requires an
        /// `NSPOSIXErrorDomain` error whose code is FSKit's
        /// `invalidDirectoryCookie` value. That is intentionally not a
        /// `POSIXErrorCode` case, so construct the NSError directly.
        /// Darwin's xattr miss errno. `ENODATA` is the Linux spelling;
        /// macOS uses the non-POSIX `ENOATTR` value, so construct the
        /// POSIX-domain NSError directly instead of relying on a Swift
        /// POSIXErrorCode case.
        private var noAttributeError: Error {
            NSError(domain: NSPOSIXErrorDomain, code: Int(ENOATTR))
        }

        /// Maps storage-layer failures into kernel-appropriate POSIX errors.
        /// Backend diagnostics remain important in logs, but FSKit clients
        /// should receive conventional errno-domain failures rather than the
        /// projection's internal custom error type.
        private func kernelError(_ error: Error) -> Error {
            guard let backendError = error as? WorldlineBackendError else { return error }
            switch backendError {
            case .alreadyExists:
                return POSIXError(.EEXIST)
            case .worldlineNotFound, .fileNotFound:
                return POSIXError(.ENOENT)
            case .invalidPath:
                return POSIXError(.EINVAL)
            case .backendUnavailable, .corruptResponse:
                return POSIXError(.EIO)
            }
        }

        private var invalidDirectoryCookieError: Error {
            NSError(
                domain: NSPOSIXErrorDomain,
                code: FSError.Code.invalidDirectoryCookie.rawValue
            )
        }

        private func makeSnapshot(for dir: WorldlineItem, includeDotEntries: Bool) throws -> DirectorySnapshot {
            var generation = currentEnumerationGeneration()
            var children: [WorldlineItem] = []
            // Mutations through this volume bump the generation. Retry long
            // enough for a concurrent mutation to finish, but do not let a
            // continuously mutating directory starve the enumeration callback.
            var attempts = 0
            while true {
                children = try listedChildren(of: dir.path)
                let after = currentEnumerationGeneration()
                if after == generation {
                    break
                }
                attempts += 1
                if attempts >= 8 {
                    throw POSIXError(.EIO)
                }
                generation = after
            }
            var entries: [EnumerationEntry] = children.map { child in
                EnumerationEntry(
                    name: WorldlinePath.lastComponent(of: child.path),
                    item: child,
                    size: child.cachedSize ?? 0,
                    attrs: child.cachedAttrs ?? [:],
                    linkCount: child.cachedLinkCount ?? (child.isDirectory ? 2 : 1)
                )
            }
            if includeDotEntries {
                let subdirCount = children.filter(\.isDirectory).count
                let dot = EnumerationEntry(
                    name: ".",
                    item: dir,
                    size: 0,
                    attrs: dir.cachedAttrs ?? [:],
                    linkCount: UInt32(clamping: subdirCount + 2)
                )
                let parentPath = WorldlinePath.parent(of: dir.path)
                let parentItem: WorldlineItem
                if parentPath == dir.path {
                    parentItem = dir
                } else if let resolved = try resolve(path: parentPath) {
                    parentItem = resolved
                } else {
                    parentItem = WorldlineItem(
                        path: parentPath, isDirectory: true,
                        objectID: syntheticDirectoryObjectID(for: parentPath),
                        cachedSize: 0, cachedAttrs: [:], cachedLinkCount: 2,
                        usesSyntheticDirectoryID: true)
                }
                let dotDot = EnumerationEntry(
                    name: "..",
                    item: parentItem,
                    size: 0,
                    attrs: parentItem.cachedAttrs ?? [:],
                    // Parent link count is the conventional minimum unless
                    // the parent item arrived with a snapshot count.
                    linkCount: parentItem.cachedLinkCount ?? 2
                )
                entries = [dot, dotDot] + entries
            }
            let hashEntries = entries.map { entry in
                DirectoryEnumeration.Entry(
                    name: entry.name,
                    path: entry.item.path,
                    objectID: entry.item.objectID,
                    size: entry.item.isDirectory ? 0 : entry.size,
                    modifiedTx: entry.item.cachedModifiedTx ?? 0,
                    attrs: entry.attrs
                )
            }
            let value = DirectoryEnumeration.verifier(
                directoryPath: dir.path,
                generation: generation,
                entries: hashEntries
            )
            return DirectorySnapshot(
                directoryPath: dir.path, entries: entries,
                verifierValue: value, generation: generation)
        }

        private func currentEnumerationGeneration() -> UInt64 {
            enumerationLock.lock()
            defer { enumerationLock.unlock() }
            return enumerationGeneration
        }

        private func storeSnapshot(_ snapshot: DirectorySnapshot) {
            enumerationLock.lock()
            defer { enumerationLock.unlock() }
            guard snapshot.generation == enumerationGeneration else { return }
            if enumerationSnapshots[snapshot.verifierValue] == nil, enumerationSnapshots.count >= 32 {
                enumerationSnapshots.removeAll()
            }
            enumerationSnapshots[snapshot.verifierValue] = snapshot
        }

        private func cachedSnapshot(verifier rawValue: UInt64, directoryPath: String) -> DirectorySnapshot? {
            enumerationLock.lock()
            defer { enumerationLock.unlock() }
            guard let snapshot = enumerationSnapshots[rawValue],
                snapshot.directoryPath == directoryPath
            else { return nil }
            return snapshot
        }

        /// Bumps the enumeration generation and drops every cached
        /// snapshot. Called after any successful mutation through this
        /// volume, so in-flight enumerations see a changed verifier (or
        /// an invalid-cookie error on their next page) instead of skewed
        /// indices into a mutated directory.
        private func invalidateEnumerationSnapshots() {
            enumerationLock.lock()
            defer { enumerationLock.unlock() }
            enumerationGeneration &+= 1
            if enumerationGeneration == 0 {
                enumerationGeneration = 1
            }
            enumerationSnapshots.removeAll()
        }

        // MARK: - Read/write

        func read(from item: FSItem, at offset: off_t, length: Int, into buffer: FSMutableFileDataBuffer, replyHandler reply: @escaping @Sendable (FSReadFileResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem, offset >= 0, length >= 0 else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard !item.isDirectory else {
                    reply(nil, POSIXError(.EISDIR))
                    return
                }
                guard item.itemType == .file else {
                    reply(nil, POSIXError(.ENXIO))
                    return
                }
                do {
                    let path = try validatedBackingPath(for: item)
                    let data = try backend.read(
                        worldline: worldline, path: path,
                        offset: UInt64(offset), length: length)
                    var readLength = 0
                    buffer.withUnsafeMutableBytes { raw in
                        // Defensive bound: never copy more than the FSKit
                        // buffer holds, whatever the backend returned.
                        let destination = raw.bindMemory(to: UInt8.self)
                        let count = min(data.count, destination.count)
                        if count > 0 {
                            data.prefix(count).copyBytes(to: destination)
                        }
                        readLength = count
                    }
                    let itemAttributes = try attributes(for: item)
                    if let result = FSReadFileResult(bytesRead: readLength, itemAttributes: itemAttributes) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
        }

        func write(contents: Data, to item: FSItem, at offset: off_t, replyHandler reply: @escaping @Sendable (FSWriteFileResult?, (any Error)?) -> Void) {
            operations.async(execute: DispatchWorkItem { [self] in
                guard let item = item as? WorldlineItem, offset >= 0 else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                guard !item.isDirectory else {
                    reply(nil, POSIXError(.EISDIR))
                    return
                }
                guard item.itemType == .file else {
                    reply(nil, POSIXError(.ENXIO))
                    return
                }
                do {
                    let path = try validatedBackingPath(for: item)
                    try backend.write(worldline: worldline, path: path,
                                      offset: UInt64(offset), data: contents)
                    invalidateStatisticsCache()
                    invalidateEnumerationSnapshots()
                    let resolved = try resolve(path: path) ?? item
                    let itemAttributes = try attributes(for: resolved)
                    if let result = FSWriteFileResult(bytesWritten: contents.count, itemAttributes: itemAttributes, freeSpace: nil) {
                        reply(result, nil)
                    } else {
                        reply(nil, POSIXError(.EIO))
                    }
                } catch {
                    reply(nil, kernelError(error))
                }
            })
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

        /// Best-effort validation that a namespace path still denotes the
        /// stable object backing this kernel item. AgentFS has no
        /// object-addressed read/write verb, so this cannot close the tiny
        /// race where another client replaces the path after validation but
        /// before the subsequent backend mutation. It does prevent the much
        /// more common stale-vnode case: an unlinked/replaced path being
        /// reused for a new object while an old FSKit item is still open.
        /// When another hard-link path for the same object survives, the
        /// item is retargeted to that live link; otherwise the operation
        /// fails ENOENT instead of corrupting the replacement object.
        private func validatedBackingPath(for item: WorldlineItem) throws -> String {
            if item.path.isEmpty {
                return item.path
            }
            if item.usesSyntheticDirectoryID {
                // Implicit directories have no backing object number to
                // compare. Validate only that the path is still a directory;
                // an externally recreated directory at the same path is
                // indistinguishable without persistent backend object IDs.
                guard item.isDirectory,
                    let resolved = try resolve(path: item.path),
                    resolved.isDirectory
                else {
                    throw POSIXError(.ENOENT)
                }
                return item.path
            }

            itemCacheLock.lock()
            var candidates = pathsByObjectID[item.fskitObjectID] ?? []
            candidates.insert(item.path)
            itemCacheLock.unlock()

            for path in candidates.sorted() {
                do {
                    let stat = try backend.stat(worldline: worldline, path: path)
                    if stat.objectID == item.objectID {
                        noteLiveBackingPath(path, for: item)
                        return path
                    }
                    forgetCachedPathIfCurrent(path, objectID: item.fskitObjectID)
                } catch let error as WorldlineBackendError {
                    guard case .fileNotFound = error else { throw error }
                    forgetCachedPathIfCurrent(path, objectID: item.fskitObjectID)
                }
            }

            // Another client may have renamed the object or preserved it
            // through a hard link this mount has not looked up yet. Recover
            // that live path with one full-worldline scan before declaring
            // the vnode unlinked. This slow path runs only after every
            // cached path was missing or rebound to another object.
            guard let live = try backend.paths(worldline: worldline, objectID: item.objectID).first else {
                throw POSIXError(.ENOENT)
            }
            noteLiveBackingPath(live, for: item)
            return live
        }

        /// Records a verified live namespace path for a stable item. Cache
        /// keys are FSKit object numbers, while `item.objectID` is the raw
        /// AgentFS object number; keep that distinction explicit here.
        private func noteLiveBackingPath(_ path: String, for item: WorldlineItem) {
            itemCacheLock.lock()
            let objectID = item.fskitObjectID
            if let previous = objectIDByPath[path], previous != objectID {
                pathsByObjectID[previous]?.remove(path)
            }
            objectIDByPath[path] = objectID
            pathsByObjectID[objectID, default: []].insert(path)
            if item.path != path {
                item.updatePath(path)
            }
            itemCacheLock.unlock()
        }

        /// Forgets a cached hard-link path only if it still denotes the
        /// object being validated. Paths rebound to a newer object belong
        /// to that newer object and must not be evicted here.
        private func forgetCachedPathIfCurrent(_ path: String, objectID: UInt64) {
            itemCacheLock.lock()
            if objectIDByPath[path] == objectID {
                removeCachedPathLocked(path)
            }
            itemCacheLock.unlock()
        }

        /// Returns the stable FSItem instance for an object number, adding
        /// the newly observed path to that object's hard-link path set. If
        /// two hard links resolve to the same AgentFS object, both lookups
        /// intentionally return the same kernel item; namespace operations
        /// still use the parent-plus-name path supplied by FSKit.
        private func internedItem(_ item: WorldlineItem) -> WorldlineItem {
            itemCacheLock.lock()
            defer { itemCacheLock.unlock() }
            let objectID = item.fskitObjectID
            if let existing = itemsByObjectID[objectID],
                existing.isDirectory == item.isDirectory,
                existing.isSymbolicLink == item.isSymbolicLink
            {
                existing.updateSnapshot(
                    size: item.cachedSize,
                    attrs: item.cachedAttrs,
                    modifiedTx: item.cachedModifiedTx,
                    linkCount: item.cachedLinkCount)
                objectIDByPath[item.path] = objectID
                pathsByObjectID[objectID, default: []].insert(item.path)
                if let paths = pathsByObjectID[objectID],
                    !paths.contains(existing.path),
                    let livePath = paths.first
                {
                    existing.updatePath(livePath)
                }
                return existing
            }
            if let previous = objectIDByPath[item.path], previous != objectID {
                pathsByObjectID[previous]?.remove(item.path)
            }
            objectIDByPath[item.path] = objectID
            pathsByObjectID[objectID, default: []].insert(item.path)
            itemsByObjectID[objectID] = item
            return item
        }

        /// Session-stable ID for an implicit directory. Unlike the old
        /// path hash, this survives renames and is not reused after the
        /// directory is removed, avoiding collisions with a still-live
        /// kernel vnode for a deleted directory at the same path.
        private func syntheticDirectoryObjectID(for path: String) -> UInt64 {
            itemCacheLock.lock()
            defer { itemCacheLock.unlock() }
            if let existing = syntheticDirectoryIDsByPath[path] {
                return existing
            }
            let objectID = nextSyntheticDirectoryID
            nextSyntheticDirectoryID &+= 1
            if nextSyntheticDirectoryID == 0 {
                nextSyntheticDirectoryID = 1 << 63
            }
            syntheticDirectoryIDsByPath[path] = objectID
            return objectID
        }

        /// Removes one namespace path from the identity index. The item
        /// object itself stays cached until FSKit reclaims it: an open or
        /// hard-linked vnode can outlive this individual directory entry.
        /// Must be called with `itemCacheLock` held.
        private func removeCachedPathLocked(_ path: String) {
            guard let objectID = objectIDByPath.removeValue(forKey: path) else { return }
            pathsByObjectID[objectID]?.remove(path)
            guard let item = itemsByObjectID[objectID], item.path == path else { return }
            if let alternate = pathsByObjectID[objectID]?.first {
                item.updatePath(alternate)
            }
        }

        /// Drops cache path entries for a removed file or directory tree.
        /// Item objects remain reclaim-owned; only namespace knowledge is
        /// forgotten, so a still-live hard link can adopt another path.
        private func evictCachedTree(at path: String) {
            itemCacheLock.lock()
            let prefix = path + "/"
            let paths = objectIDByPath.keys.filter { $0 == path || $0.hasPrefix(prefix) }
            for cachedPath in paths {
                removeCachedPathLocked(cachedPath)
            }
            for syntheticPath in syntheticDirectoryIDsByPath.keys.filter({ $0 == path || $0.hasPrefix(prefix) }) {
                syntheticDirectoryIDsByPath.removeValue(forKey: syntheticPath)
            }
            itemCacheLock.unlock()
        }

        /// Moves every cached path in a renamed directory tree while
        /// preserving object identity. Renaming a file moves just its one
        /// entry; renaming a directory rewrites descendant keys using the
        /// same atomic prefix transformation as the backend.
        private func moveCachedTree(from source: String, to destination: String) {
            itemCacheLock.lock()
            let prefix = source + "/"
            let moves: [(old: String, new: String)] = objectIDByPath.keys.compactMap { path in
                if path == source { return (path, destination) }
                if path.hasPrefix(prefix) {
                    return (path, destination + "/" + String(path.dropFirst(prefix.count)))
                }
                return nil
            }
            for move in moves {
                guard let objectID = objectIDByPath.removeValue(forKey: move.old) else { continue }
                objectIDByPath[move.new] = objectID
                pathsByObjectID[objectID]?.remove(move.old)
                pathsByObjectID[objectID, default: []].insert(move.new)
                if let item = itemsByObjectID[objectID], item.path == move.old {
                    item.updatePath(move.new)
                }
            }
            let syntheticMoves: [(old: String, new: String)] = syntheticDirectoryIDsByPath.keys.compactMap { path in
                if path == source { return (path, destination) }
                if path.hasPrefix(prefix) {
                    return (path, destination + "/" + String(path.dropFirst(prefix.count)))
                }
                return nil
            }
            for move in syntheticMoves {
                guard let objectID = syntheticDirectoryIDsByPath.removeValue(forKey: move.old) else { continue }
                syntheticDirectoryIDsByPath[move.new] = objectID
            }
            itemCacheLock.unlock()
        }

        private func rootItem() -> WorldlineItem {
            internedItem(WorldlineItem(
                path: WorldlinePath.root, isDirectory: true,
                objectID: FSItem.Identifier.rootDirectory.rawValue,
                cachedSize: 0, cachedAttrs: [:], usesSyntheticDirectoryID: true))
        }

        /// Resolves a normalized path to a file or synthesized directory,
        /// `nil` when a successful listing proves neither exists, and
        /// throws when the backend itself fails. The backends classify the
        /// Rust engine's stable file-not-found diagnostic; that proven miss
        /// still falls through to the implicit-directory probe, while any
        /// other backend failure propagates instead of becoming ENOENT.
        private func resolve(path: String) throws -> WorldlineItem? {
            if path.isEmpty {
                return rootItem()
            }
            if WorldlinePath.isInternal(path) {
                return nil
            }
            do {
                let attrs = try backend.stat(worldline: worldline, path: path)
                // Explicit directory markers (created by either POSIX
                // projection) are real AgentFS objects of size 0. Without this
                // check they resolve as empty files: Finder cannot open
                // them as folders and enumeration treats them as files.
                if attrs.isDirectoryMarker {
                    return internedItem(WorldlineItem(
                        path: path, isDirectory: true, objectID: attrs.objectID,
                        cachedSize: 0, cachedAttrs: attrs.attrs,
                        cachedModifiedTx: attrs.modifiedTx))
                }
                return internedItem(WorldlineItem(
                    path: path,
                    isDirectory: false,
                    objectID: attrs.objectID,
                    isSymbolicLink: attrs.isSymlink,
                    cachedSize: attrs.size,
                    cachedAttrs: attrs.attrs,
                    cachedModifiedTx: attrs.modifiedTx
                ))
            } catch let error as WorldlineBackendError {
                guard case .fileNotFound = error else { throw error }
                let prefix = path + "/"
                let entries = try backend.list(worldline: worldline, prefix: prefix)
                if entries.contains(where: { $0.path.hasPrefix(prefix) }) {
                    return internedItem(WorldlineItem(
                        path: path, isDirectory: true,
                        objectID: syntheticDirectoryObjectID(for: path),
                        cachedSize: 0, cachedAttrs: [:], usesSyntheticDirectoryID: true))
                }
                return nil
            }
        }

        /// Immediate children of a directory from one backend `list`,
        /// each carrying the size/attrs/link count captured during that
        /// same listing. Link counts are derived from the listing itself
        /// (subdirectory sets for directories, same-object counts for
        /// files) — no per-child backend calls and no recursive scans.
        /// Throws on backend failure; never fabricates an empty directory.
        private func listedChildren(of directoryPath: String) throws -> [WorldlineItem] {
            let entries = try backend.list(worldline: worldline, prefix: directoryPath)
            let prefix = directoryPath.isEmpty ? "" : directoryPath + "/"
            // Same-object hard-link counts over the subtree listing.
            var objectCounts: [UInt64: Int] = [:]
            for entry in entries where !entry.isDirectoryMarker && !WorldlinePath.isInternal(entry.path) {
                objectCounts[entry.objectID, default: 0] += 1
            }
            // Classify exact files/markers and every path prefix with
            // descendants before deriving directory link counts. AgentFS's
            // flat keys permit a file and children at the same prefix; the
            // projection resolves that collision as a file, so such a
            // component must not be counted as a subdirectory.
            var exactFilePaths = Set<String>()
            var exactMarkerPaths = Set<String>()
            var descendantDirectoryPaths = Set<String>()
            for entry in entries where !WorldlinePath.isInternal(entry.path) {
                if entry.isDirectoryMarker {
                    exactMarkerPaths.insert(entry.path)
                } else {
                    exactFilePaths.insert(entry.path)
                }
                let parts = entry.path.split(separator: "/", omittingEmptySubsequences: true)
                guard parts.count > 1 else { continue }
                var current = ""
                for part in parts.dropLast() {
                    current = current.isEmpty ? String(part) : current + "/" + String(part)
                    descendantDirectoryPaths.insert(current)
                }
            }
            // Immediate-subdirectory sets, for directory link counts.
            var subdirectories: [String: Set<String>] = [:]
            for entry in entries where entry.path.hasPrefix(prefix) {
                let remainder = String(entry.path.dropFirst(prefix.count))
                guard !remainder.isEmpty, !WorldlinePath.isInternal(entry.path),
                    let slash = remainder.firstIndex(of: "/")
                else { continue }
                let dirPath = prefix + String(remainder[..<slash])
                let rest = remainder[remainder.index(after: slash)...]
                let subComponent = String(rest.prefix { $0 != "/" })
                // A deeper slash proves the component is an intermediate
                // directory; an exact marker proves it directly. A plain
                // file at `dir/file` must not inflate `dir`'s link count.
                let subdirectoryPath = dirPath + "/" + subComponent
                if !exactFilePaths.contains(subdirectoryPath),
                    exactMarkerPaths.contains(subdirectoryPath) || descendantDirectoryPaths.contains(subdirectoryPath)
                {
                    subdirectories[dirPath, default: []].insert(subdirectoryPath)
                }
            }
            func directoryLinkCount(for path: String) -> UInt32 {
                UInt32(clamping: (subdirectories[path]?.count ?? 0) + 2)
            }
            var files: [String: WorldlineItem] = [:]
            var directories: [String: WorldlineItem] = [:]
            for entry in entries where entry.path.hasPrefix(prefix) {
                let remainder = String(entry.path.dropFirst(prefix.count))
                guard !remainder.isEmpty, !WorldlinePath.isInternal(entry.path) else { continue }
                if let slash = remainder.firstIndex(of: "/") {
                    let dirPath = prefix + String(remainder[..<slash])
                    // Never overwrite an existing entry here: an explicit
                    // marker for the same directory (handled below) must
                    // win over this synthesized implicit one, whichever
                    // order the backend lists them in, so the directory
                    // keeps the marker's real object ID.
                    if directories[dirPath] == nil {
                        directories[dirPath] = WorldlineItem(
                            path: dirPath, isDirectory: true,
                            objectID: syntheticDirectoryObjectID(for: dirPath),
                            cachedSize: 0, cachedAttrs: [:],
                            cachedLinkCount: directoryLinkCount(for: dirPath),
                            usesSyntheticDirectoryID: true)
                    }
                } else if entry.isDirectoryMarker {
                    directories[entry.path] = WorldlineItem(
                        path: entry.path, isDirectory: true, objectID: entry.objectID,
                        cachedSize: 0, cachedAttrs: entry.attrs,
                        cachedModifiedTx: entry.modifiedTx,
                        cachedLinkCount: directoryLinkCount(for: entry.path))
                } else {
                    let linkCount: UInt32 = entry.isSymlink
                        ? 1
                        : UInt32(clamping: max(objectCounts[entry.objectID] ?? 1, 1))
                    files[entry.path] = WorldlineItem(
                        path: entry.path,
                        isDirectory: false,
                        objectID: entry.objectID,
                        isSymbolicLink: entry.isSymlink,
                        cachedSize: entry.size,
                        cachedAttrs: entry.attrs,
                        cachedModifiedTx: entry.modifiedTx,
                        cachedLinkCount: linkCount)
                }
            }
            // AgentFS flat keys can hold both `a` (a file) and `a/b`
            // (making `a` an implicit directory). `resolve` prefers the
            // file, so enumeration must not emit the name twice.
            for path in files.keys {
                directories.removeValue(forKey: path)
            }
            let all = Array(files.values) + Array(directories.values)
            return all.sorted { WorldlinePath.lastComponent(of: $0.path) < WorldlinePath.lastComponent(of: $1.path) }
        }

        private func makeAttributes(
            for item: WorldlineItem,
            size: UInt64,
            posixAttrs: [String: String],
            linkCount: UInt32,
            parentID: UInt64? = nil
        ) -> FSItem.Attributes {
            let attributes = FSItem.Attributes()
            item.fillAttributes(
                attributes,
                size: size,
                linkCount: linkCount,
                posixAttrs: posixAttrs,
                parentID: parentID
            )
            return attributes
        }

        /// Best-effort parent object number from the identity cache. The
        /// parent directory is normally already interned because FSKit had
        /// to look it up before resolving the child; when it is not, the
        /// attribute is left at FSKit's default instead of fabricating a
        /// potentially wrong explicit/implicit directory ID.
        private func cachedParentID(for path: String) -> UInt64? {
            if path.isEmpty {
                return FSItem.Identifier.parentOfRoot.rawValue
            }
            let parentPath = WorldlinePath.parent(of: path)
            if parentPath.isEmpty {
                return FSItem.Identifier.rootDirectory.rawValue
            }
            itemCacheLock.lock()
            defer { itemCacheLock.unlock() }
            return objectIDByPath[parentPath]
        }

        /// Attributes for reply construction: prefers the size/attrs the
        /// item was resolved or listed with (no extra backend call), and
        /// stats on demand otherwise. Throws on backend failure — a failed
        /// stat must never degrade to fabricated size-0 attributes.
        private func attributes(for item: WorldlineItem) throws -> FSItem.Attributes {
            if let cachedSize = item.cachedSize, let cachedAttrs = item.cachedAttrs {
                return makeAttributes(
                    for: item,
                    size: item.isDirectory ? 0 : cachedSize,
                    posixAttrs: cachedAttrs,
                    linkCount: try linkCountValue(for: item),
                    parentID: cachedParentID(for: item.path)
                )
            }
            let path = try validatedBackingPath(for: item)
            let stat = try backend.stat(worldline: worldline, path: path)
            return makeAttributes(
                for: item,
                size: item.isDirectory ? 0 : stat.size,
                posixAttrs: stat.attrs,
                linkCount: try linkCountValue(for: item),
                parentID: cachedParentID(for: item.path)
            )
        }

        /// Current attributes for `getAttributes`: fresh stat (except the
        /// root and proven implicit directories, which have no object to
        /// stat). Proven misses surface ENOENT; other backend failures
        /// propagate instead of becoming size-0 attributes for a live path.
        private func freshAttributes(for item: WorldlineItem) throws -> FSItem.Attributes {
            if item.path.isEmpty {
                return try attributes(for: item)
            }
            do {
                let path = try validatedBackingPath(for: item)
                let stat = try backend.stat(worldline: worldline, path: path)
                return makeAttributes(
                    for: item,
                    size: item.isDirectory ? 0 : stat.size,
                    posixAttrs: stat.attrs,
                    linkCount: try freshLinkCountValue(for: item),
                    parentID: cachedParentID(for: item.path)
                )
            } catch let error as WorldlineBackendError {
                guard case .fileNotFound = error else { throw error }
                guard item.isDirectory else { throw POSIXError(.ENOENT) }
                let prefix = item.path + "/"
                let entries = try backend.list(worldline: worldline, prefix: prefix)
                guard entries.contains(where: { $0.path.hasPrefix(prefix) }) else {
                    throw POSIXError(.ENOENT)
                }
                return makeAttributes(
                    for: item,
                    size: 0,
                    posixAttrs: item.cachedAttrs ?? [:],
                    linkCount: try freshLinkCountValue(for: item),
                    parentID: cachedParentID(for: item.path)
                )
            }
        }

        /// Worldline-wide link count for a fresh `getAttributes` reply.
        /// Unlike snapshot packing, this intentionally ignores a cached
        /// subtree-local count captured during enumeration.
        private func freshLinkCountValue(for item: WorldlineItem) throws -> UInt32 {
            if item.isSymbolicLink { return 1 }
            if item.isDirectory {
                let path = try validatedBackingPath(for: item)
                let subdirectories = try listedChildren(of: path).filter(\.isDirectory).count
                return UInt32(clamping: subdirectories + 2)
            }
            guard item.objectID != 0 else { return 1 }
            let entries = try backend.list(worldline: worldline, prefix: "")
            let count = entries.filter {
                !$0.isDirectoryMarker && !WorldlinePath.isInternal($0.path) && $0.objectID == item.objectID
            }.count
            return UInt32(clamping: max(count, 1))
        }

        /// POSIX link count matching the Linux FUSE projection: directories
        /// are `2 + immediate subdirectory count`, symlinks are 1, and files
        /// sharing one AgentFS object ID are hard links. Uses the count
        /// captured during listing when present; otherwise computes it
        /// with one backend call, throwing on backend failure.
        private func linkCountValue(for item: WorldlineItem) throws -> UInt32 {
            if let cachedLinkCount = item.cachedLinkCount {
                return cachedLinkCount
            }
            if item.isSymbolicLink { return 1 }
            if item.isDirectory {
                let path = try validatedBackingPath(for: item)
                let subdirectories = try listedChildren(of: path).filter(\.isDirectory).count
                return UInt32(clamping: subdirectories + 2)
            }
            guard item.objectID != 0 else { return 1 }
            let entries = try backend.list(worldline: worldline, prefix: "")
            let count = entries.filter {
                !$0.isDirectoryMarker && !WorldlinePath.isInternal($0.path) && $0.objectID == item.objectID
            }.count
            return UInt32(clamping: max(count, 1))
        }

        private func invalidateStatisticsCache() {
            statsCacheLock.lock()
            cachedStatisticsAt = .distantPast
            statsCacheLock.unlock()
        }
    }

#endif
