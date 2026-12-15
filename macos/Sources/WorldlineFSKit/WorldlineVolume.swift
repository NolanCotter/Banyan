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
    /// Deliberate limitations of the CLI-backed build (the storage seam
    /// is `WorldlineBackend`; an in-process backend can lift them):
    /// - No directory creation, rename, symlinks, hard links, or xattrs:
    ///   the `afs` CLI exposes no such verbs (verified in
    ///   `src/bin/afs.rs`), and AgentFS directories are implicit path
    ///   prefixes, so those operations reply `ENOTSUP`. Explicit
    ///   directory-marker objects created by the Linux FUSE mount are
    ///   recognized as directories on the read/remove side (see
    ///   `PosixObjectMarker` in WorldlineCore); creating one from macOS
    ///   still needs marker-attribute write support in the backend.
    /// - Writes use one engine range transaction per callback.
    final class WorldlineVolume: FSVolume, FSVolume.Handler, FSVolume.ReadWriteHandler {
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

        var maximumLinkCount: Int { 1 }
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
            capabilities.supportsSymbolicLinks = false
            capabilities.supportsHardLinks = false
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
            switch type {
            case .file:
                do {
                    // A lookup failure must not be treated as permission to overwrite.
                    let entries = try backend.list(worldline: worldline, prefix: child)
                    if entries.contains(where: { $0.path.hasPrefix(child + "/") || ($0.path == child && $0.isDirectoryMarker) }) {
                        reply(nil, POSIXError(.EISDIR))
                        return
                    }
                    if entries.contains(where: { $0.path == child }) {
                        reply(nil, POSIXError(.EEXIST))
                        return
                    }
                    try backend.put(worldline: worldline, path: child, data: Data())
                    let item = WorldlineItem(path: child, isDirectory: false, objectID: 0)
                    // Re-stat so the returned item carries the real object ID.
                    let resolved = resolve(path: child) ?? item
                    reply(
                        FSCreateItemResult(
                            newItem: resolved,
                            newItemName: name,
                            newItemAttributes: attributes(for: resolved),
                            directoryAttributes: attributes(for: dir),
                            freeSpace: nil
                        ), nil)
                } catch {
                    reply(nil, error)
                }
            default:
                // Directories are implicit prefixes in AgentFS and the
                // CLI has no mkdir verb; see file header.
                reply(nil, POSIXError(.ENOTSUP))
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
            // The CLI backend has no rename verb and a read-copy-delete
            // composition would not be atomic; see file header.
            reply(nil, POSIXError(.ENOTSUP))
        }

        func createLink(to item: FSItem, named name: FSFileName, in directory: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateLinkResult?, (any Error)?) -> Void) {
            reply(nil, POSIXError(.ENOTSUP))
        }

        func createSymbolicLink(named name: FSFileName, in directory: FSItem, attributes newAttributes: FSItem.SetAttributesRequest, linkContents: FSFileName, context: FSContext, replyHandler reply: @escaping @Sendable (FSCreateSymlinkResult?, (any Error)?) -> Void) {
            reply(nil, POSIXError(.ENOTSUP))
        }

        func readSymbolicLink(_ item: FSItem, context: FSContext, replyHandler reply: @escaping @Sendable (FSReadSymlinkResult?, (any Error)?) -> Void) {
            reply(nil, POSIXError(.ENOTSUP))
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
            // No attribute is consumed: the CLI backend exposes no
            // chmod/truncate-at verb. Truncation arrives via write at
            // EOF semantics in the in-process backend (README).
            reply(FSSetAttributesResult(attributes: attributes(for: item), freeSpace: nil), nil)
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
                // Explicit directory markers (created by the Linux FUSE
                // mount) are real AgentFS objects of size 0. Without this
                // check they resolve as empty files: Finder cannot open
                // them as folders and enumeration treats them as files.
                if attrs.isDirectoryMarker {
                    return WorldlineItem(path: path, isDirectory: true, objectID: attrs.objectID)
                }
                return WorldlineItem(path: path, isDirectory: false, objectID: attrs.objectID)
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
                        path: entry.path, isDirectory: false, objectID: entry.objectID)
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
            if !item.isDirectory, let attrs = try? backend.stat(worldline: worldline, path: item.path) {
                size = attrs.size
            }
            item.fillAttributes(attributes, size: size)
            return attributes
        }

        private func invalidateStatisticsCache() {
            statsCacheLock.lock()
            cachedStatistics = nil
            cachedStatisticsAt = .distantPast
            statsCacheLock.unlock()
        }
    }

#endif
