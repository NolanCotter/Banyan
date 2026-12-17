#if canImport(FSKit)
    import CryptoKit
    import Foundation
    import FSKit
    import WorldlineCore

    /// FSKit app-extension entry point.
    ///
    /// `UnaryFileSystemExtension` requires an associated `FileSystem`
    /// type (`FSUnaryFileSystem` + `FSUnaryFileSystemOperations`, per
    /// Apple documentation fetched 2026-12-14) returned from the
    /// `fileSystem` property. NOT type-checked against a macOS SDK;
    /// see README.md.
    @main
    struct WorldlineFSKitExtension: UnaryFileSystemExtension {
        typealias FileSystem = WorldlineFileSystem

        var fileSystem = WorldlineFileSystem()
    }

    /// Unary (one resource → one volume) file system.
    ///
    /// Resource contract: an `FSPathURLResource` whose URL is the
    /// Banyan volume directory (security-scoped when delivered by the
    /// companion app). Module options select the projection:
    /// `worldline=<name>` (default `main`), `broker=<engine.sock>` for a
    /// brokered worldlined backend, or `banyan=<path-to-banyan-binary>` for the
    /// process-spawning development backend. When the volume is a Banyan
    /// `volume` child and the parent `engine.sock` exists, the broker is
    /// selected automatically. The mounted Finder drive uses the name
    /// returned by `WorldlineVolumeName`.
    final class WorldlineFileSystem: FSUnaryFileSystem, FSUnaryFileSystemOperations {
        private let resources = DispatchQueue(label: "org.banyan.worldline.resources")
        private let resourceLock = NSLock()
        private var loadedResource: FSPathURLResource?
        private var loadInProgress = false

        /// Probe and load must present the same container/volume UUID for a
        /// resource, and distinct volume directories must not share one
        /// constant identity. SHA-256 gives a deterministic per-path UUID
        /// without persisting any extra state.
        private static func canonicalResourcePath(_ url: URL) -> String {
            url.resolvingSymlinksInPath().standardizedFileURL.path
        }

        private static func stableVolumeUUID(for url: URL) -> UUID {
            let key = "banyan-volume://" + canonicalResourcePath(url)
            let digest = SHA256.hash(data: Data(key.utf8))
            let bytes = Array(digest.prefix(16))
            return UUID(uuid: (
                bytes[0], bytes[1], bytes[2], bytes[3],
                bytes[4], bytes[5], bytes[6], bytes[7],
                bytes[8], bytes[9], bytes[10], bytes[11],
                bytes[12], bytes[13], bytes[14], bytes[15]))
        }

        func probeResource(resource: FSResource, replyHandler reply: @escaping @Sendable (FSProbeResult?, (any Error)?) -> Void) {
            resources.async(execute: DispatchWorkItem { [self] in
                guard let urlResource = resource as? FSPathURLResource else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                let options = MountOptions.parse([])
                let name = WorldlineVolumeName.name(forWorldline: options.worldline)
                // UNVERIFIED-SDK: FSContainerIdentifier construction follows
                // FSEntityIdentifier's documented init(uuid:); confirm in
                // the SDK's FSKit.swiftinterface on a Mac.
                let containerID = FSContainerIdentifier(
                    uuid: Self.stableVolumeUUID(for: urlResource.url))
                reply(FSProbeResult.usable(name: name, containerID: containerID), nil)
            })
        }

        func loadResource(resource: FSResource, options: FSTaskOptions, replyHandler reply: @escaping @Sendable (FSVolume?, (any Error)?) -> Void) {
            resources.async(execute: DispatchWorkItem { [self] in
                guard let urlResource = resource as? FSPathURLResource else {
                    reply(nil, POSIXError(.EINVAL))
                    return
                }
                // Mirrors Apple's passthrough sample: start accessing before
                // touching the path, stop on unload (listing fetched
                // 2026-12-14 from "Building a passthrough file system").
                guard urlResource.url.startAccessingSecurityScopedResource() else {
                    reply(nil, POSIXError(.EACCES))
                    return
                }
                resourceLock.lock()
                if loadInProgress || loadedResource != nil {
                    resourceLock.unlock()
                    urlResource.url.stopAccessingSecurityScopedResource()
                    reply(nil, POSIXError(.EBUSY))
                    return
                }
                loadInProgress = true
                resourceLock.unlock()
                let parsed = MountOptions.parse(options.taskOptions)
                let inheritedBroker = urlResource.url
                    .deletingLastPathComponent()
                    .appendingPathComponent("engine.sock")
                    .path
                let brokerSocket = parsed.brokerSocket
                    ?? (FileManager.default.fileExists(atPath: inheritedBroker) ? inheritedBroker : nil)
                let backend: any WorldlineBackend
                if let brokerSocket {
                    backend = BrokeredWorldlineBackend(socketPath: brokerSocket)
                } else {
                    backend = ProcessWorldlineBackend(
                        executablePath: parsed.banyanPath,
                        volumePath: urlResource.url.path
                    )
                }
                // Fail fast when the volume or worldline does not exist, so
                // Finder never shows a drive that cannot be read.
                do {
                    let names = try backend.worldlines()
                    guard names.contains(parsed.worldline) else {
                        resourceLock.lock()
                        loadInProgress = false
                        resourceLock.unlock()
                        urlResource.url.stopAccessingSecurityScopedResource()
                        // Kernel-visible errors should be POSIX-domain; a
                        // missing worldline is most honestly ENOENT.
                        reply(nil, POSIXError(.ENOENT))
                        return
                    }
                } catch {
                    resourceLock.lock()
                    loadInProgress = false
                    resourceLock.unlock()
                    urlResource.url.stopAccessingSecurityScopedResource()
                    reply(nil, posixLoadError(error))
                    return
                }
                resourceLock.lock()
                loadedResource = urlResource
                loadInProgress = false
                resourceLock.unlock()
                containerStatus = .ready
                reply(
                    WorldlineVolume(
                        worldline: parsed.worldline,
                        backend: backend,
                        volumeDirectory: urlResource.url.path,
                        volumeUUID: Self.stableVolumeUUID(for: urlResource.url)
                    ), nil)
            })
        }

        func unloadResource(resource: FSResource, options: FSTaskOptions, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            resources.async(execute: DispatchWorkItem { [self] in
                guard let urlResource = resource as? FSPathURLResource else {
                    reply(POSIXError(.EINVAL))
                    return
                }
                resourceLock.lock()
                if loadInProgress {
                    resourceLock.unlock()
                    reply(POSIXError(.EBUSY))
                    return
                }
                guard let loaded = loadedResource,
                    Self.canonicalResourcePath(loaded.url) == Self.canonicalResourcePath(urlResource.url)
                else {
                    resourceLock.unlock()
                    reply(POSIXError(.EINVAL))
                    return
                }
                loadedResource = nil
                resourceLock.unlock()
                loaded.url.stopAccessingSecurityScopedResource()
                reply(nil)
            })
        }

        /// Kernel-visible load failures should be errno-domain rather than
        /// the projection's internal backend error type.
        private func posixLoadError(_ error: Error) -> Error {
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

        struct MountOptions {
            var worldline = "main"
            var banyanPath = "/usr/local/bin/banyan"
            var brokerSocket: String?

            static func parse(_ taskOptions: [String]) -> MountOptions {
                var parsed = MountOptions()
                // FSKit does not document how mount(8) `-o a=x,b=y` words
                // arrive in taskOptions — pre-split, comma-joined in one
                // element, or behind a literal "-o" element. Tolerate all
                // three shapes rather than silently dropping options.
                for element in taskOptions {
                    for option in element.split(separator: ",") {
                        let word = String(option)
                        if word.hasPrefix("worldline=") {
                            parsed.worldline = String(word.dropFirst("worldline=".count))
                        } else if word.hasPrefix("banyan=") {
                            parsed.banyanPath = String(word.dropFirst("banyan=".count))
                        } else if word.hasPrefix("broker=") {
                            parsed.brokerSocket = String(word.dropFirst("broker=".count))
                        }
                    }
                }
                return parsed
            }
        }
    }
#endif
