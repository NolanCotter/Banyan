#if canImport(FSKit)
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

        var fileSystem: WorldlineFileSystem {
            WorldlineFileSystem()
        }
    }

    /// Unary (one resource → one volume) file system.
    ///
    /// Resource contract: an `FSPathURLResource` whose URL is the
    /// AgentFS volume directory (security-scoped when delivered by the
    /// companion app). Module options select the projection:
    /// `worldline=<name>` (default `main`), `broker=<engine.sock>` for a
    /// brokered worldlined backend, or `afs=<path-to-afs-binary>` for the
    /// process-spawning development backend. When the volume is a Forkweave
    /// `volume` child and the parent `engine.sock` exists, the broker is
    /// selected automatically. The mounted Finder drive is named
    /// `Worldline-<worldline>`.
    final class WorldlineFileSystem: FSUnaryFileSystem, FSUnaryFileSystemOperations {
        private var loadedResource: FSPathURLResource?

        func probeResource(resource: FSResource, replyHandler reply: @escaping @Sendable (FSProbeResult?, (any Error)?) -> Void) {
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
                uuid: UUID(uuidString: "77451D2E-57AF-4C0E-9C4A-576F726C646E")!)
            _ = urlResource
            reply(FSProbeResult.usable(name: name, containerID: containerID), nil)
        }

        func loadResource(resource: FSResource, options: FSTaskOptions, replyHandler reply: @escaping @Sendable (FSVolume?, (any Error)?) -> Void) {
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
                    executablePath: parsed.afsPath,
                    volumePath: urlResource.url.path
                )
            }
            // Fail fast when the volume or worldline does not exist, so
            // Finder never shows a drive that cannot be read.
            do {
                let names = try backend.worldlines()
                guard names.contains(parsed.worldline) else {
                    urlResource.url.stopAccessingSecurityScopedResource()
                    reply(nil, WorldlineBackendError.worldlineNotFound(parsed.worldline))
                    return
                }
            } catch {
                urlResource.url.stopAccessingSecurityScopedResource()
                reply(nil, error)
                return
            }
            loadedResource = urlResource
            containerStatus = .ready
            reply(
                WorldlineVolume(
                    worldline: parsed.worldline,
                    backend: backend,
                    volumeDirectory: urlResource.url.path
                ), nil)
        }

        func unloadResource(resource: FSResource, options: FSTaskOptions, replyHandler reply: @escaping @Sendable ((any Error)?) -> Void) {
            guard let urlResource = resource as? FSPathURLResource,
                let loadedResource, loadedResource.url == urlResource.url
            else {
                reply(POSIXError(.EINVAL))
                return
            }
            loadedResource.url.stopAccessingSecurityScopedResource()
            self.loadedResource = nil
            reply(nil)
        }

        struct MountOptions {
            var worldline = "main"
            var afsPath = "/usr/local/bin/afs"
            var brokerSocket: String?

            static func parse(_ taskOptions: [String]) -> MountOptions {
                var parsed = MountOptions()
                for option in taskOptions {
                    if option.hasPrefix("worldline=") {
                        parsed.worldline = String(option.dropFirst("worldline=".count))
                    } else if option.hasPrefix("afs=") {
                        parsed.afsPath = String(option.dropFirst("afs=".count))
                    } else if option.hasPrefix("broker=") {
                        parsed.brokerSocket = String(option.dropFirst("broker=".count))
                    }
                }
                return parsed
            }
        }
    }
#endif
