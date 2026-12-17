import Foundation

/// Argument-vector builders for the `banyan` CLI.
///
/// Shapes verified against `src/bin/banyan.rs` (`Commands::{Ls,Stat,Get,Put,
/// Rm,ReadRange,Stats,Worldlines}`) in this repository: positional volume
/// and path, `--worldline` defaulting to `main`, `ls --json` printing
/// `FileInfo` objects, `stat`/`stats` printing JSON, `worldlines --json`
/// printing `[{worldline, stats}]`. Kept pure (no process spawning) so
/// the contract is unit-testable without an `banyan` binary.
public enum BanyanCLICommand {
    public static func list(volume: String, worldline: String, prefix: String) -> [String] {
        ["ls", volume, prefix, "--worldline", worldline, "--json"]
    }

    public static func stat(volume: String, path: String, worldline: String) -> [String] {
        ["stat", volume, path, "--worldline", worldline]
    }

    public static func get(volume: String, path: String, worldline: String) -> [String] {
        ["get", volume, path, "--worldline", worldline]
    }

    public static func put(volume: String, path: String, worldline: String) -> [String] {
        ["put", volume, path, "--worldline", worldline]
    }

    public static func remove(volume: String, paths: [String], worldline: String) -> [String] {
        ["rm", volume] + paths + ["--worldline", worldline]
    }

    public static func mkdir(volume: String, path: String, worldline: String) -> [String] {
        ["mkdir", volume, path, "--worldline", worldline]
    }

    public static func createSpecial(
        volume: String,
        path: String,
        type: String,
        rdev: UInt32,
        mode: UInt32,
        worldline: String
    ) -> [String] {
        ["mknod", volume, path, type, "--rdev", String(rdev), "--mode", String(mode, radix: 8), "--worldline", worldline]
    }

    public static func rename(volume: String, source: String, target: String, worldline: String) -> [String] {
        ["rename", volume, source, target, "--worldline", worldline]
    }

    public static func hardLink(volume: String, source: String, target: String, worldline: String) -> [String] {
        ["hard-link", volume, source, target, "--worldline", worldline]
    }

    public static func symlink(volume: String, path: String, target: String, worldline: String) -> [String] {
        ["symlink", volume, path, target, "--worldline", worldline]
    }

    public static func tag(volume: String, path: String, key: String, value: String, worldline: String) -> [String] {
        ["tag", volume, path, key, value, "--worldline", worldline]
    }

    public static func untag(volume: String, path: String, key: String, worldline: String) -> [String] {
        ["untag", volume, path, key, "--worldline", worldline]
    }

    public static func truncate(volume: String, path: String, size: UInt64, worldline: String) -> [String] {
        ["truncate", volume, path, String(size), "--worldline", worldline]
    }

    public static func readRange(
        volume: String,
        path: String,
        offset: UInt64,
        length: UInt64,
        worldline: String
    ) -> [String] {
        [
            "read-range", volume, path,
            "--offset", String(offset),
            "--len", String(length),
            "--worldline", worldline
        ]
    }

    public static func stats(volume: String, worldline: String) -> [String] {
        ["stats", volume, "--worldline", worldline]
    }

    public static func worldlines(volume: String) -> [String] {
        ["worldlines", volume, "--json"]
    }
}

/// `FileInfo` as emitted by `banyan ls --json` / `banyan stat`
/// (`src/types.rs`). Only the fields the projection consumes are decoded;
/// unknown fields are ignored by `Decodable`.
public struct BanyanFileInfoJSON: Decodable, Equatable, Sendable {
    public var path: String
    public var object: UInt64
    public var size: UInt64
    public var createdTx: UInt64
    public var modifiedTx: UInt64
    public var attrs: [String: String]

    enum CodingKeys: String, CodingKey {
        case path
        case object
        case size
        case createdTx = "created_tx"
        case modifiedTx = "modified_tx"
        case attrs
    }
}

/// `VolumeStats` fields the capacity path consumes
/// (`banyan stats`, `worldlines --json`).
public struct BanyanVolumeStatsJSON: Decodable, Equatable, Sendable {
    public var filesInWorldline: UInt64
    public var logicalBytesInWorldline: UInt64

    enum CodingKeys: String, CodingKey {
        case filesInWorldline = "files_in_worldline"
        case logicalBytesInWorldline = "logical_bytes_in_worldline"
    }
}

public struct BanyanWorldlineListJSON: Decodable, Equatable, Sendable {
    public var worldline: String
    public var stats: BanyanVolumeStatsJSON
}

public enum BanyanCLIResponse {
    public static func decodeList(_ data: Data) throws -> [WorldlineEntry] {
        do {
            let infos = try JSONDecoder().decode([BanyanFileInfoJSON].self, from: data)
            return infos.map {
                WorldlineEntry(path: $0.path, objectID: $0.object, size: $0.size, modifiedTx: $0.modifiedTx, attrs: $0.attrs)
            }
        } catch {
            throw WorldlineBackendError.corruptResponse("ls: \(error)")
        }
    }

    public static func decodeStat(_ data: Data) throws -> WorldlineAttributes {
        do {
            let info = try JSONDecoder().decode(BanyanFileInfoJSON.self, from: data)
            return WorldlineAttributes(
                path: info.path,
                objectID: info.object,
                size: info.size,
                createdTx: info.createdTx,
                modifiedTx: info.modifiedTx,
                attrs: info.attrs
            )
        } catch {
            throw WorldlineBackendError.corruptResponse("stat: \(error)")
        }
    }

    public static func decodeStats(_ data: Data) throws -> BanyanVolumeStatsJSON {
        do {
            return try JSONDecoder().decode(BanyanVolumeStatsJSON.self, from: data)
        } catch {
            throw WorldlineBackendError.corruptResponse("stats: \(error)")
        }
    }

    public static func decodeWorldlines(_ data: Data) throws -> [String] {
        do {
            let list = try JSONDecoder().decode([BanyanWorldlineListJSON].self, from: data)
            return list.map { $0.worldline }
        } catch {
            throw WorldlineBackendError.corruptResponse("worldlines: \(error)")
        }
    }
}

/// `WorldlineBackend` over the local `banyan` executable.
///
/// This is the development/harness backend: it proves the projection
/// logic against a real volume, but a sandboxed FSKit extension may not
/// be able to spawn processes — production integration needs an
/// in-process backend behind the same protocol. See README.md.
public struct ProcessWorldlineBackend: WorldlineBackend {
    public var executablePath: String
    public var volumePath: String

    public init(executablePath: String, volumePath: String) {
        self.executablePath = executablePath
        self.volumePath = volumePath
    }

    public func list(worldline: String, prefix: String) throws -> [WorldlineEntry] {
        let data = try run(BanyanCLICommand.list(volume: volumePath, worldline: worldline, prefix: prefix))
        return try BanyanCLIResponse.decodeList(data)
    }

    public func stat(worldline: String, path: String) throws -> WorldlineAttributes {
        let data = try run(BanyanCLICommand.stat(volume: volumePath, path: path, worldline: worldline))
        return try BanyanCLIResponse.decodeStat(data)
    }

    public func read(worldline: String, path: String, offset: UInt64, length: Int) throws -> Data {
        guard length >= 0 else { throw WorldlineBackendError.invalidPath(path) }
        let size = try stat(worldline: worldline, path: path).size
        guard offset < size, length > 0 else { return Data() }
        let data = try run(
            BanyanCLICommand.readRange(
                volume: volumePath,
                path: path,
                offset: offset,
                length: min(UInt64(length), size - offset),
                worldline: worldline
            ))
        return Data(data.prefix(length))
    }

    public func put(worldline: String, path: String, data: Data) throws {
        _ = try run(
            BanyanCLICommand.put(volume: volumePath, path: path, worldline: worldline),
            stdin: data)
    }

    public func write(worldline: String, path: String, offset: UInt64, data: Data) throws {
        guard !data.isEmpty else { return }
        guard data.count <= 16 << 20 else { throw POSIXError(.EFBIG) }
        _ = try run(["write-range", volumePath, path, "--offset", String(offset),
                     "--worldline", worldline], stdin: data)
    }

    public func truncate(worldline: String, path: String, size: UInt64) throws {
        _ = try run(BanyanCLICommand.truncate(volume: volumePath, path: path, size: size, worldline: worldline))
    }

    public func delete(worldline: String, paths: [String]) throws {
        guard !paths.isEmpty else { return }
        _ = try run(BanyanCLICommand.remove(volume: volumePath, paths: paths, worldline: worldline))
    }

    public func createDirectory(worldline: String, path: String) throws {
        _ = try run(BanyanCLICommand.mkdir(volume: volumePath, path: path, worldline: worldline))
    }

    public func createSpecial(worldline: String, path: String, type: String, rdev: UInt32) throws {
        _ = try run(BanyanCLICommand.createSpecial(volume: volumePath, path: path, type: type, rdev: rdev, mode: 0o644, worldline: worldline))
    }

    public func rename(worldline: String, source: String, target: String) throws {
        _ = try run(BanyanCLICommand.rename(volume: volumePath, source: source, target: target, worldline: worldline))
    }

    public func hardLink(worldline: String, source: String, target: String) throws {
        _ = try run(BanyanCLICommand.hardLink(volume: volumePath, source: source, target: target, worldline: worldline))
    }

    public func createSymbolicLink(worldline: String, path: String, target: String) throws {
        _ = try run(BanyanCLICommand.symlink(volume: volumePath, path: path, target: target, worldline: worldline))
    }

    public func setAttribute(worldline: String, path: String, key: String, value: String) throws {
        _ = try run(BanyanCLICommand.tag(volume: volumePath, path: path, key: key, value: value, worldline: worldline))
    }

    public func removeAttribute(worldline: String, path: String, key: String) throws {
        _ = try run(BanyanCLICommand.untag(volume: volumePath, path: path, key: key, worldline: worldline))
    }

    public func logicalOccupancy(worldline: String) throws -> (bytes: UInt64, files: UInt64) {
        let data = try run(BanyanCLICommand.stats(volume: volumePath, worldline: worldline))
        let stats = try BanyanCLIResponse.decodeStats(data)
        return (stats.logicalBytesInWorldline, stats.filesInWorldline)
    }

    public func worldlines() throws -> [String] {
        let data = try run(BanyanCLICommand.worldlines(volume: volumePath))
        return try BanyanCLIResponse.decodeWorldlines(data)
    }

    func run(_ arguments: [String], stdin: Data? = nil) throws -> Data {
        let process = Process()
        process.executableURL = URL(fileURLWithPath: executablePath)
        process.arguments = arguments
        let stdout = Pipe()
        let stderr = Pipe()
        process.standardOutput = stdout
        process.standardError = stderr
        if let stdin {
            let input = Pipe()
            process.standardInput = input
            try process.run()
            try input.fileHandleForWriting.write(contentsOf: stdin)
            try? input.fileHandleForWriting.close()
        } else {
            try process.run()
        }
        let outData = stdout.fileHandleForReading.readDataToEndOfFile()
        let errData = stderr.fileHandleForReading.readDataToEndOfFile()
        process.waitUntilExit()
        guard process.terminationStatus == 0 else {
            let message = String(data: errData, encoding: .utf8)?
                .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            throw WorldlineBackendError.failure(
                "\(executablePath) \(arguments.first ?? "") exited \(process.terminationStatus): \(message)")
        }
        return outData
    }
}
