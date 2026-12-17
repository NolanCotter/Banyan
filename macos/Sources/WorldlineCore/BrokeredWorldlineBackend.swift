import Foundation
#if canImport(Glibc)
    import Glibc
#elseif canImport(Darwin)
    import Darwin
#endif

/// Lowercase hex codec used by the worldlined broker protocol. Banyan xattrs
/// use the same representation as the Linux FUSE projection.
enum HexCodec {
    static func encode(_ data: Data) -> String {
        data.map { String(format: "%02x", $0) }.joined()
    }

    static func decode(_ encoded: String) -> Data? {
        guard encoded.count % 2 == 0 else { return nil }
        var out = Data()
        out.reserveCapacity(encoded.count / 2)
        var index = encoded.startIndex
        while index < encoded.endIndex {
            let next = encoded.index(index, offsetBy: 2)
            guard let byte = UInt8(encoded[index..<next], radix: 16) else { return nil }
            out.append(byte)
            index = next
        }
        return out
    }
}

/// `WorldlineBackend` over the owner-only `worldlined` Unix socket.
///
/// Unlike `ProcessWorldlineBackend`, this backend never opens the backing
/// volume directly and does not spawn a process per operation. Every request
/// is one newline-delimited JSON RPC to the daemon that already owns the
/// volume writer lock. Binary payloads are hex-encoded and capped at 1 MiB;
/// read/write callers are chunked at that boundary. This is the sandboxing-
/// compatible backend seam for the FSKit extension: a broker process can be
/// granted the backing store while the extension needs only the socket.
public struct BrokeredWorldlineBackend: WorldlineBackend {
    public static let maximumPayloadBytes = 1024 * 1024

    public var socketPath: String

    public init(socketPath: String) {
        self.socketPath = socketPath
    }

    public func list(worldline: String, prefix: String) throws -> [WorldlineEntry] {
        // Listing responses are paginated so large directories cannot cross
        // the daemon's four-MiB frame cap in one reply. `Volume.list` uses
        // sorted persistent-map order; concurrent mutations can still make
        // pagination a non-transactional view, which is sufficient for a
        // filesystem enumeration stream.
        let pageSize = 512
        var offset = 0
        var entries: [WorldlineEntry] = []
        while true {
            let result = try rpc([
                "op": "list", "branch": worldline, "prefix": prefix,
                "offset": offset, "limit": pageSize
            ])
            let page = try BanyanCLIResponse.decodeList(resultData(result))
            entries.append(contentsOf: page)
            if page.count < pageSize { break }
            offset += page.count
        }
        return entries
    }

    public func stat(worldline: String, path: String) throws -> WorldlineAttributes {
        let result = try rpc(["op": "stat", "branch": worldline, "path": path])
        return try BanyanCLIResponse.decodeStat(resultData(result))
    }

    public func read(worldline: String, path: String, offset: UInt64, length: Int) throws -> Data {
        guard length >= 0 else { throw WorldlineBackendError.invalidPath(path) }
        let size = try stat(worldline: worldline, path: path).size
        guard offset < size, length > 0 else { return Data() }
        let wanted = min(UInt64(length), size - offset)
        var out = Data()
        out.reserveCapacity(Int(wanted))
        var position = offset
        let end = offset + wanted
        while position < end {
            let amount = min(UInt64(Self.maximumPayloadBytes), end - position)
            let result = try rpc([
                "op": "read", "branch": worldline, "path": path,
                "offset": position, "len": amount
            ])
            guard let object = result as? [String: Any],
                let encoded = object["data"] as? String,
                let chunk = HexCodec.decode(encoded)
            else {
                throw WorldlineBackendError.corruptResponse("broker read")
            }
            out.append(chunk)
            position += UInt64(chunk.count)
            if chunk.isEmpty { break }
        }
        return out
    }

    public func put(worldline: String, path: String, data: Data) throws {
        guard data.count <= Self.maximumPayloadBytes else { throw POSIXError(.EFBIG) }
        _ = try rpc([
            "op": "put", "branch": worldline, "path": path,
            "data_hex": HexCodec.encode(data)
        ])
    }

    public func write(worldline: String, path: String, offset: UInt64, data: Data) throws {
        guard !data.isEmpty else { return }
        var position = 0
        while position < data.count {
            let end = min(position + Self.maximumPayloadBytes, data.count)
            let chunk = data.subdata(in: position..<end)
            _ = try rpc([
                "op": "write", "branch": worldline, "path": path,
                "offset": offset + UInt64(position),
                "data_hex": HexCodec.encode(chunk)
            ])
            position = end
        }
    }

    public func truncate(worldline: String, path: String, size: UInt64) throws {
        _ = try rpc(["op": "truncate", "branch": worldline, "path": path, "size": size])
    }

    public func delete(worldline: String, paths: [String]) throws {
        guard !paths.isEmpty else { return }
        _ = try rpc(["op": "delete", "branch": worldline, "paths": paths])
    }

    public func createDirectory(worldline: String, path: String) throws {
        _ = try rpc(["op": "mkdir", "branch": worldline, "path": path])
    }

    public func createSpecial(worldline: String, path: String, type: String, rdev: UInt32) throws {
        _ = try rpc([
            "op": "create_special", "branch": worldline, "path": path,
            "type": type, "rdev": rdev
        ])
    }

    public func rename(worldline: String, source: String, target: String) throws {
        _ = try rpc(["op": "rename", "branch": worldline, "source": source, "target": target])
    }

    public func hardLink(worldline: String, source: String, target: String) throws {
        _ = try rpc(["op": "hard_link", "branch": worldline, "source": source, "target": target])
    }

    public func createSymbolicLink(worldline: String, path: String, target: String) throws {
        _ = try rpc(["op": "symlink", "branch": worldline, "path": path, "target": target])
    }

    public func setAttribute(worldline: String, path: String, key: String, value: String) throws {
        _ = try rpc([
            "op": "set_attr", "branch": worldline, "path": path,
            "key": key, "value": value
        ])
    }

    public func removeAttribute(worldline: String, path: String, key: String) throws {
        _ = try rpc(["op": "remove_attr", "branch": worldline, "path": path, "key": key])
    }

    public func logicalOccupancy(worldline: String) throws -> (bytes: UInt64, files: UInt64) {
        let result = try rpc(["op": "usage", "branch": worldline])
        let stats = try BanyanCLIResponse.decodeStats(resultData(result))
        return (stats.logicalBytesInWorldline, stats.filesInWorldline)
    }

    public func worldlines() throws -> [String] {
        let result = try rpc(["op": "worldlines"])
        guard let names = result as? [String] else {
            throw WorldlineBackendError.corruptResponse("worldlines")
        }
        return names
    }

    private func resultData(_ result: Any) throws -> Data {
        guard JSONSerialization.isValidJSONObject(result) else {
            throw WorldlineBackendError.corruptResponse("broker result is not a JSON object")
        }
        do {
            return try JSONSerialization.data(withJSONObject: result)
        } catch {
            throw WorldlineBackendError.corruptResponse("broker result encode: \(error)")
        }
    }

    private func rpc(_ request: [String: Any]) throws -> Any {
        let payload = try JSONSerialization.data(withJSONObject: request)
        let line = try UnixSocketRoundTrip.roundTrip(socketPath: socketPath, payload: payload)
        let object = try JSONSerialization.jsonObject(with: line)
        guard let envelope = object as? [String: Any] else {
            throw WorldlineBackendError.corruptResponse("broker envelope")
        }
        if let error = envelope["error"] as? String {
            throw WorldlineBackendError.failure(error)
        }
        guard let result = envelope["result"] else {
            throw WorldlineBackendError.corruptResponse("broker result missing")
        }
        return result
    }
}

private enum UnixSocketRoundTrip {
    static func roundTrip(socketPath: String, payload: Data) throws -> Data {
        let fd = try openConnection(socketPath: socketPath)
        defer { close(fd) }
        try writeAll(fd: fd, data: payload + Data([0x0a]))
        return try readLine(fd: fd, maximumBytes: 4 * 1024 * 1024)
    }

    private static func openConnection(socketPath: String) throws -> Int32 {
        let pathBytes = Array(socketPath.utf8)
        var address = sockaddr_un()
        let capacity = MemoryLayout.size(ofValue: address.sun_path)
        guard pathBytes.count < capacity else {
            throw WorldlineBackendError.invalidPath(socketPath)
        }
        address.sun_family = sa_family_t(AF_UNIX)
        withUnsafeMutableBytes(of: &address.sun_path) { raw in
            guard let base = raw.baseAddress else { return }
            let bytes = base.assumingMemoryBound(to: UInt8.self)
            for index in 0..<pathBytes.count {
                bytes[index] = pathBytes[index]
            }
            bytes[pathBytes.count] = 0
        }

        #if canImport(Glibc)
            let socketType = Int32(SOCK_STREAM.rawValue)
        #else
            let socketType = SOCK_STREAM
        #endif
        let fd = socket(AF_UNIX, socketType, 0)
        guard fd >= 0 else {
            throw WorldlineBackendError.backendUnavailable("socket: \(errno)")
        }
        let connected = withUnsafePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { sockaddrPointer in
                connect(fd, sockaddrPointer, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard connected == 0 else {
            let code = errno
            close(fd)
            throw WorldlineBackendError.backendUnavailable("connect \(socketPath): errno \(code)")
        }
        return fd
    }

    private static func writeAll(fd: Int32, data: Data) throws {
        try data.withUnsafeBytes { raw in
            guard let base = raw.baseAddress else { return }
            var written = 0
            while written < data.count {
                let count = write(fd, base.advanced(by: written), data.count - written)
                if count < 0 {
                    if errno == EINTR { continue }
                    throw WorldlineBackendError.backendUnavailable("socket write: errno \(errno)")
                }
                if count == 0 {
                    throw WorldlineBackendError.backendUnavailable("socket write returned zero")
                }
                written += count
            }
        }
    }

    private static func readLine(fd: Int32, maximumBytes: Int) throws -> Data {
        var out = Data()
        out.reserveCapacity(4096)
        var buffer = [UInt8](repeating: 0, count: 8192)
        while out.count < maximumBytes {
            let count = buffer.withUnsafeMutableBytes { raw in
                read(fd, raw.baseAddress, raw.count)
            }
            if count < 0 {
                if errno == EINTR { continue }
                throw WorldlineBackendError.backendUnavailable("socket read: errno \(errno)")
            }
            guard count > 0 else {
                throw WorldlineBackendError.backendUnavailable("broker disconnected")
            }
            let chunk = buffer[..<count]
            if let newline = chunk.firstIndex(of: 0x0a) {
                out.append(contentsOf: chunk[..<newline])
                return out
            }
            out.append(contentsOf: chunk)
        }
        throw WorldlineBackendError.corruptResponse("broker reply exceeds frame cap")
    }
}
