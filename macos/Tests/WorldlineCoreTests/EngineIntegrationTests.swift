import Foundation
import XCTest
import WorldlineCore

final class EngineIntegrationTests: XCTestCase {
    private func checkSpecialFiles(_ backend: any WorldlineBackend) throws {
        for kind in ["fifo", "socket", "block", "char"] {
            let path = "special/" + kind
            let number: UInt32 = kind == "char" || kind == "block" ? 259 : 0
            try backend.createSpecial(worldline: "swift", path: path, type: kind, rdev: number)
            let entry = try backend.stat(worldline: "swift", path: path)
            XCTAssertEqual(entry.attrs["banyan.posix.type"], kind)
            XCTAssertEqual(entry.attrs["banyan.posix.rdev"], String(number))
            XCTAssertThrowsError(try backend.createSpecial(worldline: "swift", path: path, type: "fifo", rdev: 0))
            XCTAssertEqual(try backend.stat(worldline: "swift", path: path).objectID, entry.objectID)
        }
        XCTAssertThrowsError(try backend.createSpecial(worldline: "swift", path: "special", type: "fifo", rdev: 0))
        XCTAssertThrowsError(try backend.createSpecial(worldline: "swift", path: "bad", type: "dir", rdev: 0))
        try backend.createDirectory(worldline: "swift", path: "special")
        XCTAssertThrowsError(try backend.createDirectory(worldline: "swift", path: "special"))
        XCTAssertTrue(try backend.stat(worldline: "swift", path: "special").isDirectoryMarker)
        XCTAssertEqual(try backend.stat(worldline: "swift", path: "special/block").attrs["banyan.posix.rdev"], "259")
    }

    func testRealBranchIO() throws {
        let env = ProcessInfo.processInfo.environment
        guard let executable = env["WORLDLINE_TEST_BANYAN"] else {
            throw XCTSkip("Set WORLDLINE_TEST_BANYAN to an absolute banyan executable path")
        }
        let volume = FileManager.default.temporaryDirectory
            .appendingPathComponent("worldline-\(UUID().uuidString)").path
        for arguments in [["init", volume], ["fork", volume, "main", "swift"]] {
            let child = Process()
            child.executableURL = URL(fileURLWithPath: executable)
            child.arguments = arguments
            try child.run()
            child.waitUntilExit()
            XCTAssertEqual(child.terminationStatus, 0)
        }
        let backend = ProcessWorldlineBackend(executablePath: executable, volumePath: volume)
        let path = "project/data file"
        let data = Data((0..<131072).map { UInt8(truncatingIfNeeded: $0) })
        try backend.put(worldline: "swift", path: path, data: data)
        XCTAssertEqual(try backend.worldlines().sorted(), ["main", "swift"])
        XCTAssertTrue(try backend.list(worldline: "main", prefix: "").isEmpty)
        let entry = try XCTUnwrap(backend.list(worldline: "swift", prefix: "project").first)
        XCTAssertEqual(entry.path, path)
        XCTAssertEqual(entry.objectID, try backend.stat(worldline: "swift", path: path).objectID)
        XCTAssertEqual(try backend.logicalOccupancy(worldline: "swift").bytes, UInt64(data.count))
        XCTAssertEqual(try backend.read(worldline: "swift", path: path, offset: 17, length: 100000),
                       data.subdata(in: 17..<100017))
        XCTAssertEqual(try backend.read(worldline: "swift", path: path, offset: 131070, length: 8192),
                       Data([254, 255]))
        XCTAssertTrue(try backend.read(worldline: "swift", path: path, offset: 131072, length: 1).isEmpty)
        try backend.write(worldline: "swift", path: path, offset: 1, data: Data([42]))
        XCTAssertEqual(try backend.read(worldline: "swift", path: path, offset: 0, length: 3),
                       Data([0, 42, 2]))
        try backend.truncate(worldline: "swift", path: path, size: 2)
        XCTAssertEqual(try backend.read(worldline: "swift", path: path, offset: 0, length: 8),
                       Data([0, 42]))
        try backend.truncate(worldline: "swift", path: path, size: 4)
        XCTAssertEqual(try backend.read(worldline: "swift", path: path, offset: 0, length: 8),
                       Data([0, 42, 0, 0]))
        try backend.delete(worldline: "swift", paths: [path])
        XCTAssertEqual(try backend.logicalOccupancy(worldline: "swift").files, 0)
    }

    func testBrokeredBackendAgainstWorldlined() throws {
        let env = ProcessInfo.processInfo.environment
        guard let banyan = env["WORLDLINE_TEST_BANYAN"],
            let worldlined = env["WORLDLINE_TEST_WORLDLINED"]
        else {
            throw XCTSkip("Set WORLDLINE_TEST_BANYAN and WORLDLINE_TEST_WORLDLINED to absolute binary paths")
        }
        let root = FileManager.default.temporaryDirectory
            .appendingPathComponent("worldline-daemon-\(UUID().uuidString)").path
        try FileManager.default.createDirectory(atPath: root, withIntermediateDirectories: true)
        try FileManager.default.setAttributes([.posixPermissions: 0o700], ofItemAtPath: root)
        let volume = root + "/volume"
        for arguments in [[banyan, "init", volume], [banyan, "fork", volume, "main", "swift"]] {
            let child = Process()
            child.executableURL = URL(fileURLWithPath: arguments[0])
            child.arguments = Array(arguments.dropFirst())
            try child.run()
            child.waitUntilExit()
            XCTAssertEqual(child.terminationStatus, 0)
        }

        let daemon = Process()
        daemon.executableURL = URL(fileURLWithPath: worldlined)
        daemon.arguments = [root]
        try daemon.run()
        defer {
            if daemon.isRunning {
                daemon.terminate()
                daemon.waitUntilExit()
            }
        }
        let socket = root + "/engine.sock"
        let deadline = Date().addingTimeInterval(5)
        while !FileManager.default.fileExists(atPath: socket), Date() < deadline {
            Thread.sleep(forTimeInterval: 0.01)
        }
        XCTAssertTrue(FileManager.default.fileExists(atPath: socket))

        let backend = BrokeredWorldlineBackend(socketPath: socket)
        try checkSpecialFiles(backend)
        XCTAssertEqual(try backend.worldlines().sorted(), ["main", "swift"])
        let payload = Data((0..<2049).map { UInt8(truncatingIfNeeded: $0) })
        try backend.put(worldline: "swift", path: "dir/file", data: payload)
        XCTAssertEqual(try backend.read(worldline: "swift", path: "dir/file", offset: 1, length: 3000),
                       payload.subdata(in: 1..<2049))
        let large = Data((0..<(BrokeredWorldlineBackend.maximumPayloadBytes + 17)).map {
            UInt8(truncatingIfNeeded: $0 * 31)
        })
        try backend.write(worldline: "swift", path: "dir/file", offset: 0, data: large)
        XCTAssertEqual(try backend.read(worldline: "swift", path: "dir/file", offset: 0, length: large.count), large)
        try backend.truncate(worldline: "swift", path: "dir/file", size: 5)
        XCTAssertEqual(try backend.read(worldline: "swift", path: "dir/file", offset: 0, length: 32),
                       large.subdata(in: 0..<5))
        try backend.write(worldline: "swift", path: "dir/file", offset: 0, data: large)
        try backend.truncate(worldline: "swift", path: "dir/file", size: UInt64(large.count))

        try backend.createDirectory(worldline: "swift", path: "empty")
        XCTAssertTrue(try backend.stat(worldline: "swift", path: "empty").isDirectoryMarker)
        try backend.createSymbolicLink(worldline: "swift", path: "dir/link", target: "file")
        XCTAssertTrue(try backend.stat(worldline: "swift", path: "dir/link").isSymlink)
        try backend.hardLink(worldline: "swift", source: "dir/file", target: "dir/copy")
        XCTAssertEqual(try backend.stat(worldline: "swift", path: "dir/copy").objectID,
                       try backend.stat(worldline: "swift", path: "dir/file").objectID)
        let key = try XCTUnwrap(PosixXattr.storageKey(forName: "note"))
        try backend.setAttribute(worldline: "swift", path: "dir/file", key: key, value: "00afff")
        XCTAssertEqual(try backend.stat(worldline: "swift", path: "dir/file").attrs[key], "00afff")
        try backend.removeAttribute(worldline: "swift", path: "dir/file", key: key)
        XCTAssertNil(try backend.stat(worldline: "swift", path: "dir/file").attrs[key])
        try backend.rename(worldline: "swift", source: "dir", target: "renamed")
        XCTAssertEqual(try backend.read(worldline: "swift", path: "renamed/file", offset: 0, length: 4),
                       large.subdata(in: 0..<4))
        try backend.delete(worldline: "swift", paths: ["renamed/file"])
        XCTAssertThrowsError(try backend.stat(worldline: "swift", path: "renamed/file"))
    }

    func testRealNamespaceAndMetadataOperations() throws {
        let env = ProcessInfo.processInfo.environment
        guard let executable = env["WORLDLINE_TEST_BANYAN"] else {
            throw XCTSkip("Set WORLDLINE_TEST_BANYAN to an absolute banyan executable path")
        }
        let volume = FileManager.default.temporaryDirectory
            .appendingPathComponent("worldline-\(UUID().uuidString)").path
        for arguments in [["init", volume], ["fork", volume, "main", "swift"]] {
            let child = Process()
            child.executableURL = URL(fileURLWithPath: executable)
            child.arguments = arguments
            try child.run()
            child.waitUntilExit()
            XCTAssertEqual(child.terminationStatus, 0)
        }
        let backend = ProcessWorldlineBackend(executablePath: executable, volumePath: volume)

        try checkSpecialFiles(backend)
        try backend.put(worldline: "swift", path: "source.txt", data: Data("payload".utf8))
        try backend.createDirectory(worldline: "swift", path: "folder")
        XCTAssertTrue(try backend.stat(worldline: "swift", path: "folder").isDirectoryMarker)

        try backend.createSymbolicLink(worldline: "swift", path: "folder/link", target: "../source.txt")
        let link = try backend.stat(worldline: "swift", path: "folder/link")
        XCTAssertTrue(link.isSymlink)
        XCTAssertEqual(try backend.read(worldline: "swift", path: "folder/link", offset: 0, length: 64),
                       Data("../source.txt".utf8))

        try backend.hardLink(worldline: "swift", source: "source.txt", target: "copy.txt")
        XCTAssertEqual(try backend.stat(worldline: "swift", path: "copy.txt").objectID,
                       try backend.stat(worldline: "swift", path: "source.txt").objectID)

        let key = try XCTUnwrap(PosixXattr.storageKey(forName: "note"))
        let value = Data([0x00, 0xaf, 0xff])
        try backend.setAttribute(worldline: "swift", path: "source.txt", key: key, value: PosixXattr.encode(value))
        XCTAssertEqual(PosixXattr.decode(try backend.stat(worldline: "swift", path: "source.txt").attrs[key] ?? ""), value)
        try backend.removeAttribute(worldline: "swift", path: "source.txt", key: key)
        XCTAssertNil(try backend.stat(worldline: "swift", path: "source.txt").attrs[key])

        try backend.rename(worldline: "swift", source: "folder", target: "renamed")
        XCTAssertTrue(try backend.stat(worldline: "swift", path: "renamed").isDirectoryMarker)
        XCTAssertEqual(try backend.stat(worldline: "swift", path: "renamed/link").size, 13)
    }
}
