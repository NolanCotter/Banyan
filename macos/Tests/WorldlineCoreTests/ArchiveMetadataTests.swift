import Foundation
import XCTest
import WorldlineCore

final class ArchiveMetadataTests: XCTestCase {
    func testNanosecondRoundTrip() throws {
        for seconds in [Int.min, -123, -1, 0, 1, Int.max] {
            for nanos in [0, 1, 250_000_000, 999_999_999] {
                let text = try ArchiveMetadata.encode(timespec(tv_sec: seconds, tv_nsec: nanos))
                let result = try XCTUnwrap(ArchiveMetadata.decode(text))
                XCTAssertEqual(result.tv_sec, seconds)
                XCTAssertEqual(result.tv_nsec, nanos)
            }
        }
        XCTAssertEqual(try ArchiveMetadata.encode(timespec(tv_sec: -1, tv_nsec: 750_000_000)), "-0.250000000")
        XCTAssertThrowsError(try ArchiveMetadata.encode(timespec(tv_sec: 1, tv_nsec: -1)))
        for bad in ["", "1.12", "1.-00000001", "1.0000000001", "-9223372036854775808.000000001"] {
            XCTAssertNil(ArchiveMetadata.decode(bad))
        }
    }

    func testPersistentLookupAndDirectoryMetadata() throws {
        guard let banyan = ProcessInfo.processInfo.environment["WORLDLINE_TEST_BANYAN"] else {
            throw XCTSkip("Set WORLDLINE_TEST_BANYAN to run engine integration")
        }
        let volume = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: volume) }
        let child = Process()
        child.executableURL = URL(fileURLWithPath: banyan)
        child.arguments = ["init", volume.path]
        try child.run()
        child.waitUntilExit()
        XCTAssertEqual(child.terminationStatus, 0)
        let backend = ProcessWorldlineBackend(executablePath: banyan, volumePath: volume.path)
        try backend.put(worldline: "main", path: "dir/a", data: Data([7]))
        let id = try backend.stat(worldline: "main", path: "dir/a").objectID
        try backend.createDirectory(worldline: "main", path: "dir")
        let key = try XCTUnwrap(PosixXattr.storageKey(forName: "note"))
        try backend.setAttribute(worldline: "main", path: "dir", key: key, value: "ab")
        try backend.setAttribute(worldline: "main", path: "dir", key: "banyan.posix.mtime", value: "-0.250000000")
        try backend.hardLink(worldline: "main", source: "dir/a", target: "b")
        try backend.rename(worldline: "main", source: "dir/a", target: "dir/c")
        let reopened = ProcessWorldlineBackend(executablePath: banyan, volumePath: volume.path)
        XCTAssertEqual(try reopened.paths(worldline: "main", objectID: id), ["b", "dir/c"])
        let marker = try reopened.stat(worldline: "main", path: "dir")
        XCTAssertTrue(marker.isDirectoryMarker)
        XCTAssertEqual(marker.attrs[key], "ab")
        XCTAssertEqual(marker.attrs["banyan.posix.mtime"], "-0.250000000")
    }

    func testDocumentIdentity() {
        let volume = UUID()
        let id = ArchiveMetadata.documentID(volume: volume, worldline: "main", object: 12)
        XCTAssertEqual(id, ArchiveMetadata.documentID(volume: volume, worldline: "main", object: 12))
        XCTAssertNotEqual(id, ArchiveMetadata.documentID(volume: volume, worldline: "other", object: 12))
        XCTAssertNotEqual(id, ArchiveMetadata.documentID(volume: volume, worldline: "main", object: 13))
    }
}
