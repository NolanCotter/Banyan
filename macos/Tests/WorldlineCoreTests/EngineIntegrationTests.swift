import Foundation
import XCTest
import WorldlineCore

final class EngineIntegrationTests: XCTestCase {
    func testRealBranchIO() throws {
        let env = ProcessInfo.processInfo.environment
        guard let executable = env["WORLDLINE_TEST_AFS"] else {
            throw XCTSkip("Set WORLDLINE_TEST_AFS to an absolute afs executable path")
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
        try backend.delete(worldline: "swift", paths: [path])
        XCTAssertEqual(try backend.logicalOccupancy(worldline: "swift").files, 0)
    }
}
