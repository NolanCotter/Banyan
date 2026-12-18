import Foundation
@testable import WorldlineCore
import XCTest

final class WorldlineVolumeNameTests: XCTestCase {
    func testPlainWorldline() {
        XCTAssertEqual(WorldlineVolumeName.name(forWorldline: "main"), "Banyan-main")
        XCTAssertEqual(WorldlineVolumeName.name(forWorldline: "experiment-2"), "Banyan-experiment-2")
    }

    func testSanitizesFinderUnsafeCharacters() {
        XCTAssertEqual(
            WorldlineVolumeName.name(forWorldline: "feat: ui/refresh"),
            "Banyan-feat--ui-refresh")
        XCTAssertEqual(WorldlineVolumeName.name(forWorldline: "café"), "Banyan-caf")
    }

    func testEmptyFallsBackToMain() {
        XCTAssertEqual(WorldlineVolumeName.name(forWorldline: ""), "Banyan-main")
        XCTAssertEqual(WorldlineVolumeName.name(forWorldline: "///"), "Banyan-main")
    }

    func testLengthCap() {
        let long = String(repeating: "a", count: 200)
        let name = WorldlineVolumeName.name(forWorldline: long)
        XCTAssertLessThanOrEqual(name.utf8.count, WorldlineVolumeName.maximumByteLength)
        XCTAssertTrue(name.hasPrefix("Banyan-"))
        XCTAssertFalse(name.hasSuffix("-") || name.hasSuffix("."))
    }

    func testRoundTrip() {
        XCTAssertEqual(
            WorldlineVolumeName.worldline(fromVolumeName: "Banyan-trial"), "trial")
        XCTAssertEqual(WorldlineVolumeName.worldline(fromVolumeName: "Worldline-trial"), "trial")
        XCTAssertNil(WorldlineVolumeName.worldline(fromVolumeName: "Documents"))
        XCTAssertNil(WorldlineVolumeName.worldline(fromVolumeName: "Banyan-"))
    }
}

final class WorldlinePathTests: XCTestCase {
    func testNormalize() {
        XCTAssertEqual(WorldlinePath.normalize("a/b.txt"), "a/b.txt")
        XCTAssertEqual(WorldlinePath.normalize("/a//b/"), "a/b")
        XCTAssertEqual(WorldlinePath.normalize("a/./b/../c"), "a/c")
        XCTAssertEqual(WorldlinePath.normalize(""), "")
        XCTAssertEqual(WorldlinePath.normalize("/"), "")
    }

    func testRejectsEscapes() {
        XCTAssertNil(WorldlinePath.normalize("../etc/passwd"))
        XCTAssertNil(WorldlinePath.normalize("a/../../b"))
        XCTAssertNil(WorldlinePath.normalize("a/\0b"))
    }

    func testChildAndParts() {
        XCTAssertEqual(WorldlinePath.child(of: "", name: "x.txt"), "x.txt")
        XCTAssertEqual(WorldlinePath.child(of: "a/b", name: "x.txt"), "a/b/x.txt")
        XCTAssertNil(WorldlinePath.child(of: "a", name: "../x"))
        XCTAssertNil(WorldlinePath.child(of: "a", name: "x/y"))
        XCTAssertEqual(WorldlinePath.parent(of: "a/b/c.txt"), "a/b")
        XCTAssertEqual(WorldlinePath.parent(of: "c.txt"), "")
        XCTAssertEqual(WorldlinePath.lastComponent(of: "a/b/c.txt"), "c.txt")
    }

    func testInternalOrphanPrefix() {
        XCTAssertTrue(WorldlinePath.isInternal("\u{1}banyan/orphan/object"))
        XCTAssertTrue(WorldlinePath.isInternal("\u{1}agentfs/orphan/object"))
        XCTAssertFalse(WorldlinePath.isInternal("banyan/orphan/object"))
    }
}

final class WorldlineBackendErrorTests: XCTestCase {
    func testClassifiesStableEngineNotFoundDiagnostics() {
        let fileMessage = "file `missing` was not found in worldline `main`"
        XCTAssertEqual(WorldlineBackendError.failure(fileMessage), .fileNotFound(fileMessage))
        let worldlineMessage = "worldline `missing` was not found"
        XCTAssertEqual(WorldlineBackendError.failure(worldlineMessage), .worldlineNotFound(worldlineMessage))
        XCTAssertEqual(
            WorldlineBackendError.failure("socket read: errno 32"),
            .backendUnavailable("socket read: errno 32"))
    }
}

final class CapacityPolicyTests: XCTestCase {
    func testHostBackedStatisticsStayCoherent() {
        let host = HostFileSystemStatistics(
            totalBytes: 1_000_000_000, freeBytes: 400_000_000, availableBytes: 350_000_000,
            totalFiles: 10_000, freeFiles: 9_000, blockSize: 4096, ioSize: 4096)
        let stats = CapacityPolicy.statistics(
            host: host, logicalBytes: 123_456_789, filesInWorldline: 42)
        XCTAssertEqual(stats.totalBytes, 1_000_000_000)
        XCTAssertEqual(stats.freeBytes, 400_000_000)
        XCTAssertEqual(stats.availableBytes, 350_000_000)
        XCTAssertEqual(stats.usedBytes, 600_000_000)
        XCTAssertEqual(stats.totalBlocks, 1_000_000_000 / 4096)
        XCTAssertEqual(stats.logicalBytes, 123_456_789)
        XCTAssertLessThanOrEqual(stats.availableBytes, stats.freeBytes)
    }

    func testClampsInconsistentHostNumbers() {
        let host = HostFileSystemStatistics(
            totalBytes: 1000, freeBytes: 999_999, availableBytes: 999_999,
            totalFiles: 10, freeFiles: 999, blockSize: 512, ioSize: 512)
        let stats = CapacityPolicy.statistics(host: host, logicalBytes: 0, filesInWorldline: 0)
        XCTAssertEqual(stats.freeBytes, 1000)
        XCTAssertEqual(stats.availableBytes, 1000)
        XCTAssertEqual(stats.usedBytes, 0)
        XCTAssertEqual(stats.freeFiles, 10)
    }

    func testUnknownHostFallsBackToLogicalSize() {
        let stats = CapacityPolicy.statistics(
            host: HostFileSystemStatistics(), logicalBytes: 10_000, filesInWorldline: 3)
        XCTAssertEqual(stats.blockSize, 4096)
        XCTAssertEqual(stats.totalBytes, 12_288)
        XCTAssertEqual(stats.usedBytes, 12_288)
        XCTAssertEqual(stats.freeBytes, 0)
        XCTAssertEqual(stats.totalFiles, 3)
        XCTAssertEqual(stats.freeFiles, 0)
    }

    func testRoundUpSaturates() {
        XCTAssertEqual(CapacityPolicy.roundUp(0, blockSize: 4096), 0)
        XCTAssertEqual(CapacityPolicy.roundUp(4096, blockSize: 4096), 4096)
        XCTAssertEqual(CapacityPolicy.roundUp(4097, blockSize: 4096), 8192)
        XCTAssertEqual(
            CapacityPolicy.roundUp(UInt64.max, blockSize: 4096), UInt64.max)
    }
}

final class SpotlightPolicyTests: XCTestCase {
    func testTextFileWithTextSampleIndexes() {
        let decision = SpotlightPolicy.evaluate(
            normalizedPath: "notes/plan.md", sizeBytes: 2048, isDirectory: false,
            sample: Data("# Plan\n\nShip   the drive.".utf8))
        guard case .index(let metadata) = decision else {
            return XCTFail("expected index, got \(decision)")
        }
        XCTAssertEqual(metadata.displayName, "plan.md")
        XCTAssertEqual(metadata.contentTypeIdentifier, "net.daringfireball.markdown")
        XCTAssertEqual(metadata.text, "# Plan Ship the drive.")
        XCTAssertTrue(metadata.keywords.contains("plan"))
        XCTAssertTrue(metadata.keywords.contains("notes"))
    }

    func testBinarySampleInTextFileSkips() {
        let decision = SpotlightPolicy.evaluate(
            normalizedPath: "notes/fake.md", sizeBytes: 100, isDirectory: false,
            sample: Data([0x00, 0x01, 0x02, 0x03]))
        XCTAssertEqual(decision, .skip(.binaryContent))
    }

    func testHiddenInternalAndOversizedSkip() {
        XCTAssertEqual(
            SpotlightPolicy.evaluate(
                normalizedPath: ".git/config", sizeBytes: 10, isDirectory: false, sample: nil),
            .skip(.hiddenOrSystemPath))
        XCTAssertEqual(
            SpotlightPolicy.evaluate(
                normalizedPath: "\u{1}banyan/orphan/x", sizeBytes: 10, isDirectory: false, sample: nil),
            .skip(.internalObject))
        XCTAssertEqual(
            SpotlightPolicy.evaluate(
                normalizedPath: "big.txt", sizeBytes: SpotlightPolicy.maximumIndexedBytes + 1,
                isDirectory: false, sample: nil),
            .skip(.tooLarge))
        XCTAssertEqual(
            SpotlightPolicy.evaluate(
                normalizedPath: "dir", sizeBytes: 0, isDirectory: true, sample: nil),
            .skip(.directory))
        XCTAssertEqual(
            SpotlightPolicy.evaluate(
                normalizedPath: "empty.txt", sizeBytes: 0, isDirectory: false, sample: nil),
            .skip(.emptyFile))
    }

    func testMetadataOnlyTypeNeverSamplesText() {
        let decision = SpotlightPolicy.evaluate(
            normalizedPath: "img/photo.png", sizeBytes: 999, isDirectory: false,
            sample: Data("not really text".utf8))
        guard case .index(let metadata) = decision else {
            return XCTFail("expected index, got \(decision)")
        }
        XCTAssertEqual(metadata.contentTypeIdentifier, "public.png")
        XCTAssertNil(metadata.text)
    }

    func testUnknownExtensionRequiresTextSample() {
        let textDecision = SpotlightPolicy.evaluate(
            normalizedPath: "data/blob", sizeBytes: 5, isDirectory: false,
            sample: Data("hello".utf8))
        guard case .index = textDecision else {
            return XCTFail("expected index, got \(textDecision)")
        }
        let binaryDecision = SpotlightPolicy.evaluate(
            normalizedPath: "data/blob", sizeBytes: 5, isDirectory: false,
            sample: Data([0xff, 0xfe, 0x00]))
        XCTAssertEqual(binaryDecision, .skip(.binaryContent))
    }
}

final class LoginItemPolicyTests: XCTestCase {
    func testDecisionTable() {
        typealias Table = (Bool, LoginItemStatus, LoginItemAction, LoginItemStatus)
        let cases: [Table] = [
            (true, .enabled, .none, .enabled),
            (true, .notRegistered, .register, .enabled),
            (true, .notFound, .register, .enabled),
            (true, .requiresApproval, .openSystemSettings, .requiresApproval),
            (true, .unknown, .none, .unknown),
            (false, .enabled, .unregister, .notRegistered),
            (false, .requiresApproval, .unregister, .notRegistered),
            (false, .notRegistered, .none, .notRegistered),
            (false, .notFound, .none, .notFound),
            (false, .unknown, .none, .unknown)
        ]
        for (desired, current, action, shown) in cases {
            let decision = LoginItemPolicy.decide(desiredEnabled: desired, current: current)
            XCTAssertEqual(decision.action, action, "\(desired) \(current)")
            XCTAssertEqual(decision.statusToShow, shown, "\(desired) \(current)")
        }
    }
}

final class PosixDirectoryMarkerTests: XCTestCase {
    func testMarkerClassificationMatchesFUSEValues() {
        // Wire values mirror POSIX_DIR_ATTR handling in src/fuse.rs:
        // exact, case-sensitive match on "dir" only.
        XCTAssertTrue(PosixObjectMarker.isDirectory(attrs: ["banyan.posix.type": "dir"]))
        XCTAssertFalse(PosixObjectMarker.isDirectory(attrs: ["banyan.posix.type": "symlink"]))
        XCTAssertFalse(PosixObjectMarker.isDirectory(attrs: ["banyan.posix.type": "fifo"]))
        XCTAssertFalse(PosixObjectMarker.isDirectory(attrs: ["banyan.posix.type": "DIR"]))
        XCTAssertFalse(PosixObjectMarker.isDirectory(attrs: [:]))
    }

    func testEntryAndAttributesExposeMarker() {
        let marker = WorldlineEntry(
            path: "notes", objectID: 9, size: 0, modifiedTx: 2,
            attrs: ["banyan.posix.type": "dir"])
        XCTAssertTrue(marker.isDirectoryMarker)

        // Default attrs keeps pre-existing entry constructions valid and
        // classifies plain files as files.
        let plain = WorldlineEntry(path: "notes/readme.txt", objectID: 10, size: 5, modifiedTx: 2)
        XCTAssertFalse(plain.isDirectoryMarker)
        XCTAssertEqual(plain.attrs, [:])

        let attrs = WorldlineAttributes(
            path: "notes", objectID: 9, size: 0, createdTx: 1, modifiedTx: 2,
            attrs: ["banyan.posix.type": "dir"])
        XCTAssertTrue(attrs.isDirectoryMarker)
    }

    func testDecodeListCarriesMarkerAttrs() throws {
        // `ls --json` emits every Banyan object, including the empty
        // directory-marker objects the Linux FUSE mount creates; the
        // projection must not drop their attrs (that is what made empty
        // directories surface as files in Finder).
        let json = """
        [{"path":"notes","object":9,"size":0,"chunk_count":0,
          "attrs":{"banyan.posix.type":"dir"},"provenance":[],"created_tx":1,"modified_tx":2},
         {"path":"notes/readme.txt","object":10,"size":5,"chunk_count":1,
          "attrs":{},"provenance":[],"created_tx":1,"modified_tx":2}]
        """
        let entries = try BanyanCLIResponse.decodeList(Data(json.utf8))
        XCTAssertEqual(entries.count, 2)
        XCTAssertEqual(entries.first { $0.path == "notes" }?.isDirectoryMarker, true)
        XCTAssertEqual(entries.first { $0.path == "notes/readme.txt" }?.isDirectoryMarker, false)
    }
}


final class PosixMetadataTests: XCTestCase {
    func testModeEncodingMatchesLinuxFuseOctalStrings() {
        XCTAssertEqual(PosixMetadata.encodeMode(0o755), "755")
        XCTAssertEqual(PosixMetadata.encodeMode(0o100644), "644")
        XCTAssertEqual(PosixMetadata.decodeMode("750"), 0o750)
        XCTAssertNil(PosixMetadata.decodeMode("888"))
    }
}

final class PosixXattrTests: XCTestCase {
    func testHexEncodingRoundTripAndRejectsOddInput() {
        let bytes = Data([0x00, 0x01, 0xaf, 0xff])
        let encoded = PosixXattr.encode(bytes)
        XCTAssertEqual(encoded, "0001afff")
        XCTAssertEqual(PosixXattr.decode(encoded), bytes)
        XCTAssertNil(PosixXattr.decode("abc"))
        XCTAssertNil(PosixXattr.decode("zz"))
    }

    func testStorageKeysUseLinuxFusEPrefix() {
        XCTAssertEqual(PosixXattr.storageKey(forName: "note"), "banyan.xattr.user.note")
        XCTAssertEqual(PosixXattr.name(forStorageKey: "banyan.xattr.user.note"), "note")
        XCTAssertEqual(PosixXattr.storageKey(forName: "com.apple.test"), "banyan.xattr.user.com.apple.test")
        XCTAssertNil(PosixXattr.storageKey(forName: ""))
        XCTAssertNil(PosixXattr.name(forStorageKey: "banyan.xattr."))
        XCTAssertNil(PosixXattr.name(forStorageKey: "banyan.xattr.trusted.note"))
        XCTAssertNil(PosixXattr.name(forStorageKey: "banyan.posix.type"))
    }

    func testLegacyAgentXattrStorageProjectsWithCurrentValueWinning() {
        XCTAssertEqual(PosixXattr.name(forStorageKey: "agentfs.xattr.user.note"), "note")
        let attrs = [
            "agentfs.xattr.user.legacy": "6c6567616379",
            "agentfs.xattr.user.duplicate": "6f6c64",
            "banyan.xattr.user.duplicate": "6e6577",
        ]
        XCTAssertEqual(PosixXattr.storedValue(forName: "legacy", in: attrs), "6c6567616379")
        XCTAssertEqual(PosixXattr.storedValue(forName: "duplicate", in: attrs), "6e6577")
    }
}

final class BanyanCLICommandTests: XCTestCase {
    func testArgvShapes() {
        XCTAssertEqual(
            BanyanCLICommand.list(volume: "/v", worldline: "exp", prefix: "notes"),
            ["ls", "/v", "notes", "--worldline", "exp", "--json"])
        XCTAssertEqual(
            BanyanCLICommand.stat(volume: "/v", path: "a.txt", worldline: "main"),
            ["stat", "/v", "a.txt", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.put(volume: "/v", path: "a.txt", worldline: "main"),
            ["put", "/v", "a.txt", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.remove(volume: "/v", paths: ["a", "b"], worldline: "main"),
            ["rm", "/v", "a", "b", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.mkdir(volume: "/v", path: "dir", worldline: "main"),
            ["mkdir", "/v", "dir", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.rename(volume: "/v", source: "a", target: "b", worldline: "main"),
            ["rename", "/v", "a", "b", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.hardLink(volume: "/v", source: "a", target: "b", worldline: "main"),
            ["hard-link", "/v", "a", "b", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.symlink(volume: "/v", path: "l", target: "a", worldline: "main"),
            ["symlink", "/v", "l", "a", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.tag(volume: "/v", path: "a", key: "k", value: "ff", worldline: "main"),
            ["tag", "/v", "a", "k", "ff", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.untag(volume: "/v", path: "a", key: "k", worldline: "main"),
            ["untag", "/v", "a", "k", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.truncate(volume: "/v", path: "a", size: 9, worldline: "main"),
            ["truncate", "/v", "a", "9", "--worldline", "main"])
        XCTAssertEqual(
            BanyanCLICommand.readRange(volume: "/v", path: "a", offset: 5, length: 7, worldline: "m"),
            ["read-range", "/v", "a", "--offset", "5", "--len", "7", "--worldline", "m"])
        XCTAssertEqual(
            BanyanCLICommand.stats(volume: "/v", worldline: "m"),
            ["stats", "/v", "--worldline", "m"])
        XCTAssertEqual(
            BanyanCLICommand.worldlines(volume: "/v"), ["worldlines", "/v", "--json"])
    }

    func testDecodeListMatchesFileInfoJSON() throws {
        // Field names mirror `FileInfo` in banyan/src/types.rs.
        let json = """
        [{"path":"notes/a.txt","object":7,"size":42,"chunk_count":1,
          "attrs":{},"provenance":[],"created_tx":1,"modified_tx":3}]
        """
        let entries = try BanyanCLIResponse.decodeList(Data(json.utf8))
        XCTAssertEqual(entries.count, 1)
        XCTAssertEqual(entries[0].path, "notes/a.txt")
        XCTAssertEqual(entries[0].objectID, 7)
        XCTAssertEqual(entries[0].size, 42)
        XCTAssertEqual(entries[0].modifiedTx, 3)
    }

    func testDecodeStatsAndWorldlines() throws {
        let stats = try BanyanCLIResponse.decodeStats(
            Data(#"{"files_in_worldline":9,"logical_bytes_in_worldline":123}"#.utf8))
        XCTAssertEqual(stats.filesInWorldline, 9)
        XCTAssertEqual(stats.logicalBytesInWorldline, 123)

        let names = try BanyanCLIResponse.decodeWorldlines(
            Data(#"[{"worldline":"main","stats":{"files_in_worldline":1,"logical_bytes_in_worldline":2}}]"#.utf8))
        XCTAssertEqual(names, ["main"])
    }

    func testDecodeRejectsGarbage() {
        XCTAssertThrowsError(try BanyanCLIResponse.decodeList(Data("nope".utf8))) { error in
            guard case .corruptResponse(_)? = error as? WorldlineBackendError else {
                return XCTFail("expected corruptResponse, got \(error)")
            }
        }
    }
}

final class DirectoryEnumerationTests: XCTestCase {
    private func entry(
        _ name: String,
        objectID: UInt64,
        size: UInt64 = 0,
        modifiedTx: UInt64 = 0,
        attrs: [String: String] = [:]
    ) -> DirectoryEnumeration.Entry {
        DirectoryEnumeration.Entry(
            name: name, path: name, objectID: objectID,
            size: size, modifiedTx: modifiedTx, attrs: attrs)
    }

    func testVerifierIsNonzeroAndStableForIdenticalSnapshots() {
        let entries = [entry("a.txt", objectID: 7, size: 3), entry("b", objectID: 9, attrs: ["k": "v"])]
        let first = DirectoryEnumeration.verifier(directoryPath: "", generation: 1, entries: entries)
        let second = DirectoryEnumeration.verifier(directoryPath: "", generation: 1, entries: entries)
        XCTAssertNotEqual(first, 0)
        XCTAssertEqual(first, second)
        // Empty directory still gets a usable nonzero verifier.
        XCTAssertNotEqual(
            DirectoryEnumeration.verifier(directoryPath: "empty", generation: 1, entries: []), 0)
    }

    func testVerifierChangesWhenSnapshotOrGenerationChanges() {
        let base = [entry("a.txt", objectID: 7, size: 3, modifiedTx: 2)]
        let baseValue = DirectoryEnumeration.verifier(directoryPath: "", generation: 1, entries: base)
        let variants: [[DirectoryEnumeration.Entry]] = [
            base + [entry("b.txt", objectID: 8)], // added entry
            [entry("renamed.txt", objectID: 7, size: 3, modifiedTx: 2)], // renamed
            [entry("a.txt", objectID: 7, size: 4, modifiedTx: 2)], // resized
            [entry("a.txt", objectID: 7, size: 3, modifiedTx: 3)], // rewritten same size
            [entry("a.txt", objectID: 7, size: 3, modifiedTx: 2, attrs: ["banyan.posix.mode": "600"])],
            [entry("a.txt", objectID: 11, size: 3, modifiedTx: 2)], // replaced object
        ]
        for variant in variants {
            XCTAssertNotEqual(
                DirectoryEnumeration.verifier(directoryPath: "", generation: 1, entries: variant),
                baseValue)
        }
        XCTAssertNotEqual(
            DirectoryEnumeration.verifier(directoryPath: "", generation: 2, entries: base),
            baseValue)
        XCTAssertNotEqual(
            DirectoryEnumeration.verifier(directoryPath: "other", generation: 1, entries: base),
            baseValue)
    }

    func testVerifierIgnoresAttrsDictionaryOrder() {
        let left = [entry("a", objectID: 1, attrs: ["x": "1", "y": "2"])]
        let right = [entry("a", objectID: 1, attrs: ["y": "2", "x": "1"])]
        XCTAssertEqual(
            DirectoryEnumeration.verifier(directoryPath: "", generation: 1, entries: left),
            DirectoryEnumeration.verifier(directoryPath: "", generation: 1, entries: right))
    }

    func testStartIndexAcceptsInitialAndInRangeCookies() {
        XCTAssertEqual(
            DirectoryEnumeration.startIndex(cookieRawValue: 0, isInitial: true, snapshotCount: 3), 0)
        XCTAssertEqual(
            DirectoryEnumeration.startIndex(cookieRawValue: 2, isInitial: false, snapshotCount: 3), 2)
        // Raw value equal to the count is the valid end-of-snapshot page.
        XCTAssertEqual(
            DirectoryEnumeration.startIndex(cookieRawValue: 3, isInitial: false, snapshotCount: 3), 3)
        XCTAssertEqual(
            DirectoryEnumeration.startIndex(cookieRawValue: 0, isInitial: false, snapshotCount: 0), 0)
    }

    func testStartIndexRejectsOutOfRangeCookies() {
        XCTAssertNil(
            DirectoryEnumeration.startIndex(cookieRawValue: 4, isInitial: false, snapshotCount: 3))
        XCTAssertNil(
            DirectoryEnumeration.startIndex(cookieRawValue: 1, isInitial: false, snapshotCount: 0))
        XCTAssertNil(DirectoryEnumeration.startIndex(
            cookieRawValue: UInt64.max, isInitial: false, snapshotCount: 3))
    }
}
