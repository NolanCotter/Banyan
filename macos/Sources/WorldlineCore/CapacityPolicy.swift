import Foundation

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#endif

/// Raw capacity numbers for the host filesystem that holds the AgentFS
/// volume directory. All fields are zero when the host could not be
/// stat'ed; `CapacityPolicy` defines the fallback for that case.
public struct HostFileSystemStatistics: Equatable, Sendable {
    public var totalBytes: UInt64
    public var freeBytes: UInt64
    public var availableBytes: UInt64
    public var totalFiles: UInt64
    public var freeFiles: UInt64
    public var blockSize: UInt64
    public var ioSize: UInt64

    public init(
        totalBytes: UInt64 = 0,
        freeBytes: UInt64 = 0,
        availableBytes: UInt64 = 0,
        totalFiles: UInt64 = 0,
        freeFiles: UInt64 = 0,
        blockSize: UInt64 = 0,
        ioSize: UInt64 = 0
    ) {
        self.totalBytes = totalBytes
        self.freeBytes = freeBytes
        self.availableBytes = availableBytes
        self.totalFiles = totalFiles
        self.freeFiles = freeFiles
        self.blockSize = blockSize
        self.ioSize = ioSize
    }

    /// Statistics for a host path, or all-zero when `statvfs` fails.
    /// Compiles on Darwin and Linux (common `statvfs` fields only).
    public static func forPath(_ path: String) -> HostFileSystemStatistics {
        #if canImport(Darwin) || canImport(Glibc)
            var info = statvfs()
            guard statvfs(path, &info) == 0 else { return HostFileSystemStatistics() }
            return HostFileSystemStatistics(
                totalBytes: UInt64(info.f_blocks) * UInt64(info.f_bsize),
                freeBytes: UInt64(info.f_bfree) * UInt64(info.f_bsize),
                availableBytes: UInt64(info.f_bavail) * UInt64(info.f_bsize),
                totalFiles: UInt64(info.f_files),
                freeFiles: UInt64(info.f_ffree),
                blockSize: UInt64(info.f_bsize),
                ioSize: UInt64(info.f_bsize)
            )
        #else
            return HostFileSystemStatistics()
        #endif
    }
}

/// The statistics a projected worldline volume reports to the kernel
/// (`FSStatFSResult` on macOS). `logicalBytes` is carried for the
/// companion app's own reporting; it is deliberately not `usedBytes`.
public struct VolumeStatistics: Equatable, Sendable {
    public var totalBytes: UInt64
    public var freeBytes: UInt64
    public var availableBytes: UInt64
    public var usedBytes: UInt64
    public var totalFiles: UInt64
    public var freeFiles: UInt64
    public var blockSize: UInt64
    public var ioSize: UInt64
    /// Sum of file sizes in the worldline. AgentFS de-duplicates chunks
    /// across worldlines, so this can exceed what the host actually
    /// stores for this worldline; it is shown nowhere in Finder.
    public var logicalBytes: UInt64

    public var totalBlocks: UInt64 { totalBytes / blockSize }
    public var freeBlocks: UInt64 { freeBytes / blockSize }
    public var availableBlocks: UInt64 { availableBytes / blockSize }
    public var usedBlocks: UInt64 { usedBytes / blockSize }

    public init(
        totalBytes: UInt64,
        freeBytes: UInt64,
        availableBytes: UInt64,
        usedBytes: UInt64,
        totalFiles: UInt64,
        freeFiles: UInt64,
        blockSize: UInt64,
        ioSize: UInt64,
        logicalBytes: UInt64
    ) {
        self.totalBytes = totalBytes
        self.freeBytes = freeBytes
        self.availableBytes = availableBytes
        self.usedBytes = usedBytes
        self.totalFiles = totalFiles
        self.freeFiles = freeFiles
        self.blockSize = blockSize
        self.ioSize = ioSize
        self.logicalBytes = logicalBytes
    }
}

/// Maps host capacity + worldline occupancy to the statistics the
/// projected volume reports.
///
/// Model: the volume is backed by a directory on a real host filesystem,
/// so its capacity is that filesystem's capacity (what Finder shows for
/// a passthrough-style drive). `usedBytes` is the host's used space, not
/// the worldline's logical size, keeping total = used + free coherent
/// for Finder's capacity bar. Invariants on every result:
/// `available <= free <= total`, `used <= total`, files likewise.
public enum CapacityPolicy {
    public static let fallbackBlockSize: UInt64 = 4096

    public static func statistics(
        host: HostFileSystemStatistics,
        logicalBytes: UInt64,
        filesInWorldline: UInt64
    ) -> VolumeStatistics {
        let blockSize = host.blockSize > 0 ? host.blockSize : fallbackBlockSize
        let ioSize = host.ioSize > 0 ? host.ioSize : blockSize

        let totalBytes: UInt64
        let freeBytes: UInt64
        let availableBytes: UInt64
        let usedBytes: UInt64
        if host.totalBytes > 0 {
            totalBytes = host.totalBytes
            freeBytes = min(host.freeBytes, totalBytes)
            availableBytes = min(host.availableBytes, freeBytes)
            usedBytes = totalBytes - freeBytes
        } else {
            // Host unknown: report a drive exactly full at its logical
            // size, rounded up to a whole block (at least one block).
            // Finder then shows growth rather than a fictional capacity.
            let logicalRounded = roundUp(logicalBytes, blockSize: blockSize)
            totalBytes = max(logicalRounded, blockSize)
            usedBytes = totalBytes
            freeBytes = 0
            availableBytes = 0
        }

        let totalFiles: UInt64
        let freeFiles: UInt64
        if host.totalFiles > 0 {
            totalFiles = host.totalFiles
            freeFiles = min(host.freeFiles, totalFiles)
        } else {
            totalFiles = max(filesInWorldline, 1)
            freeFiles = totalFiles - min(filesInWorldline, totalFiles)
        }

        return VolumeStatistics(
            totalBytes: totalBytes,
            freeBytes: freeBytes,
            availableBytes: availableBytes,
            usedBytes: usedBytes,
            totalFiles: totalFiles,
            freeFiles: freeFiles,
            blockSize: max(blockSize, 1),
            ioSize: max(ioSize, 1),
            logicalBytes: logicalBytes
        )
    }

    /// Smallest multiple of `blockSize` that is >= `value`, saturating
    /// at `UInt64.max` instead of overflowing.
    public static func roundUp(_ value: UInt64, blockSize: UInt64) -> UInt64 {
        guard blockSize > 0, value > 0 else { return value }
        let remainder = value % blockSize
        guard remainder != 0 else { return value }
        let (result, overflow) = value.addingReportingOverflow(blockSize - remainder)
        return overflow ? UInt64.max : result
    }
}
