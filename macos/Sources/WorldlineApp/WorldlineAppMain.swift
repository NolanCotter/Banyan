import Foundation
import WorldlineCore

#if canImport(FSKit)
    import FSKit
#endif

/// WorldlineApp: command-line control surface for the macOS companion.
///
/// Subcommands:
/// - `login status|on|off` — report or change launch-at-login.
/// - `mount --volume <dir> [--mountpoint <dir>] [--worldline <name>]
///        [--banyan <path>]` — mount one worldline as a Finder drive by
///   invoking the system `mount` tool for the registered `worldline`
///   file-system type (macOS only). FSKit offers no programmatic mount
///   API; `mount -t` is the documented mechanism.
///
/// With no arguments it prints login status and usage. On non-macOS
/// platforms only the login-policy reporting path runs (status is
/// `.unknown`); mounting reports unavailable instead of pretending.
@main
struct WorldlineAppMain {
    static func main() {
        let args = Array(CommandLine.arguments.dropFirst())
        if args.isEmpty {
            printStatusAndUsage()
            return
        }
        switch args[0] {
        case "login":
            runLogin(args: Array(args.dropFirst()))
        case "mount":
            runMount(args: Array(args.dropFirst()))
        default:
            FileHandle.standardError.write(Data("unknown subcommand: \(args[0])\n".utf8))
            printStatusAndUsage()
            exit(2)
        }
    }

    static func printStatusAndUsage() {
        let status = LoginItemController.currentStatus
        print("Banyan macOS companion")
        print("Launch at login: \(LoginItemPolicy.label(for: status)) (\(status.rawValue))")
        print("Usage:")
        print("  WorldlineApp login on|off|status")
        print("  WorldlineApp mount --volume <dir> [--mountpoint <dir>] [--worldline <name>] [--banyan <path>]")
    }

    static func runLogin(args: [String]) {
        let verb = args.first ?? "status"
        do {
            switch verb {
            case "status":
                let status = LoginItemController.currentStatus
                print("\(LoginItemPolicy.label(for: status)) (\(status.rawValue))")
            case "on":
                let status = try LoginItemController.setEnabled(true)
                print("Launch at login: \(LoginItemPolicy.label(for: status)) (\(status.rawValue))")
                if status == .requiresApproval {
                    print("Approve Banyan in System Settings → General → Login Items.")
                }
            case "off":
                let status = try LoginItemController.setEnabled(false)
                print("Launch at login: \(LoginItemPolicy.label(for: status)) (\(status.rawValue))")
            default:
                FileHandle.standardError.write(Data("login verb must be on, off, or status\n".utf8))
                exit(2)
            }
        } catch {
            FileHandle.standardError.write(Data("login \(verb) failed: \(error)\n".utf8))
            exit(1)
        }
    }

    static func runMount(args: [String]) {
        var volume: String?
        var mountPointOverride: String?
        var worldline = "main"
        var banyanPath: String?
        var index = 0
        while index < args.count {
            let arg = args[index]
            func value() -> String {
                index += 1
                return index < args.count ? args[index] : ""
            }
            switch arg {
            case "--volume": volume = value()
            case "--mountpoint": mountPointOverride = value()
            case "--worldline": worldline = value()
            case "--banyan": banyanPath = value()
            default:
                FileHandle.standardError.write(Data("unknown mount option: \(arg)\n".utf8))
                exit(2)
            }
            index += 1
        }
        guard let volume, !volume.isEmpty else {
            FileHandle.standardError.write(Data("mount requires --volume <dir>\n".utf8))
            exit(2)
        }
        let mountPoint = mountPointOverride ?? "/Volumes/\(WorldlineVolumeName.name(forWorldline: worldline))"

        #if canImport(FSKit)
            // FSKit exposes no programmatic mount API: FSClient only
            // enumerates installed extensions. Volumes are mounted by the
            // system `mount` tool, which routes the request to the
            // installed extension registered for the file-system type
            // (`mount -t <type>`, per Apple's FSKit documentation).
            // mount(8) requires the mount point to already be a directory.
            do {
                try FileManager.default.createDirectory(
                    atPath: mountPoint, withIntermediateDirectories: true)
            } catch {
                FileHandle.standardError.write(Data(
                    "cannot create mount point \(mountPoint): \(error)\n".utf8))
                exit(1)
            }
            var options = ["worldline=\(worldline)"]
            if let banyanPath {
                options.append("banyan=\(banyanPath)")
            }
            let process = Process()
            process.executableURL = URL(fileURLWithPath: "/sbin/mount")
            process.arguments = [
                "-t", "worldline",
                "-o", options.joined(separator: ","),
                volume,
                mountPoint,
            ]
            let errorPipe = Pipe()
            process.standardError = errorPipe
            do {
                try process.run()
                process.waitUntilExit()
                if process.terminationStatus == 0 {
                    print("Mounted \(WorldlineVolumeName.name(forWorldline: worldline)) at \(mountPoint)")
                } else {
                    let message = String(data: errorPipe.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8) ?? ""
                    FileHandle.standardError.write(Data("mount failed (status \(process.terminationStatus)): \(message)\n".utf8))
                    exit(1)
                }
            } catch {
                FileHandle.standardError.write(Data("mount failed: \(error)\n".utf8))
                exit(1)
            }
        #else
            FileHandle.standardError.write(Data(
                "mount is unavailable on this platform (FSKit requires macOS 15+)\n".utf8))
            exit(1)
        #endif
    }
}
