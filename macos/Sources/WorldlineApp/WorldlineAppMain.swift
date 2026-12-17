import Foundation
import WorldlineCore

#if canImport(FSKit)
    import FSKit
#endif

/// WorldlineApp: command-line control surface for the macOS companion.
///
/// Subcommands:
/// - `login status|on|off` — report or change launch-at-login.
/// - `mount --volume <dir> [--worldline <name>] [--banyan <path>]
///        [--bundle-id <id>]` — mount one worldline as a Finder drive
///   via `FSClient.mountSingleVolume` (macOS only; signature verified
///   against Apple documentation 2026-12-14, not type-checked here).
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
        print("  WorldlineApp mount --volume <dir> [--worldline <name>] [--banyan <path>] [--bundle-id <id>]")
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
        var worldline = "main"
        var banyanPath: String?
        var bundleID = "com.banyan.Worldline.FSKit"
        var index = 0
        while index < args.count {
            let arg = args[index]
            func value() -> String {
                index += 1
                return index < args.count ? args[index] : ""
            }
            switch arg {
            case "--volume": volume = value()
            case "--worldline": worldline = value()
            case "--banyan": banyanPath = value()
            case "--bundle-id": bundleID = value()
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

        #if canImport(FSKit)
            var options = ["worldline=\(worldline)"]
            if let banyanPath {
                options.append("banyan=\(banyanPath)")
            }
            let resource = FSPathURLResource(url: URL(fileURLWithPath: volume), writable: true)
            let semaphore = DispatchSemaphore(value: 0)
            Task {
                do {
                    let mountPoint = try await FSClient.shared.mountSingleVolume(
                        resource: resource, bundleID: bundleID, options: options)
                    print("Mounted \(WorldlineVolumeName.name(forWorldline: worldline)) at \(mountPoint.path)")
                } catch {
                    FileHandle.standardError.write(Data("mount failed: \(error)\n".utf8))
                    exit(1)
                }
                semaphore.signal()
            }
            semaphore.wait()
        #else
            FileHandle.standardError.write(Data(
                "mount is unavailable on this platform (FSKit requires macOS 15+)\n".utf8))
            exit(1)
        #endif
    }
}
