import Foundation

/// Mirror of `SMAppService.Status` (ServiceManagement, macOS 13+),
/// plus `unknown` for states the platform does not report.
/// Case names and meaning verified against Apple documentation
/// 2026-12-14; the mapping to the real type lives in the app target.
public enum LoginItemStatus: String, Equatable, Sendable {
    case enabled
    case notRegistered
    case requiresApproval
    case notFound
    case unknown
}

public enum LoginItemAction: String, Equatable, Sendable {
    /// Call `SMAppService.mainApp.register()`.
    case register
    /// Call `SMAppService.mainApp.unregister()`.
    case unregister
    /// Open System Settings → Login Items so the user can approve.
    case openSystemSettings
    /// Do nothing; the desired state already holds (or cannot be reached).
    case none
}

/// Pure decision table for the "launch at login" control.
///
/// `register()` succeeding does not guarantee `.enabled`: macOS may park
/// the item in `.requiresApproval` until the user approves it in System
/// Settings, so the controller must re-read `status` after acting rather
/// than trusting `statusToShow`.
public enum LoginItemPolicy {
    public static func decide(desiredEnabled: Bool, current: LoginItemStatus)
        -> (action: LoginItemAction, statusToShow: LoginItemStatus)
    {
        if desiredEnabled {
            switch current {
            case .enabled:
                return (.none, .enabled)
            case .requiresApproval:
                return (.openSystemSettings, .requiresApproval)
            case .notRegistered, .notFound:
                return (.register, .enabled)
            case .unknown:
                return (.none, .unknown)
            }
        } else {
            switch current {
            case .enabled, .requiresApproval:
                return (.unregister, .notRegistered)
            case .notRegistered, .notFound:
                return (.none, current)
            case .unknown:
                return (.none, .unknown)
            }
        }
    }

    /// Human-readable label for UI, per status.
    public static func label(for status: LoginItemStatus) -> String {
        switch status {
        case .enabled: return "On"
        case .notRegistered: return "Off"
        case .requiresApproval: return "Needs approval in System Settings"
        case .notFound: return "Not found (app may have moved)"
        case .unknown: return "Unknown"
        }
    }
}
