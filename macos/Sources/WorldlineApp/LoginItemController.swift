import Foundation
import WorldlineCore

#if canImport(ServiceManagement)
    import ServiceManagement

    /// Login-item control via `SMAppService.mainApp`.
    ///
    /// API surface verified against Apple documentation 2026-12-14
    /// (`SMAppService.mainApp`, `register() throws`, `unregister()
    /// throws`, `status`, `openSystemSettingsLoginItems()`, and the
    /// `Status` cases). NOT type-checked against a macOS SDK — no SDK
    /// was available to this change; see README.md.
    public enum LoginItemController {
        public static var currentStatus: LoginItemStatus {
            map(SMAppService.mainApp.status)
        }

        /// Applies the desired state. Returns the status to display;
        /// callers must re-read `currentStatus` afterwards because
        /// registration can land in `.requiresApproval`.
        @discardableResult
        public static func setEnabled(_ enabled: Bool) throws -> LoginItemStatus {
            let decision = LoginItemPolicy.decide(
                desiredEnabled: enabled, current: currentStatus)
            switch decision.action {
            case .register:
                try SMAppService.mainApp.register()
            case .unregister:
                try SMAppService.mainApp.unregister()
            case .openSystemSettings:
                SMAppService.openSystemSettingsLoginItems()
            case .none:
                break
            }
            return currentStatus
        }

        static func map(_ status: SMAppService.Status) -> LoginItemStatus {
            switch status {
            case .enabled: return .enabled
            case .notRegistered: return .notRegistered
            case .requiresApproval: return .requiresApproval
            case .notFound: return .notFound
            default: return .unknown
            }
        }
    }
#else
    /// Non-macOS stub: ServiceManagement is unavailable, so the status
    /// is honestly `.unknown` and setting it is a no-op. The policy
    /// decision table in WorldlineCore is what gets tested here.
    public enum LoginItemController {
        public static var currentStatus: LoginItemStatus { .unknown }

        @discardableResult
        public static func setEnabled(_ enabled: Bool) throws -> LoginItemStatus {
            LoginItemPolicy.decide(desiredEnabled: enabled, current: currentStatus).statusToShow
        }
    }
#endif
