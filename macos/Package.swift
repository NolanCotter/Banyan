// swift-tools-version: 6.0
import PackageDescription

// Worldline macOS companion for Banyan.
//
// Targets:
// - WorldlineCore: pure Foundation logic (volume naming, capacity, Spotlight
//   and login-item policy, the `banyan` CLI backend). Builds and tests anywhere
//   Swift runs, including Linux.
// - WorldlineFSKit: FSKit app-extension glue. Every file is wrapped in
//   `#if canImport(FSKit)`, so non-macOS builds parse it out. It has NOT been
//   type-checked against a macOS SDK in this repository's verification runs
//   (see README.md, "Verification status").
// - WorldlineApp: menu-less control executable: reports/sets the login item
//   (ServiceManagement) and mounts a worldline drive (FSClient). Same SDK
//   caveat as WorldlineFSKit.

let package = Package(
    name: "WorldlineMacOS",
    platforms: [
        .macOS("27.0")
    ],
    products: [
        .executable(name: "WorldlineApp", targets: ["WorldlineApp"]),
        .library(name: "WorldlineCore", targets: ["WorldlineCore"])
    ],
    targets: [
        .target(
            name: "WorldlineCore"
        ),
        .target(
            name: "WorldlineFSKit",
            dependencies: ["WorldlineCore"]
        ),
        .executableTarget(
            name: "WorldlineApp",
            dependencies: ["WorldlineCore"]
        ),
        .testTarget(
            name: "WorldlineCoreTests",
            dependencies: ["WorldlineCore"]
        )
    ]
)
