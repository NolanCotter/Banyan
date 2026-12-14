#!/bin/sh
# Verification that is meaningful without a macOS SDK:
#   1. SwiftPM build of WorldlineCore + WorldlineApp (Linux branches).
#   2. WorldlineCore unit tests.
#   3. `swiftc -parse` of every FSKit/AppKit/ServiceManagement file
#      (syntax only; inactive #if branches are not type-checked).
# This script deliberately does NOT claim FSKit compilation. Run it in a
# fresh copy of this directory (e.g. a mktemp dir on nolan@10.0.0.9).
set -eu
cd "$(dirname "$0")/.."

swift build
swift test
for f in \
    Sources/WorldlineFSKit/WorldlineFSKitExtension.swift \
    Sources/WorldlineFSKit/WorldlineVolume.swift \
    Sources/WorldlineFSKit/WorldlineItem.swift \
    Sources/WorldlineApp/LoginItemController.swift \
    Sources/WorldlineApp/WorldlineAppMain.swift; do
    echo "parse: $f"
    swiftc -parse "$f"
done
echo "check-linux: PASS (parse-only for macOS-guarded files)"
