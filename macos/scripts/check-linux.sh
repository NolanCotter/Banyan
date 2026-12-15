#!/bin/sh
# Verification that is meaningful without a macOS SDK:
#   1. SwiftPM build of WorldlineCore + WorldlineApp (Linux branches).
#   2. WorldlineCore unit tests.
#   3. `swiftc -parse` of every FSKit/AppKit/ServiceManagement file with
#      empty substitute modules, so canImport(macOS-only-framework) branches
#      are parsed rather than skipped. This catches syntax errors only; it is
#      still NOT SDK type-checking because the substitute modules do not
#      contain Apple's API declarations.
# Run Xcode validation separately before treating FSKit as buildable.
set -eu
cd "$(dirname "$0")/.."

swift build
swift test

bin="$(swift build --show-bin-path)"
modules="$bin/Modules"
stubs="$(mktemp -d)"
trap 'rm -rf "$stubs"' EXIT HUP INT TERM
for module in FSKit ServiceManagement; do
    echo 'import Foundation' > "$stubs/$module.swift"
    swiftc -emit-module -module-name "$module" "$stubs/$module.swift" \
        -emit-module-path "$stubs/$module.swiftmodule"
done

for f in \
    Sources/WorldlineFSKit/WorldlineFSKitExtension.swift \
    Sources/WorldlineFSKit/WorldlineVolume.swift \
    Sources/WorldlineFSKit/WorldlineItem.swift \
    Sources/WorldlineApp/LoginItemController.swift \
    Sources/WorldlineApp/WorldlineAppMain.swift; do
    echo "parse: $f"
    swiftc -parse -I "$stubs" -I "$modules" "$f"
done
echo "check-linux: PASS (syntax-only for macOS-guarded files)"
