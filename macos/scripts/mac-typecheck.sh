#!/usr/bin/env bash
# Cross-typecheck the macOS package against the real macOS SDK from Linux.
#
# Zero-cost compile validation with no Mac hardware, no VM, and no Apple
# ID. Two publicly downloadable ingredients make it work:
#   1. MacOSX26.5.sdk — extracted from Apple's Command Line Tools pkg,
#      served from swcdn.apple.com without authentication.
#   2. swift.org's macOS toolchain resources — the compiler resource dir
#      (SwiftShims, clang/overlay headers) that the SDK alone lacks.
# Swift versions must pair: swiftc 6.3.2 <-> SDK 26.5.
#
# Setup (one time, on the build host):
#   /mnt/sde/swift-cross/MacOSX26.5.sdk      extracted SDK
#   /mnt/sde/swift-cross/x/root/usr/lib/swift  toolchain resource dir
#   /opt/swift-6.3.2                          Linux swiftc 6.3.2
# The host half of this harness is typecheck-remote.sh in this directory;
# install it at /mnt/sde/swift-cross/typecheck.sh on the build host.
#
# Usage: mac-typecheck.sh [core|fskit|app|all]  (run from anywhere)
set -e
SRC="$(cd "$(dirname "$0")/.." && pwd)"
HOST=nolan@10.0.0.9
cd "$SRC" && tar czf /tmp/macos-pkg.tar.gz Package.swift Sources Tests
scp -q /tmp/macos-pkg.tar.gz $HOST:/mnt/sde/swift-cross/
ssh $HOST "cd /mnt/sde/swift-cross && rm -rf pkg && mkdir pkg && cd pkg && tar xzf ../macos-pkg.tar.gz && PATH=/opt/swift-6.3.2/usr/bin:\$PATH /mnt/sde/swift-cross/typecheck.sh ${1:-all}"
