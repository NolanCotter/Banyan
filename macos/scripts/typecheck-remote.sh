#!/usr/bin/env bash
# Remote half of the cross-typecheck harness — install on the build host
# at /mnt/sde/swift-cross/typecheck.sh. See mac-typecheck.sh for setup.
# Usage: typecheck.sh [core|fskit|app|all]
export PATH=/opt/swift-6.3.2/usr/bin:$PATH
SDK=/mnt/sde/swift-cross/MacOSX26.5.sdk
RES=/mnt/sde/swift-cross/x/root/usr/lib/swift
TARGET=x86_64-apple-macosx26.0
PKG=/mnt/sde/swift-cross/pkg
OUT=/tmp/xc-out
mkdir -p $OUT
BASE="-sdk $SDK -resource-dir $RES -target $TARGET -module-cache-path /tmp/xc-module-cache"

core() {
  swiftc -emit-module -module-name WorldlineCore -parse-as-library \
    $BASE -emit-module-path $OUT/WorldlineCore.swiftmodule \
    $PKG/Sources/WorldlineCore/*.swift 2>&1
}
fskit() {
  swiftc -typecheck -module-name WorldlineFSKit -parse-as-library \
    $BASE -I $OUT \
    $PKG/Sources/WorldlineFSKit/*.swift 2>&1
}
app() {
  swiftc -typecheck -module-name WorldlineApp \
    $BASE -I $OUT \
    $PKG/Sources/WorldlineApp/*.swift 2>&1
}
case "${1:-all}" in
  core) core ;;
  fskit) fskit ;;
  app) app ;;
  all)
    # Run every stage so all errors surface in one pass, but propagate
    # failure: a passing later stage must not mask a failing earlier one.
    status=0
    core || status=1
    fskit || status=1
    app || status=1
    exit $status
    ;;
esac
