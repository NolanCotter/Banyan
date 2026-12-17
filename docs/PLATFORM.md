# Banyan platform qualification

The Rust Banyan library owns journal replay, slabs, persistent branches and
logical limits. The single writer in worldlined serves a Unix socket and
owns FUSE sessions. The Python CLI owns the workspace registry. The stdio MCP
adapter grants session-scoped access. Remote builds use the existing chunk
transport. Swift bridges to banyan and still needs a native FSKit host.

## Release sequence

1. Finish the pending Linux cache, quota, recovery and CLI regression suite.
   The previous remote Rust round trip passed, including a borrowed mount,
   command failure and no-change retry. Existing read timings are too noisy
   to support a speedup claim.
2. Ship all commands together and verify install, upgrade and removal under
   private prefixes. The published engine alone cannot run Banyan, so
   releases now publish the complete signed bundle tarball (engine, daemon,
   CLI, MCP, remote helpers, modules, dashboard) instead of the lone
   `banyan` binary: `package-banyan --mode signed-release` composes it and
   records per-file hashes, `release_gate.sh` binds the tarball hash in the
   OpenSSH-signed manifest, and `publish_release.sh` refuses to publish
   anything unsigned or engine-only (explicit legacy escape hatch aside).
   `unsigned-local` archives remain a local-only testing mode. See
   [INSTALL.md](INSTALL.md#release-modes-unsigned-local-vs-signed-release).
3. Import a clean Git commit once, fork through the daemon, run providers
   in parallel and export via a separate ref without touching the user index.
4. Verify crash reconciliation and physical limits independently of logical
   branch accounting. Retained history and native caches also consume space.
5. Verify Finder on macOS, connect the dashboard to real commands, exercise
   incremental backups, then qualify the assembled package from scratch.
   The packaging hooks can codesign and notarize a supplied `.app` payload
   (`BANYAN_MACOS_APP`, `BANYAN_MACOS_SIGN_IDENTITY`, `BANYAN_NOTARIZE`)
   and fail closed without those credentials, but a production signed
   macOS app still needs the Xcode/FSKit build in `macos/` — until then a
   signed release is the Linux bundle signed via its OpenSSH manifest.

Use disposable BANYAN_HOME directories for manual checks. Legacy tests set WORLDLINE_HOME internally.
The macOS SDK, a Finder session and physical power-cut hardware remain
external requirements. See BANYAN.md for current trust boundaries.
