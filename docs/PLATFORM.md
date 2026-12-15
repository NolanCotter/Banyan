# Forkweave platform qualification

The Rust AgentFS library owns journal replay, slabs, persistent branches and
logical limits. The single writer in worldlined serves a Unix socket and
owns FUSE sessions. The Python CLI owns the workspace registry. The stdio MCP
adapter grants session-scoped access. Remote builds use the existing chunk
transport. Swift bridges to afs and still needs a native FSKit host.

## Release sequence

1. Finish the pending Linux cache, quota, recovery and CLI regression suite.
   The previous remote Rust round trip passed, including a borrowed mount,
   command failure and no-change retry. Existing read timings are too noisy
   to support a speedup claim.
2. Ship all commands together and verify install, upgrade and removal under
   private prefixes. The published engine alone cannot run Forkweave.
3. Import a clean Git commit once, fork through the daemon, run providers
   in parallel and export via a separate ref without touching the user index.
4. Verify crash reconciliation and physical limits independently of logical
   branch accounting. Retained history and native caches also consume space.
5. Verify Finder on macOS, connect the dashboard to real commands, exercise
   incremental backups, then qualify the assembled package from scratch.

Use disposable FORKWEAVE_HOME directories for manual checks. Legacy tests set WORLDLINE_HOME internally.
The macOS SDK, a Finder session and physical power-cut hardware remain
external requirements. See FORKWEAVE.md for current trust boundaries.
