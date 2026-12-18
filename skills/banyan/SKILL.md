---
name: banyan
description: Work on an isolated Banyan branch or volume, run Rust builds outside the versioned tree, and review changes before merging.
---

For a named Banyan drive use `banyan status "$drive"` first. Do not
open the daemon's backing volume directly. If only MCP is available, use the
granted `workspace_*` tools, not a shell workaround for denied operations.

1. Choose a fresh branch name. Run `banyan fork "$drive" "$task"` with
   the operator's storage, file-count, protected-path and expiration limits.
2. Create an empty directory with `point=$(mktemp -d)` and run
   `banyan mount "$task" "$point"`. Confirm `mountpoint -q "$point"`
   before writing. Each branch gets one writable mount; never reuse another
   task's projection. Use a private native `CARGO_TARGET_DIR` for builds.
3. Test, close open files, leave the tree, then `banyan unmount "$task"`.
   Run `banyan diff "$task"`. Inspect file contents before approval.
4. A snapshot is immutable: `banyan snapshot "$task" "$saved"`.
   `banyan restore "$saved" "$new"` creates a separate writable branch.
   Merge only with explicit approval via `banyan merge "$task"`. A
   disconnected request may have committed; inspect status before retrying.

For legacy images and directory volumes use this project's `banyan` binary,
not Turso's `agentfs`. Check `banyan --version`.
Use a build containing the FUSE mtime fix, not v0.1.161. Confirm the exact
volume or drive image, base branch and task before writing. A writable open
can upgrade older volumes; verify a backup first. Never initialize over an
existing volume. A mount is not a sandbox for untrusted code.

For a Linux image with `banyan-drive` on PATH:

1. `banyan-drive run "$image" worldlines`. Choose a fresh task name, never
   reuse a branch without checking its owner. If busy, leave the mount alone.
2. `banyan-drive run "$image" fork main "$task"`. Use the requested base if different.
3. `point=$(mktemp -d)`. Run `banyan-drive dev "$image" "$point" "$task" bash`
   in a persistent shell. Work only in that mounted tree. Keep the provided
   `CARGO_TARGET_DIR`; run `forge check` and relevant tests there. Do not
   copy secrets, build output or other checkouts into the branch.
4. Exit the shell after closing editors and child processes. Wait for unmount.
   Run `banyan-drive run "$image" diff main "$task"` and inspect changed content
   with `banyan-drive run "$image" get PATH --worldline "$task"`. Report tests,
   paths, branch and retained cache location. A path diff is not a content review.
5. Only on explicit merge approval, recheck the diff and run
   `banyan-drive run "$image" merge "$task" main`. Stop on conflicts; do not
   force a preference. Check `banyan-drive run "$image" doctor` afterwards.

For a directory volume use `banyan fork "$vol" main "$task"`, then
`banyan mount "$vol" "$point" --worldline "$task"` in a dedicated process.
Verify the mount before writing, set `CARGO_TARGET_DIR` to a fresh private
native directory, and unmount only your own projection with
`fusermount3 -u "$point"`. Wait for exit before `banyan diff "$vol" main "$task"`.
Only one writer per volume. Leave other agents' files, branches and caches alone.
