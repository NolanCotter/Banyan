---
name: agentfs
description: Work on an isolated AgentFS branch, run Rust builds outside the versioned tree, and review changes before merging.
---

Use the project's `afs` binary, not Turso's `agentfs`. Check `afs --version`.
Use a build containing the FUSE mtime fix, not v0.1.161. Confirm the exact
volume or drive image, base branch and task before writing. A writable open
can upgrade older volumes; verify a backup first. Never initialize over an
existing volume. A mount is not a sandbox for untrusted code.

For a Linux image with `afs-drive` on PATH:

1. `afs-drive run "$image" worldlines`. Choose a fresh task name, never
   reuse a branch without checking its owner. If busy, leave the mount alone.
2. `afs-drive run "$image" fork main "$task"`. Use the requested base if different.
3. `point=$(mktemp -d)`. Run `afs-drive dev "$image" "$point" "$task" bash`
   in a persistent shell. Work only in that mounted tree. Keep the provided
   `CARGO_TARGET_DIR`; run `forge check` and relevant tests there. Do not
   copy secrets, build output or other checkouts into the branch.
4. Exit the shell after closing editors and child processes. Wait for unmount.
   Run `afs-drive run "$image" diff main "$task"` and inspect changed content
   with `afs-drive run "$image" get PATH --worldline "$task"`. Report tests,
   paths, branch and retained cache location. A path diff is not a content review.
5. Only on explicit merge approval, recheck the diff and run
   `afs-drive run "$image" merge "$task" main`. Stop on conflicts; do not
   force a preference. Check `afs-drive run "$image" doctor` afterwards.

For a directory volume use `afs fork "$vol" main "$task"`, then
`afs mount "$vol" "$point" --worldline "$task"` in a dedicated process.
Verify the mount before writing, set `CARGO_TARGET_DIR` to a fresh private
native directory, and unmount only your own projection with
`fusermount3 -u "$point"`. Wait for exit before `afs diff "$vol" main "$task"`.
Only one writer per volume. Leave other agents' files, branches and caches alone.
