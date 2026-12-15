# Remote workspaces

Use a trusted SSH host with Python 3 and the project toolchain on its
non-interactive `PATH`. Configure `build-server` in your SSH config and
check `ssh build-server 'python3 --version && cargo --version'` first.
Install the CLI and `forkweave-remote` together. Start with a fresh branch:

```sh
forkweave fork dev experiment
forkweave snapshot experiment before-build
forkweave run experiment --host build-server -- cargo build
forkweave diff experiment
```

`run` borrows an existing branch mount or mounts it privately and unmounts
only its own mount after the helper exits. It never merges into main. The command
runs **on the host**, with the remote tree as its working directory. It has
the permissions of your SSH user. Neither endpoint is a sandbox.

## Data movement

The helper hashes regular files in 256 KiB chunks and sends missing chunks
over SSH. This is a filesystem copy, not a Git checkout. Untracked files,
dotfiles and Git metadata can travel too. Don't use a workspace containing
secrets. Both sides rescan the tree, so zero transferred chunks does not
mean zero disk reads. Native build outputs and chunk stores persist under
`~/.cache/worldline-remote` by default. Logical branch quotas do not bound
the remote host's disk usage.

The remote command gets private Cargo, ccache, sccache, npm, pip, uv,
Python bytecode and temporary directories. At any depth, `target`,
`node_modules`, `.venv`, `__pycache__`, `.mypy_cache`, `.pytest_cache`,
`.ruff_cache` and `.worldline-remote` stay on their own machine. Install
dependencies on the build host; the mirror will not reuse a laptop's
virtual environment. A file such as `target.txt` still travels normally.
Use the helper directly for extra exclusions, for example
`forkweave-remote --host build-server --exclude vendor /absolute/mount -- make`.
The helper keys its mirror by the absolute source path. Never reuse a
standalone path for a different project. For `forkweave run`, the CLI
uses a stable key per drive and branch even when the mountpoint changes.

## Recovery

Changes may come back even when a command exits nonzero. Reconciliation
is not a single filesystem transaction. If a command disconnects, inspect
both trees before retrying. A new push can replace remote-only changes.
When reconciliation detects divergent edits to one path, or a directory
replacement that conflicts with an edit beneath it, it leaves the entire
local tree unchanged. It prints a local recovery directory containing the
remote tree and a sibling `paths.json` listing conflicts. These copies
survive the next push. Review them before copying selected changes back.
They require space for the remote tree, excluding caches. If snapshot
creation fails, preserve the remote mirror before retrying.
A stale `.lock.d` warrants checking whether the
previous command is still running. Do not clear a live lock.

Use `forkweave restore before-build inspection` to recover the pre-run
contents into a separate branch without overwriting the current one.

`python3 tests/remote_roundtrip.py` exercises the directory transport.
Add `--host build-server` to use SSH and a fresh synthetic workspace.
