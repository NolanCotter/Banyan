# Worldline on Linux

Worldline manages development workspaces backed by the AgentFS storage engine.
The executable is `worldline`, not Turso's `agentfs`. Use a disposable
project first. This is an experimental source build.

Install with `scripts/install-worldline` from the repository root. It needs
Forge, Python 3.9+, Linux FUSE 3 and access to `/dev/fuse`. It installs a
private copy of the engine and puts two links in `$HOME/.local/bin`. Set
`PREFIX` to change the destination. With prebuilt binaries, set
`WORLDLINE_BIN_DIR` to the directory containing `afs` and `worldlined`.

```sh
worldline create dev --size 100GB
worldline mount dev
printf 'original\n' > ~/Worldline/dev/example
worldline unmount dev
worldline fork dev experiment --storage 2GB --files 50000 --expires 2h
worldline mount experiment
printf 'edited\n' > ~/Worldline/experiment/example
worldline unmount experiment
worldline diff experiment
worldline snapshot experiment before-merge
worldline merge experiment
worldline restore before-merge inspection
worldline usage inspection
```

`mount` takes an optional empty directory. Different branches can be
mounted for writing concurrently. Close open handles and unmount the
branches involved before a fork, snapshot, diff or merge: the kernel may
still have dirty bytes. A diff compares a branch to the drive's current
main, not necessarily to its fork point. Merges use strict three-way
conflict detection. A restore creates a **new** writable branch. Workspace
and snapshot names are unique within `WORLDLINE_HOME` (by default
`~/.local/share/worldline`).

## Limits and retention

`--size` sets the logical byte limit on main. It does not preallocate a
block device or cap total disk use. For a fixed-size image see
[development drives](DRIVES.md). Branches use independent policies:
`--files` counts namespace entries, `--storage` counts logical bytes
including inherited paths and hard links, `--rate` limits commits per
second, and repeatable `--protect path` protects a path and descendants.
The engine checks the resulting namespace before journal publication.
Existing over-limit data can be reduced. Slab preparation, history and
compiler caches are not covered by logical limits. Use host quotas to bound
physical disk consumption. Rate windows reset on daemon restart.

Expiration stops new commits. Maintenance retires expired branches after
unmount and invokes history-preserving slab collection. `worldline destroy
experiment --confirm` retires a branch manually. Retirement hides the
branch; it does not erase data, release its name, or prune history.

## MCP

Launch `worldline-mcp dev` over stdio with the drive already created.
The argument must be a drive name, not one of its branches. Strict merges
target that drive's `main`. For example, the following client configuration
grants no merge or retirement access:

```json
{
  "mcpServers": {
    "worldline": {
      "command": "worldline-mcp",
      "args": ["dev", "--files", "50000", "--protect", "release"]
    }
  }
}
```

The client must complete `initialize` and `notifications/initialized` before
listing or invoking tools. Each JSON-RPC request must fit on a single line
of at most 64 KiB including the newline. A notification cannot invoke a tool.

By default it can fork, diff, snapshot, restore and inspect usage for the
workspaces created in that session. `--allow-merge` and `--allow-destroy`
are separate operator grants for the session. Omit both for an untrusted
model. Session limits default to eight creations, 2 GB per writable
workspace, 50,000 paths, 100 commits per second and two hours. Override
with `--max-created`, `--storage`, `--files`, `--rate` and `--expires`.
Use `--protect` to restrict writes. A new session does not inherit the
old session's branch grants.

## Failure boundaries

The socket belongs to the drive owner. All processes running as that user
are trusted. MCP restrictions do not sandbox a process with shell or
direct storage access. Put untrusted code in a separate sandbox.
The next request starts the daemon after a crash and replays durable
transactions. Reopen mounts explicitly. A lost reply is ambiguous: check
`worldline status dev` and the diff before retrying. The CLI never retries
a request after sending it. Inspect `drives/dev/daemon.log` under the state
directory for startup errors. A binary upgrade does not replace a running
daemon. Keep backups outside the drive.

## Reproducible checks

With the installed tools on `PATH`, `scripts/demo-worldline` runs a real
fork, edit, comparison and merge against a fresh temporary drive. It uses a
private home, checks both mountpoints before writing, and checks the merged
file. It leaves the synthetic drive in temporary storage for inspection.

For Rust build timings, use the same Forge version, host and storage for
every backend. The shared fixture builds 100 modules, edits one, executes
both binaries and checks their answers, then runs `forge check`. The timed
portion excludes checkout, mounting and population. Use an idle host and
rotate the order across runs.

```sh
python3 scripts/bench_build.py target/release/afs
python3 scripts/bench_build.py /path/to/turso/agentfs --turso
python3 scripts/bench_worktrees.py native git fuse-overlayfs
# Only in a mount namespace where kernel OverlayFS is available:
python3 scripts/bench_worktrees.py overlay
```

Compare the `mounted` rows for full-tree builds. `split` uses a separate
native target directory. The Git control uses a detached worktree. The
overlay controls put the original source tree in the lower layer and edit
through the merged mount. Kernel OverlayFS and fuse-overlayfs are distinct
backends. The controls print their temporary directories and retain them.
