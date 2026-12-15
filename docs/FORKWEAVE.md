# Forkweave on Linux

Forkweave manages development workspaces backed by the AgentFS storage engine.
The executable is `forkweave`, not Turso's `agentfs`. Use a disposable
project first. This is an experimental source build.

Install with `scripts/install-forkweave` from the repository root. It needs
Forge or Cargo, Python 3.10+, Linux FUSE 3 and access to `/dev/fuse`. It installs a
private copy of the engine and puts three commands and three legacy aliases in `$HOME/.local/bin`. Set
`PREFIX` to change the destination. With prebuilt binaries, set
`FORKWEAVE_BIN_DIR` to the directory containing `afs` and `worldlined`.

```sh
forkweave create dev --size 100GB
forkweave mount dev
printf 'original\n' > ~/Forkweave/dev/example
forkweave unmount dev
forkweave fork dev experiment --storage 2GB --files 50000 --expires 2h
forkweave mount experiment
printf 'edited\n' > ~/Forkweave/experiment/example
forkweave unmount experiment
forkweave diff experiment
forkweave snapshot experiment before-merge
forkweave merge experiment
forkweave restore before-merge inspection
forkweave usage inspection
```

`mount` takes an optional empty directory. Different branches can be
mounted for writing concurrently. Close open handles and unmount the
branches involved before a fork, snapshot, diff or merge: the kernel may
still have dirty bytes. A diff compares a branch to the drive's current
main, not necessarily to its fork point. Merges use strict three-way
conflict detection. A restore creates a **new** writable branch. Workspace
and snapshot names are unique within `FORKWEAVE_HOME` (by default
`~/.local/share/worldline`).

## Native build output

`forkweave dev experiment -- cargo build` runs in the branch with native
Cargo output. Omit `-- cargo build` for an interactive shell. The command
borrows an existing mount or mounts the branch itself and unmounts it on
exit. Close editors and background jobs before leaving the shell.

Each drive and branch has its own `build-cache` directory outside the
projection. Cargo target and build directories, uv's project environment,
Python bytecode, npm downloads and pip downloads use this location. These
settings apply to child processes, not to unrelated editor sessions.
When `dev` creates its own mount, it also redirects directories named
`target`, `node_modules` and `.venv` at any depth to branch-specific host
storage. These names shadow existing versioned paths until unmount.
An existing mount keeps its original settings: use `forkweave mount
experiment --native-caches` to opt in explicitly. Ordinary `mount` leaves
these directories versioned. Branches with limits or protected paths
always use the versioned projection so cache writes through the mount
cannot skip policy checks. The mount response reports `native_caches`.
Environment-directed outputs outside the mount remain host files.
Native output persists across
commands, does not merge, and does not count toward logical branch quotas.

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
unmount and invokes history-preserving slab collection. `forkweave destroy
experiment --confirm` retires a branch manually. Retirement hides the
branch; it does not erase data, release its name, or prune history.

## MCP

Launch `forkweave-mcp dev` over stdio with the drive already created.
The argument must be a drive name, not one of its branches. Strict merges
target that drive's `main`. For example, the following client configuration
grants no merge or retirement access:

```json
{
  "mcpServers": {
    "forkweave": {
      "command": "forkweave-mcp",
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

## Brokered file operations

The daemon socket also exposes a small file-I/O protocol intended for
brokers that cannot or must not open the backing volume directly: list,
stat, bounded reads, put/write, truncate, delete, mkdir, rename, hard-link,
symlink, and attribute set/removal. Requests and replies are newline-delimited JSON;
binary payloads are lowercase hex in `data_hex`/`data` and are capped at
1 MiB per operation. The frame cap is 4 MiB; large directory listings are
fetched in bounded pages rather than one unbounded reply. The macOS
`BrokeredWorldlineBackend` uses this protocol. It is a local convenience
and privilege-separation seam, not an authentication boundary.

## Failure boundaries

The socket belongs to the drive owner. All processes running as that user
are trusted, and the file-I/O operations above can mutate writable branches
without spawning `afs`. MCP restrictions do not sandbox a process with shell,
socket, or direct storage access. Put untrusted code in a separate sandbox.
The next request starts the daemon after a crash and replays durable
transactions. Reopen mounts explicitly. The daemon does not request
`allow_other`. A crash with active mounts may leave a disconnected FUSE
mount. Confirm its path and ownership with `findmnt` before using
`fusermount3 -u` on that stale mount only. A lost reply is ambiguous: check
`forkweave status dev` and the diff before retrying. The CLI never retries
a request after sending it. Inspect `drives/dev/daemon.log` under the state
directory for startup errors. A binary upgrade does not replace a running
daemon. Before upgrading, unmount every branch and run `forkweave stop dev`
using the current installation. This checkpoints the drive and waits for
the daemon to exit. An already stopped drive stays stopped; the next
`forkweave status dev` starts it again. Keep backups outside the drive.

If an interrupted fork, snapshot or restore leaves a name reserved, first
check `forkweave status dev`, then unmount and `forkweave stop dev`.
Run `forkweave recover experiment` with the reserved name. It checks the
offline volume, preserves committed names (including retired branches),
and moves an uncommitted reservation to the reported backup path. It does
not retry a write or remove volume data. A live creation holds an exclusive
lock and cannot be recovered. If the drive itself is missing, restore it
before attempting to recover its branches.

## Reproducible checks

With the installed tools on `PATH`, `scripts/demo-forkweave` runs a real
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

## Disconnected mounts

The Linux CLI records each mount's kernel mount ID, device, boot ID,
namespace, owner, source and path. Before mount, dev or run, it checks a
previous receipt. Only an exact match returning ENOTCONN is eligible for
ordinary unmount. A replaced, live or unidentified mount stays in place.
Use `forkweave recover-mount NAME` to run the same check explicitly. A
successful remount reopens the journal. Unsynced application buffers cannot
be recovered. Reservation recovery remains a separate offline operation.

Native cache directories are separate storage. Rename across the cache
boundary returns EXDEV. Copy, verify and then unlink if a move is needed.
