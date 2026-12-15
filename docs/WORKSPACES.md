# Choosing a workspace for a coding agent

Use Forkweave when you want to keep several competing edits open on Linux, run
a check against each one and export the version that passed. The [race
walkthrough](AGENT-RACES.md) covers providers, isolation limits and recovery.

For example, suppose agent 3 passes the test and a later edit changes its
answer from `agent-3` to `altered`. Both strings have seven bytes. Forkweave
accepts and exports the saved answer, even though a size comparison would
miss the change. The [integration test](../tests/project_race.py) exercises
this case with five deterministic workers, checks the original checkout and
also verifies that a failed worker cannot be accepted.

## Where other tools fit

- [Cursor](https://cursor.com/changelog/3-0) runs the same prompt across models
  with `/best-of-n`. [Conduct](https://github.com/ldlac/conduct) provides a
  terminal workflow with side-by-side diffs and a winner selection shortcut.
- [Riftri](https://github.com/assistant-ui/riftri) and
  [simgit](https://github.com/abendrothj/simgit) share data while keeping
  native Git worktrees. Consider them if each worker needs its own Git index.
  [Turso AgentFS](https://turso.tech/blog/agentfs-overlay) offers copy-on-write
  overlays for agent workloads.
- [SwarmAnything](https://github.com/krishhgg/swarmanything) targets repeated
  tool lookups on macOS under sandbox restrictions. Its command startup
  benchmark measures a different operation.

## First synced edit with a persistent client

Each row shows the median time in milliseconds to create a workspace,
read a file, replace it and sync it, across 100 serial creations. All
workspaces stayed open. Each cell is the median of three trial medians.

| Fixture | Forkweave session | Git worktree | simgit overlay | Riftri OverlayFS |
|---|---:|---:|---:|---:|
| With asset | 18.39 | 17.79 | 54.42 | 81.05 |
| Small files | 20.08 | 34.08 | 126.25 | 80.14 |

Forkweave reused a Python client and the running daemon. Git, simgit and
Riftri launched a CLI per workspace and created real linked Git worktrees.
Forkweave mounts have no private Git index. The timings cover different
amounts of Git functionality. Separate Forkweave CLI invocations still pay
interpreter startup. See the original [two-command baseline](#keeping-workspaces-open).

Budget 1.46 seconds with the asset or 9.68 seconds with small files for
initial Forkweave import and session launch.

Update: `forkweave init` now imports offline through bounded streaming
volume commits instead of writing every file through a FUSE mount. The
same 1024 small-file fixture imports in a 0.40 second median (0.388,
0.397, 0.402 across three trials, non-root WSL2) versus the 9.68 seconds
recorded below — the one-time setup cost is no longer a meaningful line
in the totals above. Per-workspace session timings are unchanged. The other tools started from
the existing Git repo and paid any base creation cost on the first add.
For example, at 100 small-file workspaces, median serial creation and edit
time was 2.10 seconds for Forkweave plus 9.68 seconds setup, versus 3.64
seconds for Git. Daemon RSS at 100 was 67.4 and 108.5 MiB respectively for
the asset and small-file fixtures, excluding the client and kernel.

[Raw results](benchmarks/session-wsl2.jsonl) used non-root WSL2 ext4,
Git 2.53.0, release builds of [simgit 0.5.0](https://github.com/abendrothj/simgit/commit/4d4ff48e08febb623c77a355797cd969a44b1804)
with fuse-overlayfs and [Riftri 0.7.2](https://github.com/assistant-ui/riftri/commit/7737e297e60326dd2c92222246beb3ac08368ef5)
in a private user and mount namespace. Both overlay modes were checked.
The tools ran in separate batches on a shared host. Rival disk and RSS
were unmeasured. Forkweave measurements preceded the unmount timeout fix.
A WSL service retained mounts during cleanup of small-file trial 2.
The workload finished before cleanup. Detached synthetic FUSE connections
were released manually. Neither teardown nor recovery is timed.

With all binaries on PATH, run the following on a disposable Linux test
host with FUSE and unprivileged user namespaces enabled.

```sh
export TMPDIR=/var/tmp
python3 scripts/bench_workspaces.py --session > session.jsonl
python3 scripts/bench_workspaces.py --rival simgit > simgit.jsonl
unshare --user --map-current-user --mount --keep-caps python3 scripts/bench_workspaces.py --rival riftri > riftri.jsonl
cat session.jsonl simgit.jsonl riftri.jsonl > comparison.jsonl
python3 scripts/bench_workspaces.py --session --summarize comparison.jsonl
```

## Keeping workspaces open

With 100 workspaces open, Forkweave used about 32× less disk including the
original repo and import on both fixtures. Git got to the first synced edit
about 4–7× faster. For short-lived runs on small repos, consider ordinary
Git worktrees first.

| Fixture | Open | Git added MiB | Forkweave added MiB | Git first edit ms | Forkweave first edit ms |
|---|---:|---:|---:|---:|---:|
| With asset | 10 | 85.67 | 0.13 | 15.3 | 122.4 |
| With asset | 50 | 428.32 | 0.62 | 15.8 | 123.6 |
| With asset | 100 | 856.64 | 1.24 | 16.7 | 123.8 |
| Small files | 10 | 42.07 | 0.13 | 31.2 | 126.5 |
| Small files | 50 | 210.36 | 0.62 | 30.9 | 126.5 |
| Small files | 100 | 420.71 | 1.24 | 32.3 | 126.8 |

Including setup, the asset fixture occupied 27.26 MiB with Forkweave and
874.23 MiB with Git at 100. The small-file totals were 13.55 and 430.11 MiB.
Forkweave import took 1.49 and 9.00 seconds respectively. Daemon resident
memory at 100 reached 76 and 183 MiB respectively. Budget RAM separately.

[Raw measurements](benchmarks/workspaces-99378b99.jsonl) from Linux preview
`99378b99`, Git 2.53.0, non-root WSL2 kernel 6.6.87.2, ext4. Each cell
reports the median of three trials. Edit times use each trial's median over
the first N workspaces. Host load and cache state can affect timing.

### Reproduce

Use a regular Linux user with FUSE 3, Git, Python 3.9+, a disk-backed
temporary directory and the extracted Forkweave bundle on PATH. Allow room
for 100 simultaneous mounts and at least 1 GiB of checkouts.

```sh
TMPDIR=/var/tmp python3 scripts/bench_workspaces.py > results.jsonl
python3 scripts/bench_workspaces.py --summarize results.jsonl
```

Each trial creates a fresh seeded repository. The first fixture has 128
2 KiB files and an 8 MiB binary. The second has 1,024 2 KiB files. Both
include one extra six-byte file. Each workspace reads that file, replaces
it with its own name and calls fsync. At each checkpoint the script checks
every edited copy and the original. It tears down the trial after 100.
The checkpoints within a trial are cumulative. Three trials alternate which
backend goes first.

Allocation sums filesystem blocks once per inode under the repository and
either the Git worktrees or the Forkweave registry. This includes Git admin
files. It excludes the mounted views, underlying empty mount directories,
process memory and filesystem-wide overhead. RSS in the raw data samples the
daemon at checkpoints only. Zero for Git means no daemon was sampled.

Timing covers serial CLI calls through the first synced edit, including
`git worktree add --detach` or `forkweave fork` and `forkweave mount`.
It excludes one-time import, validation across workspaces and teardown.
The timer measures elapsed time through fsync. It provides no power-loss
evidence. These small synthetic trials measure sparse edits. Larger changes,
builds and concurrent agent throughput require separate measurements.
A single race supports up to 32 agents.

## Reuse one client across workspaces

For a program creating many workspaces, start `forkweave session` once.
Wait for `{"ready": 1}` on stdout, then send one JSON array per line.
Each reply arrives on one line. This example assumes an existing drive
named `dev` and two unused workspace names.

```sh
printf '%s\n' '["dev","try1","./try1"]' '["dev","try2","./try2"]' | forkweave session
# Workspaces remain mounted after EOF. When finished, run
forkweave unmount try1
forkweave unmount try2
```

Each request uses the usual fork and mount operations. Inspect the
`result.mount` path before writing. On `error`, inspect the workspace
before retrying. A successful fork survives a failed mount. A disconnect
can leave either operation committed. Use the standalone commands for
custom quotas or native caches. The race coordinator also reuses its
own client process for workspace operations.

If unmount reports that FUSE is still active after local detachment,
another mount namespace may hold a reference. The daemon keeps the branch
and path reserved while that session runs. Close the other reference before
reusing the workspace. A retry will not unmount a new filesystem at that path.

A separate rerun after the lifecycle fix completed the small-file trial
and cleanup without intervention (19.51 ms through the first synced edit,
111,104 KiB daemon RSS at 100). It is excluded from the three-trial medians.
