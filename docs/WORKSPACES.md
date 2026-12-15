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

Only ordinary Git worktrees were timed below. These results establish no
performance ranking among the other tools.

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
