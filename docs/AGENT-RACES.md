# Git projects and parallel experiments

Run `forkweave init .` in a clean Git checkout with a commit. Forkweave imports
tracked blobs, executable bits and symbolic links once. It leaves ignored
files and Git internals behind. Submodules are refused. Run `forkweave status`
inside the checkout to find the drive and mount list. Repeating init opens
the existing binding. A moved HEAD blocks export.

## Providers

Create `$FORKWEAVE_HOME/providers.json` (default
`~/.local/share/worldline/providers.json`) outside the checkout. Use a trusted
command that supports noninteractive execution. An argv provider receives the
task as one final argument. A stdin provider receives the exact task bytes.
Commands run directly, without shell expansion. For example, with the
corresponding tools installed in /usr/bin or /usr/local/bin:

```json
{
  "default": "codex",
  "providers": {
    "codex": {"argv": ["/usr/local/bin/codex", "exec", "--skip-git-repo-check"], "env": ["OPENAI_API_KEY"]},
    "claude": {"argv": ["/usr/local/bin/claude", "-p"], "input": "stdin", "env": ["ANTHROPIC_API_KEY"]}
  },
  "benchmarks": {"unit": {"argv": ["/usr/bin/python3", "-m", "unittest"]}}
}
```

Only forward credentials to adapters you trust. The executable must support
a fresh HOME and a source tree without .git. Linux Landlock ABI 3 or later
is required. Each process can write its private scratch directory and its
mounted branch. Common system binaries and libraries are readable. These
filesystem rules do not isolate networking, IPC or hostile same-user processes.
Use an independent sandbox for untrusted code. Benchmarks run in the same
workspace after the agent exits and can affect its diff.

```sh
forkweave race "Optimize the database" --agents 5 --provider codex --provider claude --benchmark unit
forkweave race status
forkweave compare
forkweave inspect agent-3
forkweave reject agent-2
forkweave accept agent-3
forkweave commit agent-3 -m "Optimize the database"
```

The foreground race rotates the named adapters across 1–32 branches restored
from one immutable snapshot. The default timeout is 1800 seconds per command.
Use another terminal for status. Each result records its branch, elapsed times,
exit codes and changed paths. Inspect reports the log directory. Files are
private to the local user. A failed provider or benchmark prevents acceptance.

Acceptance performs a strict merge into the Forkweave drive. Commit exports
the selected branch into a new Git ref under `refs/heads/worldline/`.
Inspect it with `git log` or `git diff HEAD <ref>`. Existing refs, the index
and checkout are preserved. Race commands address the latest run for that
checkout. Earlier workspaces and logs stay on disk.

Use `forkweave race cancel` to request cancellation. The running coordinator
terminates active command groups and releases its mounts. If the coordinator
dies, verify that no processes are still writing and inspect the mounts before
using `forkweave race recover`. It requires the project lock and refuses to
mark a mounted branch abandoned. Evaluated branches have immutable snapshots.
The accepted result and Git export both use the frozen contents.

Run `forkweave dashboard` inside the checkout. Open the printed loopback URL,
including its private fragment. The server displays real drive allocation,
logical usage, branches, mounted workspaces, past runs and change sizes.
It refreshes every ten seconds. Only ready results from the latest run can
be accepted or rejected. Stop the local server with Ctrl-C.
