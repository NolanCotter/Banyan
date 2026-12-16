# Git projects and parallel experiments

Run `forkweave init .` in a clean Git checkout with a commit. Forkweave imports
tracked blobs, executable bits and symbolic links once. It leaves ignored
files and Git internals behind. Submodules are refused. Run `forkweave status`
inside the checkout to find the drive and mount list. Repeating init opens
the existing binding. A moved HEAD blocks export.

## Providers

### Easy setup

If you already have a coding CLI installed, let Forkweave detect it:

```sh
forkweave race setup            # detect only: writes nothing, runs nothing
forkweave race setup --write    # explicit opt-in: create providers.json
forkweave race setup --write --provider codex --provider claude --default claude
forkweave race "Optimize the database" --agents 2
```

`setup` works before `forkweave init` and outside any checkout, because
`providers.json` is global (`$FORKWEAVE_HOME/providers.json`, default
`~/.local/share/worldline/providers.json`). Like `status`, `cancel` and
`recover`, `setup` is a reserved race word, so it cannot be used alone as
task text. The JSON report lists, per provider, the candidate paths found,
the resolved path, whether the key env vars are set (names only, never
values), known config directories present under your real HOME, warnings,
and the template that `--write` would use.

Templates are offered for `codex` (`exec --skip-git-repo-check`), `claude`
(`-p`, stdin), `opencode` (`run`), `gemini` (`-p`) and `aider`
(`--message`), with candidate API-key env vars (`OPENAI_API_KEY`,
`ANTHROPIC_API_KEY`, `GEMINI_API_KEY`/`GOOGLE_API_KEY` as applicable). They
are starting points: check your version's `<cli> --help` before racing. No
template adds a permission-bypass flag (such as `--yolo`, `--auto` or
`--dangerously-skip-permissions`); if a provider stops to ask for tool
approval in a noninteractive run, adjust its template deliberately.

Safety guarantees of `race setup`:

- **Opt-in writing.** Without `--write` it writes nothing. With `--write`
  it creates `providers.json` only if absent, with mode `0600`, and only
  via an exclusive create.
- **No overwrite, no merge.** If `providers.json` already exists (valid or
  not), `--write` refuses and leaves it byte-for-byte unchanged. Edit it
  manually to add providers or env names; existing settings are otherwise
  untouched, and no project state is needed or modified.
- **No execution.** Detection uses PATH and filesystem checks only. It
  never runs a candidate (not even `--version`) and never reads credential
  or config contents — only whether env var *names* are set and whether
  known config paths exist.
- **Sandbox-ready only.** A provider is written only if its resolved path
  is executable from a Landlock-readable prefix (`/usr`, `/bin`, `/lib`,
  `/lib64`, `/nix/store`, `/etc/ssl`, mirroring `wl_sandbox.py`). A
  home-installed binary such as `~/.local/bin/codex` is detected and
  reported, but skipped until it is installed under one of those prefixes
  (a symlink resolving there, as Nix profiles do, works). Symlinks are
  followed for this check and the resolved absolute path is written.
- **Env by name, only if set.** A template's `env` list contains only the
  candidate keys present in the setup shell. Re-export the same key in the
  shell that runs `forkweave race`, or add the name to `providers.json`
  manually.

Limits you should know before trusting a written template: race agents
run with a fresh HOME (their scratch directory), so file-based auth and
config under your real HOME — `~/.codex`, `~/.claude`,
`~/.config/opencode`, `~/.gemini`, `~/.aider.conf.yml` — are invisible
inside the sandbox; use a forwarded API-key env var instead. Detection
checks the executable path only and does not run the provider, so a script
CLI whose interpreter/runtime (for example `node` from an npm install
under HOME) lives outside the sandbox prefixes or off the sandbox
`PATH` (`/bin:/usr/bin`) may still fail when the race starts. Setup does
not add benchmarks; add your own under `"benchmarks"` as below.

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
filesystem rules do not isolate networking, IPC or hostile same-user processes
(see "Network and IPC isolation" below for what does, and what still does
not). Use an independent sandbox for untrusted code. Benchmarks run in the
same workspace after the agent exits and can affect its diff.

### Network and IPC isolation

Landlock never isolates networking or IPC: a sandboxed process can still
open TCP connections, reach abstract Unix sockets, and use System V IPC.
That isolation is done with Linux namespaces instead, entered by a small
helper (`wl_race.py --isolation-exec`) that runs before the Landlock
sandbox execs the provider. The helper creates a user namespace and maps
only the coordinator's own uid/gid to themselves, so no root and no
`unshare` binary are needed, file ownership inside the branch is unchanged,
and the provider keeps the same pid/session (the deathwatch and timeout
kill behave as before). Each agent and benchmark gets its own namespaces.

Modes, settable per race (`--network`, `--ipc`), per provider or benchmark
(`"network"` / `"ipc"` keys in `providers.json`), or for the whole file
(top-level `"isolation": {"network": "off", "ipc": "private"}`).
Precedence: CLI > provider > top-level `"isolation"` > default.
Provider/benchmark specs use a fixed key allowlist; unknown keys — including
mistyped or case-varied isolation keys — are rejected loudly rather than
silently downgrading the race to host networking.

- network `host` (default): the host network namespace, unrestricted.
  This is the legacy behaviour, and hosted provider CLIs that call an API
  need it. It is recorded as `"enforced": false` in the run result.
- network `off`: a new, empty network namespace. External connections,
  loopback connections and host abstract Unix sockets all fail
  (`ENETUNREACH`/`ECONNREFUSED`); even `lo` stays down.
- network `loopback`: a new network namespace with only `lo` raised
  (done by the helper before exec, while it still holds in-namespace
  capabilities). Loopback inside the agent works; nothing external and no
  host or sibling-agent abstract socket is reachable.
- ipc `host` (default) / `private`: `private` adds a new System V IPC
  namespace (shared memory, semaphores, message queues are the agent's own).

Every run result records the resolved mode and its source
(`run.isolation`: `network`, `network_source`, `ipc`, `ipc_source`,
`enforced`). Requested isolation **fails closed**: before a provider
starts — and again before the race snapshot/scaffolding is created — a
throwaway probe subprocess with a minimal environment must prove the
namespaces can be entered (different net/IPC namespace than the coordinator,
loopback actually connecting when requested). If unprivileged user namespaces are
disabled, the agent is refused with an error naming the requested mode —
it is never silently run on the host network. To run unisolated, say so
explicitly with `--network host` (and `--ipc host`) or remove the keys.

Residual limits, precisely:

- Same-user host processes are **not** isolated by any of this. A hostile
  process running as you can still signal or (subject to `ptrace_scope`)
  ptrace a racing agent, because uid/gid are deliberately preserved.
  Namespaces here isolate the agent *from the host network and IPC*, not
  the host from a same-uid attacker. Use an independent sandbox (ideally a
  different user or machine) for untrusted code.
- Only the primary uid/gid are mapped; supplementary groups are unmapped
  inside the namespace, and setuid/setgid provider binaries lose their
  privilege transition. Providers that need either will misbehave under
  `off`/`loopback`/`private` — another reason `host` stays the default.
- `off` also removes loopback, so providers that talk to a local sidecar
  on 127.0.0.1 need `loopback`, and providers that call a hosted API need
  `host` (or a future proxy endpoint — not provided yet).
- POSIX shared memory under `/dev/shm` and filesystem Unix sockets in the
  branch/scratch are governed by the Landlock filesystem grants (denied
  for `/dev/shm`, allowed inside the writable dirs), as before; `ipc:
  "private"` covers System V IPC only.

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
