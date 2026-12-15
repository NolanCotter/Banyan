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
