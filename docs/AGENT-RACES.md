# Git projects and parallel experiments

Run `banyan init .` in a clean Git checkout with a commit. Banyan imports
tracked blobs, executable bits and symbolic links once. It leaves ignored
files and Git internals behind. Submodules are refused. Run `banyan status`
inside the checkout to find the drive and mount list. Repeating init opens
the existing binding. A moved HEAD blocks export.

## Providers

### Easy setup

If you already have a coding CLI installed, let Banyan detect it:

```sh
banyan race setup            # detect only: writes nothing, runs nothing
banyan race setup --write    # explicit opt-in: create providers.json
banyan race setup --write --provider codex --provider claude --default claude
banyan race "Optimize the database" --agents 2
```

`setup` works before `banyan init` and outside any checkout, because
`providers.json` is global (`$BANYAN_HOME/providers.json`, default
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
  shell that runs `banyan race`, or add the name to `providers.json`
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

Create `$BANYAN_HOME/providers.json` (default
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
- network `proxy`: the same isolated loopback-only namespace, plus one
  controlled way out. A forwarder inside the namespace listens on
  127.0.0.1 and speaks HTTP CONNECT; each request travels over a
  filesystem Unix socket (reachable across network namespaces) to a
  bridge process on the host network. The bridge — never the forwarder —
  validates host and port against the provider spec's `"allowlist"`,
  resolves DNS itself, dials, and pipes bytes. TLS passes end-to-end
  through the pipe; the proxy cannot read it. The coordinator injects
  `HTTPS_PROXY`/`HTTP_PROXY`/`NO_PROXY` into the agent environment, so
  provider CLIs that honor those variables tunnel without configuration.
  `proxy` **requires** a nonempty `"allowlist"` in the provider/benchmark
  spec; without one the run is refused, since proxied-to-everything would
  be isolation theater.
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

Ubuntu 24.04 and later restrict unprivileged user namespaces system-wide
(`kernel.apparmor_restrict_unprivileged_userns=1`), so `off`/`loopback`/
`proxy` probes fail there with `/proc/self/setgroups: Permission denied`
until an administrator sets the sysctl to `0` — the probe error is the
host policy speaking, not a bug in the race tooling.

Allowlist entries are hostnames or literal IPs, lowercased, optionally
with a `:port` suffix. A leading dot matches the host and its subdomains:
`".openai.com"` covers both `openai.com` and `api.openai.com`. Bare
entries without a port permit **only port 443**; write `"host:port"` for
anything else. There are no other wildcards. Templates written by
`race setup` include starting-point allowlists (`api.anthropic.com` for
claude, `api.openai.com`/`chatgpt.com` for codex, and so on) — check them
against what your provider actually calls. After resolving, the bridge
refuses private, loopback, link-local, multicast and reserved addresses
unless the matching entry is a literal IP, so a hostname entry cannot be
bent back onto the host's own network through attacker-controlled DNS.
Non-HTTP traffic does not pass: the forwarder implements CONNECT only.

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
  `proxy` (isolated, allowlisted) or `host` (unrestricted).
- `proxy` egress is only as tight as its allowlist and the provider CLI's
  honor of `HTTPS_PROXY`: a CLI that ignores proxy variables simply has no
  egress (fail-closed). Tunnels are byte pipes to allowlisted destinations,
  not application gateways: the proxy authenticates nothing and inspects
  nothing, so an entry should name exactly the hosts the provider needs —
  the API credentials in the environment are what authorize the calls.
- The in-namespace forwarder necessarily runs outside the Landlock
  filesystem policy (it must reach the bridge socket). It is hardened
  non-dumpable so the agent cannot ptrace-inject into it, and both
  proxy processes die with the race — the forwarder with the agent
  process group, the bridge by parent-death signal if the coordinator
  is SIGKILLed. Each server caps concurrent tunnels at 64; a hostile
  agent can still pin up to that many connections for the race duration,
  which the semi-trusted threat model accepts.
- POSIX shared memory under `/dev/shm` and filesystem Unix sockets in the
  branch/scratch are governed by the Landlock filesystem grants (denied
  for `/dev/shm`, allowed inside the writable dirs), as before; `ipc:
  "private"` covers System V IPC only.

```sh
banyan race "Optimize the database" --agents 5 --provider codex --provider claude --benchmark unit
banyan race status
banyan compare
banyan inspect agent-3
banyan reject agent-2
banyan accept agent-3
banyan commit agent-3 -m "Optimize the database"
```

The foreground race rotates the named adapters across 1–32 branches restored
from one immutable snapshot. The default timeout is 1800 seconds per command.
Use another terminal for status. Each result records its branch, elapsed times,
exit codes and changed paths. Inspect reports the log directory. Files are
private to the local user. A failed provider or benchmark prevents acceptance.

Acceptance performs a strict merge into the Banyan drive. Commit exports
the selected branch into a new Git ref under `refs/heads/worldline/`.
Inspect it with `git log` or `git diff HEAD <ref>`. Existing refs, the index
and checkout are preserved. Race commands address the latest run for that
checkout. Earlier workspaces and logs stay on disk.

Use `banyan race cancel` to request cancellation. The running coordinator
terminates active command groups and releases its mounts. If the coordinator
dies, verify that no processes are still writing and inspect the mounts before
using `banyan race recover`. It requires the project lock and refuses to
mark a mounted branch abandoned. Evaluated branches have immutable snapshots.
The accepted result and Git export both use the frozen contents.

Run `banyan dashboard` inside the checkout. Open the printed loopback URL,
including its private fragment. The server displays real drive allocation,
logical usage, branches, mounted workspaces, past runs and change sizes.
It refreshes every ten seconds. Only ready results from the latest run can
be accepted or rejected. Stop the local server with Ctrl-C.
