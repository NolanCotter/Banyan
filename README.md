# Banyan

Copy-on-write workspace infrastructure for parallel AI coding agents.

Banyan gives each agent a separate writable branch of a project, shares
unchanged file data across branches, and freezes evaluated results for
review, benchmarking, merging or export. It is built for developers and
AI-infrastructure teams evaluating many agent-generated changes at once,
where ordinary Git worktrees multiply checkout overhead and ad-hoc branch
scripts leave lifecycle, quota, provenance and containment-policy problems
to the operator.

Banyan is the developer interface to the copy-on-write storage engine in
this repository. It is not Turso's AgentFS. The Rust crate, storage format
and `banyan` maintenance commands use the Banyan name. The signed
v0.1.161 release contained the engine only; the release pipeline now
produces a complete signed bundle. Source builds bundle the Banyan CLI,
daemon and MCP server alongside it.

## Who it is for

- **AI coding power users** who race several agents or models against the
  same task and need a reliable way to compare, accept and export one result.
- **Developer-tool builders** who need a workspace primitive for agent
  runners, evaluation harnesses or CI systems rather than another coding model.
- **Platform teams** managing concurrent automated patches with quotas,
  retention, protected paths, network policy and reproducible review
  boundaries.

Banyan interoperates with Git checkouts; it does not replace Git hosting,
code review or a complete security sandbox. Same-user host processes remain
outside the race isolation boundary, and untrusted code still needs an
independent sandbox.

## What makes it different

- **Copy-on-write branches.** Workspaces share unchanged file data instead
  of copying the full checkout for every agent.
- **Frozen review results.** An evaluated branch can be inspected, merged
  or exported without worrying that a later edit changed the approved bytes.
- **Workspace policy.** Branches can carry storage, file-count, rate,
  protected-path and expiration limits.
- **Explicit containment controls.** Race providers use Landlock filesystem
  policy and can run in separate network namespaces with egress disabled,
  limited to loopback, or proxied only to an allowlisted set of
  destinations. Requested isolation fails closed rather than silently
  downgrading to the host network.
- **Agent-native access.** Use the Linux FUSE mount with ordinary tools,
  the CLI for automation, the MCP server for agent clients or the Rust
  storage engine directly.
- **Measured trade-offs.** Benchmarks document where Banyan saves disk and
  coordination cost, and where a simple Git worktree remains the better tool
  for a single short-lived workspace.

## Product direction

The initial wedge is a local Linux control plane for parallel coding-agent
workspaces. The near-term roadmap is public beta readiness, external
design-partner validation, hardening of the race containment boundary and a
decision on the macOS companion's scope. See the
[product roadmap](docs/ROADMAP.md).

## Quick start

```sh
scripts/install-banyan
banyan create dev --size 100GB
banyan fork dev experiment --storage 2GB --files 50000 --expires 2h
banyan mount experiment
echo 'first draft' > ~/Banyan/experiment/notes.txt
banyan unmount experiment
banyan diff experiment
```

Formerly Worldline. Existing commands and workspace data remain available. See [upgrade details](docs/INSTALL.md#upgrading-from-worldline).

The example assumes `$HOME/.local/bin` is on `PATH` and Linux FUSE 3 is
available. The size limits apply to logical files, not total disk use.

[Installation](docs/INSTALL.md) · [Workspaces and MCP](docs/BANYAN.md) · [Development drives and Rust builds](docs/DRIVES.md) · [Agent skill](skills/banyan/SKILL.md)

[Download the latest release](https://github.com/NolanCotter/banyan/releases/latest) · [Version history](CHANGELOG.md) · [CLI and API reference](REFERENCE.md) · [Operations](docs/OPERATIONS.md)

> [!WARNING]
> Banyan is experimental. Keep an independent backup of valuable data.
> Starting with **v0.1.161**, opening a volume for writing upgrades its journal
> to `.journal2`. Older binaries refuse upgraded volumes. Before upgrading,
> [verify a backup](docs/OPERATIONS.md) and keep the old binary for rollback.

## Run parallel experiments

Run `banyan race setup` to discover coding CLIs. Use `banyan race setup --write`
to create a new provider configuration or configure [command adapters](docs/AGENT-RACES.md)
outside the project. The Linux runner requires Landlock ABI 3 or newer and
a working FUSE mount. Use trusted adapters and an isolated environment for
untrusted code.

```sh
banyan init .
banyan race "Optimize the database" --agents 5
banyan compare
banyan inspect agent-3
banyan accept agent-3
banyan commit agent-3
```

Each agent starts from the same snapshot. Acceptance merges the frozen
result into the Banyan drive. Export uses that same result to create
a new Git branch without switching your checkout.
Use `banyan dashboard` for a local review session or
`banyan race status` in a second terminal.

In [two Linux workspace benchmarks](docs/WORKSPACES.md), 100 open workspaces
used about 3% of the disk space of ordinary Git worktrees including setup.
With a persistent client, the median time through the first synced edit was
18–20 ms after import. Git took 18–34 ms. Separate CLI invocations cost more.

[Platform qualification](docs/PLATFORM.md) · [Backup and restore](docs/BACKUP.md)

## Using the engine directly

Build from source on Linux with Rust and Cargo, or use the signed Linux x86-64
binary from [Releases](https://github.com/NolanCotter/banyan/releases).
The example uses a fresh temporary directory.

```sh
cargo build --release --locked
banyan=./target/release/banyan
volume="$(mktemp -d)/workspace"

"$banyan" init "$volume"
printf 'original\n' | "$banyan" put "$volume" plan.txt
"$banyan" fork "$volume" main experiment
printf 'revised\n' | "$banyan" put "$volume" plan.txt --worldline experiment

"$banyan" diff "$volume" main experiment
"$banyan" get "$volume" plan.txt  # still prints original
```

Each branch is called a **worldline**. To bring the edit back to `main`, run
`"$banyan" merge "$volume" experiment main --prefer text`.

## How it works

- **Storage** uses immutable, content-addressed chunks and a transaction journal.
  A batch of file changes commits atomically.
- **Agent workflows** can combine reads, transforms, queries and writes in a
  [dependency graph](REFERENCE.md#operation-dags) with optional
  [WebAssembly transforms](REFERENCE.md#webassembly-transform-abi-v0).
- **Access** is available through the `banyan` CLI, a [Rust library](REFERENCE.md#library-sketch)
  and a writable Linux FUSE mount for existing tools.

## Verify a release

From a checkout, use the GitHub CLI and OpenSSH to download the signed
manifest assets plus the complete bundle when the release provides one.
`fetch_release.sh` verifies the bundle against the signed manifest; for
older engine-only releases it falls back to the deprecated `<tag>-banyan`
asset with a clear warning.

```sh
# v0.1.161 is the last legacy engine-only release example; use the newer
# release tag when fetching a complete-bundle release.
tag=banyan-v0.1.161
dest=$(mktemp -d)
./scripts/fetch_release.sh "$tag" NolanCotter/banyan "$dest"
```

The helper uses the signer list shipped with the download as a transport
convenience. To authenticate the publisher, repeat verification with a
signer list you trust independently. For a complete-bundle release (after
substituting that release's tag):

```sh
./scripts/verify_release.sh "$dest/manifest.json" \
  --bundle "$dest/$tag-banyan-linux.tar.gz" \
  --identity banyan-release --allowed-signers /path/to/trusted/allowed_signers
```

For a legacy engine-only release, replace `--bundle …` with
`--binary "$dest/banyan"` and treat the result as engine-only evidence, not a
complete Banyan installation artifact.

## Learn more

| Goal | Guide |
| --- | --- |
| Understand the target customers and validation plan | [Product roadmap](docs/ROADMAP.md) |
| Mount a volume, search files or merge branches | [CLI examples](REFERENCE.md#cli-quick-start) |
| Understand durability and v1 compatibility | [Format contract](docs/FORMAT.md) |
| Back up or recover a volume | [Operations runbook](docs/OPERATIONS.md) |
| Review measured performance and limits | [Benchmarks](REFERENCE.md#benchmark-evidence) · [Readiness audit](docs/PRODUCTION_READINESS.md) |

## License

Banyan and its storage engine are available under either the
[MIT license](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE),
at your option.
