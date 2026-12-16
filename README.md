# Forkweave

A Linux filesystem for running coding agents in parallel. Mount a branch as
a directory, edit it with ordinary tools, then review and merge the changes.
Branches share unchanged file data.

Forkweave is the developer interface to this repository's AgentFS storage
engine. It is not Turso's AgentFS. The Rust crate, storage format and `afs`
maintenance commands keep their existing names. The signed v0.1.161 release
contained the engine only; the release pipeline now produces a complete
signed bundle. Source builds bundle the Forkweave CLI, daemon and MCP
server alongside it.

```sh
scripts/install-forkweave
forkweave create dev --size 100GB
forkweave fork dev experiment --storage 2GB --files 50000 --expires 2h
forkweave mount experiment
echo 'first draft' > ~/Forkweave/experiment/notes.txt
forkweave unmount experiment
forkweave diff experiment
```

Formerly Worldline. Existing commands and workspace data remain available. See [upgrade details](docs/INSTALL.md#upgrading-from-worldline).

The example assumes `$HOME/.local/bin` is on `PATH` and Linux FUSE 3 is
available. The size limits apply to logical files, not total disk use.

[Installation](docs/INSTALL.md) · [Workspaces and MCP](docs/FORKWEAVE.md) · [Development drives and Rust builds](docs/DRIVES.md) · [Agent skill](skills/agentfs/SKILL.md)

[Download the latest release](https://github.com/NolanCotter/agentfs/releases/latest) · [Version history](CHANGELOG.md) · [CLI and API reference](REFERENCE.md) · [Operations](docs/OPERATIONS.md)

> [!WARNING]
> AgentFS is experimental. Keep an independent backup of valuable data.
> Starting with **v0.1.161**, opening a volume for writing upgrades its journal
> to `.journal2`. Older binaries refuse upgraded volumes. Before upgrading,
> [verify a backup](docs/OPERATIONS.md) and keep the old binary for rollback.

## Run parallel experiments

Run `forkweave race setup` to discover coding CLIs. Use `forkweave race setup --write`
to create a new provider configuration or configure [command adapters](docs/AGENT-RACES.md)
outside the project. The Linux runner requires Landlock ABI 3 or newer and
a working FUSE mount. Use trusted adapters and an isolated environment for
untrusted code.

```sh
forkweave init .
forkweave race "Optimize the database" --agents 5
forkweave compare
forkweave inspect agent-3
forkweave accept agent-3
forkweave commit agent-3
```

Each agent starts from the same snapshot. Acceptance merges the frozen
result into the Forkweave drive. Export uses that same result to create
a new Git branch without switching your checkout.
Use `forkweave dashboard` for a local review session or
`forkweave race status` in a second terminal.

In [two Linux workspace benchmarks](docs/WORKSPACES.md), 100 open workspaces
used about 3% of the disk space of ordinary Git worktrees including setup.
With a persistent client, the median time through the first synced edit was
18–20 ms after import. Git took 18–34 ms. Separate CLI invocations cost more.

[Platform qualification](docs/PLATFORM.md) · [Backup and restore](docs/BACKUP.md)

## Using the engine directly

Build from source on Linux with Rust and Cargo, or use the signed Linux x86-64
binary from [Releases](https://github.com/NolanCotter/agentfs/releases).
The example uses a fresh temporary directory.

```sh
cargo build --release --locked
afs=./target/release/afs
volume="$(mktemp -d)/workspace"

"$afs" init "$volume"
printf 'original\n' | "$afs" put "$volume" plan.txt
"$afs" fork "$volume" main experiment
printf 'revised\n' | "$afs" put "$volume" plan.txt --worldline experiment

"$afs" diff "$volume" main experiment
"$afs" get "$volume" plan.txt  # still prints original
```

Each branch is called a **worldline**. To bring the edit back to `main`, run
`"$afs" merge "$volume" experiment main --prefer text`.

## How it works

- **Storage** uses immutable, content-addressed chunks and a transaction journal.
  A batch of file changes commits atomically.
- **Agent workflows** can combine reads, transforms, queries and writes in a
  [dependency graph](REFERENCE.md#operation-dags) with optional
  [WebAssembly transforms](REFERENCE.md#webassembly-transform-abi-v0).
- **Access** is available through the `afs` CLI, a [Rust library](REFERENCE.md#library-sketch)
  and a writable Linux FUSE mount for existing tools.

## Verify a release

From a checkout, use the GitHub CLI and OpenSSH to download the signed
manifest assets plus the complete bundle when the release provides one.
`fetch_release.sh` verifies the bundle against the signed manifest; for
older engine-only releases it falls back to the deprecated `<tag>-afs`
asset with a clear warning.

```sh
# v0.1.161 is the last legacy engine-only release example; use the newer
# release tag when fetching a complete-bundle release.
tag=agentfs-v0.1.161
dest=$(mktemp -d)
./scripts/fetch_release.sh "$tag" NolanCotter/agentfs "$dest"
```

The helper uses the signer list shipped with the download as a transport
convenience. To authenticate the publisher, repeat verification with a
signer list you trust independently. For a complete-bundle release (after
substituting that release's tag):

```sh
./scripts/verify_release.sh "$dest/manifest.json" \
  --bundle "$dest/$tag-forkweave-linux.tar.gz" \
  --identity agentfs-release --allowed-signers /path/to/trusted/allowed_signers
```

For a legacy engine-only release, replace `--bundle …` with
`--binary "$dest/afs"` and treat the result as engine-only evidence, not a
complete Forkweave installation artifact.

## Learn more

| Goal | Guide |
| --- | --- |
| Mount a volume, search files or merge branches | [CLI examples](REFERENCE.md#cli-quick-start) |
| Understand durability and v1 compatibility | [Format contract](docs/FORMAT.md) |
| Back up or recover a volume | [Operations runbook](docs/OPERATIONS.md) |
| Review measured performance and limits | [Benchmarks](REFERENCE.md#benchmark-evidence) · [Readiness audit](docs/PRODUCTION_READINESS.md) |
