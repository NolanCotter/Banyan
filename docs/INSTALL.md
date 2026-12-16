# Install Forkweave on Linux

Use Python 3.10 or newer, Git, FUSE 3 and a user account with access to
/dev/fuse. No system daemon or allow_other setting is needed. Building from
source also requires the OpenSSL development files (`libssl-dev` on
Debian/Ubuntu, `openssl-devel` on Fedora); the built binaries link the
system OpenSSL 3 runtime. From a trusted source checkout with Forge or
Cargo, run:

```sh
scripts/forkweave install
export PATH="$HOME/.local/bin:$PATH"
forkweave doctor
forkweave --version
```

For a prebuilt archive, extract into a fresh directory and run
`./forkweave-linux/forkweave install`. To upgrade, unmount all projections,
stop each active drive with the old CLI, verify a backup, then run the new
bundle's install command. The launcher switches only after the staged
commands pass their startup checks. Already running daemons retain their
old executable. Use `--prefix /absolute/path` or PREFIX for a custom prefix,
including during removal. `forkweave uninstall` removes owned commands and
marked releases, preserving workspaces and unmarked legacy builds.

Maintainers can build the two binaries with
`forge build --locked --release --bin afs --bin worldlined` and run
`scripts/package-forkweave forkweave-linux.tar.gz`. The archive includes the
engine, daemon, CLI, MCP and remote helpers, project modules and dashboard.
This command creates an unsigned local archive. Verify the release channel
separately before distribution. FORKWEAVE_BIN_DIR selects prebuilt binaries
for a private installation test.

### Disconnected CLI mounts on Linux

If a mount process crashes, a disconnected mount can remain. Confirm the mountpoint with `findmnt --mountpoint "$mountpoint"` and verify that the owning process has exited. As the mounting user, run `fusermount3 -u "$mountpoint"` before remounting.

### Upgrading from Worldline

Use the new installer with the same prefix. It installs `forkweave`,
`forkweave-mcp` and `forkweave-remote` alongside their `worldline` aliases.
The registry stays at `~/.local/share/worldline`. Set `FORKWEAVE_HOME` to
override it. The CLI also reads `WORLDLINE_HOME` when the new variable is
unset. Both names use the same installation lock, daemon and data.

The new CLI mounts under `~/Forkweave` by default. The legacy CLI keeps
`~/Worldline`. Git exports retain `refs/heads/worldline/` so existing
automation continues to work. The engine commands remain `afs` and
`worldlined`. Older RC2 archives contain only the Worldline launchers.

Empty `FORKWEAVE_*` overrides fall back to the corresponding legacy settings.
Before installing an older Worldline bundle, stop all drives and uninstall
with the **current** Forkweave CLI. The old installer cannot remove newer
command links. This only rolls back launchers. Follow the journal compatibility
and backup requirements in the [operations guide](OPERATIONS.md) before
changing engine versions.
