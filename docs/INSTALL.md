# Install Worldline on Linux

Use Python 3.10 or newer, Git, FUSE 3 and a user account with access to
/dev/fuse. No system daemon or allow_other setting is needed. From a trusted
source checkout with Forge or Cargo, run:

```sh
scripts/worldline install
export PATH="$HOME/.local/bin:$PATH"
worldline doctor
worldline --version
```

For a prebuilt archive, extract into a fresh directory and run
`./worldline-linux/worldline install`. To upgrade, unmount all projections,
stop each active drive with the old CLI, verify a backup, then run the new
bundle's install command. The launcher switches only after the staged
commands pass their startup checks. Already running daemons retain their
old executable. Use `--prefix /absolute/path` or PREFIX for a custom prefix,
including during removal. `worldline uninstall` removes owned commands and
marked releases, preserving workspaces and unmarked legacy builds.

Maintainers can build the two binaries with
`forge build --locked --release --bin afs --bin worldlined` and run
`scripts/package-worldline worldline-linux.tar.gz`. The archive includes the
engine, daemon, CLI, MCP and remote helpers, project modules and dashboard.
This command creates an unsigned local archive. Verify the release channel
separately before distribution. WORLDLINE_BIN_DIR selects prebuilt binaries
for a private installation test.

### Disconnected CLI mounts on Linux

If a mount process crashes, a disconnected mount can remain. Confirm the mountpoint with `findmnt --mountpoint "$mountpoint"` and verify that the owning process has exited. As the mounting user, run `fusermount3 -u "$mountpoint"` before remounting.
