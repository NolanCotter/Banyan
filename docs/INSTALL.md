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
engine (`afs`, `worldlined`), daemon, CLI, MCP and remote helpers, project
modules, dashboard, Worldline alias symlinks, this install guide and a
`BUNDLE-MANIFEST.json` listing the SHA-256 of every payload file.
`FORKWEAVE_BIN_DIR` selects prebuilt binaries for a private installation
test.

## Release modes: unsigned-local vs signed-release

Packaging has exactly two modes, selected with `--mode` /
`AGENTFS_RELEASE_MODE`. They are not interchangeable:

| | `unsigned-local` (default) | `signed-release` |
| --- | --- | --- |
| Signing | None. The archive is **not signed** and must never be published as a release. | The gate manifest binding the bundle tarball SHA-256 and per-file contents is OpenSSH-signed (`scripts/sign_release.sh`); a supplied macOS `.app` must also pass `codesign` (and notarization when requested) inside the bundle. |
| Verification | `verify_release.sh --unsigned-local --bundle …` (hash checks only, no signature claim) | `verify_release.sh … --bundle …` with an independently trusted `allowed_signers` |
| Publishing | Refused by `publish_release.sh` | Required; `publish_release.sh` re-verifies before uploading |

The canonical signed pipeline is `scripts/release_gate.sh`. With
`AGENTFS_RELEASE_MODE=signed-release` plus `AGENTFS_RELEASE_KEY`,
`AGENTFS_RELEASE_ALLOWED_SIGNERS` and `AGENTFS_RELEASE_IDENTITY` set, the
gate builds, composes the bundle with `package-forkweave --mode
signed-release`, writes `agentfs-build-manifest.json` (legacy `afs` hash
plus `artifact.sha256`, `bundle.contents`, `binaries` and `macos` fields),
signs it, verifies the bundle against it, and only then — with
`AGENTFS_RELEASE_PUBLISH=github` — publishes the complete bundle tarball.
Publishing a lone engine binary is refused by default; the old
engine-only path needs the explicit `AGENTFS_ALLOW_ENGINE_ONLY_RELEASE=1`
escape hatch and is deprecated. Releases also carry a `<tag>-afs`
compatibility asset extracted from the verified bundle for older
engine-only automation. `fetch_release.sh` prefers the complete bundle and
falls back to that asset only for legacy releases; the bundle tarball is
the primary artifact.

To verify a downloaded signed bundle before installing:

```sh
gh release download "$tag" --repo NolanCotter/agentfs --dir "$dest" \
  -p "$tag-forkweave-linux.tar.gz" -p "$tag-build-manifest.json" \
  -p "$tag-build-manifest.json.sig" -p "$tag-allowed_signers"
# Rename the manifest/signature to a plain pair, then verify with a signer
# list you trust independently of the download:
mv "$dest/$tag-build-manifest.json" "$dest/manifest.json"
mv "$dest/$tag-build-manifest.json.sig" "$dest/manifest.json.sig"
scripts/verify_release.sh "$dest/manifest.json" \
  --allowed-signers /path/to/trusted/allowed_signers \
  --identity agentfs-release \
  --bundle "$dest/$tag-forkweave-linux.tar.gz"
tar -xzf "$dest/$tag-forkweave-linux.tar.gz" -C "$dest"
"$dest/forkweave-linux/forkweave" install
```

### macOS payload signing and notarization hooks

`package-forkweave --macos-app path/to/Forkweave.app` (or
`AGENTFS_MACOS_APP`) includes a prebuilt `.app` in the bundle. This script
does not build the Swift app — see [macOS README](../macos/README.md); the
FSKit app is not yet a shippable product. In `signed-release` mode the
hooks fail closed before any archive is written:

- `AGENTFS_MACOS_SIGN_IDENTITY` (Developer ID) and a `codesign` tool must
  be present; the staged `.app` is codesigned (`--deep --timestamp`, plus
  `AGENTFS_MACOS_ENTITLEMENTS` when set) and verified.
- `AGENTFS_NOTARIZE=1` additionally requires `AGENTFS_NOTARY_PROFILE` naming
  a keychain-stored credential profile created with `xcrun notarytool
  store-credentials`, plus `xcrun`; the `.app` is zipped, submitted with
  `notarytool --wait`, and stapled. Raw app passwords are intentionally not
  accepted in process argv.
  Credentials are never written into the bundle or manifest.

External blockers for a real signed macOS payload remain: a Developer ID
certificate on a macOS host with Xcode tools, notarization credentials,
and a production FSKit extension build (inside-out signing) in `macos/`.
On a Linux bundle without an `.app` payload, "signed" means the OpenSSH
manifest signature over the bundle hashes.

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
