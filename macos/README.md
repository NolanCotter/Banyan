# Forkweave macOS companion

This Swift package is a development prototype, not an installable Finder
drive. The portable `WorldlineCore` backend has been tested on Linux against
the Rust engine. The FSKit and ServiceManagement branches require a macOS
SDK. SwiftPM on Linux excludes those branches, even when the build log
lists their filenames.

## Verify the storage bridge

From this directory, after building the matching `afs` from source:

```sh
WORLDLINE_TEST_AFS="$PWD/../target/debug/afs" swift test -j 1
```

Without `WORLDLINE_TEST_AFS` the real-engine test is skipped. It uses a
fresh temporary volume and checks isolation, metadata, a binary read larger
than a pipe buffer, short reads at EOF, a partial overwrite, and deletion.
The backend uses `afs write-range VOLUME PATH --offset N --worldline NAME`
with binary stdin. Each invocation accepts up to 16 MiB and applies one
engine transaction. The older v0.1.161 binary lacks this command.

## Integration notes

`ProcessWorldlineBackend` starts a process for each operation. It needs a
compatible executable and direct access to the backing directory. Do not
point it at a volume owned by a running daemon. A signed sandboxed extension
may need an in-process or brokered backend instead. The Swift protocol
separates the projection from this implementation.

The property lists under `Resources` are templates, not a signed extension
bundle. Before distribution, build the extension and containing app with
Xcode on Apple Silicon, validate entitlements and resource access, then
test mounting, writes, unmount and reopen on a disposable volume. Verify
login behavior and Spotlight indexing independently. An enabled login item
alone is not proof that the drive remounts. Directory creation, rename,
links and extended attributes are not implemented in the prototype.
Explicit directory-marker objects created by the Linux FUSE mount
(`agentfs.posix.type=dir`) are recognized as directories when reading,
enumerating, and removing an empty directory; creating one from macOS
still needs marker-attribute write support in the CLI backend.
