# Forkweave macOS companion

This Swift package is a development prototype, not an installable Finder
drive. The portable `WorldlineCore` backend has been tested on Linux against
the Rust engine. The FSKit and ServiceManagement branches require a macOS
SDK. SwiftPM on Linux excludes those branches, even when the build log
lists their filenames.

## Verify the storage bridge

From this directory, after building the matching `afs` and `worldlined` from source:

```sh
WORLDLINE_TEST_AFS="$PWD/../target/debug/afs" \
WORLDLINE_TEST_WORLDLINED="$PWD/../target/debug/worldlined" \
swift test -j 1
```

Without `WORLDLINE_TEST_AFS` the real-engine tests are skipped; without
`WORLDLINE_TEST_WORLDLINED` the brokered-daemon test is skipped. They use
fresh temporary volumes and check isolation, metadata, a binary read larger
than a pipe buffer, short reads at EOF, a partial overwrite, directory
creation, rename, symlinks, hard links, truncation, xattr encoding, and deletion.
The process backend uses `afs write-range VOLUME PATH --offset N --worldline NAME`
with binary stdin. Each invocation accepts up to 16 MiB and applies one
engine transaction. The older v0.1.161 binary lacks this command.

## Integration notes

`ProcessWorldlineBackend` starts a process for each operation. It needs a
compatible executable and direct access to the backing directory. Do not
point it at a volume owned by a running daemon; it remains the development
and test backend.

`BrokeredWorldlineBackend` is the production-shaped backend seam. It speaks
newline-delimited JSON RPC to the owner-only `worldlined` Unix socket and
never opens the backing volume directly. The daemon now serves list, stat,
bounded binary reads, put/write, truncate, delete, mkdir, rename, hard-link,
symlink, and attr update/removal operations. Binary payloads are hex-encoded and
capped at 1 MiB per RPC; larger Swift writes are chunked. This trades hex
encoding overhead for a small, auditable local protocol and eliminates the
process-per-operation boundary. The intended sandbox posture is that the extension needs only the
socket while a brokered daemon owns the storage directory; the exact FSKit
sandbox exceptions required for that socket still must be validated in a
signed Xcode build.

At mount time pass `broker=/path/to/engine.sock` explicitly. If the resource
is a Forkweave `volume` child and the parent `engine.sock` exists, the
extension selects that broker automatically; otherwise it falls back to
`afs=/path/to/afs` and `ProcessWorldlineBackend`.

The property lists under `Resources` are templates, not a signed extension
bundle. Before distribution, build the extension and containing app with
Xcode on Apple Silicon, validate entitlements and resource access, then
test mounting, writes, unmount and reopen on a disposable volume. Verify
login behavior and Spotlight indexing independently. An enabled login item
alone is not proof that the drive remounts.

The projection now wires directory creation, rename, hard links, symlinks,
truncation, mode/uid/gid metadata, and extended attributes through atomic
AgentFS namespace/metadata verbs. Flat macOS xattr names are stored in the
same Linux-compatible user namespace (`note` becomes
`agentfs.xattr.user.note`, with lowercase hex bytes); POSIX ownership and
mode metadata use the same `agentfs.posix.*` keys. Explicit
directory-marker objects use `agentfs.posix.type=dir`, so empty directories
survive round-trips. FIFOs and other special files remain unsupported, and
archival-quality POSIX timestamps are still not projected.

The FSKit call surface currently follows the macOS 27 `FSVolume.Handler`,
`FSVolume.ReadWriteHandler`, and `FSVolume.XattrHandler` result-object APIs.
That API surface is newer than the package's nominal macOS 15 deployment
target and still has not been type-checked in Xcode. Before distribution,
either pin the extension deployment target/SDK to the FSKit Handler API
version actually used or port the projection back to the macOS 15
`FSVolume.Operations`/`XattrOperations` callback API. Do not treat the
Linux SwiftPM build as evidence either way: FSKit is compiled out there.
