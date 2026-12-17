# Banyan macOS companion

This Swift package is a development prototype, not an installable Finder
drive. The portable `WorldlineCore` backend has been tested on Linux against
the Rust engine. The FSKit and ServiceManagement branches require a macOS
SDK. SwiftPM on Linux excludes those branches, even when the build log
lists their filenames.

## Verify the storage bridge

From this directory, after building the matching `banyan` and `worldlined` from source:

```sh
WORLDLINE_TEST_BANYAN="$PWD/../target/debug/banyan" \
WORLDLINE_TEST_WORLDLINED="$PWD/../target/debug/worldlined" \
swift test -j 1
```

Without `WORLDLINE_TEST_BANYAN` the real-engine tests are skipped; without
`WORLDLINE_TEST_WORLDLINED` the brokered-daemon test is skipped. They use
fresh temporary volumes and check isolation, metadata, a binary read larger
than a pipe buffer, short reads at EOF, a partial overwrite, directory
creation, rename, symlinks, hard links, truncation, xattr encoding, and deletion.
The process backend uses `banyan write-range VOLUME PATH --offset N --worldline NAME`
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
is a Banyan `volume` child and the parent `engine.sock` exists, the
extension selects that broker automatically; otherwise it falls back to
`banyan=/path/to/banyan` and `ProcessWorldlineBackend`.

The property lists under `Resources` are templates, not a signed extension
bundle. Before distribution, build the extension and containing app with
Xcode on Apple Silicon, validate entitlements and resource access, then
test mounting, writes, unmount and reopen on a disposable volume. Verify
login behavior and Spotlight indexing independently. An enabled login item
alone is not proof that the drive remounts.

The projection now wires directory creation, rename, hard links, symlinks,
truncation, mode/uid/gid metadata, and extended attributes through atomic
Banyan namespace/metadata verbs. Flat macOS xattr names are stored in the
same Linux-compatible user namespace (`note` becomes
`banyan.xattr.user.note`, with lowercase hex bytes); POSIX ownership and
mode metadata use the same `banyan.posix.*` keys. Explicit
directory-marker objects use `banyan.posix.type=dir`, so empty directories
survive round-trips.

FSKit projects FIFO, socket, character and block markers. These are namespace
entries. The backend never opens host devices or implements a pipe transport.
The create callback has no device number field, so new device markers use
zero. FSKit handles open-unlink emulation through
[enableOpenUnlinkEmulation](https://developer.apple.com/documentation/fskit/fsvolume/commonoperations/enableopenunlinkemulation).
Volume callbacks run on a serial queue, including enumeration and sync.
Resource operations have a separate serial queue. Capacity queries return
the last sample or host figures while occupancy refreshes asynchronously.

Archive times use signed decimal Unix seconds with nine fractional digits
under `banyan.posix.*`. The projection reads atime, mtime, ctime, btime,
backup and added times and accepts explicit updates except to ctime.
These are stored metadata values, not a clock derived from transaction IDs.
The first xattr write or metadata update on a non-root implicit directory
creates a directory marker without moving its children.

Before vnode content/metadata operations and
directory-context operations the projection validates that the current path
still carries the same Banyan object ID, retargets to a surviving hard-link path when one exists, and
otherwise fails `ENOENT` instead of writing a replacement object at the old
path. That validation is best-effort rather than atomic: a cross-client
unlink/recreate that lands between validation and the path-keyed backend
mutation can still race. Closing that final window requires object-qualified
backend operations, which remain deferred.

Real objects have persistent engine IDs. The backend can resolve an ID to
all its visible paths. The read-only `org.banyan.document-id` xattr
combines the resource-path UUID, worldline and object ID. It survives file
renames and hard links, but moving the backing resource changes the UUID.
An implicit directory has a mount-local ID until materialized. The native
persistent-ID and document-revision flags remain off because the entire
namespace cannot satisfy those contracts. The Banyan xattr is independent
of macOS document revisions.

Directory enumeration takes one backend `list` snapshot per enumeration
and packs pages from that snapshot (no per-entry `stat`); the reply
verifier is a nonzero content hash of the snapshot plus a mutation
generation that increments on every mutation made through the volume, and
out-of-range or stale-verifier cookies are rejected instead of serving
skewed indices. `.`/`..` are packed only when FSKit did not request
attributes. Link counts in enumerated attributes are derived from the
snapshot listing itself (hard links outside the enumerated subtree are
not counted there; `getAttributes` still counts worldline-wide).

The FSKit call surface follows the macOS 27 `FSVolume.Handler`,
`FSVolume.ReadWriteHandler`, and `FSVolume.XattrHandler` result-object APIs.
The package declares a macOS 27.0 minimum; macOS 15/16/26-era systems are
intentionally outside the supported product target. The macOS 15.4
`FSVolume.Operations` compatibility rewrite was considered and rejected for
this lane. The target still has not been type-checked in Xcode. Do not
treat the Linux SwiftPM build as evidence either way: FSKit is compiled out
there, `swift test` validates only `WorldlineCore`, and
`scripts/check-linux.sh` only parse-checks the macOS-guarded files. None of
that shows the FSKit sources type-check on macOS 27 or anywhere else.

After mounting a disposable volume on macOS, run
`python3 scripts/check-mounted.py /Volumes/DisposableWorldline`. It creates
a temporary subtree and checks exact nanosecond timestamps, identity across
links and renames, open-unlink with immediate name reuse, FIFO type, and
concurrent reads, writes and listings. Run the engine integration tests
separately for implicit directories, which require flat backend keys.
