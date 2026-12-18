# Development drives

Use a directory volume for speed. Use an image when you need a size limit
or a single file to move between machines. Both keep the engine open while
mounted. Only one process can write a given volume; a branch is not a
security boundary. Use a separate sandbox for untrusted programs.

Build this checkout on Linux (`forge build --release --locked`). The
v0.1.161 release predates the build timestamp fix and can return stale
incremental builds. Start with a fresh compiler target directory.

```sh
export PATH="$PWD/target/release:$PWD/scripts:$PATH"
work=$(mktemp -d)
mkdir "$work/tree"
banyan init "$work/data"
banyan import "$work/data" /path/to/clean/source
banyan fork "$work/data" main trial
banyan mount "$work/data" "$work/tree" --worldline trial
```

Import only a clean source directory without secrets or build artifacts.
The last command blocks. In another shell use the printed or known absolute
mount path, check it with `mountpoint`, and set `CARGO_TARGET_DIR` to a
private directory on native storage outside the mount. Run builds in the
mounted project. Close editors, leave the directory, then `fusermount3 -u`
the mount and wait for the writer to exit before comparing branches.
Modification times are mount-local, not archival timestamps. Remounting
may trigger a rebuild. Open directories enumerate a snapshot of names;
reopen to see newly created entries.

## Sparse image (experimental, Linux)

Requires Bash, util-linux, e2fsprogs, fuse2fs, fusermount3, and access to
`/dev/fuse`. Use a private directory on a local filesystem that supports
sparse files. Use disposable or backed-up data only.

```sh
banyan-drive create "$work/project.img" 10G
banyan-drive run "$work/project.img" import /path/to/clean/source
banyan-drive run "$work/project.img" fork main trial
banyan-drive dev "$work/project.img" "$work/tree" trial bash
# Inside the shell: forge build, edit, forge test, then exit.
banyan-drive run "$work/project.img" diff main trial
banyan-drive run "$work/project.img" doctor
```

`dev` keeps the mount alive for one command or shell and provides a fresh
native `CARGO_TARGET_DIR`. The cache is retained at the reported path.
Close background jobs before exiting. For editor access without a shell,
use `banyan-drive mount IMAGE DIRECTORY trial` and unmount as above.
`BANYAN_BIN` selects an explicit binary. `banyan-drive run` accepts a subset of
volume-first CLI commands, e.g. `banyan-drive run IMAGE merge trial main`.

The sparse ext4 container limits all branches together, including journal,
history and metadata. `10G` means 10 GiB of logical capacity, not reserved
physical space. Monitor free space on both filesystems. The backing FUSE
layer adds overhead and has not been power-loss qualified. Do not copy a
live image or mount the same image independently. If interrupted, check
both mountpoints before reuse. Keep an independent backup.

## macOS client (untested)

Run the writable mount on Linux. With macFUSE and SSHFS installed on the
Mac, `scripts/banyan-mac buildhost /absolute/linux/mount "$HOME/Workspace"`
projects that existing mount into an empty local directory. Use a configured
SSH host and a dedicated path without spaces. Run builds on Linux, not over
SSHFS. Eject the Mac projection with `umount "$HOME/Workspace"` **before**
unmounting on Linux. This is a remote client, not an FSKit driver, and
requires the Linux mount to stay up. No native Windows driver is included.

## Reproducing the build test

```sh
python3 scripts/bench_build.py target/release/banyan
python3 scripts/bench_build.py /path/to/turso/banyan --turso
```

This generates 100 Rust modules and a binary, disables the Forge shared
store, times an empty-target debug build, changes one source file, rebuilds,
and runs check. It executes both builds and checks that the result changes
from 4950 to 5050. Times exclude mount and source creation. `split` puts
only source on FUSE; `mounted` includes compiler output. Neither uses the
sparse container. This small test does not represent a large dependency
graph, concurrent agents, or optimized release builds.

### Measurements on the quota-limited Linux build host

Median seconds, three runs, 100 modules, no Forge shared store:

| Layout | Clean | Edit | Check |
| --- | ---: | ---: | ---: |
| Native | 0.630 | 0.575 | 0.213 |
| Mounted source, native target | 0.649 | 0.583 | 0.262 |
| Mounted source and target | 3.857 | 3.846 | 0.794 |

A separate comparison ran Turso AgentFS v0.6.4 then this checkout, three
times. Median edit times (native target / mounted target): Turso 1.190 /
2.404 seconds, this checkout 0.998 / 3.665 seconds. Native control edits
ranged from 0.494 to 4.098 seconds. Turso reported directory cleanup
warnings in all three mounted-target runs. All binary output checks passed.
The host variance and fixed order preclude a general speed ranking.
Repeat on an idle host with larger crates before making performance claims.

An independent paired replication ran on a 16-core Windows WSL2 host
(the same 100-module dependency-free workload, seconds per phase):
native 0.097 clean / 0.070 edit / 0.033 check;
mounted source and target 0.989 / 1.012 / 0.100; mounted source with a
split native cache 0.116 / 0.092 / 0.052. Direction agrees with the table
above on a second host: in-projection targets cost roughly an order of
magnitude, and a split native cache recovers clean builds to within
about 1.2x of native. The host shared two cores with an unrelated VM, so
treat ±5% as noise.

See also [branch comparison timings](SPARSE-DIFF.md) and the
[portable agent instructions](../skills/banyan/SKILL.md).
