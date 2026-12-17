# AgentFS agent rules

First read and follow `/home/nolan/.agents/AGENTS.md` and the parent Home project rules.

- Heavy Rust builds, tests, clippy, and benchmarks run on `nolan@10.0.0.9` per the `remote-builds` skill. Mirror this directory at `~/work/agentfs` there.
- Use Forge (`~/.forge/bin/forge`) for Rust workflows.
- Verification: `forge fmt -- --check`, `forge clippy --all-targets -- -D warnings`, `forge test`, and `forge build --release`.
- Do not commit benchmark volumes or `target/`. Benchmark volumes belong under `/tmp` and use synthetic data only.
- The on-disk format is experimental. Any format change must update README.md and tests, and must preserve crash-ordering: slab bytes before journal commit.
- `src/volume.rs` may exceed this laptop's approximately 256 KiB single-read/`EFAULT` threshold. Do not rely on local rustfmt/rsync for it: stream it to `nolan@10.0.0.9` in small chunks (or otherwise keep modules smaller), then run Forge formatting/builds remotely.

## Hard-won operational lessons (perf lanes, 2025-12)

- NEVER `cp -al` a tree you plan to mutate, and never scp/write onto
  hardlinked files: scp writes through to the shared inode and silently
  contaminates every linked tree. This caused a full gate cycle of false
  integration failures when experiment code (1GiB-per-slab fallocate)
  overwrote the verification mirror.
- When syncing the mirror, sync the WHOLE source tree or hash-verify the
  whole tree (find | sort | xargs sha256sum | sha256sum); piecemeal syncs
  of only hot files left Cargo.toml diverged with a stale dependency for
  an entire lane.
- `forge build` does not build examples; build `--example bench_compare`
  explicitly and hash-verify the binary before measuring with it.
- ext4 positioned writes into extending regions serialize on block
  allocation in the kernel (~6x slower than preallocated extents on this
  host); preallocation must use FALLOC_FL_KEEP_SIZE so length-based
  recovery scans still see the true logical length.
- The laptop benchmark host is often contended; only interleaved/self-
  normalizing ratio measurements are meaningful, and even those need
  quiet-window confirmation.
