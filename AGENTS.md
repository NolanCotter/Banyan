# AgentFS agent rules

First read and follow `/home/nolan/.agents/AGENTS.md` and the parent Home project rules.

- Heavy Rust builds, tests, clippy, and benchmarks run on `nolan@10.0.0.9` per the `remote-builds` skill. Mirror this directory at `~/work/agentfs` there.
- Use Forge (`~/.forge/bin/forge`) for Rust workflows.
- Verification: `forge fmt -- --check`, `forge clippy --all-targets -- -D warnings`, `forge test`, and `forge build --release`.
- Do not commit benchmark volumes or `target/`. Benchmark volumes belong under `/tmp` and use synthetic data only.
- The on-disk format is experimental. Any format change must update README.md and tests, and must preserve crash-ordering: slab bytes before journal commit.
- `src/volume.rs` may exceed this laptop's approximately 256 KiB single-read/`EFAULT` threshold. Do not rely on local rustfmt/rsync for it: stream it to `nolan@10.0.0.9` in small chunks (or otherwise keep modules smaller), then run Forge formatting/builds remotely.
