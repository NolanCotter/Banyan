# Vendored fuser 0.15.1 — AgentFS patch notes

Source: crates.io `fuser` 0.15.1 (exact upstream release, version pin in the
root `Cargo.toml` is unchanged: `fuser = "=0.15.1"`, `default-features =
false`, `abi-7-28`). This directory is wired in via `[patch.crates-io]` in
the root `Cargo.toml`. License: MIT (see `LICENSE.md`, upstream).

## Only intentional source change vs upstream 0.15.1

`src/mnt/fuse_pure.rs`:

1. Import `OnceLock` alongside `Arc`.
2. `detect_fusermount_bin()` now caches its result in a
   `static OnceLock<String>` and returns `&'static str`. The probe itself is
   byte-for-byte the upstream logic: candidates `fusermount3`, `fusermount`,
   `/bin/fusermount3`, `/bin/fusermount` are tried in order with
   `Command::new(name).arg("-h").output().is_ok()`, falling back to the
   string `"fusermount3"` when none spawn.

Effect: the `fusermount3 -h` exec+wait runs at most once per process instead
of once per fallback mount (and once per pure-Rust unmount fallback).
`Mount::new` still tries direct `mount(2)` first on every mount, and the
probe still runs only when the fusermount fallback is taken. The cached
negative result (no candidate spawns) returns the same `"fusermount3"`
default as upstream, so the subsequent real spawn still fails with the same
error when fusermount is genuinely absent.

Everything else in `src/` and `build.rs` is identical to upstream 0.15.1.

## Manifest / packaging differences (no code effect)

Vendored `Cargo.toml` is upstream `Cargo.toml.orig` with:

- `publish = false` added (prevents accidental crates.io publish).
- `[dev-dependencies]` removed (only used by upstream's own tests/examples).
- `[[example]]` entries removed (examples are not vendored).

Not vendored (upstream-only build machinery / collateral): `examples/`,
`tests/`, `.github/`, Dockerfiles, shell test scripts, `Cargo.lock`,
upstream CI config. `src/mnt/mod.rs` retains its upstream `#[cfg(test)]`
module, which is not compiled when fuser is used as a dependency.

## Rejected alternatives

- Probing by PATH/existence checks instead of exec: would remove even the
  first probe but changes detection semantics (upstream treats any
  successfully spawned `-h` as present, regardless of exit status).
  Caching preserves semantics exactly; one probe per process is negligible.
- Dropping the real fusermount child's `wait_with_output()`: on the error
  path it produces the returned error string; on success it reaps the child
  in a long-lived daemon. Not redundant.
- Direct `mount(2)`/userns redesign to skip fusermount entirely: out of
  scope (mount-namespace visibility for the caller is the hard part).
