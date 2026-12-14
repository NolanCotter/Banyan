# Sparse branch comparison

One changed file among 10,000 on the quota-limited remote build host.
Run `forge run --release --example bench_sparse_diff` with the same example
on each revision. Median of 101 open-volume calls after four warmups:
14.391 ms before, 5.286 us after. The persistent map skips shared nodes.
Independently reconstructed trees may not share nodes.

Run `python3 scripts/bench_sparse_diff.py ~/.local/bin/afs target/release/afs`
with v0.1.161 installed. Median of 21 warm-cache process launches per tool
after three warmups: 209.243 ms installed, 204.200 ms candidate, 10.989 ms
Git comparing two commits. No rename detection. All returned one modified path.
The CLI difference is small enough to need replication. Profile volume open,
replay and teardown next. This does not measure agent concurrency or Turso.
