# Compatibility fixtures

`volume-v1/` is the frozen v1 reader fixture. It was created before the
Banyan rename with the `readiness-final-qualification` AgentFS binary
(`agentfs 0.1.0`, SHA-256
`0b5e7538f774069a1bbe1dd1e84de2d7fa47586072dfa2f23502bb3b7ef3971d`) on
2026-12-11. It contains one committed file and checkpoint, plus a synthetic
internal test key. The committed payload is
`AgentFS format v1 compatibility fixture.\n` at
`compatibility/v1.txt`. Its `VOLUME` marker and `volume.id` retain their
original `agentfs-` bytes; do not modernize them.

`volume-v2-wal/` is the frozen N8 WAL reader fixture, created before the
Banyan rename with the first journal-carried-payloads AgentFS build on
2026-12-14. It contains one committed file
whose payload lives only in `journal/0000000000000002.journal2` (the
`0000000000000001.journal` genesis segment is empty), plus a synthetic
internal test key. `journal.anchor` records the combined newest segment id 2.
The committed payload is `AgentFS N8 WAL format v2 fixture.\n` at
`compatibility/v2.txt`. Its `VOLUME` marker and `volume.id` retain their
original `agentfs-` bytes. It is the regression gate for WAL replay and for
the old-binary anchor refusal.

Do not regenerate or modify these bytes to make a test pass. Add a new,
separately named fixture for each additional released writer or format
version, and retain the v1 fixture for every future release's v1 read test.
