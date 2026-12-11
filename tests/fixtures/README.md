# Compatibility fixtures

`volume-v1/` is the frozen v1 reader fixture. It was created with the
`readiness-final-qualification` release binary (`afs 0.1.0`, SHA-256
`0b5e7538f774069a1bbe1dd1e84de2d7fa47586072dfa2f23502bb3b7ef3971d`) on
2026-12-11. It contains one committed file and checkpoint, plus a synthetic
internal test key. The committed payload is
`AgentFS format v1 compatibility fixture.\n` at
`compatibility/v1.txt`.

Do not regenerate or modify these bytes to make a test pass. Add a new,
separately named fixture for each additional released writer or format
version, and retain this fixture for every future release's v1 read test.
