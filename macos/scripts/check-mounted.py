#!/usr/bin/env python3
"""Exercise a disposable mounted Worldline volume on macOS."""
import concurrent.futures
import os
from pathlib import Path
import stat
import sys
import tempfile


def exercise(root):
    path = root / "archive"
    path.write_bytes(b"original")
    identity = os.getxattr(path, "org.agentfs.document-id")
    assert identity
    alias = root / "alias"
    os.link(path, alias)
    assert os.getxattr(alias, "org.agentfs.document-id") == identity
    alias.unlink()
    renamed = path.rename(root / "renamed")
    assert os.getxattr(renamed, "org.agentfs.document-id") == identity
    times = (1_600_000_000_123_456_789, 1_700_000_000_987_654_321)
    os.utime(renamed, ns=times)
    info = renamed.stat()
    assert (info.st_atime_ns, info.st_mtime_ns) == times
    with renamed.open("r+b", buffering=0) as handle:
        renamed.unlink()
        assert not renamed.exists()
        renamed.write_bytes(b"replacement")
        assert handle.read() == b"original"
        handle.seek(0)
        handle.write(b"detached")
        handle.seek(0)
        assert handle.read() == b"detached"
        assert renamed.read_bytes() == b"replacement"
    assert os.getxattr(renamed, "org.agentfs.document-id") != identity
    pipe = root / "fifo"
    os.mkfifo(pipe)
    assert stat.S_ISFIFO(pipe.stat().st_mode)
    pipe.unlink()

    def round_trip(i):
        child = root / f"file-{i}"
        data = str(i).encode()
        child.write_bytes(data)
        assert child.read_bytes() == data
        assert child.name in os.listdir(root)

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(round_trip, range(16)))


if __name__ == "__main__":
    if sys.platform != "darwin" or len(sys.argv) != 2 or not os.path.ismount(sys.argv[1]):
        sys.exit("usage on macOS: check-mounted.py /Volumes/DisposableWorldline")
    if not __debug__:
        sys.exit("Run without Python optimization so assertions are checked")
    with tempfile.TemporaryDirectory(dir=sys.argv[1]) as work:
        exercise(Path(work))
    print("Mounted Worldline checks passed")
