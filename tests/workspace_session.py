"""Exercise a persistent CLI over real FUSE, including partial failures."""

import json
import os
import subprocess
import tempfile
from pathlib import Path

cli = Path(__file__).resolve().parents[1] / "scripts/forkweave"
with tempfile.TemporaryDirectory(dir="/var/tmp") as folder:
    root = Path(folder)
    env = dict(os.environ, FORKWEAVE_HOME=str(root / "registry"))

    def fw(*args):
        return json.loads(subprocess.check_output([cli, *args], env=env))

    fw("create", "dev")
    point = root / "mount"
    try:
        with subprocess.Popen(
            [cli, "session"],
            env=env,
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        ) as client:

            def request(data):
                print(json.dumps(data), file=client.stdin, flush=True)
                return json.loads(client.stdout.readline())

            assert json.loads(client.stdout.readline()) == {"ready": 1}
            assert "error" in request(["dev", "../bad", str(point)])
            blocked = root / "blocked"
            blocked.mkdir()
            (blocked / "keep").write_text("original")
            assert (
                "created partial" in request(["dev", "partial", str(blocked)])["error"]
            )
            assert (blocked / "keep").read_text() == "original"
            assert "partial" in fw("status", "dev")["branches"]
            receipts = root / "registry/drives/dev/mounts"
            receipts.mkdir(exist_ok=True)
            receipt = receipts / "broken.json"
            receipt.write_text("{}")
            failure = request(["dev", "broken", str(point)])
            assert failure["created"] == "broken" and "error" in failure
            receipt.unlink()
            retry = request({"mount": "broken", "path": str(point)})
            assert "result" in retry and point.is_mount()
            fw("unmount", "broken")
            assert "result" in request(["dev", "one", str(point)])
            assert point.is_mount()
            (point / "edit").write_text("one")
            assert "error" in request(["dev", "one", str(point)])
            assert (point / "edit").read_text() == "one"
            client.stdin.close()
            assert client.wait(timeout=5) == 0
        fw("unmount", "one")
        fw("mount", "one", point)
        assert (point / "edit").read_text() == "one"
    finally:
        if point.is_mount():
            fw("unmount", "one")
        fw("stop", "dev")
print("PASS session errors, reservation, remount and persistence")
