"""A second Linux mount namespace must not freeze unrelated daemon requests."""

import json
import os
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

cli = Path(__file__).resolve().parents[1] / "scripts/banyan"
with tempfile.TemporaryDirectory(dir="/var/tmp") as folder:
    root = Path(folder)
    env = dict(os.environ, BANYAN_HOME=str(root / "state"))
    point = root / "mount"

    def fw(*args, check=True):
        return subprocess.run(
            [cli, *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=8,
            check=check,
        )

    fw("create", "dev")
    try:
        fw("mount", "dev", point)
        with subprocess.Popen(
            [
                "unshare",
                "--user",
                "--map-current-user",
                "--mount",
                "--propagation",
                "private",
                "sh",
                "-c",
                "echo ready; read line || exit 0",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as keeper:
            try:
                assert keeper.stdout.readline().strip() == "ready"
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(fw, "unmount", "dev", check=False)
                    deadline = time.monotonic() + 5
                    while point.is_mount() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    status_start = time.monotonic()
                    status = json.loads(fw("status", "dev").stdout)
                    # A wedged daemon never answers at all, so the freeze
                    # signal is the same at any bound; the wall clock here
                    # only has to survive python startup on contended
                    # shared hosts.
                    assert time.monotonic() - status_start < 10, (
                        "status blocked behind retained mount"
                    )
                    assert "main" in status["detached"]
                    result = pending.result()
                assert result.returncode and "still active" in result.stderr, result
                assert not point.is_mount()
                assert "main" in json.loads(fw("status", "dev").stdout)["mounts"]
                assert fw("mount", "dev", point, check=False).returncode
                assert "still active" in fw("unmount", "dev", check=False).stderr
            finally:
                keeper.stdin.close()
                keeper.wait(timeout=5)
        for _ in range(20):
            if not json.loads(fw("status", "dev").stdout)["mounts"]:
                break
        fw("mount", "dev", point)
    finally:
        if point.is_mount():
            fw("unmount", "dev")
        fw("stop", "dev")
print("PASS retained mount reserves its branch and leaves daemon responsive")
