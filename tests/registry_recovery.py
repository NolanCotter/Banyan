"""Model interruptions on either side of the daemon's commit point."""
import fcntl
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile


cli = Path(__file__).resolve().parents[1] / "scripts/worldline"
base = Path(tempfile.mkdtemp(prefix="wl-recover-"))
env = dict(os.environ, WORLDLINE_HOME=str(base))
refs = base / "refs"
refs.mkdir()
drive = base / "drives/dev"
drive.mkdir(parents=True)
volume = drive / "volume"
subprocess.run(["banyan", "init", volume], check=True)
subprocess.run(["banyan", "fork", volume, "main", "@saved"], check=True)


def recover(label, reject=False):
    result = subprocess.run([cli, "recover", label], capture_output=True, env=env)
    if reject:
        assert result.returncode != 0 and (refs / label).exists(), result
        return
    assert result.returncode == 0, result
    return json.loads(result.stdout)


(refs / "dev").write_text("dev")
(refs / "saved").write_text("@dev")
(refs / "pending").write_text("dev")
(refs / "interrupted").write_text("interrupted")
with (refs / "pending").open() as active:
    fcntl.flock(active, fcntl.LOCK_EX)
    recover("pending", reject=True)
with (volume / "writer.lock").open("r+") as writer:
    fcntl.flock(writer, fcntl.LOCK_EX)
    recover("pending", reject=True)
with socket.socket(socket.AF_UNIX) as stale:
    stale.bind(str(drive / "engine.sock"))
assert recover("saved")["state"] == "committed"
assert recover("dev")["state"] == "committed"
for label in ("pending", "interrupted"):
    result = recover(label)
    assert result["state"] == "unreserved" and not (refs / label).exists()
    assert Path(result["backup"]).is_file()
print("PASS: live reservation refused, committed names preserved, interrupted names archived")
