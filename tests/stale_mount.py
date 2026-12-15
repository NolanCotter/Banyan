"""Kill only our own disposable daemon and verify a safe remount."""
import json, os, signal, subprocess, tempfile
from pathlib import Path
cli=Path(__file__).resolve().parents[1]/"scripts/worldline"
base=Path(tempfile.mkdtemp(prefix="wl-stale-"))
os.environ["WORLDLINE_HOME"]=str(base/"state")
def run(*args):
    return json.loads(subprocess.check_output([cli,*args]))
point=base/"mount with spaces"
state=run("create","dev")
try:
    run("mount","dev",point)
    assert run("recover-mount","dev")["state"]=="live"
    with (point/"note").open("w") as out:
        out.write("committed")
        out.flush()
        os.fsync(out.fileno())
    import select
    fd=os.pidfd_open(state["pid"])
    signal.pidfd_send_signal(fd,signal.SIGKILL)
    assert select.select([fd],[],[],30)[0]
    os.close(fd)
    run("mount","dev",point)
    assert (point/"note").read_text()=="committed"
    run("unmount","dev")
    for _ in range(2):
        assert run("recover-mount","dev")["state"]=="mount absent or replaced"
    print("PASS live refusal, stale remount, durable contents, repeated recovery")
finally:
    if "main" in run("status","dev")["mounts"]:
        run("unmount","dev")
    run("stop","dev")
