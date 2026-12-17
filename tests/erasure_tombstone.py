"""Exercise a crash between files, then replay the reaper's on-disk state."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main(test_binary, banyan, root):
    sites = [root / f"s{i}" for i in range(5)]
    for site in sites:
        site.mkdir()
    args = [arg for site in sites for arg in ("--site", str(site))]
    child = subprocess.run(
        [test_binary, "tests::erasure_quorum_boundary_battery", "--exact",
         "--include-ignored", "--nocapture"],
        env=dict(os.environ, BANYAN_FAULT_CHILD="1", BANYAN_FAULT_ROOT=str(root),
                 BANYAN_CHILD_WRITER="w-alpha", BANYAN_CHILD_INPUT="a",
                 BANYAN_ERASURE_FAULT="post-file", BANYAN_CHILD_TTL_MS="1500"),
        timeout=60,
    )
    assert child.returncode == 137, child.returncode

    def gather(name):
        out = root / name
        result = subprocess.run([banyan, "erasure-gather", out, *args],
                                capture_output=True, text=True, timeout=60, check=True)
        assert not (out / "sub/b.bin").exists()
        return out, json.loads(result.stdout)

    intents = [next(site.glob("intent-*.json")) for site in sites]
    bodies = [path.read_bytes() for path in intents]
    out, report = gather("live")
    assert "a.txt" in report["files_blocked"] and not (out / "a.txt").exists()

    # Positive control on this disposable fixture. Prove the first file
    # really is decodable when the record of the second file disappears.
    for path in intents:
        path.unlink()
    out, _ = gather("without-evidence")
    assert (out / "a.txt").read_bytes() == (root / "tree/a.txt").read_bytes()

    for path, body in zip(intents, bodies):
        path.with_name("tombstone-" + path.name).write_bytes(body)
    out, report = gather("reaped")
    assert "a.txt" in report["files_blocked"] and not (out / "a.txt").exists()

    cover = root / "cover"
    cover.mkdir()
    (cover / "z.txt").write_text("unrelated content")
    subprocess.run([banyan, "erasure-spread", cover, *args, "--data", "3", "--parity", "2",
                    "--writer", "w-cover", "--lease-ttl-ms", "1500",
                    "--lease-wait-ms", "30000"], check=True, timeout=60)
    out, _ = gather("after-cover")
    assert (out / "z.txt").read_text() == "unrelated content"
    assert not (out / "a.txt").exists()
    print("PASS tombstones preserve incomplete plans across a disjoint spread")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="wl-tombstone-") as directory:
        main(*sys.argv[1:], Path(directory))
