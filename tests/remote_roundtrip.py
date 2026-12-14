"""Exercise the actual transport helper using disposable source and mirror trees."""
import argparse
from pathlib import Path
import subprocess
import tempfile


helper = Path(__file__).resolve().parents[1] / "scripts/worldline-remote"
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--host")
args = parser.parse_args()
base = Path(tempfile.mkdtemp(prefix="wl-transfer-"))
transport = ["--host", args.host] if args.host else ["--remote-dir", base / "mirror"]
tree = base / "source"
tree.mkdir()
(tree / "input").write_bytes(bytes(range(256)) * 8192)


def invoke(code):
    result = subprocess.run([helper, *transport, "--cache-dir",
                             base / "cache", tree, "--", "python3", "-c",
                             "from pathlib import Path; " + code], capture_output=True, text=True)
    assert result.returncode == 0, result
    return result.stderr


first = invoke("assert Path('input').stat().st_size == 2097152; Path('answer').write_text('42')")
assert (tree / "answer").read_text() == "42", first
second = invoke("assert Path('answer').read_text() == '42'")
assert "pushed_chunks=0" in second and "pulled_chunks=0" in second, second
print("PASS: edit returned, unchanged rerun transferred zero chunks", base)
