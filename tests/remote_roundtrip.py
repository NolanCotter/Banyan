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
for name in ("target", "node_modules", ".venv", "private,cache"):
    directory = tree / "nested" / name
    directory.mkdir(parents=True)
    (directory / "local").write_text("local")
(tree / "nested/target.txt").write_text("versioned")
(tree / "nested/link").symlink_to("target.txt")


def invoke(code):
    result = subprocess.run([helper, *transport, "--exclude", "private,cache", "--cache-dir",
                             base / "cache", tree, "--", "python3", "-c",
                             "from pathlib import Path; " + code], capture_output=True, text=True)
    assert result.returncode == 0, result
    return result.stderr


first = invoke("""
assert Path('input').stat().st_size == 2097152
assert Path('nested/target.txt').read_text() == 'versioned'
assert Path('nested/link').is_symlink()
for name in ('target', 'node_modules', '.venv', 'private,cache'):
    cache = Path('nested') / name
    assert not cache.exists()
    cache.mkdir()
    (cache / 'remote').write_text('remote')
Path('answer').write_text('42')
""")
assert (tree / "answer").read_text() == "42", first
for name in ("target", "node_modules", ".venv", "private,cache"):
    directory = tree / "nested" / name
    assert (directory / "local").read_text() == "local"
    assert not (directory / "remote").exists()
second = invoke("assert Path('answer').read_text() == '42'")
assert "pushed_chunks=0" in second and "pulled_chunks=0" in second, second
print("PASS: edit returned, unchanged rerun transferred zero chunks", base)
