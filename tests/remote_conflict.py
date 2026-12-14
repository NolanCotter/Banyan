"""Use a directory transport to deterministically edit both sides during run."""
from pathlib import Path
import subprocess
import tempfile


helper = Path(__file__).resolve().parents[1] / "scripts/worldline-remote"
for replace_parent in (False, True):
    base = Path(tempfile.mkdtemp(prefix="wl-conflict-"))
    tree = base / "source"
    (tree / "src").mkdir(parents=True)
    source = tree / "src/file"
    source.write_text("initial")
    command = [helper, "--remote-dir", base / "mirror", "--cache-dir", base / "cache",
               tree, "--", "python3", "-c"]
    edit = """
from pathlib import Path
import sys
Path(sys.argv[1]).write_text("local")
Path("src/file").write_text("remote")
Path("independent").write_text("other")
"""
    if replace_parent:
        edit += 'Path("src").rename("moved"); Path("src").write_text("replaced")'
    result = subprocess.run([*command, edit, source], capture_output=True, text=True)
    assert result.returncode == 1 and "CONFLICT" in result.stderr, result
    assert source.read_text() == "local" and not (tree / "independent").exists()
    saved, = (base / "cache").glob("*/conflicts/*/tree")
    remote = saved / ("moved/file" if replace_parent else "src/file")
    assert remote.read_text() == "remote"
    assert (saved / "independent").read_text() == "other"
    subprocess.run([*command, "pass"], check=True)
    assert remote.read_text() == "remote"
print("PASS: conflicting edits and directory replacement survive mirror reuse")
