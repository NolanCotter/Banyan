"""Exercise both lock scopes while a directory-transport command is active."""
from pathlib import Path
import subprocess
import sys
import tempfile


helper = Path(__file__).resolve().parents[1] / "scripts/worldline-remote"
with tempfile.TemporaryDirectory(prefix="wl-lock-") as directory:
    base = Path(directory)
    source = base / "source"
    source.mkdir()
    mirror = base / "mirror"
    command = [helper, "--remote-dir", mirror, "--cache-dir", base / "cache",
               source, "--", sys.executable, "-c"]
    # The running command starts each contender, so neither test needs sleeps.
    probe = """
from pathlib import Path
import subprocess
import sys

helper, source, mirror, cache = map(Path, sys.argv[1:])
owner = mirror / '.lock.d/owner'
original = owner.read_bytes()
for store, expected in [(cache, 'already holds'), (cache.parent / 'other', 'is busy')]:
    attempt = subprocess.run([helper, '--remote-dir', mirror, '--cache-dir', store,
                              source, '--', sys.executable, '-c', "raise SystemExit(88)"],
                             text=True, capture_output=True)
    assert attempt.returncode == 1 and expected in attempt.stderr, attempt
    assert owner.read_bytes() == original
Path('diagnostic').write_text('failed build')
raise SystemExit(37)
"""
    result = subprocess.run([*command, probe, helper, source, mirror, base / "cache"],
                            text=True, capture_output=True)
    assert result.returncode == 37, result
    assert (source / "diagnostic").read_text() == "failed build"
    assert not (mirror / ".lock.d").exists()
    subprocess.run([*command, "pass"], check=True, capture_output=True)
    print("PASS: local and mirror contention, owner preserved, exit 37, output and retry")
