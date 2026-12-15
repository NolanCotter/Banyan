import os
from pathlib import Path
import subprocess
import tempfile

scripts=Path(__file__).resolve().parents[1]/"scripts"
with tempfile.TemporaryDirectory() as tmp:
    prefix=Path(tmp)/"prefix"
    import shutil
    binaries = shutil.which("worldlined")
    assert binaries, "install_lifecycle requires worldlined and afs on PATH (built binaries)"
    assert shutil.which("afs"), "install_lifecycle requires afs on PATH"
    env=dict(os.environ,PREFIX=str(prefix),WORLDLINE_HOME=str(Path(tmp)/"data"),
             WORLDLINE_BIN_DIR=str(Path(binaries).resolve().parent))
    data=Path(env["WORLDLINE_HOME"])
    data.mkdir()
    (data/"keep").write_text("untouched")
    cli=prefix/"bin/worldline"
    def run(*a,good=True):
        r=subprocess.run(a,env=env,capture_output=True,text=True)
        assert (r.returncode==0)==good,(a,r.stderr)
    run(scripts/"install-worldline")
    first=cli.resolve()
    run(cli,"doctor")
    run(cli,"--version")
    run(cli,"race","--help")
    run(cli,"backup","--help")
    run(cli,"dashboard","--help")
    run(cli,"install")
    assert first!=cli.resolve()
    env["WORLDLINE_BIN_DIR"]=str(data)
    old=cli.resolve()
    run(cli,"install",good=False)
    assert old==cli.resolve()
    run(cli,"uninstall")
    assert not cli.is_symlink() and (data/"keep").read_text()=="untouched"
    cli.write_text("unrelated")
    run(scripts/"install-worldline",good=False)
    assert cli.read_text()=="unrelated"
    print("PASS install, upgrade, failed upgrade, commands, data preservation, unrelated file refusal")
