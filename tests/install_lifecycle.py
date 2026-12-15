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
    primary=prefix/"bin/forkweave"
    assert primary.resolve()==cli.resolve()
    for suffix in ("-mcp", "-remote"):
        run(prefix/("bin/forkweave"+suffix),"--help")
    assert subprocess.check_output([primary,"--version"],env=env,text=True).startswith("Forkweave")
    first=cli.resolve()
    # Both names must see the same registry after an upgrade.
    env["HOME"]=str(Path(tmp)/"home")
    env["FORKWEAVE_HOME"]=str(data)
    env["WORLDLINE_HOME"]=str(Path(tmp)/"unused")
    run(cli,"create","upgrade")
    try:
        run(cli,"mount","upgrade")
        legacy=Path(env["HOME"])/"Worldline/upgrade"
        assert legacy.is_mount()
        (legacy/"keep").write_text("before")
        run(cli,"unmount","upgrade")
        run(cli,"stop","upgrade")
        run(primary,"install")
        run(primary,"mount","upgrade")
        renamed=Path(env["HOME"])/"Forkweave/upgrade"
        assert renamed.is_mount() and (renamed/"keep").read_text()=="before"
        assert not Path(env["WORLDLINE_HOME"]).exists()
    finally:
        subprocess.run([primary,"unmount","upgrade"],env=env,capture_output=True)
        run(primary,"stop","upgrade")
    run(cli,"doctor")
    run(cli,"--version")
    run(cli,"race","--help")
    run(cli,"backup","--help")
    run(cli,"dashboard","--help")
    run(primary,"install")
    assert first!=cli.resolve()
    env["WORLDLINE_BIN_DIR"]=str(data)
    old=cli.resolve()
    run(cli,"install",good=False)
    assert old==cli.resolve()
    run(cli,"uninstall")
    assert not primary.is_symlink() and not cli.is_symlink() and (data/"keep").read_text()=="untouched"
    cli.write_text("unrelated")
    run(scripts/"install-worldline",good=False)
    assert cli.read_text()=="unrelated"
    print("PASS install, upgrade, failed upgrade, commands, data preservation, unrelated file refusal")
