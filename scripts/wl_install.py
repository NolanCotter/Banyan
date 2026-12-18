"""Install a self-contained Linux bundle under a user-controlled prefix."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
PRIMARY = ("banyan", "banyan-mcp", "banyan-remote")
ALIASES = ("worldline", "worldline-mcp", "worldline-remote")
COMMANDS = PRIMARY + ALIASES
BINARIES = ("banyan", "worldlined")
MODULES = ("wl_install", "wl_project", "wl_race", "wl_sandbox", "wl_dashboard", "wl_backup", "wl_recovery")


def diagnostics():
    return {"linux":sys.platform=="linux","python_3_10":sys.version_info >= (3,10),
            "git":shutil.which("git"),"fusermount3":shutil.which("fusermount3"),
            "fuse_device":os.access("/dev/fuse",os.R_OK|os.W_OK)}


def bundle(dest, binaries):
    dest.mkdir(exist_ok=True)
    for name in BINARIES:
        source=binaries/name
        # The engine shares its name with the Python CLI since the Banyan
        # rename; a flat copy would let the CLI overwrite the engine (the
        # pre-rename engine was `afs` and could not collide). Colliding
        # engines land under a -engine suffix that binary() probes. An
        # extracted bundle lays the engine out as <name>-engine next to
        # the CLI, so prefer that sibling when it is executable;
        # otherwise (a source build's target/release) the plain name is
        # the engine. Without the preference, installing from an
        # extracted bundle would copy the CLI over banyan-engine.
        if name in PRIMARY:
            engine=binaries/(name+"-engine")
            if os.access(engine,os.X_OK):
                source=engine
        if not os.access(source,os.X_OK):
            raise RuntimeError(f"missing executable {source}")
        target = name+"-engine" if name in PRIMARY else name
        shutil.copy2(source,dest/target)
    for name in (*PRIMARY,*(m+".py" for m in MODULES)):
        shutil.copy2(HERE/name,dest/name)
    for alias, command in zip(ALIASES, PRIMARY):
        (dest/alias).symlink_to(command)
    shutil.copytree(HERE/"dashboard",dest/"dashboard")
    for name in COMMANDS:
        subprocess.run([dest/name,"--help"],check=True,stdout=subprocess.DEVNULL)
    subprocess.run([dest/"banyan","--version"],check=True,stdout=subprocess.DEVNULL)
    (dest/".worldline-bundle").write_text("1\n")


def install(prefix,remove):
    library=prefix/"lib/worldline"
    commands=prefix/"bin"
    current=library/"current"
    if remove and not library.exists():
        return {"removed":False}
    library.mkdir(parents=True,exist_ok=True)
    commands.mkdir(parents=True,exist_ok=True)
    with (library/"install.lock").open("a") as guard:
        fcntl.flock(guard,fcntl.LOCK_EX)
        links=[commands/name for name in COMMANDS]
        for link in links:
            if os.path.lexists(link) and (not link.is_symlink() or os.readlink(link)!=str(current/link.name)):
                raise RuntimeError(f"unrelated command at {link}")
        if os.path.lexists(current) and (not current.is_symlink() or current.resolve().parent!=library.resolve()
                                         or not current.resolve().name.startswith("build.")):
            raise RuntimeError("unrecognized current release")
        if remove:
            for link in links:
                link.unlink(missing_ok=True)
            current.unlink(missing_ok=True)
            for release in library.glob("build.*"):
                if not release.is_symlink() and (release/".worldline-bundle").is_file():
                    shutil.rmtree(release)
            return {"removed":True,"preserved":"workspace data and unmarked legacy builds"}
        missing=[key for key,val in diagnostics().items() if not val]
        if missing:
            raise RuntimeError("missing "+", ".join(missing)+" — install Git, Python 3.10+, FUSE 3 and allow access to /dev/fuse")
        override=os.environ.get("BANYAN_BIN_DIR") or os.environ.get("WORLDLINE_BIN_DIR")
        binaries=Path(override) if override else HERE
        if not (binaries/"worldlined").exists() and not override:
            target=os.environ.get("CARGO_TARGET_DIR")
            target_release=(Path(target) if target and Path(target).is_absolute()
                            else (HERE.parent/target) if target
                            else HERE.parent/"target")/"release"
            forge=Path(os.environ.get("FORGE",Path.home()/".forge/bin/forge"))
            tool=str(forge) if forge.is_file() else (shutil.which("forge") or shutil.which("cargo"))
            if tool:
                subprocess.run([tool,"build","--release","--locked","--bin","banyan","--bin","worldlined"],
                               cwd=HERE.parent,check=True)
            elif not (target_release/"worldlined").exists():
                raise RuntimeError("install Forge or Cargo, or use the prebuilt bundle")
            binaries=target_release
        release=Path(tempfile.mkdtemp(prefix="build.",dir=library))
        created=[]
        pending=library/(release.name+".link")
        try:
            bundle(release,binaries)
            pending.symlink_to(release)
            for link in links:
                if not link.is_symlink():
                    link.symlink_to(current/link.name)
                    created.append(link)
            os.replace(pending,current)
        except BaseException:
            if current.resolve()!=release:
                for link in created:
                    link.unlink(missing_ok=True)
                pending.unlink(missing_ok=True)
                shutil.rmtree(release)
            raise
        return {"installed":str(release),"bin":str(commands),"commands":COMMANDS}


def main(argv):
    op=argv[0]
    program = "worldline" if Path(sys.argv[0]).name == "worldline" else "banyan"
    parser=argparse.ArgumentParser(prog=program+" "+op,description=__doc__)
    if op in ("install","uninstall"):
        parser.add_argument("--prefix",type=Path,default=Path(os.environ.get("PREFIX",Path.home()/".local")))
    args=parser.parse_args(argv[1:])
    if op=="version":
        # wl_install always lives next to the Python CLI, never next to a
        # bare engine, so HERE/"banyan" is never the engine: resolve the
        # bundle's -engine sibling, then the repo's target/ profiles, then
        # PATH (dev layouts with the raw engine on it).
        engine = "banyan"
        if (HERE/"banyan-engine").exists():
            engine = HERE/"banyan-engine"
        else:
            for profile in ("release", "debug"):
                candidate = HERE.parent/"target"/profile/"banyan"
                if candidate.is_file():
                    engine = candidate
                    break
        print(program.capitalize()+" · "+subprocess.check_output([engine,"--version"],text=True).strip())
        return 0
    if op=="doctor":
        checks=diagnostics()
        for name in BINARIES:
            checks[name]=os.access(HERE/name,os.X_OK) or bool(shutil.which(name))
        print(json.dumps(checks,indent=2))
        return int(not all(checks.values()))
    if not args.prefix.is_absolute():
        raise ValueError("prefix must be absolute")
    os.umask(0o077)
    print(json.dumps(install(args.prefix.resolve(), op=="uninstall"),indent=2))
