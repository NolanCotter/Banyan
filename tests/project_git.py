import os
from pathlib import Path
import subprocess
import tempfile
import json
import sys
scripts = Path(__file__).resolve().parents[1]/"scripts"
sys.path.insert(0,str(scripts))
base = Path(tempfile.mkdtemp(prefix="wl-git-"))
os.environ["WORLDLINE_HOME"] = str(base/"state")
import wl_project as p
root = base/"repo"
root.mkdir()
os.chdir(root)
def git(*args):
    return p.git(root,*args)
git("init","-q")
git("config","user.name","Worldline Test")
git("config","user.email","test@example.invalid")
(root/"script").write_bytes(b"#!/bin/sh\n")
(root/"script").chmod(0o755)
(root/"link").symlink_to("script")
(root/"a").write_bytes(b"one\0two")
git("add",".")
git("commit","-qm","base")
state = p.command("init",".")
drive = state["drive"]
try:
    assert state == p.command("init",".")
    assert "main" in p.command("status")["branches"]
    p.command("fork",drive,"candidate")
    with p.mount("candidate") as path:
        assert (path/"a").read_bytes() == b"one\0two"
        assert (path/"link").is_symlink()
        (path/"a").write_bytes(b"new")
    result = p.export(*p.load(),"candidate","candidate")
    assert git("show",result["ref"]+":a")==b"new"
    assert git("diff","--name-only","HEAD",result["ref"])==b"a\n"
    assert git("status","--porcelain")==b""
    assert git("rev-parse","HEAD").strip().decode()==state["base"]
    print("PASS Git import, repeated init, isolation, binary, mode, symlink and export")
finally:
    p.command("stop",drive)
