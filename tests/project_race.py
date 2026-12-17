"""Real Git, FUSE, Landlock and process integration with deterministic adapters."""
from pathlib import Path
import json
import sys
import os
import subprocess
import tempfile

cli = Path(__file__).resolve().parents[1]/"scripts/banyan"
PY3 = str(Path(sys.executable).resolve())
base = Path(tempfile.mkdtemp(prefix="wl-race-"))
home = base/"state"
home.mkdir()
os.environ["BANYAN_HOME"]=str(home)
repo=base/"git"
repo.mkdir()
os.chdir(repo)
def git(*a):
    return subprocess.check_output(["git", *a])
def wl(*a):
    return json.loads(subprocess.check_output([cli,*a]))
git("init","-q")
git("config","user.name","Race Test")
git("config","user.email","test@example.invalid")
(repo/"hello").write_text("base")
(repo/"large.bin").write_bytes(os.urandom(4<<20))
git("add",".")
git("commit","-qm","initial")
state=wl("init",".")
code = """
import os,pathlib,sys
p=pathlib.Path('hello')
assert p.read_text()=='base'
assert (sys.argv[1] if len(sys.argv)>1 else sys.stdin.read())=='try all'
try:
    pathlib.Path(%r).write_text('escaped')
except PermissionError:
    pass
else:
    raise AssertionError('host write permitted')
p.write_text(os.environ['WORLDLINE_AGENT'])
""" % str(repo/"hello")
providers = {"default":"a","providers":{
 "a":{"argv":[PY3,"-c",code]},
 "b":{"argv":[PY3,"-c",code],"input":"stdin"},
 "fail":{"argv":["/bin/sh","-c","exit 17"]}},
 "benchmarks":{"check":{"argv":[PY3,"-c",
   "import os,pathlib,sys;sys.exit(0 if pathlib.Path('hello').read_text()==os.environ['WORLDLINE_AGENT'] else 1)"]}}}
(home/"providers.json").write_text(json.dumps(providers))
def physical(path):
    total=0; seen=set()
    for parent,dirs,files in os.walk(path):
        for item in [Path(parent),*(Path(parent)/f for f in files)]:
            try: meta=item.lstat()
            except FileNotFoundError: continue
            key=(meta.st_dev,meta.st_ino)
            if key not in seen:
                seen.add(key); total+=meta.st_blocks*512
    return total
print(base,flush=True)
try:
    before=physical(home/"drives"/state["drive"])
    rows=wl("race","try all","--agents","5","--provider","a","--provider","b","--benchmark","check")
    assert len(rows)==5 and all(row["status"]=="ready" for row in rows)
    print("fork seconds", [r["fork_seconds"] for r in rows],flush=True)
    growth=physical(home/"drives"/state["drive"])-before
    assert growth < (4<<20), f"five forks duplicated the unchanged large file: grew {growth}"
    print(f"copy-on-write growth across five forks: {growth} bytes",flush=True)
    assert wl("race","status")==wl("compare")
    assert wl("inspect","agent-3")["changes"]
    # Mutate the evaluated branch without changing the diff size.
    branch=rows[2]["branch"]
    point=base/"edit"
    wl("mount",branch,point)
    try:
        (point/"hello").write_text("altered")
    finally:
        wl("unmount",branch)
    wl("reject","agent-2")
    wl("accept","agent-3")
    exported=wl("commit","agent-3")
    assert git("show",exported["ref"]+":hello")==b"agent-3"
    assert (repo/"hello").read_text()=="base"
    assert subprocess.call([cli,"race","fail","--provider","fail","--agents","1"])==1
    assert wl("inspect","agent-1")["run"]["exit"]==17
    assert subprocess.call([cli,"accept","agent-1"])!=0
    print("PASS five branches, two adapters, isolation, non-duplication, evaluation, selection, export, failure")
finally:
    wl("stop",state["drive"])
