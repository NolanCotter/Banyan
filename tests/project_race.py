"""Real Git, FUSE, Landlock and process integration with deterministic adapters."""
from pathlib import Path
import json
import os
import subprocess
import tempfile

cli = Path(__file__).resolve().parents[1]/"scripts/worldline"
base = Path(tempfile.mkdtemp(prefix="wl-race-"))
home = base/"state"
home.mkdir()
os.environ["WORLDLINE_HOME"]=str(home)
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
 "a":{"argv":["/usr/bin/python3","-c",code]},
 "b":{"argv":["/usr/bin/python3","-c",code],"input":"stdin"},
 "fail":{"argv":["/bin/sh","-c","exit 17"]}},
 "benchmarks":{"check":{"argv":["/bin/sh","-c",'test "$(cat hello)" = "$WORLDLINE_AGENT"']}}}
(home/"providers.json").write_text(json.dumps(providers))
print(base,flush=True)
try:
    rows=wl("race","try all","--agents","5","--provider","a","--provider","b","--benchmark","check")
    assert len(rows)==5 and all(row["status"]=="ready" for row in rows)
    print("fork seconds", [r["fork_seconds"] for r in rows],flush=True)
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
    print("PASS five branches, two adapters, isolation, evaluation, selection, export, failure")
finally:
    wl("stop",state["drive"])
