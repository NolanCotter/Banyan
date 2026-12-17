"""Exercise loopback access and stale action guards against a real project."""
import json
import sys
import os
from pathlib import Path
import subprocess
import tempfile
import urllib.request
import urllib.error

cli = Path(__file__).resolve().parents[1]/"scripts/banyan"
PY3 = str(Path(sys.executable).resolve())
base = Path(tempfile.mkdtemp(prefix="wl-dash-"))
home = base/"state"
home.mkdir()
env = dict(os.environ, BANYAN_HOME=str(home), WORLDLINE_HOME=str(home))
repo = base/"git"
repo.mkdir()
def git(*a):
    return subprocess.check_output(["git", "-C", repo, *a])
def wl(*a, **kw):
    return json.loads(subprocess.check_output([cli, *a], env=env, cwd=kw.get("cwd", repo)))
git("init","-q")
git("config","user.name","Dashboard Test")
git("config","user.email","test@example.invalid")
(repo/"hello").write_text("base")
git("add",".")
git("commit","-qm","initial")
state = wl("init",".")
code = "import pathlib; pathlib.Path('hello').write_text('done')"
providers = {"default":"a","providers":{"a":{"argv":[PY3,"-c",code]}}}
(home/"providers.json").write_text(json.dumps(providers))
rows = wl("race","finish it","--agents","1","--timeout","120")
assert rows[0]["status"]=="ready", rows
with subprocess.Popen([cli,"dashboard"], stdout=subprocess.PIPE, text=True, env=env, cwd=repo) as proc:
    try:
        url, token = proc.stdout.readline().strip().split("#")
        assert "Banyan" in urllib.request.urlopen(url).read().decode()
        def request(path, auth=True, data=None):
            headers={"Origin":url.rstrip("/")}
            if auth:
                headers["Authorization"]="Bearer "+token
            try:
                with urllib.request.urlopen(urllib.request.Request(url+path,data=data,headers=headers)) as response:
                    return response.status,json.load(response)
            except urllib.error.HTTPError as error:
                return error.code,json.load(error)
        assert request("state",False)[0]==403
        code,state=request("state")
        assert code==200 and state["physical"]>0 and state["history"],state
        assert "main" in state["status"]["branches"]
        code,result=request("accept",data=b'{"agent":"agent-1","run":"wrong"}')
        assert code==409 and "race changed" in result["error"],result
        body=json.dumps({"agent":"agent-1","run":state["latest"]["id"]}).encode()
        code,result=request("accept",data=body)
        assert code==200 and result["upserts"]==1 and result["conflicts"]==[],result
        code,updated=request("state")
        assert code==200 and updated["history"][0]["results"][0]["status"]=="accepted"
        assert request("accept",data=body)[0]==409
        assert (repo/"hello").read_text()=="base"
        print("PASS dashboard state, history, authentication, stale and duplicate refusal, acceptance")
    finally:
        proc.terminate()
        proc.wait()
wl("stop", state["drive"], cwd=base)
