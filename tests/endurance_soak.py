"""Sustained mount/write/verify/restart cycles proving no slow corruption or resource leak."""
import json, os, random, subprocess, sys, tempfile, time
from pathlib import Path
cli=Path(__file__).resolve().parents[1]/"scripts/worldline"
base=Path(tempfile.mkdtemp(prefix="wl-soak-"))
os.environ["WORLDLINE_HOME"]=str(base/"state")
minutes=float(sys.argv[1]) if len(sys.argv)>1 else 60.0
deadline=time.time()+minutes*60
def run(*args):
    return json.loads(subprocess.check_output([cli,*args]))
rng=random.Random(20261215)
state=run("create","dev")
run("mount","dev",base/"mnt")
mnt=base/"mnt"
cycles=0
writes=0
failures=[]
try:
    while time.time()<deadline:
        cycles+=1
        # mixed-size writes with content verification
        expected={}
        for i in range(rng.randint(2,6)):
            name=f"cycle{cycles}/file{i}"
            size=rng.choice([100,4096,65536,1<<20])
            data=os.urandom(size)
            p=mnt/name
            p.parent.mkdir(parents=True,exist_ok=True)
            p.write_bytes(data)
            expected[name]=data
            writes+=1
        for name,data in expected.items():
            actual=(mnt/name).read_bytes()
            if actual!=data:
                failures.append(f"cycle {cycles}: {name} content mismatch")
                break
        if failures: break
        # fork + merge cycle every 10 iterations
        if cycles%10==0:
            branch=f"scratch{cycles}"
            run("fork","dev",branch)
            run("mount",branch,base/"mnt2")
            (base/"mnt2"/"scratch-marker").write_text(f"cycle{cycles}")
            run("unmount",branch)
            run("merge",branch)
            run("destroy",branch,"--confirm")
            if (mnt/"scratch-marker").read_text()!=f"cycle{cycles}":
                failures.append(f"cycle {cycles}: merge content lost")
                break
        # daemon restart every 25 cycles — durability across restart
        if cycles%25==0:
            run("unmount","dev")
            run("stop","dev")
            run("mount","dev",base/"mnt")
            sample=f"cycle{max(1,cycles-24)}/file0"
            if not (mnt/sample).exists() and cycles>25:
                failures.append(f"cycle {cycles}: earlier data missing after restart")
                break
        # resource leak check: daemon RSS should not grow unboundedly
        if cycles%10==0:
            pid=run("status","dev")["pid"]
            rss=int(Path(f"/proc/{pid}/status").read_text().split("VmRSS:")[1].split()[0])
            if cycles>50 and rss>2_000_000:  # 2GB in kB — generous ceiling
                failures.append(f"cycle {cycles}: daemon RSS {rss}kB suggests leak")
                break
finally:
    try:
        if "main" in run("status","dev").get("mounts",{}):
            run("unmount","dev")
    except Exception: pass
    try: run("stop","dev")
    except Exception: pass
if failures:
    print("FAIL:",failures[0],f"after {cycles} cycles, {writes} writes"); sys.exit(1)
print(f"PASS: {cycles} cycles, {writes} verified writes over {minutes}min")
