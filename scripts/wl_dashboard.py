"""Loopback-only project dashboard. No external assets or persistent session."""
import argparse
import json
import os
import sys
from pathlib import Path
import secrets
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from wl_project import CLI, HOME, command, load


def allocated(path):
    total = 0
    seen = set()
    def fail(exc):
        raise exc
    for parent, dirs, files in os.walk(path, onerror=fail):
        for item in [Path(parent), *(Path(parent)/f for f in files)]:
            try:
                meta = item.lstat()
            except FileNotFoundError:
                continue
            identity = (meta.st_dev, meta.st_ino)
            if identity not in seen:
                total += meta.st_blocks * 512
                seen.add(identity)
    return total


def summary():
    root, directory, project = load()
    drive = project["drive"]
    status = command("status", drive)
    usage = command("usage", drive)
    history = []
    for run in sorted((directory/"runs").glob("*"), key=lambda p:p.stat().st_mtime, reverse=True):
        history.append(dict(id=run.name, results=[json.loads(f.read_text()) for f in sorted(run.glob("agent-*/result.json"))]))
    latest = directory/"latest.json"
    return dict(name=root.name, drive=drive, status=status, usage=usage,
                physical=allocated(HOME/"drives"/drive), history=history,
                latest=json.loads(latest.read_text()) if latest.exists() else None)


def serve(argv):
    parser=argparse.ArgumentParser(prog=Path(sys.argv[0]).name+" dashboard", description=__doc__)
    parser.add_argument("--port", type=int, default=0)
    args=parser.parse_args(argv)
    load()
    token=secrets.token_urlsafe(32)
    page=Path(__file__).with_name("dashboard").joinpath("index.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):
            pass

        def send(self, code, value, html=False):
            data=value if html else json.dumps(value).encode()
            self.send_response(code)
            self.send_header("Content-Type","text/html; charset=utf-8" if html else "application/json")
            self.send_header("Content-Length",str(len(data)))
            self.send_header("Cache-Control","no-store")
            self.send_header("Referrer-Policy","no-referrer")
            self.send_header("Content-Security-Policy","default-src 'none'; connect-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.headers.get("Host")!=host:
                return self.send(403,{})
            if self.path=="/":
                return self.send(200,page,True)
            if self.path!="/state" or self.headers.get("Authorization")!="Bearer "+token:
                return self.send(403,{})
            try:
                self.send(200,summary())
            except (OSError,RuntimeError,ValueError,subprocess.CalledProcessError) as exc:
                self.send(503,{"error":str(exc)})

        def do_POST(self):
            if (self.path not in ("/accept","/reject") or self.headers.get("Host")!=host
                    or self.headers.get("Origin")!="http://"+host or self.headers.get("Authorization")!="Bearer "+token):
                return self.send(403,{})
            try:
                size=int(self.headers.get("Content-Length","0"))
                if not 0<size<=1024:
                    raise ValueError("invalid request")
                data=json.loads(self.rfile.read(size))
                result=subprocess.run([CLI,self.path[1:],data["agent"],"--run-id",data["run"]],
                                      text=True,capture_output=True)
                if result.returncode:
                    return self.send(409,{"error":result.stderr.strip()})
                self.send(200,json.loads(result.stdout))
            except (OSError,KeyError,ValueError,TypeError) as exc:
                self.send(400,{"error":str(exc)})

    with ThreadingHTTPServer(("127.0.0.1",args.port),Handler) as server:
        host=f"127.0.0.1:{server.server_port}"
        print(f"http://{host}/#{token}",flush=True)
        server.serve_forever()
