"""Local Git project bindings. The caller's index and worktree are read-only."""
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
import uuid

CLI = Path(__file__).resolve().with_name("forkweave")
HOME = Path(os.environ.get("WORLDLINE_HOME", Path.home()/".local/share/worldline")).resolve()


local_dispatch = None


def command(*args):
    if local_dispatch is not None:
        return local_dispatch([os.fspath(arg) for arg in args])
    return json.loads(subprocess.check_output([CLI, *args]))


def git(repo, *args, data=None, index=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    if index:
        env["GIT_INDEX_FILE"] = str(index)
    env["GIT_OPTIONAL_LOCKS"] = "0"
    return subprocess.check_output(["git", "-C", repo, *args], input=data, env=env)


def atomic(path, obj):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        out.write(json.dumps(obj, ensure_ascii=True).encode())
        out.flush()
        os.fsync(out.fileno())
    os.replace(out.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextlib.contextmanager
def lock(directory):
    with (directory/"operation.lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("another project operation is active") from None
        yield


@contextlib.contextmanager
def mount(branch):
    scratch = Path(tempfile.mkdtemp(prefix="wl-project-"))
    point = scratch/"tree"
    try:
        command("mount", branch, point)
        try:
            if not point.is_mount():
                raise RuntimeError("mount disappeared")
            yield point
        finally:
            command("unmount", branch)
    finally:
        if not point.is_mount():
            with contextlib.suppress(OSError):
                point.rmdir()
                scratch.rmdir()


def project(path="."):
    root = Path(os.fsdecode(git(path, "rev-parse", "--show-toplevel").rstrip(b"\n"))).resolve()
    key = hashlib.sha256(os.fsencode(root)).hexdigest()[:20]
    directory = HOME/"projects"/key
    return root, directory


def load(path="."):
    root, directory = project(path)
    if not (directory/"project.json").is_file():
        raise RuntimeError("run forkweave init . in a clean Git repository first")
    state = json.loads((directory/"project.json").read_text())
    if state["root"] != str(root):
        raise RuntimeError("project identity mismatch")
    return root, directory, state


def import_tree(root, commit, point):
    entries = git(root, "ls-tree", "-rz", commit).split(b"\0")
    with subprocess.Popen(["git", "-C", root, "cat-file", "--batch"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          env={k:v for k,v in os.environ.items() if not k.startswith("GIT_")}) as reader:
        try:
            for row in filter(None, entries):
                header, raw = row.split(b"\t", 1)
                mode, kind, oid = header.split()
                path = os.fsdecode(raw)
                if kind != b"blob" or mode not in (b"100644", b"100755", b"120000"):
                    raise RuntimeError(f"unsupported Git entry {path} (submodules require separate drives)")
                if any(p in ("", ".", "..", ".git") for p in path.split("/")):
                    raise RuntimeError("invalid tree path")
                dst = point/path
                dst.parent.mkdir(parents=True, exist_ok=True)
                reader.stdin.write(oid+b"\n")
                reader.stdin.flush()
                result = reader.stdout.readline().split()
                if result[:2] != [oid, b"blob"]:
                    raise RuntimeError(f"missing blob for {path}")
                size = int(result[2])
                if mode == b"120000":
                    if size > 4096:
                        raise RuntimeError("oversized symlink")
                    dst.symlink_to(os.fsdecode(reader.stdout.read(size)))
                else:
                    with dst.open("xb") as out:
                        while size:
                            chunk = reader.stdout.read(min(size, 1048576))
                            if not chunk:
                                raise RuntimeError("truncated Git blob")
                            out.write(chunk)
                            size -= len(chunk)
                        out.flush()
                        os.fchmod(out.fileno(), int(mode, 8) & 0o777)
                        os.fsync(out.fileno())
                if reader.stdout.read(1) != b"\n":
                    raise RuntimeError("invalid Git batch response")
        finally:
            reader.stdin.close()
        if reader.wait():
            raise RuntimeError("Git import failed")


def init(path):
    root, directory = project(path)
    if root == HOME or root in HOME.parents:
        raise RuntimeError("place FORKWEAVE_HOME outside the project")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with lock(directory):
        config = directory/"project.json"
        if config.exists():
            return load(path)[2]
        base = git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip()
        if git(root, "status", "--porcelain", "-z", "--untracked-files=all"):
            raise RuntimeError("commit or stash local changes before importing")
        drive = "p-" + uuid.uuid4().hex[:16]
        command("create", drive)
        with mount(drive) as point:
            import_tree(root, base, point)
        state = dict(root=str(root), drive=drive, base=base)
        atomic(config, state)
        return state


def export(root, directory, state, branch, message, ref_name=None):
    base = state["base"]
    if git(root, "rev-parse", "HEAD").decode().strip() != base:
        raise RuntimeError("Git HEAD moved since init. Reconcile the base before export.")
    with tempfile.TemporaryDirectory(dir=directory) as tmp, mount(branch) as point:
        index = Path(tmp)/"index"
        git(root, "read-tree", "--empty", index=index)
        rows = bytearray()
        def fail(error):
            raise error
        for parent, dirs, files in os.walk(point, onerror=fail):
            for name in dirs + files:
                path = Path(parent)/name
                mode = path.lstat().st_mode
                if name.casefold() == ".git":
                    raise RuntimeError("refusing nested Git metadata")
                if stat.S_ISDIR(mode):
                    continue
                if stat.S_ISLNK(mode):
                    bits, data = "120000", os.fsencode(os.readlink(path))
                elif stat.S_ISREG(mode):
                    bits, data = ("100755" if mode & 0o111 else "100644"), path.read_bytes()
                else:
                    raise RuntimeError(f"unsupported file type: {name}")
                oid = git(root, "hash-object", "-w", "--stdin", data=data).strip()
                rows.extend(bits.encode()+b" "+oid+b"\t"+os.fsencode(path.relative_to(point))+b"\0")
        git(root, "update-index", "-z", "--index-info", index=index, data=bytes(rows))
        tree = git(root, "write-tree", index=index).decode().strip()
    ref = "refs/heads/worldline/" + (ref_name or branch)
    git(root, "check-ref-format", ref)
    commit = git(root, "commit-tree", tree, "-p", base, "-m", message).decode().strip()
    git(root, "update-ref", ref, commit, "0"*len(commit))
    return dict(ref=ref, commit=commit, base=base)
