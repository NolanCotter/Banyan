"""Local Git project bindings. The caller's index and worktree are read-only."""
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
import uuid

CLI = Path(__file__).resolve().with_name("banyan")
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
    # The file sync is fdatasync, not fsync: fdatasync(2) flushes the data
    # plus the metadata needed to later read it (notably size) and may omit
    # only timestamp-class metadata. Audited callers -- project.json here,
    # mount receipts in wl_recovery.remember, and result/latest JSON in
    # wl_race -- are all consumed by JSON content only; no reader consults
    # this file's timestamps (wl_dashboard sorts run *directories*, whose
    # durability still comes from the fsync of the parent directory below).
    # The rename + parent-directory fsync are unchanged, so publication
    # and crash atomicity are unchanged.
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        out.write(json.dumps(obj, ensure_ascii=True).encode())
        out.flush()
        getattr(os, "fdatasync", os.fsync)(out.fileno())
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
        raise RuntimeError("run banyan init . in a clean Git repository first")
    state = json.loads((directory/"project.json").read_text())
    if state["root"] != str(root):
        raise RuntimeError("project identity mismatch")
    return root, directory, state


def offline_import_binary():
    sibling = CLI.with_name("worldlined")
    if sibling.is_file():
        return sibling
    # Match binary() in the wrapper: the repo layout keeps engine binaries
    # under target/<profile>/, never next to the Python scripts.
    for profile in ("release", "debug"):
        candidate = CLI.parent.parent/"target"/profile/"worldlined"
        if candidate.is_file():
            return candidate
    return shutil.which("worldlined")


def import_tree_offline(root, commit, drive):
    """Import COMMIT into the fresh, unmounted drive via worldlined.

    The importer refuses any drive that is not a fresh empty ``main`` and
    reports a single JSON result only after verifying and checkpointing
    the whole tree; anything else raises here and init() publishes
    nothing.
    """
    binary = offline_import_binary()
    if binary is None:
        raise RuntimeError("worldlined offline Git import is unavailable")
    result = subprocess.run(
        [str(binary), "import-git", str(HOME/"drives"/drive), str(root), commit],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode:
        detail = result.stderr.decode(errors="replace").strip()
        raise RuntimeError(f"offline Git import failed{': ' + detail if detail else ''}")
    lines = result.stdout.decode(errors="replace").strip().splitlines()
    if not lines:
        raise RuntimeError("offline Git import produced no result")
    return json.loads(lines[-1])


def unpublish_drive(drive):
    # Best-effort removal of the reservation created for this import so a
    # failed import cannot be mounted by name. The unbound drive directory
    # is left for inspection; project.json is never written on failure.
    refs = HOME/"refs"
    try:
        (refs/drive).unlink()
    except OSError:
        return
    with contextlib.suppress(OSError):
        fd = os.open(refs, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def init(path):
    root, directory = project(path)
    if root == HOME or root in HOME.parents:
        raise RuntimeError("place BANYAN_HOME outside the project")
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
        try:
            # create() started the daemon via its status RPC. The offline
            # importer needs the volume's exclusive writer, so stop the
            # still-empty, unmounted daemon first: stop checkpoints the
            # fresh volume and its process exit releases the writer lock.
            # project.json remains the publish point -- nothing is bound
            # to this project until the importer succeeds.
            command("stop", drive)
            import_tree_offline(root, base, drive)
        except Exception:
            unpublish_drive(drive)
            raise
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
