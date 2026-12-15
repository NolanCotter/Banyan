"""Launch one provider with Linux Landlock filesystem restrictions."""
import ctypes
import os
import platform
import sys


def restrict(work, scratch):
    if sys.platform != "linux" or platform.machine() not in ("x86_64", "aarch64"):
        raise RuntimeError("agent execution requires Linux Landlock")
    libc = ctypes.CDLL(None, use_errno=True)

    def check(result):
        if result < 0:
            code = ctypes.get_errno()
            raise OSError(code, "Landlock: " + os.strerror(code))
        return result

    abi = check(libc.syscall(444, 0, 0, 1))
    if abi < 3:
        raise RuntimeError("Landlock ABI 3 or newer is required")
    rights = (1 << 15) - 1
    mask = ctypes.c_uint64(rights)
    rules = check(libc.syscall(444, ctypes.byref(mask), 8, 0))

    class Rule(ctypes.Structure):
        _pack_ = 1
        _fields_ = [("access", ctypes.c_uint64), ("fd", ctypes.c_int32)]

    def grant(path, access):
        fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
        try:
            check(libc.syscall(445, rules, 1, ctypes.byref(Rule(access, fd)), 0))
        finally:
            os.close(fd)

    try:
        for path in ("/usr", "/bin", "/lib", "/lib64", "/nix/store", "/etc/ssl"):
            if os.path.isdir(path):
                grant(path, 13)
        for path in ("/etc/ld.so.cache", "/etc/hosts", "/etc/resolv.conf", "/etc/nsswitch.conf", "/dev/urandom"):
            if os.path.isfile(path) or path == "/dev/urandom":
                grant(path, 4)
        grant("/dev/null", 6)
        grant(work, rights)
        grant(scratch, rights)
        check(libc.prctl(38, 1, 0, 0, 0))
        check(libc.syscall(446, rules, 0))
    finally:
        os.close(rules)


def deathwatch(fd, group):
    """Kill the agent process group when the coordinator's pipe closes.

    The coordinator holds the write end of a pipe for the lifetime of the
    agent. Whatever kills it — SIGKILL, power loss, a crashed thread —
    closes that pipe, and the watchdog reads EOF within a fraction of a
    second. Cleanup inside the coordinator (``killpg`` in its ``finally``)
    cannot cover SIGKILL, so without this watchdog a dead race leaves
    agents running for their full timeout, pinning mounts and storage.
    """
    try:
        if os.fork():
            return  # parent carries on to restrict + exec the provider
    except OSError:
        return  # best effort: no watchdog rather than no agent
    try:
        import select
        import signal
        while True:
            ready, _, _ = select.select([fd], [], [], 0.25)
            if ready:
                # EOF: the write end only closes when the coordinator is gone.
                try:
                    os.killpg(group, signal.SIGKILL)
                except OSError:
                    pass
                os._exit(0)
            try:
                os.killpg(group, 0)
            except OSError:
                os._exit(0)  # provider finished normally; nothing to guard
    except BaseException:
        os._exit(1)


if __name__ == "__main__":
    death_fd = os.environ.get("WORLDLINE_DEATH_FD")
    if death_fd is not None:
        # The process is its own session leader (start_new_session), so its
        # pid is the process group id the watchdog must kill.
        deathwatch(int(death_fd), os.getpid())
    restrict(os.getcwd(), os.environ["HOME"])
    os.execvp(sys.argv[1], sys.argv[1:])
