#!/usr/bin/env python3
"""ProxyCommand-style SSH relay with a control-file fault channel.

Used as `ssh -o ProxyCommand='ssh_delay_relay.py --ctl FILE %h %p'` so every
ssh invocation a mount (or status/failover probe) spawns traverses this
process. The relay pumps bytes both ways and applies the fault mode the
driver last wrote into --ctl FILE (rewrite it atomically, e.g. `mv`):

    clear            pass-through (the default when the file is missing)
    delay=MS         hold each chunk MS milliseconds before forwarding
    delay=MS,jitter=MS
    blackhole        connection stays open; queued bytes never release
                     (models a hung-but-not-dead path — the exchange
                     stalls until the driver's `cut` or the endpoint's
                     own 120s stall timeout)
    cut              sever immediately (relay exits; ssh sees EOF)

One relay process exists per ssh connection (ProxyCommand spawns per
connection), so `cut`/`blackhole`/`delay` apply to every connection open
or opened while the mode stands — a network-wide fault, not per-replica.
Per-replica loss stays covered by the hidden-directory phases of
sync_ssh_e2e.sh; this tool's value is transport latency and total
partition/hang semantics.
"""

import argparse
import collections
import os
import random
import selectors
import socket
import sys
import time


def parse_ctl(path):
    """Return (mode, delay_ms, jitter_ms) from the control file."""
    try:
        with open(path, "r", encoding="utf-8") as handle:
            spec = handle.read().strip()
    except OSError:
        return "clear", 0, 0
    if not spec:
        return "clear", 0, 0
    mode, _, params = spec.partition(",")
    mode = mode.strip()
    delay = jitter = 0
    parts = [mode, *[p.strip() for p in params.split(",") if p.strip()]]
    for part in parts:
        if part.startswith("delay="):
            delay = int(part.split("=", 1)[1])
        elif part.startswith("jitter="):
            jitter = int(part.split("=", 1)[1])
    if mode.startswith("delay="):
        mode = "delay"
    return mode, delay, jitter


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ctl", required=True, help="control file path")
    parser.add_argument("--log", default=None, help="append per-connection events here")
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    args = parser.parse_args()

    log = None
    if args.log:
        log = open(args.log, "a", buffering=1)

    def note(msg):
        if log:
            log.write(f"{time.strftime('%H:%M:%S')} pid={os.getpid()} {msg}\n")

    sock = socket.create_connection((args.host, args.port), timeout=15)
    sock.setblocking(False)
    in_fd = sys.stdin.fileno()
    out_fd = sys.stdout.fileno()
    os.set_blocking(in_fd, False)
    os.set_blocking(out_fd, False)

    sel = selectors.DefaultSelector()
    sel.register(in_fd, selectors.EVENT_READ, "in")
    sel.register(sock, selectors.EVENT_READ, "sock")

    # per-direction queue of (release_time, bytes): 'in' -> sock, 'sock' -> stdout
    queues = {"in": collections.deque(), "sock": collections.deque()}
    in_eof = sock_eof = False
    ctl_check = 0.0
    mode = "clear"
    delay = jitter = 0
    note(f"connect {args.host}:{args.port}")

    def flush(direction):
        """Drain queued bytes whose delay elapsed; re-queue on would-block."""
        queue = queues[direction]
        while queue and mode != "blackhole":
            ready, chunk = queue[0]
            if ready > time.monotonic():
                return
            queue.popleft()
            try:
                if direction == "in":
                    written = sock.send(chunk)
                else:
                    written = os.write(out_fd, chunk)
            except (BlockingIOError, BrokenPipeError, OSError):
                queue.appendleft((ready, chunk))
                return
            if written < len(chunk):
                queue.appendleft((ready, chunk[written:]))

    while not sock_eof:
        now = time.monotonic()
        if now >= ctl_check:
            mode, delay, jitter = parse_ctl(args.ctl)
            ctl_check = now + 0.05
            if mode == "cut":
                note("cut")
                return 2

        flush("in")
        flush("sock")

        for key, _ in sel.select(timeout=0.02):
            direction = key.data
            try:
                if direction == "in":
                    chunk = os.read(in_fd, 65536)
                else:
                    chunk = sock.recv(65536)
            except BlockingIOError:
                continue
            except OSError:
                chunk = b""
            if not chunk:
                sel.unregister(key.fileobj)
                if direction == "in":
                    in_eof = True
                    try:
                        sock.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                else:
                    sock_eof = True
                continue
            hold = (delay + random.randint(0, jitter)) / 1000.0 if mode == "delay" else 0.0
            queues[direction].append((time.monotonic() + hold, chunk))

        if in_eof:
            try:
                sel.unregister(in_fd)
            except Exception:
                pass

    note("eof")
    return 0


if __name__ == "__main__":
    sys.exit(main())
