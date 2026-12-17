"""Measure file lookup and clean reads on a fresh Linux FUSE projection."""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
import time


PAYLOAD = bytes(range(256)) * 16


def measure(path, count):
    start = time.perf_counter_ns()
    for index in range(count):
        if (path / f"source-{index:06}").read_bytes() != PAYLOAD:
            raise RuntimeError(f"unexpected contents at {index}")
    return (time.perf_counter_ns() - start) / count / 1000


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("banyan", type=Path)
    parser.add_argument("--compare", type=Path, help="candidate banyan binary")
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--json", type=Path, help="new file for raw paired measurements")
    parser.add_argument("--files", type=int, default=1000)
    args = parser.parse_args()
    if args.files < 1 or args.rounds < 2 or args.rounds % 2:
        parser.error("expected positive file count and an even number of rounds >= 2")
    binaries = {"baseline": args.banyan}
    if args.compare:
        binaries["candidate"] = args.compare
    hashes = {name: hashlib.sha256(binary.read_bytes()).hexdigest()
              for name, binary in binaries.items()}
    control = args.compare is not None and len(set(hashes.values())) == 1
    if control:
        print("A/A control: identical binaries; differences measure noise, not speedup.")
    samples = {name: [] for name in binaries}
    rounds = []
    with ExitStack() as stack:
        paths = {name: stack.enter_context(projection(binary, args.files))
                 for name, binary in binaries.items()}
        for path in paths.values():
            measure(path, args.files)
        for index in range(args.rounds):
            order = list(paths)[::1 if index % 2 == 0 else -1]
            rounds.append({"order": order, "load": os.getloadavg()})
            for name in order:
                samples[name].append(measure(paths[name], args.files))
    for name, values in samples.items():
        median = statistics.median(values)
        mad = statistics.median(abs(value - median) for value in values)
        print(f"{name} {args.files} files: median {median:.2f} us/open-read-close, "
              f"MAD {mad:.2f} us", "samples", [round(value, 2) for value in values])
    if args.compare:
        ratios = [b / a for a, b in zip(samples["baseline"], samples["candidate"])]
        print(f"median paired candidate/baseline: {statistics.median(ratios):.3f}")
    if args.json:
        with args.json.open("x") as report:
            json.dump({"files": args.files, "bytes_per_file": len(PAYLOAD),
                       "binaries": {k: str(v.resolve()) for k, v in binaries.items()},
                       "sha256": hashes, "control": control, "rounds": rounds,
                       "us_per_open_read_close": samples}, report, indent=2)


@contextmanager
def projection(binary, count):
    home = Path(tempfile.mkdtemp(prefix="read-", dir="/tmp"))
    volume = home / "volume"
    point = home / "tree"
    point.mkdir()
    print("Synthetic drive retained at", home, flush=True)
    subprocess.run([binary.resolve(), "init", volume], check=True)
    child = subprocess.Popen([binary.resolve(), "mount", volume, point])
    try:
        while not point.is_mount():
            if child.poll() is not None:
                raise RuntimeError("projection failed to mount")
            time.sleep(.02)
        for index in range(count):
            (point / f"source-{index:06}").write_bytes(PAYLOAD)
        yield point
    finally:
        if point.is_mount():
            subprocess.run(["fusermount3", "-u", point], check=True)
        if child.wait() != 0:
            raise RuntimeError("mount process failed")


if __name__ == "__main__":
    main()
