#!/usr/bin/env python3
"""Compare two Banyan release binaries for build reproducibility.

    reproducible_build_compare.py compare \
        [--binary-a PATH] [--binary-b PATH] \
        [--manifest-a PATH] [--manifest-b PATH] \
        [--evidence-out PATH]
    reproducible_build_compare.py hash --binary PATH [--manifest PATH]
    reproducible_build_compare.py --self-test

``compare`` answers one narrow question: are these two artifacts
byte-identical, and do their recorded provenance (the embedded
``build=``/``source=``/``tree=`` bytes scanned directly from the binary,
plus the release-gate manifest fields) agree? The script never executes
the artifacts being compared: an untrusted or corrupted binary must not
become code execution merely because it is being verified.

What this script does NOT do: build anything. Independent
reproducibility evidence still requires a second clean build of the
same tagged source with the same recorded inputs. The procedure is:

1. Build artifact A through the release gate on the reference host and
   keep its manifest (``scripts/release_gate.sh``).
2. In a *clean* environment (fresh checkout of the tag, no inherited
   ``BANYAN_*`` except the ones the gate sets, same rustc/Forge and
   lockfile), build artifact B with identical
   ``BANYAN_BUILD_ID``/``BANYAN_SOURCE_REV``/``BANYAN_SOURCE_TREE_SHA256``
   inputs. Note ``build.rs`` embeds those three values, so a differing
   build id legitimately changes bytes; keep them identical for a
   reproducibility claim, and expect ``--remap-path-prefix``/trim-paths
   hygiene (this script cannot detect path embedding; a mismatch with
   identical provenance is reported as such, with the first differing
   offset).
3. Run ``compare``. ``MATCH`` requires identical SHA-256 and no
   contradictory provenance/manifest evidence; supplied manifests are
   compared with the gate's ``built_at_utc`` field ignored (recorded, never
   embedded). Unreadable optional provenance is recorded as a gap, while
   actual disagreement is a mismatch.

Exit codes: 0 match, 1 mismatch, 2 usage/refusal, 3 inconclusive
(e.g. an artifact is missing, so no comparison was possible).
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify_common import (  # noqa: E402
    EXIT_BLOCKED, EXIT_FAIL, EXIT_OK, EXIT_REFUSED, base_record, emit,
    finish, first_diff_offset, prereq, sha256_file,
)

VERSION_RE = re.compile(r"build=([^;\s]+);\s*source=([^;\s]+);\s*tree=([^)\s]+)")
VERSION_BYTES_RE = re.compile(
    rb"build=([^;\s\x00]+);\s*source=([^;\s\x00]+);\s*tree=([^)\s\x00]+)")
IGNORED_MANIFEST_KEYS = {"built_at_utc"}


def parse_version(text):
    match = VERSION_RE.search(text or "")
    if not match:
        return None
    return {"build_id": match.group(1), "source_revision": match.group(2),
            "source_tree_sha256": match.group(3)}


def parse_embedded_version_bytes(data):
    """Statically scan binary bytes for the compile-time provenance string.

    Rust/Clang embed these adjacent ASCII fields in the binary. This is a
    best-effort metadata scan only; byte equality remains the primary signal.
    Crucially, verification does not execute the artifact under test.
    """
    match = VERSION_BYTES_RE.search(data)
    if not match:
        return None
    try:
        return {"build_id": match.group(1).decode(),
                "source_revision": match.group(2).decode(),
                "source_tree_sha256": match.group(3).decode()}
    except UnicodeDecodeError:
        return None


def describe_binary(path):
    path = Path(path)
    info = {"path": str(path), "exists": path.is_file()}
    if not info["exists"]:
        return info
    try:
        info["size"] = path.stat().st_size
        info["sha256"] = sha256_file(path)
        info["version_parse"] = parse_embedded_version_bytes(path.read_bytes())
        info["readable"] = True
    except OSError as exc:
        info["size"] = None
        info["sha256"] = None
        info["version_parse"] = None
        info["readable"] = False
        info["read_error"] = str(exc)
    info["provenance_scan"] = "static-bytes-no-execute"
    return info


def load_manifest(path):
    if not path:
        return None, None
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        return None, str(exc)
    if not isinstance(data, dict):
        return None, f"manifest is not a JSON object: {path}"
    return data, None


def diff_manifests(left, right):
    if left is None and right is None:
        return {"compared": False}
    if left is None or right is None:
        return {"compared": False, "note": "only one manifest supplied"}
    keys = sorted(set(left) | set(right))
    differing = [k for k in keys
                 if k not in IGNORED_MANIFEST_KEYS and left.get(k) != right.get(k)]
    return {
        "compared": True,
        "differing_fields": differing,
        "ignored_fields": sorted(IGNORED_MANIFEST_KEYS & set(keys)),
        "only_in_a": sorted(set(left) - set(right)),
        "only_in_b": sorted(set(right) - set(left)),
        "values": {k: {"a": left.get(k), "b": right.get(k)} for k in differing},
    }


def compare(binary_a, binary_b, manifest_a=None, manifest_b=None):
    a = describe_binary(binary_a)
    b = describe_binary(binary_b)
    record = base_record("reproducible-build-compare",
                         Path(__file__).name)
    record["details"]["binary_a"] = a
    record["details"]["binary_b"] = b
    record["prerequisites"] = [
        prereq("binary-a-exists", a["exists"], a["path"]),
        prereq("binary-b-exists", b["exists"], b["path"]),
    ]
    if not (a["exists"] and b["exists"]):
        reasons = [f"cannot compare: {'A' if not a['exists'] else 'B'} artifact missing"]
        record["blocked_reasons"] = reasons
        return finish(record, "blocked"), EXIT_BLOCKED
    if not (a.get("readable") and b.get("readable")):
        unreadable = [label for label, info in (("A", a), ("B", b))
                      if not info.get("readable")]
        record["blocked_reasons"] = [
            f"cannot compare: artifact {label} unreadable: "
            f"{(a if label == 'A' else b).get('read_error')}"
            for label in unreadable]
        return finish(record, "blocked"), EXIT_BLOCKED

    same_hash = a["sha256"] == b["sha256"]
    details = record["details"]
    details["sha256_match"] = same_hash
    details["first_diff_offset"] = (
        None if same_hash and a["size"] == b["size"]
        else first_diff_offset(Path(binary_a), Path(binary_b)))
    prov_a, prov_b = a.get("version_parse"), b.get("version_parse")
    details["provenance_match"] = (
        None if prov_a is None or prov_b is None else prov_a == prov_b)
    if prov_a is None or prov_b is None:
        record["blocked_reasons"].append(
            "embedded provenance unreadable on at least one binary "
            "(static byte scan found no compile-time version string)")

    man_a, err_a = load_manifest(manifest_a) if manifest_a else (None, None)
    man_b, err_b = load_manifest(manifest_b) if manifest_b else (None, None)
    for label, err in (("a", err_a), ("b", err_b)):
        if err:
            record["blocked_reasons"].append(f"manifest {label} unreadable: {err}")
    details["manifest_diff"] = diff_manifests(man_a, man_b)
    for label, manifest, info in (("a", man_a, a), ("b", man_b, b)):
        if manifest and manifest.get("binary_sha256") != info["sha256"]:
            record["blocked_reasons"].append(
                f"manifest {label} binary_sha256 does not match its binary")
    details["manifest_binary_match"] = {
        label: (manifest is None or manifest.get("binary_sha256") == info["sha256"])
        for label, manifest, info in (("a", man_a, a), ("b", man_b, b))
    }

    # An explicitly supplied manifest that cannot be parsed is not an
    # optional gap: the operator asked for evidence this run cannot produce.
    # Omitting manifests entirely remains a hash-only comparison, but a
    # corrupt supplied manifest must never be rewarded with MATCH.
    if err_a or err_b:
        return finish(record, "blocked"), EXIT_BLOCKED

    manifest_diff = details["manifest_diff"]
    manifest_disagreement = bool(
        manifest_diff.get("compared") and manifest_diff.get("differing_fields"))
    manifest_binary_disagreement = not all(
        details["manifest_binary_match"].values())
    provenance_disagreement = details["provenance_match"] is False

    if not same_hash:
        hints = []
        if prov_a and prov_b:
            if prov_a["source_tree_sha256"] != prov_b["source_tree_sha256"]:
                hints.append("source trees differ (tree= provenance) — not the same source")
            elif prov_a["source_revision"] != prov_b["source_revision"]:
                hints.append("source revisions differ (source= provenance)")
            elif prov_a["build_id"] != prov_b["build_id"]:
                hints.append("build ids differ (build= provenance is embedded by build.rs)")
            else:
                hints.append(
                    "identical embedded provenance but different bytes: check "
                    "toolchain/rustc, target flags, incremental state, and "
                    "embedded paths (--remap-path-prefix / trim-paths)")
        record["details"]["mismatch_hints"] = hints
        return finish(record, "mismatch"), EXIT_FAIL
    if provenance_disagreement or manifest_disagreement or manifest_binary_disagreement:
        reasons = []
        if provenance_disagreement:
            reasons.append("embedded provenance differs")
        if manifest_disagreement:
            reasons.append("release manifests differ outside ignored timestamp fields")
        if manifest_binary_disagreement:
            reasons.append("a manifest binary_sha256 does not match its binary")
        record["details"]["mismatch_hints"] = reasons
        return finish(record, "mismatch"), EXIT_FAIL
    # Byte-identical artifacts are a match even if optional provenance or a
    # manifest could not be read; the gap is recorded, not hidden. Actual
    # disagreement is a mismatch above, never a pass.
    return finish(record, "match"), EXIT_OK


def self_test():
    failures = []
    def check(label, condition, detail=""):
        print(f"{'PASS' if condition else 'FAIL'} self-test: {label} {detail}")
        if not condition:
            failures.append(label)

    check("parse_version", parse_version(
        "0.1.161 (build=v0.1.161; source=abc123; tree=" + "a" * 64 + ")")
        == {"build_id": "v0.1.161", "source_revision": "abc123",
            "source_tree_sha256": "a" * 64})
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        left, right, other = root / "a", root / "b", root / "c"
        left.write_bytes(b"banyan-fixture\x00identical\n")
        right.write_bytes(left.read_bytes())
        other.write_bytes(b"banyan-fixture\x00differs!!\n")
        record, code = compare(str(left), str(right))
        check("identical-match", code == EXIT_OK and record["result"] == "match")
        record, code = compare(str(left), str(other))
        check("differing-mismatch", code == EXIT_FAIL and record["result"] == "mismatch")
        check("first-diff-offset", record["details"]["first_diff_offset"]
              == len(b"banyan-fixture\x00"),
              f"got {record['details']['first_diff_offset']}")
        record, code = compare(str(left), str(root / "missing"))
        check("missing-blocked", code == EXIT_BLOCKED and record["result"] == "blocked")
        man_a = root / "ma.json"; man_b = root / "mb.json"
        base = {"binary_sha256": "x", "source_revision": "r1", "built_at_utc": "t1"}
        man_a.write_text(json.dumps(base))
        man_b.write_text(json.dumps({**base, "built_at_utc": "t2"}))
        diff = diff_manifests(json.loads(man_a.read_text()),
                              json.loads(man_b.read_text()))
        check("manifest-built-at-ignored", diff["differing_fields"] == [])
        man_b.write_text(json.dumps({**base, "source_revision": "r2"}))
        diff = diff_manifests(json.loads(man_a.read_text()),
                              json.loads(man_b.read_text()))
        check("manifest-diff-detected",
              diff["differing_fields"] == ["source_revision"])
    print(f"self-test: {'FAIL' if failures else 'PASS'} ({len(failures)} failures)")
    return EXIT_FAIL if failures else EXIT_OK


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Compare two Banyan binaries for reproducibility.")
    parser.add_argument("--self-test", action="store_true",
                        help="run hermetic self-tests and exit")
    sub = parser.add_subparsers(dest="op")

    cmp_parser = sub.add_parser("compare", help="compare two binaries")
    cmp_parser.add_argument("--binary-a", required=True)
    cmp_parser.add_argument("--binary-b", required=True)
    cmp_parser.add_argument("--manifest-a")
    cmp_parser.add_argument("--manifest-b")
    cmp_parser.add_argument("--evidence-out")

    hash_parser = sub.add_parser("hash", help="record one binary's hashes")
    hash_parser.add_argument("--binary", required=True)
    hash_parser.add_argument("--manifest")
    hash_parser.add_argument("--evidence-out")

    args = parser.parse_args(argv)
    if args.self_test:
        return self_test()
    if args.op == "compare":
        record, code = compare(args.binary_a, args.binary_b,
                               args.manifest_a, args.manifest_b)
        emit(record, args.evidence_out)
        return code
    if args.op == "hash":
        info = describe_binary(args.binary)
        record = base_record("reproducible-build-hash", Path(__file__).name)
        record["details"]["binary"] = info
        manifest, err = load_manifest(args.manifest) if args.manifest else (None, None)
        record["details"]["manifest"] = manifest
        if err:
            record["blocked_reasons"].append(f"manifest unreadable: {err}")
        if not info["exists"]:
            record["blocked_reasons"].append("binary missing")
            emit(finish(record, "blocked"), args.evidence_out)
            return EXIT_BLOCKED
        if not info.get("readable"):
            record["blocked_reasons"].append(
                f"binary unreadable: {info.get('read_error')}")
            emit(finish(record, "blocked"), args.evidence_out)
            return EXIT_BLOCKED
        if err:
            emit(finish(record, "blocked"), args.evidence_out)
            return EXIT_BLOCKED
        emit(finish(record, "recorded"), args.evidence_out)
        print(f"sha256: {info['sha256']}", file=sys.stderr)
        return EXIT_OK
    parser.print_help(sys.stderr)
    return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main())
