#!/usr/bin/python3 -IB
"""Audit the deployed VM-CI controller, main mirror ref, and poll cursor."""

import argparse
import json
import os
import re
import runpy
import stat
import subprocess
import time
from pathlib import Path

SHA = re.compile(r"[0-9a-fA-F]{40}")
GIT_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": "/nonexistent",
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0"}
MAX_CURSOR_BYTES = 2 * 1024 * 1024  # The poller accepts cursor records up to this size.


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--ci-root", type=Path, help="VM-CI root (default: site configuration)")
    parser.add_argument("--state-dir", type=Path, help="poll state directory (default: state under the CI root)")
    parser.add_argument("--max-age-seconds", type=int, default=900, help="maximum cursor age (default: 900)")
    parser.add_argument("--expected-sha", help="expected 40-hex commit for the mirror and cursor")
    parser.add_argument("--json", action="store_true", help="write a JSON freshness report")
    args = parser.parse_args(argv)
    if args.max_age_seconds < 0:
        parser.error("--max-age-seconds must be a non-negative integer")
    if args.expected_sha is not None:
        if not SHA.fullmatch(args.expected_sha):
            parser.error("--expected-sha must be a 40-hex commit")
        args.expected_sha = args.expected_sha.lower()
    if args.ci_root is None:
        try:
            loader = runpy.run_path(str(Path(__file__).resolve().with_name("vm_ci_site.py")))
        except (OSError, ImportError, SyntaxError) as error:
            parser.error(f"site loader unavailable: {error}")
        try:
            site = loader["load"]()
        except loader["SiteError"] as error:
            parser.error(f"site configuration: {error}")
        args.ci_root = Path(site["ci_root"])
        if args.state_dir is None:
            args.state_dir = Path(site["state_dir"])
    args.ci_root = args.ci_root.absolute()
    args.state_dir = args.state_dir.absolute() if args.state_dir is not None else args.ci_root / "state"
    return args


def controller_release(current, report, reasons):
    try:
        link = current.readlink()
    except FileNotFoundError:
        reasons.append("controller_missing")
        return None
    except OSError:
        reasons.append("controller_invalid")
        return None
    report["controller_target"] = str(link)
    try:
        release = (current.parent / link).resolve(strict=True)
        if release.is_dir():
            return release.name
    except (OSError, RuntimeError):
        pass  # A broken, inaccessible, or looping target is drift.
    reasons.append("controller_target_invalid")
    return None


def mirror_head(mirror):
    argv = ["/usr/bin/git", f"--git-dir={mirror}", "rev-parse", "--verify", "--quiet",
            "--end-of-options", "refs/heads/main^{commit}"]
    try:
        result = subprocess.run(argv, env=GIT_ENV, cwd="/", stdin=subprocess.DEVNULL,  # noqa: S603
                                capture_output=True, timeout=5, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    sha = result.stdout.decode("ascii", errors="replace").strip()
    return sha.lower() if result.returncode == 0 and SHA.fullmatch(sha) else None


def read_cursor(path, reasons):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        reasons.append("cursor_missing")
        return None, None
    except OSError:
        reasons.append("cursor_invalid")
        return None, None
    try:
        with os.fdopen(fd, "rb") as cursor:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                reasons.append("cursor_invalid")
                return None, None
            raw = cursor.read(MAX_CURSOR_BYTES + 1)
        if len(raw) <= MAX_CURSOR_BYTES:
            data = json.loads(raw)
            sha = data.get("after_sha") if isinstance(data, dict) else None
            if isinstance(sha, str) and SHA.fullmatch(sha):
                return sha.lower(), max(0, time.time() - info.st_mtime)
    except (OSError, ValueError, RecursionError):
        pass  # An unreadable or malformed cursor is drift.
    reasons.append("cursor_invalid")
    return None, None


def audit(args):
    reasons = []
    report = {"controller_target": None, "expected_sha": args.expected_sha,
              "max_age_seconds": args.max_age_seconds, "reasons": reasons}
    release = controller_release(args.ci_root / "controller" / "current", report, reasons)
    mirror_sha = mirror_head(args.ci_root / "mirror.git")
    if mirror_sha is None:
        reasons.append("mirror_unavailable")
    # The canonical installer names releases by commit. Report SHA drift when
    # the deployed release name supplies that identity.
    if mirror_sha and release and SHA.fullmatch(release) and release.lower() != mirror_sha:
        reasons.append("controller_mirror_mismatch")
    cursor_sha, age = read_cursor(args.state_dir / "cursor.json", reasons)
    if mirror_sha and cursor_sha and cursor_sha != mirror_sha:
        reasons.append("cursor_behind_mirror")
    if age is not None and age > args.max_age_seconds:
        reasons.append("cursor_stale")
    if args.expected_sha:
        if mirror_sha and mirror_sha != args.expected_sha:
            reasons.append("mirror_sha_mismatch")
        if cursor_sha and cursor_sha != args.expected_sha:
            reasons.append("cursor_sha_mismatch")
    return dict(report, status="stale" if reasons else "fresh", controller_release=release,
                mirror_sha=mirror_sha, cursor_sha=cursor_sha, cursor_age_seconds=age)


def main(argv=None):
    args = parse_args(argv)
    report = audit(args)
    if args.json:
        print(json.dumps(report, sort_keys=True))
    else:
        print(f"VM-CI {report['status']}  controller={report['controller_release'] or '-'}  "
              f"mirror={report['mirror_sha'] or '-'}  cursor={report['cursor_sha'] or '-'}")
        for reason in report["reasons"]:
            print(reason)
    return int(bool(report["reasons"]))


if __name__ == "__main__":
    raise SystemExit(main())
