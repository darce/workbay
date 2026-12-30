"""Enforce quarantine at landing and record interactive operator imports.

Edited variants can escape after a failed reach probe or in a merge commit.
On another lane, edited variants, pure renames, mode changes and patches
whose bytes are gone can escape. Unknown bytes are guarded across lanes
when the record cannot distinguish its lane's edits from other work.
Unsigned records guard against omission and cannot prevent forgery.
A hold covers all names when the reach check could not read one.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pwd
import re
import shlex
import stat
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .adapters import control_path_review_policy
from .adapters.git_control_paths import _dequote_c_style, _git_header_pairs, _normalize_patch_text_for_headers

_STORE = "control-path-quarantine"
_ERRORS = (OSError, ValueError, subprocess.SubprocessError)


@dataclass(frozen=True)
class Refusal:
    detail: str
    next_action: str


@dataclass
class _Hold:
    patch: Path
    lane: str
    timestamp: float
    paths: set[str]
    variants: bool


def _git(root: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "--literal-pathspecs", *args],
        cwd=root,
        env=control_path_review_policy.git_environment(),
        capture_output=True,
        timeout=60,
    )
    if result.returncode:
        raise ValueError(f"git {args[0]}: {os.fsdecode(result.stderr).strip() or result.returncode}")
    return os.fsdecode(result.stdout)


def _raw(root: Path, *args: str, path: str | None = None) -> dict[str, set[str]]:
    """Read destination blobs from NUL-delimited raw diff or history."""
    out = _git(root, *args, "--raw", "--no-abbrev", "--no-renames", "-z", "--", *([path] if path else []))
    fields = iter(out.split("\0"))
    blobs = {}
    for header in fields:
        if header:
            _, mode, _, oid, _ = header.split()
            name = next(fields, "")
            if not name:
                raise ValueError("incomplete git diff")
            blobs.setdefault(name, set()).add(f"{oid} {mode}")
    return blobs


def _bytes(path: Path) -> bytes | None:
    if path.is_symlink():
        raise ValueError(f"linked file {path}")
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _read(path: Path) -> dict:
    raw = _bytes(path)
    try:
        data = json.loads(raw or b"{}")
        return data if isinstance(data, dict) else {}
    except ValueError:
        return {}


def _record(patch: Path) -> _Hold | None:
    data = _read(patch.with_suffix(".json"))
    try:
        q = data["quarantine"]
        files = q["files"]
        when = datetime.fromisoformat(data["timestamp_utc"])
        lane = data["lane_id"]
        if not files or not when.tzinfo or not isinstance(lane, (str, type(None))):
            return None
        if any(not isinstance(f["path"], str) or not f["path"] for f in files):
            return None
        names = {f["path"] for f in files}
        if "<unparsed-patch>" in names:
            paths = (names | _blobs(patch).keys()) - {"", "<unparsed-patch>"}
            if not paths:
                return None
        else:
            paths = {f["path"] for f in files if f.get("reach") != "none"}
            if q.get("cause") and not paths:
                paths = names
        return _Hold(patch, lane or "", when.timestamp(), paths, not q.get("cause"))
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


_COMMIT = re.compile(r"^From (?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64}) Mon Sep 17 00:00:00 2001$", re.MULTILINE)
_SECTION = re.compile(
    r"^diff --git (.*)\n((?:(?:(?:old mode|new mode|new file mode|deleted file mode|"
    r"similarity index|dissimilarity index|(?:rename|copy) (?:from|to)) .+|"
    r"index [0-9a-f]+\.\.[0-9a-f]+(?: [0-7]+)?)(?:\n|$))+)",
    re.MULTILINE,
)
_REMOVED = ("0" * 40, "000000")


def _blobs(patch: Path) -> dict[str, set[tuple[str, str]]]:
    content = _bytes(patch)
    if not content or hashlib.sha256(content).hexdigest() != patch.stem:
        return {}
    blobs = {}
    for index, part in enumerate(_COMMIT.split(_normalize_patch_text_for_headers(os.fsdecode(content)))):
        diff = part.partition("\n---\n")[2] if index else part
        for name, values in _commit_blobs(diff, blobs).items():
            # Git reports a type change as delete and add within one commit.
            if len(values) > 1:
                values.discard(_REMOVED)
            blobs.setdefault(name, set()).update(values)
    return blobs


def _commit_blobs(diff: str, previous: dict) -> dict[str, set[tuple[str, str]]]:
    blobs = {}
    for header, block in _SECTION.findall(diff):
        fields = {}
        for line in block.rstrip("\n").split("\n"):
            key, value = line.split(" ", 1)
            if key in ("rename", "copy"):
                direction, token = value.split(" ", 1)
                fields["operation"] = key
                fields[direction] = _dequote_c_style(token) or ""
            else:
                fields[key] = value
        if "operation" in fields:
            source, name = fields.get("from", ""), fields.get("to", "")
        else:
            source = name = next(
                (a[2:] for a, b in _git_header_pairs(header) if a.startswith("a/") and b == "b/" + a[2:]), ""
            )
        dest = blobs.setdefault(name, set())
        mode = fields.get("new", "").split(" ")[-1]
        if "index" in fields:
            oid, _, suffix = fields["index"].split("..")[1].partition(" ")
            dest.add((oid, mode or suffix) if oid.strip("0") else _REMOVED)
        else:
            dest.update({(oid, mode or old) for oid, old in previous.get(source, ()) if oid.strip("0")})
        if fields.get("operation") == "rename":
            blobs.setdefault(source, set()).add(_REMOVED)
    return blobs


def _patches(store: Path) -> dict[Path, list[Path]]:
    try:
        mode = store.lstat().st_mode
    except FileNotFoundError:
        return {}
    if not stat.S_ISDIR(mode):
        raise ValueError(f"invalid store {store}")
    patches = {}
    for folder in sorted(store.iterdir()):
        if folder.is_symlink():
            raise ValueError(f"linked folder {folder}")
        if not folder.is_dir():
            continue
        entries = sorted(folder.iterdir())
        for file in entries:
            if file.is_symlink():
                raise ValueError(f"linked file {file}")
            if re.fullmatch(r"[0-9a-f]{64}\.(patch|json)", file.name):
                patch = file.with_suffix(".patch")
                patches[patch] = [
                    p
                    for p in entries
                    if p.name == patch.name + ".release.json"
                    or (p.name.startswith(patch.name + ".accept-") and p.suffix == ".json")
                ]
    return patches


def _changes(root: Path, base: str, tip: str) -> dict[str, set[str]]:
    fork = _git(root, "merge-base", base, tip).strip()
    return _raw(root, "diff", fork, tip)


def _matches(root: Path, store: Path, lane: str, base: str, tip: str) -> dict[Path, dict[str, str]]:
    patches = _patches(store)
    if not patches:
        return {}
    if base.startswith("-") or tip.startswith("-"):
        raise ValueError("invalid revision")
    changes = _changes(root, base, tip)
    pending = []
    released = set()
    # A trusted release covers its whole patch. Only matching content
    # and mode travel across holds. Rounds track edits on the same lane.
    trusted = set()
    accepted = set()
    approved = set()
    rounds = {}
    removals = {}
    ancestors = None
    for patch, receipts in patches.items():
        hold = _record(patch)
        if hold and hold.paths.isdisjoint(changes):
            continue
        blobs = _blobs(patch)
        if hold is None:
            if not blobs or "" in blobs:
                raise ValueError(f"unusable patch and record {patch}")
            hold = _Hold(patch, "", 0, set(blobs), False)
        pending.append((hold, blobs))
        for receipt in receipts:
            data = _read(receipt)
            commit = data.get("new_tip")
            if data.get("patch_sha256") != patch.stem or not isinstance(commit, str):
                continue
            operator = data.get("release_mode") == "operator_import"
            files = data.get("files") if operator else {}
            if not isinstance(files, dict) or (not operator and receipt.name != patch.name + ".release.json"):
                continue
            for path in hold.paths.intersection(changes):
                if operator:
                    value = files.get(path)
                    if not isinstance(value, str) or not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64}) [0-7]{6}", value):
                        continue
                    accepted.add((patch, path, value))
                    contents = [tuple(value.split())]
                else:
                    trusted.add((patch, path))
                    contents = blobs.get(path, ())
                released.update((path, oid, mode) for oid, mode in contents if oid.strip("0"))
                if ancestors is None:
                    ancestors = set(_git(root, "rev-list", tip).splitlines())
                if not operator or commit in ancestors:
                    approved.add((patch, path))
                if lane and lane == hold.lane and commit in ancestors:
                    rounds[path] = max(rounds.get(path, 0), hold.timestamp)
                    if any(not oid.strip("0") and mode == "000000" for oid, mode in contents):
                        removals[path] = max(removals.get(path, 0), hold.timestamp)

    matches = {}
    history = {}
    latest = {}
    for hold, blobs in pending:
        for path in sorted(hold.paths.intersection(changes)):
            value = next(iter(changes[path]))
            oid, mode = value.split()
            known = blobs.get(path, ())
            own = lane and lane == hold.lane
            covered = own and rounds.get(path, -1) >= hold.timestamp
            if (hold.patch, path, value) in accepted:
                continue
            if not oid.strip("0") and path in removals and (not own or removals[path] >= hold.timestamp):
                continue
            if any(p == path and mode == m and oid.startswith(b) for p, b, m in released):
                continue
            if not known and (own or not hold.variants or not hold.lane or "" in blobs):
                if covered or (hold.patch, path) in approved:
                    continue
                reason = "a change without bytes"
            elif any(oid.startswith(blob) for blob, _ in known):
                if (hold.patch, path) in trusted:
                    continue
                reason = "the held bytes"
            elif hold.variants and own and not covered:
                if path not in latest:
                    dates = _git(
                        root, "log", "--full-history", "--no-merges", "--format=%ct", f"{base}..{tip}", "--", path
                    )
                    latest[path] = max(map(int, dates.split()), default=-1)
                if latest[path] < int(hold.timestamp):
                    continue
                reason = "an edited variant"
            else:
                continue
            if oid.strip("0"):  # A previous deletion confers no approval to delete again.
                if path not in history:
                    history[path] = _raw(root, "log", "--format=", "--full-history", "-m", base, path=path)
                if value in history[path].get(path, ()):
                    continue
            matches.setdefault(hold.patch, {})[path] = reason
    return matches


def held_patch_refusal(
    root: Path, state_dir: Path, *, lane_id: str, base: str, tip: str, branch: str = "<lane-branch>"
) -> Refusal | None:
    try:
        matches = _matches(root, state_dir / _STORE, lane_id, base, tip)
    except _ERRORS as exc:
        return Refusal(
            f"held_patch_check_failed:{exc}",
            "Repair the Git error, or restore the named file or, after a review by hand, "
            "move it out of the quarantine store; then retry landing.",
        )
    if not matches:
        return None
    patch = next(iter(matches))
    more = sum(map(len, matches.values())) - 1
    detail = f"held_patch_unreleased:{patch.stem[:12]}:{next(iter(matches[patch]))}"
    module = "workbay_orchestrator_mcp.orchestration.held_patch_gate"
    args = ["--repo", str(root), "--patch", str(patch.resolve()), "--lane", lane_id, "--target", base]
    command = shlex.join(["python", "-m", module, "accept", *args, "--branch", branch, "--expected-tip", tip])
    return Refusal(
        detail + (f" (+{more} more)" if more else ""),
        f"Use control_path_oneshot after a trusted review or have an operator run {command}",
    )


def _accept(args: argparse.Namespace) -> None:
    from .adapters.remote_exec import _quarantine_write_once

    patch = args.patch.resolve()
    if (
        patch != args.patch.absolute()
        or patch.parent.parent.name != _STORE
        or not re.fullmatch(r"[0-9a-f]{64}\.patch", patch.name)
    ):
        raise ValueError("invalid held patch")
    record_path = patch.with_suffix(".json")
    before = _bytes(patch), _bytes(record_path)
    hold = _record(patch)
    lane = args.lane if args.lane is not None else (hold.lane if hold else "")
    ref = "refs/heads/" + args.branch.removeprefix("refs/heads/")
    tip = args.expected_tip
    if _git(args.repo, "show-ref", "--verify", "--hash", ref).strip() != tip:
        raise ValueError("branch moved")
    files = _matches(args.repo, patch.parent.parent, lane, args.target, tip).get(patch)
    if not files:
        raise ValueError("nothing_to_accept")
    print(f"Patch {patch}\nLane {lane or '(unknown)'}\nBranch {args.branch}\nCommit {tip}")
    if not _blobs(patch):
        print("The bytes of this patch are gone or damaged; only its record is left.")
    changes = _changes(args.repo, args.target, tip)
    contents = {path: next(iter(changes[path])) for path in files}
    for path, reason in files.items():
        print(f"{path!r}: {reason} ({contents[path]})")
    if input("Enter the first 12 characters of the patch SHA-256: ") != patch.stem[:12]:
        raise ValueError("confirmation mismatch")
    if patch.resolve() != patch:
        raise ValueError("patch moved")
    after = _bytes(patch), _bytes(record_path)
    if _git(args.repo, "show-ref", "--verify", "--hash", ref).strip() != tip or before != after:
        raise ValueError("branch, patch or record moved")
    record = dict(
        lane=lane or None,
        branch=args.branch,
        new_tip=tip,
        patch_sha256=patch.stem,
        release_mode="operator_import",
        released_at_utc=datetime.now(timezone.utc).isoformat(),
        approved_by=pwd.getpwuid(os.getuid()).pw_name,
        files=contents,
    )
    payload = json.dumps(record).encode()
    suffix = hashlib.sha256(payload).hexdigest()[:12]
    _quarantine_write_once(patch.with_suffix(f".patch.accept-{tip}-{suffix}.json"), payload)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["accept"])
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--patch", type=Path, required=True)
    parser.add_argument("--branch", required=True)
    parser.add_argument("--expected-tip", required=True)
    parser.add_argument("--lane")
    parser.add_argument("--target", default="refs/heads/main")
    args = parser.parse_args()
    if not sys.stdin.isatty():
        parser.error("operator import requires a terminal on stdin")
    try:
        _accept(args)
    except (*_ERRORS, EOFError, KeyError) as exc:
        parser.error(str(exc))
    return 0


if __name__ == "__main__":
    sys.exit(main())
