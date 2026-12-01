"""Report and explicitly purge redundant reclaimed pins and retained bundles.

Pin deletion holds Git's ref locks across the direct-ref check and
compare-and-delete. The report's main tip must remain an ancestor of current
main, and an unlanded pin must have a strongly verified backing bundle.
A same-value re-pin retains its loose ref mtime and remains eligible.
The opt-in census includes other ref namespaces whose owners must settle
their independent retention obligations.

Bundle deletion first renames the path to a private quarantine name and compares the
inode actually moved before unlinking, then re-validates main immediately
before unlinking; the remaining filesystem-versus-ref window is not atomic.
It never deletes by a stale pathname alone. Archive heads must be held by main;
custody heads may also be held by recorded refs/workbay/custody/ refs, which are
re-validated before unlink. Reclaimed pins never count as custody holders.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
import re
import selectors
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from workbay_orchestrator_mcp.lane_reaping import (
    _abort_review_ref_verification,
    _bundle_dir,
    _bundle_prerequisite_shas,
    _verified_bundle_contains,
)

from .landing_log import CarrierResult, find_carrier

REPORT_SCHEMA = "pin_reclaim_report_v1"
RULE = "retention_v1"
DEFAULT_RETENTION_DAYS = 7
MIN_RETENTION_DAYS = 1

PIN_CLASSES = (
    "pin_malformed",
    "pin_symbolic_ref",
    "pin_namespace_protected",
    "pin_probe_failed",
    "pin_cited",
    "pin_unbundled",
    "pin_age_unknown",
    "pin_young",
    "pin_landed_expired",
    "pin_bundled_expired",
)
BUNDLE_CLASSES = (
    "bundle_probe_failed",
    "bundle_holds_unlanded",
    "bundle_young",
    "bundle_redundant_expired",
)
ELIGIBLE = frozenset({"pin_landed_expired", "pin_bundled_expired", "bundle_redundant_expired"})

_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_TOKEN_RE = re.compile(r"^[0-9a-f]{7,40}$")
_CITATION_PATTERN = r"[0-9a-f]{7,40}"
_CUSTODY_PREFIX = "refs/workbay/custody/"
_RECLAIMED_PREFIX = "refs/reclaimed/"
_PIN_NAMESPACES = (_RECLAIMED_PREFIX, "refs/workbay/lane-terminal/", "refs/probe-backup/", "refs/rescue/")
_REF_FORMAT = "--format=%(refname)%00%(objectname)%00%(objecttype)%00%(symref)"


def _run_git(
    repo: Path | str, *args: str, timeout_s: float, input_text: str | None = None
) -> tuple[int | None, str, str]:
    """Run one bounded, list-form git command and normalize process failures."""
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo), *args],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
            input=input_text,
        )
    except subprocess.TimeoutExpired:
        return None, "", "timeout"
    except OSError as exc:
        return None, "", f"{type(exc).__name__}:{exc}"
    return proc.returncode, proc.stdout, proc.stderr


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _digest_payload(report: dict[str, Any]) -> dict[str, Any]:
    payload = {
        key: report[key]
        for key in (
            "schema",
            "rule",
            "complete",
            "error",
            "main_tip",
            "clock",
            "retention_days",
            "archive_dir",
            "product_bundle_dir",
            "pins",
            "bundles",
            "product_bundles",
            "skipped",
        )
    }
    # Preserve v1 digests for archive-only reports; custody is an additive input.
    if "custody_root" in report:
        payload["custody_root"] = report["custody_root"]
    if "multi_namespace" in report:
        payload["multi_namespace"] = report["multi_namespace"]
    return payload


def _digest(report: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical(_digest_payload(report)).encode("ascii")).hexdigest()


def _primary_and_common(repo: Path, timeout_s: float) -> tuple[Path | None, Path | None, str | None]:
    rc, stdout, _stderr = _run_git(repo, "rev-parse", "--git-common-dir", timeout_s=timeout_s)
    raw = stdout.strip()
    if rc != 0 or not raw:
        return None, None, "primary_worktree_unresolvable"
    common = Path(raw)
    if not common.is_absolute():
        common = repo / common
    common = common.resolve()
    if common.name != ".git":
        return None, common, "primary_worktree_unresolvable"
    return common.parent, common, None


def _packed_ref_names(common: Path) -> tuple[set[str], int | None]:
    packed_file = common / "packed-refs"
    try:
        stat = packed_file.stat()
        names: set[str] = set()
        with packed_file.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if line.startswith(("#", "^")):
                    continue
                fields = line.rstrip("\n").split(" ", 1)
                if len(fields) == 2:
                    names.add(fields[1])
        return names, stat.st_mtime_ns
    except FileNotFoundError:
        return set(), None
    except OSError:
        return set(), None


def _ref_mtime_ns(common: Path, refname: str, packed: set[str]) -> tuple[int | None, str]:
    """Return loose-ref age or the packed-refs mtime lower bound."""
    loose = common / refname
    try:
        stat = os.lstat(loose)
        if os.path.isfile(loose) and not os.path.islink(loose):
            return stat.st_mtime_ns, "loose_ref"
    except OSError:
        pass
    if refname in packed:
        try:
            return os.lstat(common / "packed-refs").st_mtime_ns, "packed_refs_bound"
        except OSError:
            pass
    return None, "unknown"


def _parse_ref_list(output: str) -> list[tuple[str, str, str, str]]:
    rows: list[tuple[str, str, str, str]] = []
    for line in output.split("\n"):
        parts = line.rstrip("\r").split("\x00")
        if len(parts) == 4:
            ref, sha, objecttype, symbolic_target = parts
            if ref:
                rows.append((ref, sha.lower(), objecttype, symbolic_target))
    return sorted(rows)


def _shape(ref: str, sha: str) -> tuple[str, str | None, str | None, str | None]:
    rest = ref.removeprefix(_RECLAIMED_PREFIX)
    lane, slash, leaf = rest.rpartition("/")
    if slash and lane and _HEX40_RE.fullmatch(leaf):
        return "new", lane, None, None if leaf == sha else "leaf_mismatch"
    return "legacy", None, rest, None


def _citation_scan(repo: Path, tip: str) -> tuple[dict[str, set[str]], str | None]:
    rc, stdout, _stderr = _run_git(
        repo,
        "grep",
        "-I",
        "-o",
        "-w",
        "-i",
        "-E",
        "--null",
        "-e",
        _CITATION_PATTERN,
        tip,
        "--",
        timeout_s=60.0,
    )
    if rc == 1:
        return {}, None
    if rc != 0:
        return {}, "citation_scan_failed"
    tokens: dict[str, set[str]] = {}
    for record in stdout.splitlines():
        if "\x00" not in record:
            continue
        location, token = record.split("\x00", 1)
        token = token.strip().lower()
        # With an explicit tree-ish Git prefixes the path with "<sha>:".
        path = location.split(":", 1)[1] if ":" in location else location
        if _TOKEN_RE.fullmatch(token):
            tokens.setdefault(token, set()).add(path)
    return tokens, None


def _cited_paths(sha: str, tokens: dict[str, set[str]]) -> list[str]:
    paths: set[str] = set()
    for length in range(7, min(len(sha), 40) + 1):
        paths.update(tokens.get(sha[:length].lower(), set()))
    return sorted(paths)[:5]


def _scan_bundle_dir(
    directory: Path,
    *,
    location: str,
    skipped: list[dict[str, str]],
) -> tuple[list[Path], str | None]:
    try:
        entries = list(os.scandir(directory))
    except FileNotFoundError:
        return [], None
    except OSError:
        return [], "archive_unreadable" if location == "archive" else "product_bundle_unreadable"
    paths: list[Path] = []
    for entry in entries:
        name = entry.name
        if ".bundle.purge-" in name:
            skipped.append({"location": location, "name": name, "reason": "purge_quarantine"})
            continue
        if not name.endswith(".bundle"):
            continue
        try:
            if entry.is_symlink():
                skipped.append({"location": location, "name": name, "reason": "symlink"})
                continue
            if not entry.is_file(follow_symlinks=False):
                skipped.append({"location": location, "name": name, "reason": "not_regular_file"})
                continue
        except OSError:
            skipped.append({"location": location, "name": name, "reason": "not_regular_file"})
            continue
        paths.append(Path(entry.path))
    return sorted(paths, key=lambda path: path.name), None


def _read_bundle(path: Path, location: str) -> dict[str, Any]:
    try:
        stat = os.lstat(path)
        if not os.path.isfile(path) or os.path.islink(path):
            raise OSError("not a regular bundle")
    except OSError:
        return {
            "name": path.name,
            "size": 0,
            "mtime_ns": 0,
            "ino": 0,
            "heads": [],
            "prerequisites": [],
            "full_history": True,
            "detail": "bundle_stat_failed",
            "_path": path,
            "_location": location,
            "_listed": False,
            "_probe_error": True,
        }
    rc, stdout, _stderr = _run_git(path.parent, "bundle", "list-heads", str(path), timeout_s=30.0)
    invalid_heads = False
    if rc == 0:
        heads = sorted({line.split(maxsplit=1)[0].lower() for line in stdout.splitlines() if line.strip()})
        invalid_heads = location == "custody" and any(not _HEX40_RE.fullmatch(head) for head in heads)
        heads = [head for head in heads if _HEX40_RE.fullmatch(head)]
    else:
        heads = []
    prereq = sorted(set(sha.lower() for sha in _bundle_prerequisite_shas(path)))
    if rc is None:
        detail = "list_heads_failed:timeout"
    elif rc != 0:
        detail = f"list_heads_failed:{rc}"
    elif invalid_heads:
        detail = "invalid_heads"
    elif not heads:
        detail = "no_heads"
    else:
        detail = None
    return {
        "name": path.name,
        "size": stat.st_size,
        "mtime_ns": stat.st_mtime_ns,
        "ino": stat.st_ino,
        "heads": heads,
        "prerequisites": prereq,
        "full_history": not prereq,
        "detail": detail,
        "_path": path,
        "_location": location,
        "_listed": rc == 0 and bool(heads) and not invalid_heads,
        "_probe_error": rc != 0 or not heads or invalid_heads,
    }


def _custody_bundle_path(directory: Path, relpath: object) -> tuple[Path | None, str | None]:
    """Reject unsafe report paths before any presence probe or filesystem action."""
    if not isinstance(relpath, str) or not relpath or "\x00" in relpath:
        return None, "invalid_relpath"
    relative = Path(relpath)
    if relative.is_absolute():
        return None, "absolute_relpath"
    if ".." in relative.parts:
        return None, "parent_relpath"
    if not relative.name.endswith(".bundle") or ".bundle.purge-" in relative.name:
        return None, "invalid_bundle_name"
    base = Path(os.path.abspath(directory))
    path = base / relative
    error = _custody_path_error(base, path)
    return (None, error) if error else (path, None)


def _custody_path_error(base: Path, path: Path) -> str | None:
    component = Path(path.anchor)
    try:
        for part in path.parts[1:]:
            component /= part
            try:
                mode = os.lstat(component).st_mode
            except FileNotFoundError:
                break
            if stat.S_ISLNK(mode):
                return "symlink_component"
        path.resolve().relative_to(base.resolve())
    except ValueError:
        return "realpath_escapes_custody_root"
    except (OSError, RuntimeError):
        return "custody_path_probe_failed"
    return None


def _open_custody_parent(directory: Path, relative: Path) -> tuple[int | None, str | None]:
    """Open every directory without following links, anchoring later mutations."""
    parent = Path(os.path.abspath(directory)) / relative.parent
    fd: int | None = None
    try:
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open(parent.anchor, flags)
        for part in parent.parts[1:]:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd, None
    except OSError as exc:
        if fd is not None:
            os.close(fd)
        return None, f"custody_parent_open_failed:{type(exc).__name__}"


def _scan_custody_root(directory: Path, skipped: list[dict[str, str]]) -> tuple[list[Path], str | None]:
    paths: list[Path] = []
    error = _custody_path_error(directory, directory)
    if error:
        if error == "symlink_component":
            skipped.append({"location": "custody", "name": ".", "reason": "symlink"})
        return [], error
    if not directory.exists():
        return [], None
    fd, error = _open_custody_parent(directory, Path())
    if error or fd is None:
        return [], "custody_unreadable"

    def visit(parent_fd: int, relative: Path) -> None:
        with os.scandir(parent_fd) as entries:
            for entry in sorted(entries, key=lambda item: item.name):
                child = relative / entry.name
                name = child.as_posix()
                reason: str | None = None
                if ".bundle.purge-" in entry.name:
                    reason = "purge_quarantine"
                elif entry.is_symlink():
                    reason = "symlink"
                elif entry.is_dir(follow_symlinks=False):
                    if entry.name.endswith(".bundle"):
                        skipped.append({"location": "custody", "name": name, "reason": "not_regular_file"})
                    child_fd = os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
                    try:
                        visit(child_fd, child)
                    finally:
                        os.close(child_fd)
                    continue
                elif not entry.name.endswith(".bundle"):
                    continue
                elif not entry.is_file(follow_symlinks=False):
                    reason = "not_regular_file"
                if reason:
                    skipped.append({"location": "custody", "name": name, "reason": reason})
                else:
                    paths.append(directory / child)

    try:
        visit(fd, Path())
    except OSError:
        error = "custody_unreadable"
    finally:
        os.close(fd)
    return sorted(paths, key=lambda path: path.relative_to(directory).as_posix()), error


def _custody_holder_error(root: Path, row: dict[str, Any], timeout_s: float) -> str | None:
    holders = row.get("holders")
    if not isinstance(holders, list):
        return "invalid_custody_holders"
    for holder in holders:
        if not isinstance(holder, dict):
            return "invalid_custody_holder"
        ref, oid = holder.get("ref"), holder.get("oid")
        if (
            not isinstance(ref, str)
            or not ref.startswith(_CUSTODY_PREFIX)
            or not isinstance(oid, str)
            or not _HEX40_RE.fullmatch(oid)
        ):
            return "invalid_custody_holder"
        rc, stdout, _stderr = _run_git(root, "show-ref", "--verify", "--hash", ref, timeout_s=timeout_s)
        if rc != 0 or stdout.strip().lower() != oid:
            return f"holder_ref_changed:{ref}"
    return None


def _bundle_id(row: dict[str, Any]) -> str:
    return str(row.get("relpath", "")) if row.get("location") == "custody" else str(row.get("name", ""))


def _bundle_key(row: dict[str, Any]) -> tuple[str, str]:
    return ("custody" if row.get("location") == "custody" else "archive", _bundle_id(row))


def _probe_error(result: CarrierResult | None) -> bool:
    return result is None or (result.error is not None and result.error != "commit_missing")


def _class_counts(rows: list[dict[str, Any]], classes: tuple[str, ...]) -> dict[str, int]:
    counts = Counter(row.get("class") for row in rows)
    return {name: int(counts.get(name, 0)) for name in classes}


def _build_purge_report_impl(
    repo: str | Path,
    *,
    main_ref: str = "main",
    archive_dir: str | Path | None = None,
    custody_root: str | Path | None = None,
    multi_namespace: bool = False,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    now: int | None = None,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    """Build a read-only, stable-digest retention report over pins and bundles."""
    if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < MIN_RETENTION_DAYS:
        raise ValueError(f"retention_days must be an integer of at least {MIN_RETENTION_DAYS}")
    started = time.monotonic()
    try:
        clock = int(time.time() if now is None else now)
        clock_error = None
    except (TypeError, ValueError, OverflowError):
        clock = int(time.time())
        clock_error = "clock_invalid"
    root = Path(repo).expanduser().resolve()
    report: dict[str, Any] = {
        "schema": REPORT_SCHEMA,
        "rule": RULE,
        "complete": False,
        "error": clock_error,
        "main_ref": main_ref,
        "main_tip": None,
        "clock": clock,
        "retention_days": retention_days,
        "archive_dir": None,
        "product_bundle_dir": None,
        "digest": "",
        "counts": {**{key: 0 for key in PIN_CLASSES}, **{key: 0 for key in BUNDLE_CLASSES}},
        "totals": {
            "pins": 0,
            "bundles": 0,
            "eligible_pins": 0,
            "eligible_bundles": 0,
            "sole_copy_pins": 0,
            "cited_pins": 0,
            "archive_bytes": 0,
            "redundant_bytes": 0,
            "full_history_unlanded_bytes": 0,
            "product_bundles": 0,
            "product_bytes": 0,
        },
        "pins": [],
        "bundles": [],
        "product_bundles": [],
        "skipped": [],
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "elapsed_s": 0.0,
    }
    custody = Path(os.path.abspath(Path(custody_root).expanduser())) if custody_root is not None else None
    if custody is not None:
        report["custody_root"] = str(custody)
    if multi_namespace:
        report["multi_namespace"] = True

    rc, stdout, _stderr = _run_git(
        root, "rev-parse", "--verify", "--quiet", f"{main_ref}^{{commit}}", timeout_s=timeout_s
    )
    main_tip = stdout.strip().lower() if rc == 0 else ""
    if rc != 0 or not _HEX40_RE.fullmatch(main_tip):
        report["error"] = report["error"] or "main_unresolvable"
        report["digest"] = _digest(report)
        report["elapsed_s"] = round(time.monotonic() - started, 6)
        return report
    report["main_tip"] = main_tip

    primary, common, path_error = _primary_and_common(root, timeout_s)
    if path_error is not None or primary is None or common is None:
        report["error"] = report["error"] or "primary_worktree_unresolvable"
        report["digest"] = _digest(report)
        report["elapsed_s"] = round(time.monotonic() - started, 6)
        return report
    archive = (
        Path(archive_dir).expanduser().resolve()
        if archive_dir is not None
        else primary / ".task-state" / "branch-archive"
    )
    report["archive_dir"] = str(archive.resolve())
    try:
        product = Path(_bundle_dir(primary)).expanduser().resolve()
        report["product_bundle_dir"] = str(product)
    except OSError:
        product = None
        report["error"] = report["error"] or "product_bundle_dir_unavailable"

    rc, stdout, _stderr = _run_git(
        root,
        "for-each-ref",
        _REF_FORMAT,
        *(_PIN_NAMESPACES if multi_namespace else (_RECLAIMED_PREFIX,)),
        timeout_s=timeout_s,
    )
    pin_specs: list[tuple[str, str, str, str]] = []
    if rc != 0:
        report["error"] = report["error"] or "pin_list_failed"
    else:
        pin_specs = _parse_ref_list(stdout)

    packed, _packed_mtime = _packed_ref_names(common)
    aged_pins: list[dict[str, Any]] = []
    for ref, sha, objecttype, symbolic_target in pin_specs:
        class_name = detail = ""
        if ref.startswith(_RECLAIMED_PREFIX):
            shape, lane, name, shape_error = _shape(ref, sha)
        else:
            shape, lane, name, shape_error = "external", None, ref, None
            class_name, detail = "pin_namespace_protected", "namespace_requires_owner_settlement"
        if symbolic_target:
            class_name, detail = "pin_symbolic_ref", "symbolic_ref_protected"
        mtime_ns, age_source = _ref_mtime_ns(common, ref, packed)
        age_s = max(0, clock - (mtime_ns // 1_000_000_000)) if mtime_ns is not None else None
        aged_pins.append(
            {
                "ref": ref,
                "sha": sha,
                "objecttype": objecttype,
                "shape": shape,
                "lane": lane,
                "name": name,
                "class": class_name,
                "detail": detail or None,
                "contained": None,
                "carrier": None,
                "lineage": None,
                "cited_by": [],
                "backing": None,
                "age_source": age_source,
                "age_s": age_s,
                "live_head": None,
                "_malformed_detail": f"objecttype:{objecttype}" if objecttype != "commit" else shape_error,
            }
        )

    rc, stdout, _stderr = _run_git(root, "for-each-ref", "--format=%(objectname)", "refs/heads/", timeout_s=timeout_s)
    live_heads: set[str] | None
    if rc == 0:
        live_heads = {line.strip().lower() for line in stdout.splitlines() if _HEX40_RE.fullmatch(line.strip().lower())}
    else:
        live_heads = None
        report["error"] = report["error"] or "branch_list_failed"
    for row in aged_pins:
        row["live_head"] = None if live_heads is None else row["sha"] in live_heads

    tokens, citation_error = _citation_scan(root, main_tip)
    if citation_error:
        report["error"] = report["error"] or citation_error
    for row in aged_pins:
        if not row["class"] and row["_malformed_detail"] is None and not citation_error:
            row["cited_by"] = _cited_paths(row["sha"], tokens)

    skipped: list[dict[str, str]] = report["skipped"]
    archive_paths, archive_error = _scan_bundle_dir(archive, location="archive", skipped=skipped)
    if archive_error:
        report["error"] = report["error"] or archive_error
    product_paths: list[Path] = []
    product_error = None
    if product is not None:
        product_paths, product_error = _scan_bundle_dir(product, location="product", skipped=skipped)
        if product_error:
            report["error"] = report["error"] or product_error

    archive_internal = [_read_bundle(path, "archive") for path in archive_paths]
    product_internal = [_read_bundle(path, "product") for path in product_paths]
    custody_internal: list[dict[str, Any]] = []
    custody_refs: list[tuple[str, str, str, str]] = []
    holder_list_error = None
    if custody is not None:
        custody_paths, custody_error = _scan_custody_root(custody, skipped)
        if custody_error:
            report["error"] = report["error"] or custody_error
        for path in custody_paths:
            relpath = path.relative_to(custody).as_posix()
            _safe_path, path_error = _custody_bundle_path(custody, relpath)
            if path_error:
                report["error"] = report["error"] or path_error
                skipped.append({"location": "custody", "name": relpath, "reason": path_error})
                continue
            bundle = _read_bundle(path, "custody")
            bundle["relpath"] = relpath
            custody_internal.append(bundle)
        rc, stdout, _stderr = _run_git(
            root,
            "for-each-ref",
            _REF_FORMAT,
            _CUSTODY_PREFIX,
            timeout_s=timeout_s,
        )
        custody_refs = _parse_ref_list(stdout) if rc == 0 else []
        if rc != 0 or any(
            not ref.startswith(_CUSTODY_PREFIX) or not _HEX40_RE.fullmatch(oid)
            for ref, oid, _type, _target in custody_refs
        ):
            holder_list_error = "custody_holder_list_failed"
            report["error"] = report["error"] or holder_list_error

    shas: set[str] = set()
    for row in aged_pins:
        if not row["class"] and row["_malformed_detail"] is None:
            shas.add(row["sha"])
    for bundle in archive_internal + product_internal + custody_internal:
        shas.update(bundle["heads"])
        shas.update(bundle["prerequisites"])
    probes: dict[str, CarrierResult | None] = {}
    for sha in sorted(shas):
        try:
            probes[sha] = find_carrier(root, sha, main_ref=main_tip, timeout_s=timeout_s)
        except Exception as exc:  # containment is a fail-closed probe
            probes[sha] = CarrierResult(sha, main_tip, None, False, None, None, f"probe_exception:{type(exc).__name__}")

    for bundle in archive_internal + product_internal + custody_internal:
        if bundle["_listed"]:
            bundle["_head_error"] = any(_probe_error(probes.get(sha)) for sha in bundle["heads"])
        else:
            bundle["_head_error"] = True
    if any(_probe_error(result) for result in probes.values()):
        report["error"] = report["error"] or "probe_failed"

    retention_seconds = retention_days * 86400
    for row in aged_pins:
        malformed = row.pop("_malformed_detail")
        if row["class"]:
            continue
        if malformed is not None:
            row["class"] = "pin_malformed"
            row["detail"] = malformed
            continue
        probe = probes.get(row["sha"])
        probe_failed = _probe_error(probe)
        contained = bool(probe.contained) if probe is not None else False
        row["contained"] = contained if not probe_failed else None
        row["carrier"] = probe.carrier if probe is not None else None
        row["lineage"] = probe.lineage if probe is not None else None
        if citation_error:
            row["class"] = "pin_probe_failed"
            row["detail"] = "citation_scan_failed"
            continue
        if probe_failed:
            row["class"] = "pin_probe_failed"
            row["detail"] = probe.error if probe is not None else "probe_missing"
            continue

        candidates: list[tuple[int, int, str, dict[str, Any]]] = []
        backing_probe_failed = False
        if not contained:
            for bundle in archive_internal + product_internal:
                if not bundle["_listed"]:
                    # A failed list-heads probe could hide this pin as a head,
                    # so do not call an unknown bundle an absent backup.
                    backing_probe_failed = True
                    continue
                if row["sha"] not in bundle["heads"]:
                    continue
                prereq_results = [probes.get(sha) for sha in bundle["prerequisites"]]
                if any(_probe_error(result) for result in prereq_results):
                    backing_probe_failed = True
                    continue
                if any(result is None or not result.contained for result in prereq_results):
                    continue
                location_order = 0 if bundle["_location"] == "archive" else 1
                candidates.append((location_order, bundle["size"], bundle["name"], bundle))
        if candidates:
            bundle = min(candidates, key=lambda item: item[:3])[3]
            row["backing"] = {
                "location": bundle["_location"],
                "name": bundle["name"],
                "size": bundle["size"],
                "mtime_ns": bundle["mtime_ns"],
                "ino": bundle["ino"],
                "full_history": bundle["full_history"],
            }
        if backing_probe_failed:
            row["class"] = "pin_probe_failed"
            row["detail"] = "backing_probe_failed"
        elif row["cited_by"]:
            row["class"] = "pin_cited"
        elif not contained and row["backing"] is None:
            row["class"] = "pin_unbundled"
        elif row["age_source"] == "unknown":
            row["class"] = "pin_age_unknown"
        elif row["age_s"] is None or row["age_s"] < retention_seconds:
            row["class"] = "pin_young"
        elif contained:
            row["class"] = "pin_landed_expired"
        else:
            row["class"] = "pin_bundled_expired"

    bundle_rows: list[dict[str, Any]] = []
    for bundle in archive_internal + custody_internal:
        heads = bundle["heads"]
        unlanded = [sha for sha in heads if not _probe_error(probes.get(sha)) and not bool(probes[sha].contained)]
        errored_head = bundle["_head_error"] or any(_probe_error(probes.get(sha)) for sha in heads)
        holders: dict[str, str] = {}
        custody_detail = holder_list_error
        if bundle["_location"] == "custody":
            errored_head = errored_head or holder_list_error is not None
            unheld: list[str] = []
            for sha in unlanded:
                if probes[sha].error == "commit_missing":
                    unheld.append(sha)
                    continue
                held = False
                for ref, oid, _objecttype, _symbolic_target in custody_refs:
                    rc, _stdout, _stderr = _run_git(
                        root,
                        "merge-base",
                        "--is-ancestor",
                        sha,
                        oid,
                        timeout_s=timeout_s,
                    )
                    if rc not in (0, 1):
                        errored_head = True
                        custody_detail = "custody_holder_probe_failed"
                        break
                    if rc == 0:
                        holders[ref] = oid
                        held = True
                        break
                if not held:
                    unheld.append(sha)
            unlanded = unheld
        age_s = max(0, clock - bundle["mtime_ns"] // 1_000_000_000)
        if errored_head:
            class_name = "bundle_probe_failed"
            detail = bundle["detail"] if not bundle["_listed"] else custody_detail or "head_probe_failed"
        elif unlanded:
            class_name = "bundle_holds_unlanded"
            detail = ",".join(unlanded[:5])
        elif age_s < retention_seconds:
            class_name = "bundle_young"
            detail = None
        else:
            class_name = "bundle_redundant_expired"
            detail = None
        bundle_rows.append(
            {
                "name": bundle["name"],
                "size": bundle["size"],
                "mtime_ns": bundle["mtime_ns"],
                "ino": bundle["ino"],
                "heads": heads,
                "prerequisites": bundle["prerequisites"],
                "full_history": bundle["full_history"],
                "class": class_name,
                "detail": detail,
                "age_s": age_s,
            }
        )
        if bundle["_location"] == "custody":
            bundle_rows[-1].update(
                {
                    "location": "custody",
                    "relpath": bundle["relpath"],
                    "holders": [{"ref": ref, "oid": oid} for ref, oid in sorted(holders.items())],
                }
            )

    product_rows: list[dict[str, Any]] = []
    for bundle in product_internal:
        detail = bundle["detail"]
        if bundle["_listed"] and bundle["_head_error"]:
            detail = "head_probe_failed"
        product_rows.append(
            {
                "name": bundle["name"],
                "size": bundle["size"],
                "mtime_ns": bundle["mtime_ns"],
                "ino": bundle["ino"],
                "heads": bundle["heads"],
                "prerequisites": bundle["prerequisites"],
                "full_history": bundle["full_history"],
                "detail": detail,
            }
        )

    pins = [
        {key: value for key, value in row.items() if not key.startswith("_")}
        for row in sorted(aged_pins, key=lambda item: item["ref"])
    ]
    bundle_rows.sort(key=_bundle_key)
    product_rows.sort(key=lambda item: item["name"])
    report["pins"] = pins
    report["bundles"] = bundle_rows
    report["product_bundles"] = product_rows
    skipped.sort(key=lambda item: (item["location"], item["name"], item["reason"]))
    report["counts"] = {**_class_counts(pins, PIN_CLASSES), **_class_counts(bundle_rows, BUNDLE_CLASSES)}
    report["totals"] = {
        "pins": len(pins),
        "bundles": len(bundle_rows),
        "eligible_pins": sum(row["class"] in ELIGIBLE for row in pins),
        "eligible_bundles": sum(row["class"] in ELIGIBLE for row in bundle_rows),
        "sole_copy_pins": sum(row["class"] == "pin_unbundled" for row in pins),
        "cited_pins": sum(row["class"] == "pin_cited" for row in pins),
        "archive_bytes": sum(row["size"] for row in bundle_rows if row.get("location") != "custody"),
        "redundant_bytes": sum(row["size"] for row in bundle_rows if row["class"] == "bundle_redundant_expired"),
        "full_history_unlanded_bytes": sum(
            row["size"] for row in bundle_rows if row["class"] == "bundle_holds_unlanded" and row["full_history"]
        ),
        "product_bundles": len(product_rows),
        "product_bytes": sum(row["size"] for row in product_rows),
    }
    if custody is not None:
        report["totals"].update(
            {
                "custody_bundles": len(custody_internal),
                "custody_bytes": sum(row["size"] for row in custody_internal),
            }
        )
    if report["counts"]["pin_probe_failed"] or report["counts"]["bundle_probe_failed"]:
        report["error"] = report["error"] or "probe_failed"
    complete = (
        report["error"] is None
        and not report["counts"]["pin_probe_failed"]
        and not report["counts"]["bundle_probe_failed"]
    )
    if any(row["detail"] is not None for row in product_rows):
        complete = False
        report["error"] = report["error"] or "product_bundle_probe_failed"
    report["complete"] = bool(complete)
    report["digest"] = _digest(report)
    report["elapsed_s"] = round(time.monotonic() - started, 6)
    return report


def build_purge_report(
    repo: str | Path,
    *,
    main_ref: str = "main",
    archive_dir: str | Path | None = None,
    custody_root: str | Path | None = None,
    multi_namespace: bool = False,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    now: int | None = None,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    """Build a read-only report with an optional census of additional ref families."""
    if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < MIN_RETENTION_DAYS:
        raise ValueError(f"retention_days must be an integer of at least {MIN_RETENTION_DAYS}")
    try:
        return _build_purge_report_impl(
            repo,
            main_ref=main_ref,
            archive_dir=archive_dir,
            custody_root=custody_root,
            multi_namespace=multi_namespace,
            retention_days=retention_days,
            now=now,
            timeout_s=timeout_s,
        )
    except Exception as exc:
        try:
            clock = int(time.time() if now is None else now)
        except (TypeError, ValueError, OverflowError):
            clock = int(time.time())
        failed: dict[str, Any] = {
            "schema": REPORT_SCHEMA,
            "rule": RULE,
            "complete": False,
            "error": f"report_failed:{type(exc).__name__}",
            "main_ref": main_ref,
            "main_tip": None,
            "clock": clock,
            "retention_days": retention_days,
            "archive_dir": None,
            "product_bundle_dir": None,
            "digest": "",
            "counts": {**{key: 0 for key in PIN_CLASSES}, **{key: 0 for key in BUNDLE_CLASSES}},
            "totals": {
                "pins": 0,
                "bundles": 0,
                "eligible_pins": 0,
                "eligible_bundles": 0,
                "sole_copy_pins": 0,
                "cited_pins": 0,
                "archive_bytes": 0,
                "redundant_bytes": 0,
                "full_history_unlanded_bytes": 0,
                "product_bundles": 0,
                "product_bytes": 0,
            },
            "pins": [],
            "bundles": [],
            "product_bundles": [],
            "skipped": [],
            "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "elapsed_s": 0.0,
        }
        if custody_root is not None:
            failed["custody_root"] = str(Path(os.path.abspath(Path(custody_root).expanduser())))
        if multi_namespace:
            failed["multi_namespace"] = True
        failed["digest"] = _digest(failed)
        return failed


def _outcome(
    outcome: str,
    reason: str,
    *,
    decision: str | None = None,
    digest: str | None = None,
    main_tip: str | None = None,
    results: list[dict[str, Any]] | None = None,
    purged_bytes: int = 0,
    detail: str | None = None,
) -> dict[str, Any]:
    value = {
        "outcome": outcome,
        "reason": reason,
        "decision": decision,
        "digest": digest,
        "main_tip": main_tip,
        "results": results or [],
        "purged_bytes": purged_bytes,
    }
    if detail is not None:
        value["detail"] = detail
    return value


def _validate_report(report: object) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(report, dict):
        return None, "report_invalid"
    try:
        valid = (
            report.get("schema") == REPORT_SCHEMA
            and report.get("rule") == RULE
            and isinstance(report.get("main_tip"), str)
            and _HEX40_RE.fullmatch(report["main_tip"]) is not None
            and isinstance(report.get("clock"), int)
            and not isinstance(report.get("clock"), bool)
            and report["clock"] <= int(time.time()) + 300
            and isinstance(report.get("retention_days"), int)
            and not isinstance(report.get("retention_days"), bool)
            and report["retention_days"] >= MIN_RETENTION_DAYS
            and all(isinstance(report.get(key), list) for key in ("pins", "bundles", "product_bundles", "skipped"))
            and isinstance(report.get("archive_dir"), str)
            and (report.get("product_bundle_dir") is None or isinstance(report.get("product_bundle_dir"), str))
            and ("custody_root" not in report or isinstance(report["custody_root"], str))
            and ("multi_namespace" not in report or isinstance(report["multi_namespace"], bool))
            and all(
                isinstance(row, dict)
                for key in ("pins", "bundles", "product_bundles", "skipped")
                for row in report[key]
            )
            and isinstance(report.get("digest"), str)
            and report["digest"] == _digest(report)
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        valid = False
    if not valid:
        return None, "report_invalid"
    return report, None


def _row_canonical(row: dict[str, Any]) -> str:
    return _canonical(row)


def _pin_is_cited(sha: str, tokens: dict[str, set[str]]) -> bool:
    return bool(_cited_paths(sha, tokens))


def _resolve_main(repo: Path, main_ref: str, timeout_s: float) -> tuple[str | None, str | None]:
    rc, stdout, stderr = _run_git(
        repo, "rev-parse", "--verify", "--quiet", f"{main_ref}^{{commit}}", timeout_s=timeout_s
    )
    if rc != 0 or not _HEX40_RE.fullmatch(stdout.strip().lower()):
        return None, stderr.strip() or ("timeout" if rc is None else f"git_failed:{rc}")
    return stdout.strip().lower(), None


def _resolve_main_ref(repo: Path, main_ref: str, timeout_s: float) -> tuple[str | None, str | None]:
    rc, stdout, stderr = _run_git(
        repo,
        "rev-parse",
        "--symbolic-full-name",
        "--verify",
        "--quiet",
        main_ref,
        timeout_s=timeout_s,
    )
    resolved_ref = stdout.strip()
    if rc != 0 or not resolved_ref.startswith("refs/"):
        return None, stderr.strip() or ("timeout" if rc is None else f"git_failed:{rc}")
    return resolved_ref, None


def _purge_citations(
    repo: Path, main_ref: str, timeout_s: float
) -> tuple[dict[str, set[str]], str | None, str | None, str | None]:
    resolved_ref, error = _resolve_main_ref(repo, main_ref, timeout_s)
    if error:
        return {}, None, None, error
    tip, error = _resolve_main(repo, resolved_ref or "", timeout_s)
    if error:
        return {}, resolved_ref, None, error
    tokens, scan_error = _citation_scan(repo, tip or "")
    return tokens, resolved_ref, tip, scan_error


def _disk_preflight(
    primary: Path,
    archive_path: Path,
    size: int,
    *,
    delta: bool,
    timeout_s: float,
    pack_cache: dict[str, int | None],
) -> tuple[str | None, str | None]:
    from .offload_preflight import OffloadPreflightError, resolve_disk_floor_bytes  # noqa: PLC0415

    try:
        free = shutil.disk_usage(archive_path.parent).free
        floor = resolve_disk_floor_bytes(primary)
    except OffloadPreflightError:
        return "verify_skipped_disk_floor", "floor_unresolvable"
    except Exception:
        return "verify_skipped_disk_floor", "floor_unresolvable"
    need = 2 * size
    if delta:
        if "pack" not in pack_cache:
            rc, stdout, _stderr = _run_git(primary, "count-objects", "-v", timeout_s=timeout_s)
            match = re.search(r"^size-pack:\s*(\d+)\s*$", stdout, re.MULTILINE) if rc == 0 else None
            pack_cache["pack"] = int(match.group(1)) * 1024 if match else None
        pack_size = pack_cache["pack"]
        if pack_size is None:
            return "verify_skipped_disk_floor", "pack_size_unknown"
        need += pack_size
    if free - floor < need:
        return "verify_skipped_disk_floor", f"free={free};floor={floor};need={need}"
    return None, None


def _result(kind: str, item_id: str, class_name: str, result: str, detail: str | None = None) -> dict[str, Any]:
    return {"kind": kind, "id": item_id, "class": class_name, "result": result, "detail": detail}


def _planned_item_present(
    root: Path,
    archive_dir: Path,
    kind: str,
    row: dict[str, Any],
    timeout_s: float,
    *,
    custody_root: Path | None = None,
    digest: str | None = None,
) -> tuple[bool, str | None]:
    if kind == "pin":
        ref = row.get("ref")
        if not isinstance(ref, str):
            return False, "invalid_pin_ref"
        rc, _stdout, stderr = _run_git(root, "show-ref", "--verify", "--quiet", ref, timeout_s=timeout_s)
        if rc == 0:
            return True, None
        if rc == 1:
            sym_rc, _target, _error = _run_git(
                root, "symbolic-ref", "--quiet", "--no-recurse", ref, timeout_s=timeout_s
            )
            if sym_rc is None:
                return False, "symbolic_ref_probe_failed"
            return sym_rc == 0, None
        return False, stderr.strip() or ("timeout" if rc is None else f"git_failed:{rc}")

    if row.get("location") == "custody":
        if custody_root is None:
            return False, "custody_root_missing"
        path, path_error = _custody_bundle_path(custody_root, row.get("relpath"))
        if path_error or path is None:
            return False, path_error
    else:
        name = row.get("name")
        if not _safe_basename(name):
            return False, "invalid_bundle_name"
        path = archive_dir / name
    try:
        os.lstat(path)
    except FileNotFoundError:
        # A custody quarantine left by an interrupted action is retained work,
        # not proof that the bundle has been unlinked (internal).
        if row.get("location") == "custody" and digest is not None:
            if os.path.lexists(path.with_name(f"{path.name}.purge-{digest[:12]}")):
                return True, None
        return False, None
    except OSError as exc:
        return False, f"{type(exc).__name__}:{exc}"
    return True, None


def _write_purge_intent(
    record_decision: Callable[..., Any] | None,
    *,
    session: str | None,
    decision_id: str,
    rationale: str,
    main_tip: str,
    digest: str,
    task_ref: str,
    results: list[dict[str, Any]],
) -> dict[str, Any] | None:
    record_decision_fn = record_decision
    if record_decision_fn is None:
        try:
            from workbay_handoff_mcp import record_decision as record_decision_fn  # noqa: PLC0415
        except Exception as exc:
            return _outcome(
                "write_failed",
                "decision_import_failed",
                decision=decision_id,
                digest=digest,
                main_tip=main_tip,
                results=results,
                detail=type(exc).__name__,
            )
    try:
        recorded = record_decision_fn(
            session=session or f"pin-reclaim-{main_tip[:12]}",
            decision=decision_id,
            rationale=rationale,
            actor={"agent": "pin-reclaim", "commit_sha": main_tip},
            task_ref=task_ref,
        )
    except Exception as exc:
        return _outcome(
            "write_failed",
            "decision_write_failed",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            results=results,
            detail=type(exc).__name__,
        )
    mutation = recorded.get("mutation") if isinstance(recorded, dict) else None
    operation = mutation.get("operation") if isinstance(mutation, dict) else None
    if isinstance(recorded, dict) and recorded.get("ok") is True and operation == "noop":
        return _outcome(
            "partial",
            "decision_intent_exists",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            results=results,
        )
    if not isinstance(recorded, dict) or recorded.get("ok") is not True or operation != "insert":
        return _outcome(
            "write_failed",
            "decision_rejected",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            results=results,
        )
    return None


def _safe_basename(name: object) -> bool:
    return isinstance(name, str) and bool(name) and Path(name).name == name and name not in {".", ".."}


def _pin_symbolic_check(repo: Path, row: dict[str, Any], timeout_s: float) -> dict[str, Any] | None:
    ref = row["ref"]
    rc, target, stderr = _run_git(repo, "symbolic-ref", "--quiet", "--no-recurse", ref, timeout_s=timeout_s)
    if rc == 0:
        return _result("pin", ref, row["class"], "symbolic_ref_protected", target.strip())
    if rc != 1:
        detail = stderr.strip() or ("timeout" if rc is None else f"git_failed:{rc}")
        return _result("pin", ref, row["class"], "cas_failed", f"symbolic_ref_probe:{detail}")
    return None


def _commit_pin_delete(
    repo: Path, row: dict[str, Any], main_ref: str, main_oid: str, timeout_s: float
) -> dict[str, Any]:
    from .adapters.control_path_release import _GitTransactionError, _transaction_response  # noqa: PLC0415

    ref, class_name = row["ref"], row["class"]
    command = ["git", "-C", str(repo), "update-ref", "--stdin"]
    deadline = time.monotonic() + timeout_s
    transaction = (
        f"option no-deref\nverify {main_ref} {main_oid}\noption no-deref\ndelete {ref} {row['sha']}\nprepare\n"
    )
    try:
        with (
            tempfile.TemporaryFile() as errors,
            subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors) as process,
        ):
            assert process.stdin is not None and process.stdout is not None
            failure = "git_transaction_failed"
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(process.stdout, selectors.EVENT_READ)
                    process.stdin.write(b"start\n")
                    process.stdin.flush()
                    _transaction_response(process, selector, b"start: ok\n", deadline)
                    process.stdin.write(os.fsencode(transaction))
                    process.stdin.flush()
                    _transaction_response(process, selector, b"prepare: ok\n", deadline)

                # Git can prepare a no-deref delete against a symbolic ref whose
                # target matches the old OID. Recheck while Git holds both ref
                # locks so even the symbolic name survives a concurrent swap.
                protected = _pin_symbolic_check(repo, row, max(0.0, deadline - time.monotonic()))
                if protected is not None:
                    return protected
                rc, _target, stderr = _run_git(
                    repo,
                    "symbolic-ref",
                    "--quiet",
                    "--no-recurse",
                    main_ref,
                    timeout_s=max(0.0, deadline - time.monotonic()),
                )
                if rc == 0:
                    return _result("pin", ref, class_name, "main_moved_during_purge", "main_ref_became_symbolic")
                if rc != 1:
                    return _result("pin", ref, class_name, "cas_failed", stderr.strip() or "main_ref_probe_failed")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, timeout_s)
                stdout, _stderr = process.communicate(b"commit\n", timeout=remaining)
                if process.returncode == 0 and stdout == b"commit: ok\n":
                    return _result("pin", ref, class_name, "purged")
            except subprocess.TimeoutExpired:
                failure = "timeout"
            except (OSError, _GitTransactionError):
                pass  # Git's diagnostic is available after aborting the transaction.
            finally:
                _abort_review_ref_verification(process)
            errors.seek(0)
            failure = errors.read(4096).decode(errors="replace").strip() or failure
    except OSError as exc:
        failure = f"{type(exc).__name__}:{exc}"
    return _result("pin", ref, class_name, "cas_failed", failure)


def _delete_pin_if_main_unchanged(
    repo: Path,
    row: dict[str, Any],
    scanned_main_ref: str,
    scanned_main_oid: str,
    timeout_s: float,
) -> dict[str, Any]:
    protected = _pin_symbolic_check(repo, row, timeout_s)
    if protected is not None:
        return protected
    result = _commit_pin_delete(repo, row, scanned_main_ref, scanned_main_oid, timeout_s)
    if result["result"] != "cas_failed":
        return result
    protected = _pin_symbolic_check(repo, row, timeout_s)
    if protected is not None and protected["result"] == "symbolic_ref_protected":
        return protected
    current_main_oid, resolve_error = _resolve_main(repo, scanned_main_ref, timeout_s)
    if resolve_error or current_main_oid != scanned_main_oid:
        return _result(
            "pin",
            row["ref"],
            row["class"],
            "main_moved_during_purge",
            result["detail"] or resolve_error or "main_ref_changed",
        )
    return result


def _act_pin_landed(
    root: Path,
    row: dict[str, Any],
    scanned_main_ref: str,
    scanned_main_oid: str,
    timeout_s: float,
) -> dict[str, Any]:
    return _delete_pin_if_main_unchanged(root, row, scanned_main_ref, scanned_main_oid, timeout_s)


def _act_pin_bundled(
    primary: Path,
    product_dir: Path | None,
    archive_dir: Path,
    row: dict[str, Any],
    scanned_main_ref: str,
    scanned_main_oid: str,
    timeout_s: float,
    pack_cache: dict[str, int | None],
) -> dict[str, Any]:
    backing = row.get("backing")
    if not isinstance(backing, dict) or backing.get("location") not in {"archive", "product"}:
        return _result("pin", row["ref"], row["class"], "backing_missing", "missing_backing")
    name = backing.get("name")
    if not _safe_basename(name):
        return _result("pin", row["ref"], row["class"], "backing_missing", "invalid_backing_name")
    archive_path = archive_dir / name
    if backing["location"] == "product":
        if product_dir is None:
            return _result("pin", row["ref"], row["class"], "backing_missing", "product_dir_unavailable")
        product_path = product_dir / name
        try:
            archive_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.link(product_path, archive_path)
            except FileExistsError:
                existing = os.lstat(archive_path)
                if existing.st_ino != backing.get("ino"):
                    return _result("pin", row["ref"], row["class"], "backing_link_conflict", "archive_name_exists")
            linked = os.lstat(archive_path)
            if linked.st_ino != backing.get("ino") or linked.st_size != backing.get("size"):
                return _result("pin", row["ref"], row["class"], "backing_link_conflict", "linked_inode_or_size_changed")
        except FileNotFoundError:
            return _result("pin", row["ref"], row["class"], "backing_missing", "product_bundle_missing")
        except OSError as exc:
            return _result(
                "pin",
                row["ref"],
                row["class"],
                "backing_link_failed",
                errno.errorcode.get(exc.errno, "OSError"),
            )
    else:
        try:
            current = os.lstat(archive_path)
        except OSError:
            return _result("pin", row["ref"], row["class"], "backing_missing", "archive_bundle_missing")
        if (current.st_ino, current.st_size, current.st_mtime_ns) != (
            backing.get("ino"),
            backing.get("size"),
            backing.get("mtime_ns"),
        ):
            return _result("pin", row["ref"], row["class"], "bundle_changed", "archive_backing_changed")
    disk_result, disk_detail = _disk_preflight(
        primary,
        archive_path,
        int(backing.get("size", 0)),
        delta=not bool(backing.get("full_history")),
        timeout_s=timeout_s,
        pack_cache=pack_cache,
    )
    if disk_result:
        return _result("pin", row["ref"], row["class"], disk_result, disk_detail)
    errors: list[str] = []
    try:
        verified = _verified_bundle_contains(primary, archive_path, row["sha"], errors=errors)
    except Exception as exc:  # fail closed on a verifier implementation error
        return _result("pin", row["ref"], row["class"], "bundle_verify_failed", f"{type(exc).__name__}:{exc}")
    if not verified:
        return _result(
            "pin", row["ref"], row["class"], "bundle_verify_failed", ",".join(errors) or "verification_failed"
        )
    return _delete_pin_if_main_unchanged(primary, row, scanned_main_ref, scanned_main_oid, timeout_s)


def _restore_quarantined_bundle(quarantine: Path, path: Path, *, dir_fd: int | None = None) -> str | None:
    try:
        if dir_fd is None:
            os.link(quarantine, path)
            os.unlink(quarantine)
        else:
            os.link(quarantine.name, path.name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd, follow_symlinks=False)
            os.unlink(quarantine.name, dir_fd=dir_fd)
    except OSError as exc:
        return f"{type(exc).__name__}:{exc}"
    return None


def _act_bundle(
    root: Path,
    archive_dir: Path,
    row: dict[str, Any],
    digest: str,
    scanned_main_ref: str,
    scanned_main_oid: str,
    timeout_s: float,
) -> tuple[dict[str, Any], int]:
    parent_fd = None
    if row.get("location") == "custody":
        path, path_error = _custody_bundle_path(archive_dir, row.get("relpath"))
        if path_error or path is None:
            return _result("bundle", _bundle_id(row), row["class"], "bundle_changed", path_error), 0
        parent_fd, path_error = _open_custody_parent(archive_dir, Path(row["relpath"]))
        if path_error or parent_fd is None:
            return _result("bundle", _bundle_id(row), row["class"], "bundle_changed", path_error), 0
    else:
        name = row.get("name")
        if not _safe_basename(name):
            return _result("bundle", str(name), row["class"], "bundle_changed", "invalid_bundle_name"), 0
        path = archive_dir / name
    try:
        return _act_bundle_at(
            root,
            archive_dir,
            path,
            row,
            digest,
            scanned_main_ref,
            scanned_main_oid,
            timeout_s,
            parent_fd,
        )
    finally:
        if parent_fd is not None:
            os.close(parent_fd)


def _act_bundle_at(
    root: Path,
    directory: Path,
    path: Path,
    row: dict[str, Any],
    digest: str,
    scanned_main_ref: str,
    scanned_main_oid: str,
    timeout_s: float,
    parent_fd: int | None,
) -> tuple[dict[str, Any], int]:
    name = _bundle_id(row)
    quarantine = path.with_name(f"{path.name}.purge-{digest[:12]}")
    path_arg = path if parent_fd is None else path.name
    quarantine_arg = quarantine if parent_fd is None else quarantine.name
    fd_kwargs = {} if parent_fd is None else {"dir_fd": parent_fd}
    try:
        os.lstat(quarantine_arg, **fd_kwargs)
    except FileNotFoundError:
        pass
    except OSError as exc:
        return _result(
            "bundle", name, row["class"], "bundle_changed", f"quarantine_probe_failed:{type(exc).__name__}"
        ), 0
    else:
        return _result("bundle", name, row["class"], "bundle_changed", "quarantine_exists"), 0
    try:
        if parent_fd is None:
            os.rename(path_arg, quarantine_arg)
        else:
            os.rename(path_arg, quarantine_arg, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
    except FileNotFoundError:
        return _result("bundle", name, row["class"], "bundle_changed", "missing"), 0
    except OSError as exc:
        return _result("bundle", name, row["class"], "bundle_changed", f"rename_failed:{type(exc).__name__}"), 0
    try:
        actual = os.lstat(quarantine_arg, **fd_kwargs)
        same = stat.S_ISREG(actual.st_mode) and (actual.st_ino, actual.st_size, actual.st_mtime_ns) == (
            row.get("ino"),
            row.get("size"),
            row.get("mtime_ns"),
        )
    except OSError:
        same = False
    if same:
        current_main_oid, resolve_error = _resolve_main(root, scanned_main_ref, timeout_s)
        if resolve_error or current_main_oid != scanned_main_oid:
            restore_error = _restore_quarantined_bundle(quarantine, path, dir_fd=parent_fd)
            detail = resolve_error or "main_ref_changed"
            if restore_error:
                detail = f"{detail};restore_failed:{restore_error};quarantine={quarantine}"
            return _result("bundle", name, row["class"], "main_moved_during_purge", detail), 0
        if parent_fd is not None:
            holder_error = _custody_holder_error(root, row, timeout_s)
            _safe_path, path_error = _custody_bundle_path(directory, row.get("relpath"))
            if not path_error:
                try:
                    current_parent = os.lstat(path.parent)
                    opened_parent = os.fstat(parent_fd)
                    if (current_parent.st_dev, current_parent.st_ino) != (opened_parent.st_dev, opened_parent.st_ino):
                        path_error = "custody_parent_changed"
                except OSError:
                    path_error = "custody_parent_changed"
            if holder_error or path_error:
                restore_error = _restore_quarantined_bundle(quarantine, path, dir_fd=parent_fd)
                detail = holder_error or path_error
                if restore_error:
                    detail = f"{detail};restore_failed:{restore_error};quarantine={quarantine}"
                outcome = "holder_changed_during_purge" if holder_error else "bundle_changed"
                return _result("bundle", name, row["class"], outcome, detail), 0
        try:
            os.unlink(quarantine_arg, **fd_kwargs)
            return _result("bundle", name, row["class"], "purged"), int(row["size"])
        except OSError:
            return _result("bundle", name, row["class"], "quarantined", str(quarantine)), 0
    restore_error = _restore_quarantined_bundle(quarantine, path, dir_fd=parent_fd)
    if restore_error:
        return _result("bundle", name, row["class"], "quarantined", f"{quarantine}:{restore_error}"), 0
    return _result("bundle", name, row["class"], "bundle_changed", "inode_or_metadata_changed"), 0


def _purge_impl(
    repo: str | Path,
    report: object,
    *,
    task_ref: str,
    main_ref: str = "main",
    report_path: str | Path | None = None,
    session: str | None = None,
    record_decision: Callable[..., Any] | None = None,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    """Replay a complete report, persist purge intent, then reconcile its actions."""
    raw_digest = report.get("digest") if isinstance(report, dict) else None
    raw_tip = report.get("main_tip") if isinstance(report, dict) else None
    validated, validation_error = _validate_report(report)
    if validation_error or validated is None:
        return _outcome(
            "refused",
            "report_invalid",
            digest=raw_digest if isinstance(raw_digest, str) else None,
            main_tip=raw_tip if isinstance(raw_tip, str) else None,
        )
    digest = validated["digest"]
    main_tip = validated["main_tip"]
    if validated.get("complete") is not True:
        return _outcome("refused", "report_incomplete", digest=digest, main_tip=main_tip)
    pins = [
        row for row in validated["pins"] if row.get("class") in ELIGIBLE and row.get("class", "").startswith("pin_")
    ]
    bundles = [row for row in validated["bundles"] if row.get("class") == "bundle_redundant_expired"]
    pins.sort(key=lambda row: row.get("ref", ""))
    bundles.sort(key=_bundle_key)
    plan: list[tuple[str, dict[str, Any]]] = [("pin", row) for row in pins] + [("bundle", row) for row in bundles]
    if not plan:
        return _outcome("nothing_to_purge", "nothing_to_purge", digest=digest, main_tip=main_tip)
    decision_id = f"pin_reclaim_purge_v1_{main_tip[:12]}_{digest[:12]}"
    root = Path(repo).expanduser().resolve()
    archive_dir = Path(validated["archive_dir"])
    custody_root = Path(validated["custody_root"]) if "custody_root" in validated else None
    for row in bundles:
        if row.get("location") == "custody":
            if custody_root is None:
                path_error = "custody_root_missing"
            else:
                _path, path_error = _custody_bundle_path(custody_root, row.get("relpath"))
            if path_error:
                return _outcome(
                    "refused",
                    "bundle_changed",
                    digest=digest,
                    main_tip=main_tip,
                    results=[_result("bundle", _bundle_id(row), row["class"], "bundle_changed", path_error)],
                )

    try:
        from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError  # noqa: PLC0415

        from .lane_reclaim import _scan_read_connection  # noqa: PLC0415

        with _scan_read_connection() as conn:
            existing = conn.execute(
                "SELECT 1 FROM decisions WHERE task_ref = ? AND decision = ? LIMIT 1",
                (task_ref, decision_id),
            ).fetchone()
        decision_exists = existing is not None
    except (RuntimeNotConfiguredError, sqlite3.Error) as exc:
        return _outcome(
            "refused",
            "probe_failed",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            detail=f"decision_lookup:{type(exc).__name__}",
        )
    except Exception as exc:
        return _outcome(
            "refused",
            "probe_failed",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            detail=f"decision_lookup:{type(exc).__name__}",
        )

    results: list[dict[str, Any]] = []
    already_gone: set[tuple[str, str]] = set()
    candidates = plan
    if decision_exists:
        candidates = []
        for kind, row in plan:
            present, presence_error = _planned_item_present(
                root,
                archive_dir,
                kind,
                row,
                timeout_s,
                custody_root=custody_root,
                digest=digest,
            )
            item_id = row["ref"] if kind == "pin" else _bundle_id(row)
            if presence_error:
                return _outcome(
                    "refused",
                    "probe_failed",
                    decision=decision_id,
                    digest=digest,
                    main_tip=main_tip,
                    results=results,
                    detail=f"planned_item_probe:{kind}:{item_id}:{presence_error}",
                )
            if present:
                candidates.append((kind, row))
            else:
                already_gone.add((kind, item_id))
                results.append(_result(kind, item_id, row["class"], "already_purged"))
        if not candidates:
            return _outcome(
                "already_applied",
                "decision_complete",
                decision=decision_id,
                digest=digest,
                main_tip=main_tip,
                results=results,
            )

    tokens, scanned_main_ref, scanned_main_oid, citation_error = _purge_citations(root, main_ref, timeout_s)
    if citation_error or scanned_main_ref is None or scanned_main_oid is None:
        return _outcome(
            "refused",
            "probe_failed",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            detail="citation_scan_failed",
        )

    rc, _stdout, _stderr = _run_git(
        root, "merge-base", "--is-ancestor", main_tip, scanned_main_oid, timeout_s=timeout_s
    )
    if rc == 1:
        return _outcome("refused", "pinned_tip_not_on_main", decision=decision_id, digest=digest, main_tip=main_tip)
    if rc != 0:
        return _outcome(
            "refused",
            "probe_failed",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            detail=f"main_ancestor:{'timeout' if rc is None else rc}",
        )

    replay = build_purge_report(
        root,
        main_ref=main_tip,
        archive_dir=validated["archive_dir"],
        custody_root=custody_root,
        multi_namespace=validated.get("multi_namespace", False),
        retention_days=validated["retention_days"],
        now=validated["clock"],
        timeout_s=timeout_s,
    )
    if not replay["complete"]:
        return _outcome(
            "refused",
            "replay_incomplete",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            detail=str(replay.get("error")),
        )
    if replay.get("product_bundle_dir") != validated.get("product_bundle_dir"):
        return _outcome(
            "refused",
            "report_drift",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            detail="product_bundle_dir_changed",
        )
    replay_pins = {row["ref"]: row for row in replay["pins"]}
    replay_bundles = {_bundle_key(row): row for row in replay["bundles"]}
    remaining: list[tuple[str, dict[str, Any]]] = []
    drifted = 0
    for kind, row in candidates:
        key = row.get("ref") if kind == "pin" else _bundle_id(row)
        if decision_exists:
            present, presence_error = _planned_item_present(
                root,
                archive_dir,
                kind,
                row,
                timeout_s,
                custody_root=custody_root,
                digest=digest,
            )
            if presence_error:
                return _outcome(
                    "refused",
                    "probe_failed",
                    decision=decision_id,
                    digest=digest,
                    main_tip=main_tip,
                    results=results,
                    detail=f"planned_item_probe:{kind}:{key}:{presence_error}",
                )
            if not present:
                already_gone.add((kind, str(key)))
                results.append(_result(kind, str(key), str(row.get("class")), "already_purged"))
                continue
        if kind == "bundle" and row.get("location") == "custody":
            holder_error = _custody_holder_error(root, row, timeout_s)
            if holder_error:
                results.append(_result(kind, str(key), row["class"], "holder_changed_during_purge", holder_error))
                drifted += 1
                continue
        fresh = replay_pins.get(key) if kind == "pin" else replay_bundles.get(_bundle_key(row))
        if kind == "pin" and (fresh is None or fresh["class"] == "pin_symbolic_ref"):
            protected = _pin_symbolic_check(root, row, timeout_s)
            if protected is not None and protected["result"] == "symbolic_ref_protected":
                results.append(protected)
                drifted += 1
                continue
        if fresh is None or _row_canonical(row) != _row_canonical(fresh):
            item_id = str(key or "")
            results.append(_result(kind, item_id, str(row.get("class")), "drifted", "replay_row_changed"))
            drifted += 1
        else:
            remaining.append((kind, row))

    newly_cited: set[str] = set()
    still_planned: list[tuple[str, dict[str, Any]]] = []
    for kind, row in remaining:
        if kind == "pin" and _pin_is_cited(row["sha"], tokens):
            results.append(
                _result("pin", row["ref"], row["class"], "newly_cited", ",".join(_cited_paths(row["sha"], tokens)))
            )
            newly_cited.add(row["ref"])
        else:
            still_planned.append((kind, row))
    remaining = still_planned
    if not remaining:
        if decision_exists:
            if len(already_gone) == len(plan):
                return _outcome(
                    "already_applied",
                    "decision_complete",
                    decision=decision_id,
                    digest=digest,
                    main_tip=main_tip,
                    results=results,
                )
            return _outcome(
                "partial",
                "purge_partial",
                decision=decision_id,
                digest=digest,
                main_tip=main_tip,
                results=results,
            )
        return _outcome(
            "refused", "all_rows_drifted", decision=decision_id, digest=digest, main_tip=main_tip, results=results
        )

    primary, _common, path_error = _primary_and_common(root, timeout_s)
    if path_error or primary is None:
        return _outcome(
            "refused",
            "probe_failed",
            decision=decision_id,
            digest=digest,
            main_tip=main_tip,
            results=results,
            detail="primary_worktree_unresolvable",
        )
    product_dir = (
        Path(validated["product_bundle_dir"]) if isinstance(validated.get("product_bundle_dir"), str) else None
    )

    planned_counts = Counter(row["class"] for _kind, row in plan)
    rationale_data: dict[str, Any] = {
        "planned_counts": dict(sorted(planned_counts.items())),
        "drifted": drifted,
        "newly_cited": len(newly_cited),
        "digest": digest,
        "pinned_main_tip": main_tip,
        "clock": validated["clock"],
        "retention_days": validated["retention_days"],
        "main_ref": main_ref,
    }
    if report_path is not None:
        rationale_data["report_path"] = str(report_path)
    rationale = "pin reclaim purge " + _canonical(rationale_data) + "; write-ahead: recorded before any deletion"
    rationale = rationale[:1500]
    if not decision_exists:
        decision_error = _write_purge_intent(
            record_decision,
            session=session,
            decision_id=decision_id,
            rationale=rationale,
            main_tip=main_tip,
            digest=digest,
            task_ref=task_ref,
            results=results,
        )
        if decision_error is not None:
            return decision_error

    pack_cache: dict[str, int | None] = {}
    purged_bytes = 0
    main_moved = False
    for kind, row in remaining:
        item_id = row.get("ref", "") if kind == "pin" else _bundle_id(row)
        if main_moved:
            results.append(
                _result(kind, item_id, row.get("class", ""), "main_moved_during_purge", "skipped_after_main_moved")
            )
            continue
        try:
            if kind == "pin":
                if row["class"] == "pin_landed_expired":
                    result = _act_pin_landed(root, row, scanned_main_ref, scanned_main_oid, timeout_s)
                elif row["class"] == "pin_bundled_expired":
                    result = _act_pin_bundled(
                        primary,
                        product_dir,
                        archive_dir,
                        row,
                        scanned_main_ref,
                        scanned_main_oid,
                        timeout_s,
                        pack_cache,
                    )
                else:
                    result = _result("pin", row.get("ref", ""), row.get("class", ""), "ineligible")
                results.append(result)
                main_moved = result.get("result") == "main_moved_during_purge"
            else:
                result, removed_size = _act_bundle(
                    root,
                    custody_root if row.get("location") == "custody" else archive_dir,
                    row,
                    digest,
                    scanned_main_ref,
                    scanned_main_oid,
                    timeout_s,
                )
                results.append(result)
                purged_bytes += removed_size
                main_moved = result.get("result") == "main_moved_during_purge"
        except Exception as exc:
            results.append(_result(kind, item_id, row.get("class", ""), "act_failed", type(exc).__name__))
    original_rows = len(plan)
    purged = sum(result.get("result") == "purged" for result in results)
    fully_removed = sum(result.get("result") in {"purged", "already_purged"} for result in results) == original_rows
    outcome = (
        "already_applied"
        if decision_exists and fully_removed and purged == 0
        else "applied"
        if fully_removed
        else "partial"
    )
    return _outcome(
        outcome,
        "main_moved_during_purge"
        if main_moved
        else "decision_complete"
        if outcome == "already_applied"
        else "purge_complete"
        if outcome == "applied"
        else "purge_partial",
        decision=decision_id,
        digest=digest,
        main_tip=main_tip,
        results=results,
        purged_bytes=purged_bytes,
    )


def purge(
    repo: str | Path,
    report: object,
    *,
    task_ref: str,
    main_ref: str = "main",
    report_path: str | Path | None = None,
    session: str | None = None,
    record_decision: Callable[..., Any] | None = None,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    """Fail closed as a structured result for every operational failure."""
    try:
        return _purge_impl(
            repo,
            report,
            task_ref=task_ref,
            main_ref=main_ref,
            report_path=report_path,
            session=session,
            record_decision=record_decision,
            timeout_s=timeout_s,
        )
    except Exception as exc:  # purge is a CLI-safe procedure and never leaks operational exceptions
        return _outcome("refused", "probe_failed", detail=f"purge_exception:{type(exc).__name__}")


def _write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=False, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(value, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def _print_summary(prefix: str, payload: dict[str, Any]) -> None:
    if "counts" in payload:
        print(
            f"{prefix} complete={payload.get('complete')} counts={_canonical(payload.get('counts'))} totals={_canonical(payload.get('totals'))}",
            file=sys.stderr,
        )
        if payload.get("error"):
            print(f"error: {payload['error']}", file=sys.stderr)
    else:
        print(
            f"{prefix} outcome={payload.get('outcome')} reason={payload.get('reason')} purged_bytes={payload.get('purged_bytes', 0)}",
            file=sys.stderr,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m workbay_orchestrator_mcp.orchestration.pin_reclaim")
    subparsers = parser.add_subparsers(dest="command", required=True)
    report_parser = subparsers.add_parser("report")
    report_parser.add_argument("--repo", default=".")
    report_parser.add_argument("--main-ref", default="main")
    report_parser.add_argument("--archive-dir")
    report_parser.add_argument("--custody-root")
    report_parser.add_argument(
        "--multi-namespace", action="store_true", help="Also census lane-terminal, probe-backup, and rescue refs."
    )
    report_parser.add_argument("--retention-days", type=int, default=DEFAULT_RETENTION_DAYS)
    report_parser.add_argument("--out")
    report_parser.add_argument("--timeout-s", type=float, default=10.0)
    purge_parser = subparsers.add_parser("purge")
    purge_parser.add_argument("--repo", default=".")
    purge_parser.add_argument("--main-ref", default="main")
    purge_parser.add_argument("--report", required=True)
    purge_parser.add_argument("--task-ref", required=True)
    purge_parser.add_argument("--session")
    purge_parser.add_argument("--timeout-s", type=float, default=10.0)
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code or 0)
    repo = Path(args.repo).expanduser().resolve()
    if args.command == "report":
        try:
            report = build_purge_report(
                repo,
                main_ref=args.main_ref,
                archive_dir=args.archive_dir,
                custody_root=args.custody_root,
                multi_namespace=args.multi_namespace,
                retention_days=args.retention_days,
                timeout_s=args.timeout_s,
            )
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        if args.out:
            try:
                _write_json_atomic(Path(args.out).expanduser().resolve(), report)
            except OSError as exc:
                print(f"error: report_write_failed:{type(exc).__name__}", file=sys.stderr)
                return 4
        print(json.dumps(report, indent=2, sort_keys=True))
        _print_summary("report", report)
        return 0 if report["complete"] else 4

    try:
        report_value = json.loads(Path(args.report).expanduser().read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        payload = _outcome("refused", "report_invalid", detail=f"report_read:{type(exc).__name__}")
        print(json.dumps(payload, indent=2, sort_keys=True))
        _print_summary("purge", payload)
        return 3
    try:
        from workbay_handoff_mcp.runtime import (  # noqa: PLC0415
            RuntimeNotConfiguredError,
            configure_runtime,
            get_runtime_config,
        )

        try:
            get_runtime_config()
        except RuntimeNotConfiguredError:
            from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

            configure_runtime(RuntimeConfig.for_repo(repo))
    except Exception as exc:
        payload = _outcome("refused", "probe_failed", detail=f"runtime_config:{type(exc).__name__}")
        print(json.dumps(payload, indent=2, sort_keys=True))
        _print_summary("purge", payload)
        return 3
    result = purge(
        repo,
        report_value,
        task_ref=args.task_ref,
        main_ref=args.main_ref,
        report_path=args.report,
        session=args.session,
        timeout_s=args.timeout_s,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    _print_summary("purge", result)
    outcome = result.get("outcome")
    if outcome in {"applied", "already_applied", "nothing_to_purge"}:
        return 0
    if outcome == "write_failed":
        return 5
    if outcome == "partial":
        return 6
    return 3


if __name__ == "__main__":
    raise SystemExit(main())
