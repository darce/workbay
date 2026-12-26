"""Atomic, replayable cleanup intents for receipt-bearing lane landings."""

from __future__ import annotations

import argparse
import base64
import binascii
import bisect
import fcntl
import hashlib
import json
import logging
import math
import os
import random
import re
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from pathlib import Path
from typing import Any

_IDENTITY_FIELDS = (
    "task_ref",
    "lane_id",
    "expected_tip",
    "integration_ref",
    "landing_commit",
    "run_id",
)
_MUTABLE_FIELDS = frozenset(
    {
        "local_status",
        "remote_status",
        "local_result",
        "remote_result",
        "completed_at",
        "attempts",
        "last_error",
        "next_attempt_at",
    }
)
_TERMINAL_ERROR_STATES = frozenset({"failed", "refused"})
_TERMINAL_CLEANUP_STATES = frozenset({"complete", "skipped", "not_required"}) | _TERMINAL_ERROR_STATES
_REMOTE_REFUSAL_REASONS = frozenset(
    {"cleanup_lane_owner_identity_mismatch", "cleanup_lane_key_owner_foreign", "remote_lane_key_invalid"}
)
_LOCAL_TERMINAL_REASONS = {
    "captured_branch_unavailable": "failed",
    "cleanup_intent_identity_invalid": "failed",
    "tip_moved_after_landing": "refused",
}
_INTENT_FILENAME = re.compile(r"^([0-9a-f]{64})\.json$")
_FULL_SHA = re.compile(r"^[0-9a-f]{40}$")
_MAX_INTENT_FILES = 50_000
_MAX_INTENT_BYTES = 256 * 1024
_MAX_PAGE_SCAN = 2_000
LOCAL_REPLAY_MIN_REMAINING_S = 15.0  # A started retire has a 15-second operation budget.
_LOGGER = logging.getLogger(__name__)


class CleanupIntentError(RuntimeError):
    """A cleanup intent could not be read or durably written."""


class StaleIntentRevision(CleanupIntentError):
    """A caller tried to update a newer cleanup-intent revision."""


def _monotonic() -> float:
    """Clock seam for bounded drain callers and deterministic tests."""

    return time.monotonic()


def _read_bounded_intent(path: Path, *, expected_id: str) -> dict[str, Any]:
    """Read one regular, size-bounded intent without following links or FIFOs."""

    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise CleanupIntentError(f"cleanup_intent_read_failed:{type(exc).__name__}") from exc
    try:
        file_stat = os.fstat(fd)
        if not stat.S_ISREG(file_stat.st_mode):
            raise CleanupIntentError("cleanup_intent_not_regular_file")
        if file_stat.st_size < 0 or file_stat.st_size > _MAX_INTENT_BYTES:
            raise CleanupIntentError("cleanup_intent_size_invalid")
        chunks: list[bytes] = []
        remaining = _MAX_INTENT_BYTES + 1
        while remaining:
            try:
                chunk = os.read(fd, min(64 * 1024, remaining))
            except OSError as exc:
                raise CleanupIntentError(f"cleanup_intent_read_failed:{type(exc).__name__}") from exc
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        raw = b"".join(chunks)
        if len(raw) > _MAX_INTENT_BYTES:
            raise CleanupIntentError("cleanup_intent_size_invalid")
    finally:
        os.close(fd)
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise CleanupIntentError(f"cleanup_intent_read_failed:{type(exc).__name__}") from exc
    if not isinstance(payload, dict) or payload.get("intent_id") != expected_id:
        raise CleanupIntentError("cleanup_intent_identity_corrupt")
    return payload


def _validated_next_attempt_at(value: object) -> float | None:
    """Reject invalid retry times before any reader or writer converts them."""

    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CleanupIntentError("cleanup_intent_next_attempt_invalid")
    try:
        seconds = float(value)
    except OverflowError as exc:
        raise CleanupIntentError("cleanup_intent_next_attempt_invalid") from exc
    if not math.isfinite(seconds):
        raise CleanupIntentError("cleanup_intent_next_attempt_invalid")
    return seconds


def _verified_terminal_error(status: str, result: object) -> bool:
    return (
        isinstance(result, Mapping)
        and result.get("ok") is False
        and result.get("status") == status
        and isinstance(result.get("reason"), str)
        and bool(result["reason"].strip())
    )


def _remote_blocked_by_local_error(local_status: str, reason: str) -> dict[str, Any]:
    return {"ok": False, "status": "refused", "reason": f"local_cleanup_{local_status}:{reason}"}


def _validate_listed_intent(payload: Mapping[str, Any], *, filename_id: str) -> dict[str, Any]:
    """Check the complete immutable identity and the durable terminal evidence."""

    identity_raw = payload.get("identity")
    if not isinstance(identity_raw, Mapping):
        raise CleanupIntentError("cleanup_intent_identity_corrupt")
    if set(identity_raw) != set(_IDENTITY_FIELDS):
        raise CleanupIntentError("cleanup_intent_identity_corrupt")
    identity = _identity(identity_raw)
    intent_id, normalized = _intent_id(identity)
    if normalized != dict(identity_raw) or intent_id != filename_id or payload.get("intent_id") != filename_id:
        raise CleanupIntentError("cleanup_intent_identity_corrupt")

    if type(payload.get("schema_version")) is not int or payload.get("schema_version") != 1:
        raise CleanupIntentError("cleanup_intent_schema_unsupported")
    revision = payload.get("revision")
    if type(revision) is not int or revision <= 0:
        raise CleanupIntentError("cleanup_intent_revision_invalid")
    if _FULL_SHA.fullmatch(identity["expected_tip"]) is None or _FULL_SHA.fullmatch(identity["landing_commit"]) is None:
        raise CleanupIntentError("cleanup_intent_identity_corrupt")

    lane_row = payload.get("lane_row")
    if not isinstance(lane_row, Mapping):
        raise CleanupIntentError("cleanup_intent_lane_snapshot_invalid")
    snapshot_tip = lane_row.get("branch_tip_sha")
    legacy_tip_is_receipt_bound = (
        snapshot_tip is None and lane_row.get("landing_commit_sha") == identity["landing_commit"]
    )
    if (
        lane_row.get("task_ref") != identity["task_ref"]
        or lane_row.get("lane_id") != identity["lane_id"]
        or (snapshot_tip != identity["expected_tip"] and not legacy_tip_is_receipt_bound)
    ):
        raise CleanupIntentError("cleanup_intent_lane_snapshot_mismatch")

    statuses = (payload.get("local_status"), payload.get("remote_status"))
    if any(not isinstance(status, str) or status not in {"pending", *_TERMINAL_CLEANUP_STATES} for status in statuses):
        raise CleanupIntentError("cleanup_intent_status_invalid")
    if any(status == "skipped" for status in statuses):
        # No status-only or synthetic skip is completion evidence for cleanup.
        raise CleanupIntentError("cleanup_intent_skipped_unverified")
    results = (payload.get("local_result"), payload.get("remote_result"))
    if statuses[0] == "not_required" or (statuses[1] == "not_required" and statuses[0] != "complete"):
        raise CleanupIntentError("cleanup_intent_not_required_illegal")
    for status, result in zip(statuses, results, strict=True):
        if status == "pending":
            if result is not None and not isinstance(result, Mapping):
                raise CleanupIntentError("cleanup_intent_result_invalid")
        elif status in _TERMINAL_ERROR_STATES:
            if not _verified_terminal_error(status, result):
                raise CleanupIntentError("cleanup_intent_terminal_error_unverified")
        elif not isinstance(result, Mapping) or result.get("ok") is not True or result.get("status") != status:
            raise CleanupIntentError("cleanup_intent_completion_unverified")
    if statuses[1] == "not_required":
        _verify_coordination_projection(payload)
    completed_at = payload.get("completed_at")
    if all(status in _TERMINAL_CLEANUP_STATES for status in statuses):
        if type(completed_at) is not int or completed_at <= 0:
            raise CleanupIntentError("cleanup_intent_completion_unverified")
    elif completed_at is not None:
        raise CleanupIntentError("cleanup_intent_completion_timestamp_invalid")
    attempts = payload.get("attempts", 0)
    if type(attempts) is not int or attempts < 0:
        raise CleanupIntentError("cleanup_intent_attempts_invalid")
    last_error = payload.get("last_error")
    if last_error is not None and not isinstance(last_error, str):
        raise CleanupIntentError("cleanup_intent_last_error_invalid")
    _validated_next_attempt_at(payload.get("next_attempt_at"))
    return dict(payload)


def _cleanup_dir(root: Path | str, *, create: bool = True) -> Path:
    repo = Path(root).expanduser().resolve()
    try:
        result = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "--git-common-dir"],
            capture_output=True,
            text=True,
            check=False,
            timeout=3,
            stdin=subprocess.DEVNULL,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CleanupIntentError(f"git_common_dir_unavailable:{type(exc).__name__}") from exc
    if result.returncode == 0 and result.stdout.strip():
        common_dir = Path(result.stdout.strip())
        if not common_dir.is_absolute():
            common_dir = repo / common_dir
        directory = common_dir.resolve() / "workbay-landing-cleanup"
    elif (repo / ".git").exists():
        raise CleanupIntentError("git_common_dir_unavailable")
    else:
        # Unit callers may use a fresh state directory. Production callers
        # always resolve a git common directory above.
        directory = repo / ".workbay" / "landing-cleanup"
    try:
        if create:
            directory.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise CleanupIntentError(f"cleanup_intent_directory_unavailable:{type(exc).__name__}") from exc
    return directory


def _registered_worktrees(repo: Path, *, timeout: float = 3) -> list[tuple[Path, str | None]]:
    result = subprocess.run(
        ["git", "-C", str(repo), "worktree", "list", "--porcelain", "-z"],
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
        stdin=subprocess.DEVNULL,
    )
    if result.returncode != 0:
        raise OSError("landing_worktree_list_unavailable")
    worktrees = []
    for entry in result.stdout.split("\0\0"):
        path, *fields = entry.split("\0")
        if path.startswith("worktree "):
            branch = next((field.removeprefix("branch ") for field in fields if field.startswith("branch ")), None)
            worktrees.append((Path(path.removeprefix("worktree ")), branch))
    return worktrees


def _local_replay_root(root: Path | str, integration_ref: str, deadline: float) -> Path:
    repo = Path(root).expanduser().resolve()
    if not (repo / ".git").exists():
        return repo  # Standalone state directories used by non-Git callers.
    branch_ref = f"refs/heads/{integration_ref.removeprefix('refs/heads/')}"
    timeout = max(0.01, min(3.0, deadline - _monotonic()))
    matches = [path for path, branch in _registered_worktrees(repo, timeout=timeout) if branch == branch_ref]
    if len(matches) != 1:
        raise CleanupIntentError("landing_integration_worktree_unavailable")
    return matches[0]


def _identity(value: Mapping[str, Any]) -> dict[str, str]:
    normalized: dict[str, str] = {}
    for field in _IDENTITY_FIELDS:
        raw = value.get(field)
        if not isinstance(raw, str) or not raw.strip():
            raise CleanupIntentError(f"cleanup_identity_invalid:{field}")
        normalized[field] = raw.strip()
    return normalized


def _intent_path(root: Path | str, intent_id: str) -> Path:
    if len(intent_id) != 64 or any(char not in "0123456789abcdef" for char in intent_id):
        raise CleanupIntentError("cleanup_intent_id_invalid")
    return _cleanup_dir(root) / f"{intent_id}.json"


def _intent_id(identity: Mapping[str, Any]) -> tuple[str, dict[str, str]]:
    normalized = _identity(identity)
    encoded = json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest(), normalized


def _locked(path: Path):
    handle = path.with_suffix(".lock").open("a+b")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise CleanupIntentError("cleanup_intent_lock_held") from None
    return handle


def _atomic_write(path: Path, payload: Mapping[str, Any]) -> None:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\n"
    temporary: Path | None = None
    try:
        fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
        temporary = Path(name)
        with os.fdopen(fd, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError as exc:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
        raise CleanupIntentError(f"cleanup_intent_write_failed:{type(exc).__name__}") from exc


def _read_path(path: Path, *, expected_id: str) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, ValueError, RecursionError) as exc:
        raise CleanupIntentError(f"cleanup_intent_read_failed:{type(exc).__name__}") from exc
    if not isinstance(payload, dict) or payload.get("intent_id") != expected_id:
        raise CleanupIntentError("cleanup_intent_identity_corrupt")
    return payload


def ensure_intent(
    root: Path | str,
    *,
    identity: Mapping[str, Any],
    lane_row: Mapping[str, Any],
) -> dict[str, Any]:
    """Create or return the immutable intent for one verified landing."""
    intent_id, normalized = _intent_id(identity)
    path = _intent_path(root, intent_id)
    lock = _locked(path)
    try:
        payload = _read_path(path, expected_id=intent_id)
        if payload is not None:
            if payload.get("identity") != normalized:
                raise CleanupIntentError("cleanup_intent_identity_conflict")
            return payload
        row_snapshot = dict(lane_row)
        now = time.time_ns()
        payload = {
            "schema_version": 1,
            "intent_id": intent_id,
            "revision": 1,
            "identity": normalized,
            "lane_row": row_snapshot,
            "local_status": "pending",
            "remote_status": "pending",
            "local_result": None,
            "remote_result": None,
            "attempts": 0,
            "last_error": None,
            "next_attempt_at": None,
            "created_at_ns": now,
            "updated_at_ns": now,
            "completed_at": None,
        }
        _atomic_write(path, payload)
        return payload
    finally:
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()


def load_intent(root: Path | str, intent_id: str) -> dict[str, Any] | None:
    path = _intent_path(root, intent_id)
    payload = _read_path(path, expected_id=intent_id)
    return dict(payload) if payload is not None else None


def find_intent(root: Path | str, *, identity: Mapping[str, Any]) -> dict[str, Any] | None:
    intent_id, _normalized = _intent_id(identity)
    return load_intent(root, intent_id)


def _encode_cursor(directory_stat: os.stat_result, after: str) -> str:
    state = {
        "v": 1,
        "dev": directory_stat.st_dev,
        "ino": directory_stat.st_ino,
        "mtime_ns": directory_stat.st_mtime_ns,
        "after": after,
    }
    encoded = json.dumps(state, sort_keys=True, separators=(",", ":")).encode("ascii")
    return base64.urlsafe_b64encode(encoded).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, directory_stat: os.stat_result, names: list[str]) -> str:
    try:
        encoded = cursor.encode("ascii")
        state = json.loads(base64.urlsafe_b64decode(encoded + b"=" * (-len(encoded) % 4)).decode("ascii"))
    except (UnicodeError, ValueError, binascii.Error, json.JSONDecodeError) as exc:
        raise CleanupIntentError("cleanup_intent_cursor_invalid") from exc
    if (
        not isinstance(state, dict)
        or state.get("v") != 1
        or type(state.get("dev")) is not int
        or type(state.get("ino")) is not int
        or type(state.get("mtime_ns")) is not int
        or state.get("dev") != directory_stat.st_dev
        or state.get("ino") != directory_stat.st_ino
        or state.get("mtime_ns") != directory_stat.st_mtime_ns
    ):
        raise CleanupIntentError("cleanup_intent_cursor_stale")
    after = state.get("after")
    if not isinstance(after, str) or after not in names:
        raise CleanupIntentError("cleanup_intent_cursor_invalid")
    return after


def read_pending_intents(
    root: Path | str,
    *,
    task_ref: str | None = None,
    integration_ref: str | None = None,
    cursor: str | None = None,
    limit: int = 100,
    budget_seconds: float = 0.1,
    include_completed: bool = False,
    quarantine_invalid: bool = False,
) -> dict[str, Any]:
    """Read one bounded page of unresolved cleanup obligations.

    The page may be scoped to a task and integration ref; omitting either
    scope matches every value for that field. It includes intents with either
    local or remote cleanup still pending. Callers that must inspect terminal
    records may set ``include_completed``. The opaque
    ``cursor`` is returned unchanged in shape for the next call; ``has_more``
    marks additional journal entries, including entries belonging to other
    tasks that must be safely passed over. The directory scan, JSON file size,
    and per-page candidate count are all bounded. Cursors are invalidated by a
    journal directory change so a caller must restart the scan rather than
    accidentally skipping an intent written during pagination.

    Malformed identities, statuses, result evidence, paths, or reads raise
    :class:`CleanupIntentError` by default; callers must treat that as unknown
    cleanup state. Callers that explicitly set ``quarantine_invalid`` receive
    invalid file names and reasons in ``quarantined_intents`` and the files are
    skipped without changing them. Each file is opened as a nonblocking regular
    file with no symlink following, so a planted FIFO or symlink cannot hang or
    escape the journal.
    """

    if task_ref is not None and (not isinstance(task_ref, str) or not task_ref.strip()):
        raise CleanupIntentError("cleanup_intent_task_scope_invalid")
    if integration_ref is not None and (not isinstance(integration_ref, str) or not integration_ref.strip()):
        raise CleanupIntentError("cleanup_intent_integration_scope_invalid")
    if type(limit) is not int or limit <= 0 or limit > 1_000:
        raise CleanupIntentError("cleanup_intent_page_limit_invalid")
    if type(include_completed) is not bool:
        raise CleanupIntentError("cleanup_intent_include_completed_invalid")
    if type(quarantine_invalid) is not bool:
        raise CleanupIntentError("cleanup_intent_quarantine_invalid")
    if isinstance(budget_seconds, bool) or not isinstance(budget_seconds, (int, float)):
        raise CleanupIntentError("cleanup_intent_budget_invalid")
    if not math.isfinite(float(budget_seconds)) or budget_seconds <= 0:
        raise CleanupIntentError("cleanup_intent_budget_invalid")

    deadline = _monotonic() + float(budget_seconds)
    directory = _cleanup_dir(root)
    try:
        directory_stat = directory.stat()
        names: list[str] = []
        with os.scandir(directory) as entries:
            for entry in entries:
                if _monotonic() >= deadline:
                    raise CleanupIntentError("cleanup_intent_scan_budget_exhausted")
                if entry.name.endswith(".json"):
                    names.append(entry.name)
                    if len(names) > _MAX_INTENT_FILES:
                        raise CleanupIntentError("cleanup_intent_scan_limit_exceeded")
        names.sort()
    except CleanupIntentError:
        raise
    except OSError as exc:
        raise CleanupIntentError(f"cleanup_intent_scan_failed:{type(exc).__name__}") from exc

    if cursor is None:
        start = 0
    else:
        if not isinstance(cursor, str) or len(cursor) > 1_024:
            raise CleanupIntentError("cleanup_intent_cursor_invalid")
        after = _decode_cursor(cursor, directory_stat, names)
        start = bisect.bisect_right(names, after)

    page: list[dict[str, Any]] = []
    quarantined: list[dict[str, str]] = []
    scanned = 0
    scan_cap = min(_MAX_PAGE_SCAN, max(64, limit * 8))
    index = start
    while index < len(names) and scanned < scan_cap and len(page) < limit:
        if _monotonic() >= deadline:
            raise CleanupIntentError("cleanup_intent_scan_budget_exhausted")
        name = names[index]
        match = _INTENT_FILENAME.fullmatch(name)
        try:
            if match is None:
                raise CleanupIntentError("cleanup_intent_filename_invalid")
            payload = _read_bounded_intent(directory / name, expected_id=match.group(1))
            payload = _validate_listed_intent(payload, filename_id=match.group(1))
        except CleanupIntentError as exc:
            if not quarantine_invalid:
                raise
            quarantined.append(
                {
                    "intent_id": match.group(1) if match is not None else name,
                    "reason": str(exc),
                }
            )
            index += 1
            scanned += 1
            continue
        identity = payload["identity"]
        assert isinstance(identity, dict)
        if (task_ref is None or identity["task_ref"] == task_ref) and (
            integration_ref is None or identity["integration_ref"] == integration_ref
        ):
            if include_completed or payload["local_status"] == "pending" or payload["remote_status"] == "pending":
                page.append(payload)
        index += 1
        scanned += 1

    if _monotonic() >= deadline:
        raise CleanupIntentError("cleanup_intent_scan_budget_exhausted")

    has_more = index < len(names)
    next_cursor = _encode_cursor(directory_stat, names[index - 1]) if has_more and index > start else cursor
    if has_more and index == start:
        # A page can only stop without advancing when its deadline has expired;
        # report uncertainty rather than return a cursor that repeats forever.
        raise CleanupIntentError("cleanup_intent_scan_budget_exhausted")
    return {
        "intents": page,
        "cursor": next_cursor,
        "has_more": has_more,
        "quarantined_intents": quarantined,
    }


def read_verified_intent(root: Path | str, *, identity: Mapping[str, Any]) -> dict[str, Any] | None:
    """Load one identity-hashed intent using the bounded, no-follow reader."""

    intent_id, normalized = _intent_id(identity)
    path = _intent_path(root, intent_id)
    try:
        payload = _read_bounded_intent(path, expected_id=intent_id)
    except CleanupIntentError as exc:
        if str(exc).startswith("cleanup_intent_read_failed:FileNotFoundError"):
            return None
        raise
    if payload.get("identity") != normalized:
        raise CleanupIntentError("cleanup_intent_identity_corrupt")
    return _validate_listed_intent(payload, filename_id=intent_id)


def update_intent(
    root: Path | str,
    intent_id: str,
    *,
    expected_revision: int,
    **updates: Any,
) -> dict[str, Any]:
    """Durably CAS one result; duplicate updates remain idempotent."""
    unknown = set(updates) - _MUTABLE_FIELDS
    if unknown:
        raise CleanupIntentError(f"cleanup_intent_field_unwritable:{','.join(sorted(unknown))}")
    for field in ("local_status", "remote_status"):
        if field in updates and updates[field] not in {"pending", *_TERMINAL_CLEANUP_STATES}:
            raise CleanupIntentError(f"cleanup_intent_status_invalid:{field}")
    if "attempts" in updates and (type(updates["attempts"]) is not int or updates["attempts"] < 0):
        raise CleanupIntentError("cleanup_intent_attempts_invalid")
    if "last_error" in updates and updates["last_error"] is not None and not isinstance(updates["last_error"], str):
        raise CleanupIntentError("cleanup_intent_last_error_invalid")
    if "next_attempt_at" in updates:
        _validated_next_attempt_at(updates["next_attempt_at"])
    path = _intent_path(root, intent_id)
    lock = _locked(path)
    try:
        payload = _read_path(path, expected_id=intent_id)
        if payload is None:
            raise CleanupIntentError("cleanup_intent_missing")
        current_revision = payload.get("revision")
        if current_revision != expected_revision:
            # Repeating the same transition after losing the acknowledgement is safe.
            if all(payload.get(key) == value for key, value in updates.items()):
                return payload
            raise StaleIntentRevision("cleanup_intent_revision_changed")
        for side in ("local", "remote"):
            field = f"{side}_status"
            result_field = f"{side}_result"
            current_status = payload.get(field)
            status = updates.get(field, current_status)
            if current_status in {"complete", "not_required", *_TERMINAL_ERROR_STATES} and status != current_status:
                raise CleanupIntentError("cleanup_intent_terminal_transition_illegal")
            if status in _TERMINAL_ERROR_STATES:
                evidence = updates.get(result_field, payload.get(result_field))
                if current_status == status and evidence != payload.get(result_field):
                    raise CleanupIntentError("cleanup_intent_terminal_transition_illegal")
                if not _verified_terminal_error(status, evidence):
                    raise CleanupIntentError("cleanup_intent_terminal_error_unverified")
        if updates.get("local_status") == "not_required":
            raise CleanupIntentError("cleanup_intent_not_required_illegal")
        if updates.get("remote_status", payload.get("remote_status")) == "not_required":
            projected = {**payload, **updates}
            if projected.get("local_status") != "complete":
                raise CleanupIntentError("cleanup_intent_not_required_illegal")
            _verify_coordination_projection(projected)
        payload.update(updates)
        payload["revision"] = expected_revision + 1
        payload["updated_at_ns"] = time.time_ns()
        local_done = payload.get("local_status") in _TERMINAL_CLEANUP_STATES
        remote_done = payload.get("remote_status") in _TERMINAL_CLEANUP_STATES
        if local_done and remote_done:
            payload["completed_at"] = payload.get("completed_at") or payload["updated_at_ns"]
        _atomic_write(path, payload)
        return payload
    finally:
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()


def _seconds(now: object) -> float:
    if now is None:
        return time.time()
    if isinstance(now, bool):
        raise CleanupIntentError("cleanup_intent_clock_invalid")
    if isinstance(now, (int, float)) and math.isfinite(float(now)):
        return float(now)
    timestamp = getattr(now, "timestamp", None)
    if callable(timestamp):
        value = timestamp()
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)):
            return float(value)
    raise CleanupIntentError("cleanup_intent_clock_invalid")


def _registered_lane_rows() -> list[dict[str, Any]]:
    """Return a complete current ownership snapshot for safe remote reaping."""

    from workbay_handoff_mcp import lanes_recording

    raw = lanes_recording.list_lanes(all_tasks=True, status="all", limit=10_000, after_id=None)
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise CleanupIntentError("cleanup_lane_registry_unreadable") from exc
    if not isinstance(raw, Mapping) or raw.get("ok") is False:
        raise CleanupIntentError("cleanup_lane_registry_unreadable")
    data = raw.get("data", raw)
    rows = data.get("lanes") if isinstance(data, Mapping) else None
    if not isinstance(rows, list) or data.get("has_more") is not False:
        raise CleanupIntentError("cleanup_lane_registry_incomplete")
    return [dict(row) for row in rows if isinstance(row, Mapping)]


def _archive_connection():
    """A read-only connection to the handoff database that holds both lane partitions."""

    from workbay_handoff_mcp.runtime import get_runtime_config
    from workbay_handoff_mcp.shared_schema import connect_handoff_db

    return connect_handoff_db(get_runtime_config().db_path, read_only=True, existing_only=True)


def _registered_lane_present(task_ref: str, lane_id: str) -> bool | None:
    """Whether either lane partition names this task and lane; None when unreadable.

    A database without the archive table has no archived row.
    """

    from contextlib import closing

    try:
        from workbay_handoff_mcp.lane_archival import archive_table_exists

        with closing(_archive_connection()) as conn:
            # Keep the hot and archive reads, including table existence, on one
            # snapshot across a concurrent archive or restore [CON-05].
            conn.execute("BEGIN")
            if conn.execute(
                "SELECT 1 FROM worktree_lanes WHERE task_ref=? AND lane_id=? LIMIT 1", (task_ref, lane_id)
            ).fetchone() is not None:
                return True
            if not archive_table_exists(conn):
                return False
            return conn.execute(
                "SELECT 1 FROM worktree_lanes_archive WHERE task_ref=? AND lane_id=? LIMIT 1", (task_ref, lane_id)
            ).fetchone() is not None
    except Exception:
        return None


def _budgeted_remote_runner(root: Path, deadline: float):
    def run(script: str, *, timeout: float | None = None) -> Any:
        remaining = deadline - _monotonic()
        if remaining <= 0:
            raise TimeoutError("cleanup_intent_drain_budget_exhausted")
        from .lane_census import _default_sandbox_ssh_runner

        request_timeout = max(1.0, remaining) if timeout is None else min(float(timeout), max(1.0, remaining))
        return _default_sandbox_ssh_runner(script, timeout=request_timeout, workspace_root=root)

    return run


def _verify_coordination_projection(payload):
    from workbay_handoff_mcp.coordination_declaration import PROOF_ERRORS, verify_terminal_authorization
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    try:
        with _get_db_connection() as conn:
            verify_terminal_authorization(conn, payload, payload.get("remote_result"))
    except PROOF_ERRORS as exc:
        raise CleanupIntentError("cleanup_intent_not_required_unverified:" + type(exc).__name__) from exc


def coordination_not_required(
    root: Path,
    intent: Mapping[str, Any],
    rows: list[dict[str, Any]] | Callable[[], list[dict[str, Any]] | None] | None,
) -> dict | None:
    """Positive declaration + current authority + no execution; None is undeclared.

    ``rows`` may be a loader: the full cross-task registry snapshot is read only
    once a declaration exists, so undeclared lanes keep their native path even
    when that listing is unavailable. A declared lane without it holds.
    """
    # Legacy cleanup callers without a durable journal identity cannot use the
    # new terminal proof. Preserve their existing backend/reaper path, which
    # still holds an unknown backend rather than inferring zero execution.
    if not isinstance(intent.get("intent_id"), str) or not isinstance(intent.get("identity"), Mapping):
        return None
    from workbay_handoff_mcp.coordination_declaration import (
        PROOF_ERRORS,
        CoordinationHold,
        authorize_not_required,
        declaration,
        pending_error,
        probe_execution_process,
        worker_fence,
    )
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    identity = intent["identity"]
    try:
        with _get_db_connection() as conn:
            row = conn.execute(
                "SELECT * FROM worktree_lanes WHERE task_ref=? AND lane_id=?",
                (identity["task_ref"], identity["lane_id"]),
            ).fetchone()
            if row is None:
                return None
            row = dict(row)
            if declaration(conn, row) is None:
                return None
        # Local guarded retirement and its restore proof must already be durable.
        if intent.get("local_status") != "complete":
            raise CoordinationHold("coordination_local_retirement_pending")
        if callable(rows):
            rows = rows()
        if rows is None:
            raise CoordinationHold("coordination_registry_unknown")
        refusal = _cleanup_remote_owner_refusal(intent, rows, root=root)
        if refusal is not None:
            raise CoordinationHold(refusal)
        from workbay_orchestrator_mcp.lane_reaping import _verified_bundle_contains

        local = intent.get("local_result") or {}
        path = Path(row["worktree_path"])
        if path.exists() or path.is_symlink():
            raise CoordinationHold("coordination_local_retirement_pending")
        tip, error = _commit_for_ref(root, row["branch"], error_prefix="coordination_branch")
        if tip is not None or error != "coordination_branch_absent":
            raise CoordinationHold(error or "coordination_local_retirement_pending")
        if (
            local.get("ok") is not True
            or local.get("status") != "complete"
            or local.get("bundle_tip_sha") != identity["expected_tip"]
            or not isinstance(local.get("bundle_path"), str)
            or not _verified_bundle_contains(root, Path(local["bundle_path"]), identity["expected_tip"])
        ):
            raise CoordinationHold("coordination_local_custody_unknown")
        with worker_fence(row):
            probe_execution_process(row)
            with _get_db_connection(begin_immediate=True) as conn:
                current_rows = [dict(r) for r in conn.execute("SELECT * FROM worktree_lanes LIMIT 10001").fetchall()]
                if len(current_rows) > 10000:
                    raise CoordinationHold("coordination_registry_incomplete")
                return authorize_not_required(conn, intent, current_rows)
    except PROOF_ERRORS as exc:
        return pending_error(exc)


def _remote_reap_result(
    root: Path,
    intent: Mapping[str, Any],
    rows: list[dict[str, Any]],
    *,
    deadline: float,
) -> dict[str, Any]:
    identity = intent.get("identity")
    lane_row = intent.get("lane_row")
    if not isinstance(identity, Mapping) or not isinstance(lane_row, Mapping):
        return {"ok": False, "status": "failed", "reason": "cleanup_intent_snapshot_invalid"}
    task_ref = identity.get("task_ref")
    lane_id = identity.get("lane_id")
    expected_tip = identity.get("expected_tip")
    landing_commit = identity.get("landing_commit")
    branch = lane_row.get("branch")
    if not all(
        isinstance(value, str) and value.strip() for value in (task_ref, lane_id, expected_tip, landing_commit, branch)
    ):
        return {"ok": False, "status": "failed", "reason": "cleanup_intent_snapshot_incomplete"}

    coordination = coordination_not_required(root, intent, rows)
    if coordination is not None:
        return coordination
    backend = lane_row.get("backend")
    if not isinstance(backend, str) or not backend.strip():
        current = next(
            (
                row
                for row in rows
                if row.get("task_ref") == task_ref
                and row.get("lane_id") == lane_id
                and row.get("branch") == branch
                and row.get("branch_tip_sha") == expected_tip
                and row.get("landing_commit_sha") == landing_commit
                and row.get("status") == "merged"
            ),
            None,
        )
        backend = current.get("backend") if current is not None else None
    if not isinstance(backend, str) or not backend.strip():
        return {"ok": False, "status": "pending", "state": "unknown", "reason": "lane_backend_unavailable"}
    from .worker_daemon_ctl import is_remote_worker_backend

    remote_backend = is_remote_worker_backend(backend)
    if remote_backend is None:
        return {"ok": False, "status": "pending", "reason": "remote_backend_classification_failed"}
    if not remote_backend:
        return {"ok": True, "status": "complete", "reason": "local_backend"}

    from . import remote_sandbox_reap
    from .branch_reclaim_delete import _DEFAULT_INTEGRATION_REF

    integration_ref = identity["integration_ref"]
    integration_branch = f"refs/heads/{integration_ref.removeprefix('refs/heads/')}"
    # A current landed owner already proved the receipt in _cleanup_remote_owner_refusal.
    # After archival that proof is missing, so a feature integration target must
    # prove containment before the remote marker or reap [SECD-05].
    if integration_branch != _DEFAULT_INTEGRATION_REF and not any(
        row.get("task_ref") == task_ref
        and row.get("lane_id") == lane_id
        and row.get("status") in {"merged", "closed"}
        for row in rows
    ):
        refusal = _retired_ancestry_refusal(
            root, expected_tip, landing_commit, integration_ref, lane_branch=branch
        )
        if refusal is not None:
            return {"ok": False, "status": "pending", "reason": f"cleanup_lane_owner_probe_failed:{refusal}"}

    remote_runner = _budgeted_remote_runner(root, deadline)
    marker = remote_sandbox_reap.write_merged_marker(
        ({"branch": branch, "receipt_sha": landing_commit},), repo_root=root, runner=remote_runner
    )
    if getattr(marker, "ok", False) is not True:
        marker_error = getattr(marker, "error", "")
        return {
            "ok": False,
            "status": "pending",
            "reason": f"merged_marker_write_unverified:{marker_error}"[:500],
        }
    protected_rows = [row for row in rows if not (row.get("task_ref") == task_ref and row.get("lane_id") == lane_id)]
    protected_lane = dict(lane_row)
    protected_lane.update(
        {
            "task_ref": task_ref,
            "lane_id": lane_id,
            "branch_tip_sha": expected_tip,
            "landing_commit_sha": landing_commit,
            "status": "merged",
        }
    )
    protected_rows.append(protected_lane)
    result = remote_sandbox_reap.reap_remote_lane_sandbox(
        task_ref,
        lane_id=lane_id,
        branch=branch,
        expected_tip=expected_tip,
        primary_repo=root,
        rows=protected_rows,
        ssh_runner=remote_runner,
    )
    if isinstance(result, dict):
        return result
    return {"ok": False, "status": "pending", "reason": "unreadable_remote_result"}


SCAN_FRACTION = 0.25
STALE_REPLAYS_PER_DRAIN = 2


def _cleanup_retry_delay(failed_attempts: int, *, stale: bool) -> float:
    """Double a minute-scale retry up to its cap, then clamp bounded jitter."""

    cap = 86_400.0 if stale else 3_600.0
    # A float base keeps int ** int from inferring Any (mypy no-any-return).
    doublings = min(max(failed_attempts - 1, 0), 11)
    delay = min(cap, 60.0 * 2.0**doublings)
    return min(cap, delay * random.uniform(0.8, 1.2))


def _save_cleanup_replay(root: Path | str, intent: Mapping[str, Any], **updates: Any) -> tuple[dict[str, Any], bool]:
    """Keep durable state on CAS or lock contention; never hold a replay lock."""

    try:
        return update_intent(
            root, str(intent["intent_id"]), expected_revision=int(intent["revision"]), **updates
        ), False
    except CleanupIntentError as exc:
        if not isinstance(exc, StaleIntentRevision) and str(exc) != "cleanup_intent_lock_held":
            raise
        refreshed = read_verified_intent(root, identity=intent["identity"])
        if refreshed is None:
            raise CleanupIntentError("cleanup_intent_missing_after_replay")
        complete = (
            refreshed["local_status"] in _TERMINAL_CLEANUP_STATES
            and refreshed["remote_status"] in _TERMINAL_CLEANUP_STATES
        )
        return refreshed, not complete


def _cleanup_created_at_ns(intent: Mapping[str, Any]) -> int:
    """Order an absent/unobserved creation time accepted by the reader as oldest."""

    value = intent.get("created_at_ns")
    return value if type(value) is int else 0


def _cleanup_age_seconds(intent: Mapping[str, Any], now_seconds: float) -> float:
    """An unobserved creation time is age zero, so a first attempt stays replayable."""

    created_ns = intent.get("created_at_ns")
    if type(created_ns) is not int:
        return 0.0
    return max(0.0, now_seconds - created_ns / 1_000_000_000)


def _exact_ref_absent(root: Path, ref_name: str) -> bool:
    """True only when Git proves the branch ref itself does not exist.

    A ref whose object cannot be read is present, and a probe error is unknown.
    """

    from .branch_reclaim_delete import _ref_absence_refusal

    ref = ref_name if ref_name.startswith("refs/heads/") else f"refs/heads/{ref_name}"
    try:
        return _ref_absence_refusal(root, ref) == ""
    except Exception:
        return False


def _commit_for_ref(root: Path, ref_name: str, *, error_prefix: str) -> tuple[str | None, str | None]:
    from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held

    assert_no_write_lock_held("subprocess")

    ref = ref_name if ref_name.startswith("refs/heads/") else f"refs/heads/{ref_name}"
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, f"{error_prefix}_probe_failed:{type(exc).__name__}"
    raw_output = proc.stdout
    output = raw_output.strip() if isinstance(raw_output, str) else ""
    if proc.returncode == 1 and raw_output == "":
        return None, f"{error_prefix}_absent"
    if proc.returncode != 0 or _FULL_SHA.fullmatch(output) is None:
        return None, f"{error_prefix}_probe_failed"
    return output, None


def _landed_on_other_branch(root: Path, landing: str, *, excluded: set[str]) -> str | None:
    """The tip of the repository's main integration branch, outside ``excluded``, if it contains ``landing``.

    Only the main integration branch stays; a temporary review branch that also
    contains the landing may be deleted later, so it is never a replacement.
    """

    from .branch_reclaim_delete import _DEFAULT_INTEGRATION_REF

    if _DEFAULT_INTEGRATION_REF in excluded:
        return None
    try:
        proc = subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "for-each-ref",
                "--contains",
                landing,
                "--format=%(refname)%00%(objectname)",
                _DEFAULT_INTEGRATION_REF,
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
            stdin=subprocess.DEVNULL,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    for line in proc.stdout.splitlines():
        ref, _, sha = line.partition("\0")
        if ref == _DEFAULT_INTEGRATION_REF and _FULL_SHA.fullmatch(sha) is not None:
            return sha
    return None


def _retired_ancestry_refusal(
    root: Path, tip: object, landing: object, integration_ref: str, *, lane_branch: object = None
) -> str | None:
    """Prove full commit identities and tip <= landing <= the current integration tip.

    A deleted integration branch (itself a landed feature branch) may be replaced
    only by the repository's main integration branch when it contains the landing
    commit and is not the lane's own branch; tip <= landing is still proven. The
    integration ref must itself be proven absent, not merely unreadable.
    """

    from workbay_handoff_mcp.git_merge import is_ancestor_in_repo
    from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held

    assert_no_write_lock_held("subprocess")
    if (
        not isinstance(tip, str)
        or _FULL_SHA.fullmatch(tip) is None
        or not isinstance(landing, str)
        or _FULL_SHA.fullmatch(landing) is None
    ):
        return "retirement_commit_invalid"
    integration, error = _commit_for_ref(root, integration_ref, error_prefix="integration_tip")
    if error == "integration_tip_absent" and not _exact_ref_absent(root, integration_ref):
        error = "integration_tip_probe_failed"
    if error == "integration_tip_absent":
        excluded = {f"refs/heads/{integration_ref.removeprefix('refs/heads/')}"}
        if isinstance(lane_branch, str) and lane_branch.strip():
            excluded.add(f"refs/heads/{lane_branch.strip().removeprefix('refs/heads/')}")
        other = _landed_on_other_branch(root, landing, excluded=excluded)
        if other is not None:
            integration, error = other, None
    if error is not None or integration is None:
        return f"retirement_git_probe_failed:{error}"
    try:
        for sha in (tip, landing, integration):
            proc = subprocess.run(
                ["git", "-C", str(root), "rev-parse", "--verify", "--quiet", "--end-of-options", f"{sha}^{{commit}}"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if proc.returncode != 0:
                return "retirement_git_probe_failed:commit_unresolved"
            if proc.stdout.strip() != sha:
                return "retirement_commit_identity_mismatch"
        for ancestor, descendant in ((tip, landing), (landing, integration)):
            ancestry = is_ancestor_in_repo(root, ancestor, descendant, timeout_s=10)
            if ancestry is False:
                return "retirement_ancestry_not_contained"
            if ancestry is not True:
                return "retirement_git_probe_failed:ancestry"
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"retirement_git_probe_failed:{type(exc).__name__}"
    return None


def _commits_proven_absent(root: Path, shas: tuple[str, ...]) -> bool | None:
    """True only when a healthy, complete repository reports every object missing.

    False when any object exists. None (unknown) when git errors, times out, or
    the repository is shallow, partial, has a promisor remote or an unreadable
    alternate, has no resolvable HEAD, or the probe reports any diagnostic
    [SECD-05, RES-02].
    """

    from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held

    assert_no_write_lock_held("subprocess")
    if any(not isinstance(sha, str) or _FULL_SHA.fullmatch(sha) is None for sha in shas):
        return None

    env = {**os.environ, "GIT_NO_LAZY_FETCH": "1"}

    def git(*args: str, stdin: str = "") -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["git", "-C", str(root), *args],
            input=stdin,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
            env=env,
        )

    try:
        health = git("rev-parse", "--is-shallow-repository", "--verify", "--quiet", "HEAD^{commit}")
        state = health.stdout.split() if isinstance(health.stdout, str) else []
        if health.returncode != 0 or len(state) != 2 or state[0] != "false" or _FULL_SHA.fullmatch(state[1]) is None:
            return None
        partial = git("config", "--get", "extensions.partialClone")
        if partial.returncode != 1:
            return None
        # A promisor remote without extensions.partialClone still answers "missing".
        promisor = git("config", "--get-regexp", r"^remote\..*\.promisor$")
        if promisor.returncode != 1:
            return None
        if not _alternates_readable(git):
            return None
        listed = git("cat-file", "--batch-check", stdin="".join(f"{sha}\n" for sha in shas))
    except (OSError, subprocess.TimeoutExpired):
        return None
    lines = listed.stdout.splitlines() if isinstance(listed.stdout, str) else []
    if listed.returncode != 0 or len(lines) != len(shas) or (listed.stderr or "") != "":
        return None
    present = False
    for sha, line in zip(shas, lines, strict=True):
        fields = line.split()
        if fields == [sha, "missing"]:
            continue
        if len(fields) != 3 or fields[0] != sha:
            return None
        present = True
    return not present


def _alternates_readable(git: Callable[..., subprocess.CompletedProcess[str]]) -> bool:
    """Every alternate object store of the repository is a readable directory."""

    located = git("rev-parse", "--path-format=absolute", "--git-path", "objects/info/alternates")
    path_text = located.stdout.strip() if isinstance(located.stdout, str) else ""
    if located.returncode != 0 or not path_text:
        return False
    alternates = Path(path_text)
    try:
        text = alternates.read_text(encoding="utf-8")
    except FileNotFoundError:
        return True
    except (OSError, UnicodeDecodeError):
        return False
    objects = alternates.parent.parent
    for line in text.splitlines():
        entry = line.strip()
        if not entry or entry.startswith("#"):
            continue
        if entry.startswith('"'):
            return False
        store = Path(entry) if os.path.isabs(entry) else objects / entry
        try:
            if not store.is_dir() or not os.access(store, os.R_OK | os.X_OK):
                return False
        except OSError:
            return False
    return True


def _intent_names_nothing(repo: Path, intent: Mapping[str, Any]) -> bool:
    """A local-pending record whose branch, worktree, registry row and both commits are proven absent."""

    identity = intent["identity"]
    snapshot = intent["lane_row"]
    branch = snapshot.get("branch")
    if isinstance(branch, str) and branch.strip():
        _, branch_error = _commit_for_ref(repo, branch.strip(), error_prefix="predecessor_branch")
        if branch_error != "predecessor_branch_absent" or not _exact_ref_absent(repo, branch.strip()):
            return False
    worktree = snapshot.get("worktree_path")
    if isinstance(worktree, str) and worktree.strip():
        try:
            Path(worktree).expanduser().lstat()
        except FileNotFoundError:
            pass
        except (OSError, RuntimeError, ValueError):
            return False
        else:
            return False
    from . import worktree_tombstone

    try:
        if worktree_tombstone.has_pending_landing_retirement(repo, intent):
            return False
    except Exception:
        return False
    # A row in either registry partition still names this landing [SECD-05].
    if _registered_lane_present(identity["task_ref"], identity["lane_id"]) is not False:
        return False
    return _commits_proven_absent(repo, (identity["expected_tip"], identity["landing_commit"])) is True


def _current_reclaim_fence_clear(identity: Mapping[str, Any]) -> bool | None:
    """True only when this landing's current registry row exists and holds no reclaim fence."""

    try:
        rows = _registered_lane_rows()
    except Exception:
        return None
    current = [
        row for row in rows if row.get("task_ref") == identity["task_ref"] and row.get("lane_id") == identity["lane_id"]
    ]
    if not current or any("reclaim_fence" not in row for row in current):
        return None
    return all(row["reclaim_fence"] is None for row in current)


def settle_retired_local_intent(root: Path | str, intent: Mapping[str, Any]) -> tuple[dict[str, Any], str | None, bool]:
    """Settle only freshly proven retirement; return the intent, refusal and contention.

    Negative evidence leaves the journal untouched. Unavailable evidence saves a
    typed preflight marker, keeping even a fresh intent out of landing replay.
    """

    if intent.get("local_status") != "pending":
        return dict(intent), None, False
    repo = Path(root).expanduser().resolve()
    identity = intent["identity"]
    snapshot = intent["lane_row"]

    def probe_failed(reason: str) -> tuple[dict[str, Any], str, bool]:
        refreshed, contended = _save_cleanup_replay(
            root,
            intent,
            last_error=f"predecessor_retire_preflight_probe_failed:{reason}",
        )
        return refreshed, reason, contended

    def unless_names_nothing(answer: str) -> tuple[dict[str, Any], str | None, bool]:
        # A record that names nothing in this repository can never settle or
        # replay: end both halves in one durable write. Unknown keeps ``answer``.
        if not _intent_names_nothing(repo, intent):
            return dict(intent), answer, False
        reason = "cleanup_intent_commits_absent"
        remote = (
            {"remote_status": "refused", "remote_result": _remote_blocked_by_local_error("refused", reason)}
            if intent.get("remote_status") == "pending"
            else {}
        )
        refreshed, contended = _save_cleanup_replay(
            root,
            intent,
            local_status="refused",
            local_result={"ok": False, "status": "refused", "reason": reason},
            last_error=reason,
            next_attempt_at=None,
            **remote,
        )
        return refreshed, reason, contended

    branch = snapshot.get("branch")
    if not isinstance(branch, str) or not branch.strip():
        return unless_names_nothing("predecessor_branch_missing")
    worktree = snapshot.get("worktree_path")
    if not isinstance(worktree, str) or not worktree.strip():
        return unless_names_nothing("predecessor_worktree_path_missing")
    _, branch_error = _commit_for_ref(repo, branch, error_prefix="predecessor_branch")
    if branch_error != "predecessor_branch_absent":
        if branch_error is not None:
            return probe_failed(branch_error)
        return dict(intent), "predecessor_branch_present", False
    if not _exact_ref_absent(repo, branch):
        # The ref exists but its object cannot be read: not an absence [SECD-05].
        return probe_failed("predecessor_branch_probe_failed:ref_unproven_absent")
    try:
        path = Path(worktree).expanduser()
        if path.exists() or path.is_symlink():
            return dict(intent), "predecessor_branch_absent_worktree_present", False
    except OSError as exc:
        return probe_failed(f"predecessor_worktree_probe_failed:{type(exc).__name__}")
    from . import worktree_tombstone

    # A removal record whose paths and branch are all proven gone has nothing
    # left to remove; it is retired with this settlement, after the checks below.
    vanished_tombstone = False
    try:
        if worktree_tombstone.has_pending_landing_retirement(repo, intent):
            if not worktree_tombstone.vanished_landing_retirement(repo, intent):
                return dict(intent), "landing_tombstone_pending", False
            vanished_tombstone = True
    except (CleanupIntentError, OSError, subprocess.TimeoutExpired, ValueError):
        return dict(intent), "tombstone_guard_unavailable", False
    try:
        rows = _registered_lane_rows()
    except Exception as exc:
        return probe_failed(f"cleanup_lane_registry_probe_failed:{type(exc).__name__}:{str(exc)[:200]}")
    row = next(
        (
            row
            for row in rows
            if row.get("task_ref") == identity["task_ref"] and row.get("lane_id") == identity["lane_id"]
        ),
        None,
    )
    if row is None:
        return unless_names_nothing("predecessor_registry_row_missing")
    if row.get("status") not in {"merged", "closed"}:
        return dict(intent), "cleanup_lane_owner_nonterminal", False
    refusal = _retired_ancestry_refusal(
        repo,
        identity["expected_tip"],
        identity["landing_commit"],
        identity["integration_ref"],
        lane_branch=branch,
    )
    if refusal is not None:
        if "probe_failed" in refusal:
            return probe_failed(refusal)
        return dict(intent), refusal, False
    with ExitStack() as locks:
        if vanished_tombstone:
            from .. import lane_reaping

            # Exclude new reclaim claims from the final row read through
            # retirement. A worker may hold this lock before setting its fence.
            lane_reaping._assert_no_reaper_write_lock(reason="fcntl.flock")
            try:
                _, held = lane_reaping._acquire_reclaim_fence_lock(
                    lane_reaping._reclaim_fence_lock_path(identity["task_ref"], identity["lane_id"])
                )
            except Exception:
                return dict(intent), "landing_tombstone_reclaim_fence_unproven", False
            if held is None:
                return dict(intent), "landing_tombstone_reclaim_fence_unproven", False
            locks.callback(lane_reaping._close_reclaim_fence_lock, held.descriptor)
            # A fenced or unreadable current row keeps the removal record [DATA-14].
            if _current_reclaim_fence_clear(identity) is not True:
                return dict(intent), "landing_tombstone_reclaim_fence_unproven", False
            # A crash after removing the record leaves only ordinary settlement,
            # which the next drain proves again from scratch.
            if not worktree_tombstone.vanished_landing_retirement(repo, intent, retire=True):
                return dict(intent), "landing_tombstone_pending", False
        refreshed, contended = _save_cleanup_replay(
            root,
            intent,
            local_status="complete",
            local_result={"ok": True, "status": "complete", "outcome": "skipped", "reason": "predecessor_already_retired"},
            last_error=None,
            next_attempt_at=None,
        )
    reason = None if refreshed.get("local_status") == "complete" else "predecessor_settlement_contended"
    return refreshed, reason, contended


def _cleanup_remote_owner_refusal(
    intent: Mapping[str, Any], rows: list[dict[str, Any]], *, root: Path | str
) -> str | None:
    """Never let the historical receipt snapshot replace or clear a different current owner.

    The sandbox key derives from the branch, so every row on the same branch maps
    to the same remote sandbox, whichever task or lane owns it. The owner check
    runs before any marker write, so a refusal leaves no marker behind.
    """

    from .remote_sandbox_reap import TERMINAL_ROW_STATUSES, _branch_identity, _derive_lane_key

    identity = intent["identity"]
    snapshot = intent["lane_row"]
    snapshot_branch = snapshot.get("branch")
    snapshot_key = (
        _derive_lane_key(_branch_identity(snapshot_branch))
        if isinstance(snapshot_branch, str) and snapshot_branch.strip()
        else None
    )
    for row in rows:
        same_owner = row.get("task_ref") == identity["task_ref"] and row.get("lane_id") == identity["lane_id"]
        row_branch = row.get("branch")
        shares_key = (
            snapshot_key is not None
            and isinstance(row_branch, str)
            and row_branch.strip() != ""
            and _derive_lane_key(_branch_identity(row_branch)) == snapshot_key
        )
        if not same_owner and not shares_key:
            continue
        if row.get("status") not in TERMINAL_ROW_STATUSES:
            return "cleanup_lane_owner_nonterminal" if same_owner else "cleanup_lane_key_owner_nonterminal"
        if not same_owner:
            return "cleanup_lane_key_owner_foreign"
        if row.get("branch") != snapshot_branch:
            return "cleanup_lane_owner_identity_mismatch"
        row_tip = row.get("branch_tip_sha")
        landed_status = row.get("status") in {"merged", "closed"}
        # A changed worker on the same tip has no superseding landed product.
        # The intent's run_id names the receipt, not the snapshot's worker run.
        if (row_tip == identity["expected_tip"] or not landed_status) and any(
            row.get(field) != snapshot.get(field) for field in ("run_id", "pass_id")
        ):
            return "cleanup_lane_owner_identity_mismatch"
        row_landing = row.get("landing_commit_sha")
        if not landed_status:
            # Other terminal statuses retain the exact-identity rule.
            if row_tip != identity["expected_tip"] or row_landing != identity["landing_commit"]:
                return "cleanup_lane_owner_identity_mismatch"
            continue
        if row_landing is None or row_landing == "":
            if row.get("status") != "closed":
                return "cleanup_lane_owner_landing_missing"
            row_landing = identity["landing_commit"]
        # Prove the receipt and current owner independently; neither can stand
        # in for unintegrated work from the other identity.
        for tip, landing in (
            (identity["expected_tip"], identity["landing_commit"]),
            (row_tip, row_landing),
        ):
            refusal = _retired_ancestry_refusal(
                Path(root).expanduser().resolve(),
                tip,
                landing,
                identity["integration_ref"],
                lane_branch=snapshot_branch,
            )
            if refusal is not None:
                if (
                    refusal.startswith("retirement_git_probe_failed:")
                    and refusal != "retirement_git_probe_failed:commit_unresolved"
                ):
                    return f"cleanup_lane_owner_probe_failed:{refusal}"
                return "cleanup_lane_owner_identity_mismatch"
    # Archived rows may be absent; the unchanged reaper still requires the
    # pinned landing product and protects every remaining registry owner.
    return None


def drain_pending_cleanup_intents(
    root: Path | str,
    *,
    max_intents: int = 10,
    budget_seconds: float = 30,
    now: object = None,
) -> dict[str, Any]:
    """Replay due cleanup obligations across every task, reserving stale service.

    A completed journal record is reported as ``already_complete`` without
    repeating either cleanup half. Pending records are retried at most
    ``max_intents`` times in one invocation; the wall-clock budget also bounds
    scanning and replay. The drain may overrun its budget by at most one started
    cleanup step, because a started retire is never interrupted. Retry failures
    stay durable and use capped exponential backoff with bounded jitter. Due
    stale remote-only records get two reserved slots, then fresh records take
    priority, and further due stale records fill any unused slots. Stale local
    obligations remain visible without unsafe landing replay.
    """

    if type(max_intents) is not int or max_intents <= 0:
        raise CleanupIntentError("cleanup_intent_drain_limit_invalid")
    if isinstance(budget_seconds, bool) or not isinstance(budget_seconds, (int, float)):
        raise CleanupIntentError("cleanup_intent_budget_invalid")
    if not math.isfinite(float(budget_seconds)) or budget_seconds <= 0:
        raise CleanupIntentError("cleanup_intent_budget_invalid")
    started = _monotonic()
    deadline = started + float(budget_seconds)
    scan_budget = SCAN_FRACTION * float(budget_seconds)
    if budget_seconds > LOCAL_REPLAY_MIN_REMAINING_S:
        scan_budget = min(scan_budget, float(budget_seconds) - LOCAL_REPLAY_MIN_REMAINING_S)
    scan_deadline = started + scan_budget
    explicit_now = now is not None
    now_seconds = _seconds(now)
    pages: list[dict[str, Any]] = []
    quarantined: list[dict[str, str]] = []
    quarantined_count = 0
    quarantined_by_reason: dict[str, int] = {}
    cursor: str | None = None
    try:
        while True:
            remaining = deadline - _monotonic()
            if remaining <= 0:
                raise CleanupIntentError("cleanup_intent_drain_budget_exhausted")
            scan_remaining = scan_deadline - _monotonic()
            if scan_remaining <= 0:
                raise CleanupIntentError("cleanup_intent_scan_budget_exhausted")
            # Each page still re-enumerates/sorts the directory (O(pages * N log N));
            # improving that scaling requires a separate cursor/journal change.
            page = read_pending_intents(
                root,
                task_ref=None,
                integration_ref=None,
                cursor=cursor,
                limit=1_000,
                budget_seconds=min(scan_remaining, remaining),
                include_completed=True,
                quarantine_invalid=True,
            )
            intents = page.get("intents")
            if not isinstance(intents, list) or any(not isinstance(intent, dict) for intent in intents):
                raise CleanupIntentError("cleanup_intent_page_invalid")
            pages.extend(intents)
            page_quarantined = page.get("quarantined_intents")
            if not isinstance(page_quarantined, list) or any(
                not isinstance(item, dict)
                or not isinstance(item.get("intent_id"), str)
                or not isinstance(item.get("reason"), str)
                for item in page_quarantined
            ):
                raise CleanupIntentError("cleanup_intent_page_invalid")
            quarantined_count += len(page_quarantined)
            for item in page_quarantined:
                reason = item["reason"]
                quarantined_by_reason[reason] = quarantined_by_reason.get(reason, 0) + 1
                if len(quarantined) < 50:
                    quarantined.append(item)
            if _monotonic() >= scan_deadline:
                raise CleanupIntentError("cleanup_intent_scan_budget_exhausted")
            if page.get("has_more") is not True:
                break
            next_cursor = page.get("cursor")
            if not isinstance(next_cursor, str) or next_cursor == cursor:
                raise CleanupIntentError("cleanup_intent_pagination_stalled")
            cursor = next_cursor
    finally:
        if quarantined_count:
            _LOGGER.warning(
                "Quarantined %d invalid cleanup intents during drain; reasons=%s",
                quarantined_count,
                dict(sorted(quarantined_by_reason.items())),
            )

    completed_records = [
        item
        for item in pages
        if item.get("local_status") == "complete" and item.get("remote_status") in {"complete", "not_required"}
    ]
    pending_records = [
        item for item in pages if item.get("local_status") == "pending" or item.get("remote_status") == "pending"
    ]
    pending_records.sort(
        key=lambda item: (
            _cleanup_created_at_ns(item),
            str(item.get("intent_id") or ""),
        )
    )
    result: dict[str, Any] = {
        "ok": True,
        "replayed": 0,
        "completed": 0,
        "already_complete": len(completed_records),
        "still_pending": len(pending_records),
        "local_completed": 0,
        "settled_retired": 0,
        "settlement_holds": [],
        "local_still_pending": sum(1 for item in pending_records if item.get("local_status") == "pending"),
        "skipped_not_due": 0,
        "skipped_budget": 0,
        "stale_cleanup_intents": [],
        "stale_count": 0,
        "contended": 0,
        "last_error_counts": {},
        "quarantined_cleanup_intents": quarantined,
        "quarantined_cleanup_intent_count": quarantined_count,
        "quarantined_cleanup_intents_by_reason": dict(sorted(quarantined_by_reason.items())),
        "elapsed_ms": 0,
    }
    stale: list[dict[str, Any]] = result["stale_cleanup_intents"]
    fresh: list[dict[str, Any]] = []
    stale_remote: list[dict[str, Any]] = []
    stale_ids: set[str] = set()
    latest = {str(intent["intent_id"]): intent for intent in pending_records}

    def save(intent: Mapping[str, Any], **updates: Any) -> None:
        refreshed, contended = _save_cleanup_replay(root, intent, **updates)
        latest[str(intent["intent_id"])] = refreshed
        result["contended"] += int(contended)

    def settle(intent: Mapping[str, Any]) -> None:
        if _monotonic() >= deadline:
            return
        refreshed, reason, contended = settle_retired_local_intent(root, intent)
        latest[str(intent["intent_id"])] = refreshed
        result["contended"] += int(contended)
        result["settled_retired"] += int(refreshed.get("local_status") == "complete")
        # Report the current hold while preserving both cleanup journals.
        if reason == "landing_tombstone_reclaim_fence_unproven":
            result["settlement_holds"].append(
                {
                    "intent_id": intent["intent_id"],
                    "task_ref": intent["identity"]["task_ref"],
                    "lane": intent["identity"]["lane_id"],
                    "reason": reason,
                }
            )

    for intent in pending_records:
        age_seconds = _cleanup_age_seconds(intent, now_seconds)
        raw_attempts = intent.get("attempts", 0)
        attempts = raw_attempts if type(raw_attempts) is int and raw_attempts >= 0 else 0
        identity = intent.get("identity")
        identity = identity if isinstance(identity, Mapping) else {}
        lane_id = intent.get("lane_row", {}).get("lane_id") if isinstance(intent.get("lane_row"), Mapping) else None
        task_ref = identity.get("task_ref")
        last_error = intent.get("last_error")
        is_stale = attempts >= 8 or age_seconds > 24 * 60 * 60
        if is_stale:
            stale.append(
                {
                    "intent_id": intent.get("intent_id"),
                    "lane": lane_id,
                    "task_ref": task_ref,
                    "age_s": age_seconds,
                    "attempts": attempts,
                    "last_error": last_error,
                    **({"reason": "stale_local_replay_unsupported"} if intent.get("local_status") == "pending" else {}),
                }
            )
        local_pending = intent.get("local_status") == "pending"
        remote_pending = intent.get("remote_status") == "pending"
        if not local_pending and not remote_pending:
            continue
        if local_pending and isinstance(last_error, str) and last_error.startswith("predecessor_retire_preflight_"):
            # A predecessor refusal must not be replayed through lane_land:
            # that replay can close the row before the canonical retirement
            # checks run again. Only fresh evidence of completed retirement
            # can settle its local half without replaying that landing.
            settle(intent)
            result["skipped_not_due"] += 1
            continue
        if is_stale and local_pending:
            # Receipt-bound stale local replay belongs to drainreplay-01.
            settle(intent)
            continue
        if not local_pending and intent.get("local_status") not in {"complete", *_TERMINAL_ERROR_STATES}:
            continue
        next_attempt_at = _validated_next_attempt_at(intent.get("next_attempt_at"))
        if next_attempt_at is not None and next_attempt_at > now_seconds:
            result["skipped_not_due"] += 1
            continue
        if is_stale:
            stale_remote.append(intent)
            stale_ids.add(str(intent["intent_id"]))
        else:
            fresh.append(intent)

    result["stale_count"] = len(stale)
    stale_remote.sort(
        key=lambda item: (
            item["next_attempt_at"] if item.get("next_attempt_at") is not None else float("-inf"),
            _cleanup_created_at_ns(item),
            item["intent_id"],
        )
    )
    # Serve a due stale remote slot first, even when fresh work fills the limit.
    selected = stale_remote[: min(STALE_REPLAYS_PER_DRAIN, max_intents)]
    reserved_stale = len(selected)
    selected += fresh[: max_intents - len(selected)]
    selected += stale_remote[reserved_stale : reserved_stale + max_intents - len(selected)]
    for intent in selected:
        remaining = deadline - _monotonic()
        local_pending = intent.get("local_status") == "pending"
        if remaining <= 0 or (local_pending and remaining < LOCAL_REPLAY_MIN_REMAINING_S):
            result["skipped_budget"] += 1
            continue
        attempts = intent.get("attempts", 0)
        identity = intent["identity"]
        is_stale = str(intent["intent_id"]) in stale_ids

        if intent.get("local_status") in _TERMINAL_ERROR_STATES:
            reason = intent["local_result"]["reason"]
            save(
                intent,
                remote_status="refused",
                remote_result=_remote_blocked_by_local_error(intent["local_status"], reason),
                last_error=reason,
                next_attempt_at=None,
            )
            continue

        if local_pending:
            # Reuse the saved-receipt landing path; skip only its nested global drain.
            from . import lane_land

            replay_error: str | None = None
            if not all(
                isinstance(value, str) and value.strip()
                for value in (
                    identity.get("task_ref"),
                    identity.get("lane_id"),
                    identity.get("expected_tip"),
                    identity.get("integration_ref"),
                    identity.get("run_id"),
                )
            ):
                replay_error = "cleanup_intent_identity_invalid"
            else:
                try:
                    replay_root = _local_replay_root(root, identity["integration_ref"], deadline)
                    replay_result = lane_land.land(
                        str(identity["task_ref"]),
                        str(identity["lane_id"]),
                        str(identity["expected_tip"]),
                        str(identity["run_id"]),
                        integration_ref=str(identity["integration_ref"]),
                        orchestrator_root=replay_root,
                        _drain_cleanup=False,
                        _cleanup_deadline=deadline,
                    )
                    if isinstance(replay_result, Mapping):
                        detail = replay_result.get("detail")
                        if isinstance(detail, str):
                            if detail in _LOCAL_TERMINAL_REASONS:
                                replay_error = detail
                            elif detail.startswith("predecessor_retire_preflight_"):
                                replay_error = " ".join(detail.splitlines())[:500]
                except Exception as exc:
                    message = " ".join(str(exc).splitlines())[:400]
                    replay_error = f"local_cleanup_replay_failed:{type(exc).__name__}:{message}"

            refreshed = load_intent(root, str(intent["intent_id"]))
            if refreshed is None:
                raise CleanupIntentError("cleanup_intent_missing_after_local_replay")
            latest_attempts = refreshed.get("attempts", attempts)
            if type(latest_attempts) is not int or latest_attempts < 0:
                latest_attempts = attempts
            failed_attempts = latest_attempts + 1
            local_status = refreshed.get("local_status")
            remote_status = refreshed.get("remote_status")
            terminal_status = _LOCAL_TERMINAL_REASONS.get(replay_error) if replay_error is not None else None
            if local_status == "pending" and replay_error is not None and terminal_status is not None:
                previous_local = refreshed.get("local_result")
                local_evidence = dict(previous_local) if isinstance(previous_local, Mapping) else {}
                local_evidence.update(ok=False, status=terminal_status, reason=replay_error)
                remote_updates = (
                    {
                        "remote_status": "refused",
                        "remote_result": _remote_blocked_by_local_error(terminal_status, replay_error),
                    }
                    if remote_status == "pending"
                    else {}
                )
                save(
                    refreshed,
                    local_status=terminal_status,
                    local_result=local_evidence,
                    attempts=failed_attempts,
                    last_error=replay_error,
                    next_attempt_at=None,
                    **remote_updates,
                )
            elif local_status in _TERMINAL_CLEANUP_STATES and remote_status in _TERMINAL_CLEANUP_STATES:
                save(
                    refreshed,
                    attempts=failed_attempts,
                    last_error=refreshed.get("last_error")
                    if {local_status, remote_status} & _TERMINAL_ERROR_STATES
                    else None,
                    next_attempt_at=None,
                )
            else:
                local_result = refreshed.get("local_result")
                local_result = local_result if isinstance(local_result, Mapping) else {}
                remote_result = refreshed.get("remote_result")
                remote_result = remote_result if isinstance(remote_result, Mapping) else {}
                error = replay_error
                if error is None and local_status == "pending":
                    error = local_result.get("detail")
                    if not isinstance(error, str) or not error.strip():
                        error = local_result.get("outcome")
                    if not isinstance(error, str) or not error.strip():
                        error = "local_cleanup_incomplete"
                if error is None and remote_status == "pending":
                    error = remote_result.get("reason")
                    if not isinstance(error, str) or not error.strip():
                        error = "remote_cleanup_incomplete"
                error = " ".join(str(error).splitlines())[:500]
                delay = _cleanup_retry_delay(failed_attempts, stale=is_stale)
                retry_base = now_seconds if explicit_now else time.time()
                save(
                    refreshed,
                    attempts=failed_attempts,
                    last_error=error,
                    next_attempt_at=retry_base + delay,
                )
            result["replayed"] += 1
            continue

        try:
            # Refresh between replays too: a previous remote operation may have
            # overlapped a lane reassignment in the registry.
            rows = _registered_lane_rows()
            if _monotonic() >= deadline:
                result["skipped_budget"] += 1
                continue
            owner_refusal = _cleanup_remote_owner_refusal(intent, rows, root=root)
            if owner_refusal is not None:
                remote_result = {"ok": False, "status": "pending", "reason": owner_refusal}
            else:
                remote_result = _remote_reap_result(Path(root).expanduser().resolve(), intent, rows, deadline=deadline)
        except Exception as exc:
            message = " ".join(str(exc).splitlines())[:500]
            remote_result = {
                "ok": False,
                "status": "pending",
                "reason": f"remote_cleanup_failed:{type(exc).__name__}:{message}",
            }
        result["replayed"] += 1
        if remote_result.get("ok") is True and remote_result.get("status") in {"complete", "not_required"}:
            save(
                intent,
                remote_status=remote_result["status"],
                remote_result=remote_result,
                attempts=attempts + 1,
                last_error=None,
                next_attempt_at=None,
            )
            continue

        error = remote_result.get("reason")
        status = remote_result.get("status")
        if isinstance(error, str) and error in _REMOTE_REFUSAL_REASONS:
            status = "refused"
            remote_result = {**remote_result, "status": status}
        if (
            isinstance(status, str)
            and status in _TERMINAL_ERROR_STATES
            and _verified_terminal_error(status, remote_result)
        ):
            save(
                intent,
                remote_status=status,
                remote_result=remote_result,
                attempts=attempts + 1,
                last_error=error,
                next_attempt_at=None,
            )
            continue
        if not isinstance(error, str) or not error.strip():
            error = "remote_cleanup_incomplete"
        error = " ".join(error.splitlines())[:500]
        failed_attempts = attempts + 1
        delay = _cleanup_retry_delay(failed_attempts, stale=is_stale)
        retry_base = now_seconds if explicit_now else time.time()
        save(
            intent,
            remote_result={"ok": False, "status": "pending", "reason": error},
            attempts=failed_attempts,
            last_error=error,
            next_attempt_at=retry_base + delay,
        )

    unresolved = [
        item
        for item in latest.values()
        if item.get("local_status") == "pending" or item.get("remote_status") == "pending"
    ]
    result["still_pending"] = len(unresolved)
    result["completed"] = sum(
        item.get("local_status") == "complete" and item.get("remote_status") in {"complete", "not_required"}
        for item in latest.values()
    )
    result["local_still_pending"] = sum(item.get("local_status") == "pending" for item in unresolved)
    result["local_completed"] = sum(
        item.get("local_status") == "pending" and latest[str(item["intent_id"])].get("local_status") == "complete"
        for item in pending_records
    )
    error_counts: dict[str, int] = {}
    for item in unresolved:
        error = item.get("last_error")
        key = "none" if error is None else str(error).split(":", 1)[0][:80]
        error_counts[key] = error_counts.get(key, 0) + 1
    result["last_error_counts"] = dict(sorted(error_counts.items(), key=lambda pair: (-pair[1], pair[0]))[:10])
    if unresolved:
        _LOGGER.warning(
            "Cleanup intents pending after drain: unresolved=%d stale_count=%d replayed=%d completed=%d last_error_counts=%s",
            len(unresolved),
            result["stale_count"],
            result["replayed"],
            result["completed"],
            dict(list(result["last_error_counts"].items())[:3]),
        )
    result["elapsed_ms"] = max(0, int((_monotonic() - started) * 1_000))
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="landing_cleanup")
    parser.add_argument("--workspace-root", default=".")
    parser.add_argument("--max-intents", type=int, default=10)
    parser.add_argument("--budget-seconds", type=float, default=30)
    args = parser.parse_args(argv)
    root = Path(args.workspace_root).expanduser().resolve()
    from ..api import configure_runtime
    from ..cli import _build_config

    configure_runtime(_build_config(root))
    try:
        result = drain_pending_cleanup_intents(root, max_intents=args.max_intents, budget_seconds=args.budget_seconds)
    except CleanupIntentError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["ok"] is True else 1


if __name__ == "__main__":
    sys.exit(main())
